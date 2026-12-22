package main

// [LB 1219] The controller's part of the load balancer, modify_plan/LB_plan_1219.md
// sections 9, 10 and 14.3:
//   - every lb.push_interval_ms it builds the instance table from its readings
//     and posts it to every NF instance and to the N2 gateway (plan 10.2);
//   - it gives every SMF pod an index, never the same one twice in a run (14.3);
//   - a scale-in first marks the pod retiring and deletes it lb.drain_timeout_s
//     later (10.4, E13).
//
// With lb.enabled false none of this runs and the controller does what it did
// before. With lb.enabled true it also runs in mode off, and then does only the
// first two (plan E7) and [LB 1221] keeps the initial values and the initial
// number of instances (initial.go).

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// lbPushTimeout is the limit of one post of the table (plan 10.2). An agent that
// misses it keeps its last table until the next push.
const lbPushTimeout = 300 * time.Millisecond

// lbFailLogEvery: failed posts reach the process log at most this often. Every
// push has its count of failed posts in autoscaler_samples.txt anyway.
const lbFailLogEvery = 10 * time.Second

// lbInstance and lbView are lb.Instance and lb.View of
// autoscaler/agent/lb/view.go. The controller is a module of its own and does not
// import the agent: keep the JSON names the same on both sides.
type lbInstance struct {
	NF       string  `json:"nf"`
	Pod      string  `json:"pod"`
	Addr     string  `json:"addr"`                // pod IP : lb.sbi_port
	NGAPAddr string  `json:"ngap_addr,omitempty"` // AMF only: pod IP : lb.ngap_port
	Index    int     `json:"index"`               // SMF index; -1 = none, and for every other NF
	Ready    bool    `json:"ready"`               // pod ready, newest reading ok, agent's lb_ready
	Retiring bool    `json:"retiring"`            // being drained: no new UE
	Down     bool    `json:"down"`                // readings failed down_after_failures times in a row, or pod not ready
	CPU      float64 `json:"cpu"`                 // cores used over the last push period
}

type lbView struct {
	Enabled bool  `json:"enabled"`
	Seq     int64 `json:"seq"` // grows with every push, also over a restart of the controller
	// Pick is lb.pick: how the gateway and the AMFs choose an instance. [LB 1221]
	Pick string `json:"pick,omitempty"`
	// SMFMax is lb.smf_max_instances: each SMF cuts every UE IP pool into this
	// many shares and takes the share of its index (plan 14.2 S6).
	SMFMax    int          `json:"smf_max,omitempty"`
	Instances []lbInstance `json:"instances"`
}

// lbState is what the controller keeps for LB. The deciding goroutine owns it,
// except the two counters, which the push goroutines use.
type lbState struct {
	smfIndex  map[string]int    // SMF pod -> its index (plan 14.3)
	nextIndex int               // lowest index not given in this run
	usedUp    bool              // "all indexes given" was logged
	noIndex   map[string]bool   // SMF pods that got no index, logged once each
	drains    map[string]*drain // by pod

	failLoggedAt atomic.Int64 // unix ns of the last log line about failed posts
	failSkipped  atomic.Int64 // pushes with failures since then that were not logged
}

// pushOnly is mode off, which config.check allows only with lb.enabled: the load
// balancer without the autoscaler. Push the table and assign SMF indexes (plan
// E7, 10.2), [LB 1221] keep the initial values and instances; no rule runs.
func (c *controller) pushOnly() bool { return c.cfg.Mode == "off" }

// pushRounds is how many rounds lie between two pushes of the table.
func (c *controller) pushRounds() int { return c.cfg.LB.PushIntervalMs / c.cfg.Sampling.IntervalMs }

// takeLB remembers what a successful reading says for the table.
func (in *instance) takeLB(m *agentMetrics) {
	in.lbOK, in.fails, in.lbReady, in.lbIndex = true, 0, m.LBReady, m.LBIndex
}

// missing says why this instance cannot take UEs yet; empty if it can. An agent
// built before 12-19 does not report lb_ready: it counts as ready. [LB 1221]
func (in *instance) missing() string {
	switch {
	case !in.Ready:
		return "the pod is not ready"
	case !in.lbOK:
		return "its agent does not answer"
	case in.lbReady != nil && !*in.lbReady:
		return "not ready for LB (no instance table yet; SMF: no index or no PFCP association)"
	}
	return ""
}

// olderFirst orders instances by age, then name, as c.of does.
func olderFirst(a, b *instance) int {
	if d := a.Created.Compare(b.Created); d != 0 {
		return d
	}
	return strings.Compare(a.Name, b.Name)
}

// ---- the instance table (plan 10.2) ----------------------------------------------

// lbPushLine is one push in autoscaler_samples.txt. Written when every post has
// answered or timed out.
type lbPushLine struct {
	T      string         `json:"t"`
	Type   string         `json:"type"` // lb_push
	Round  int64          `json:"round"`
	Seq    int64          `json:"seq"`
	Rows   int            `json:"instances"`
	PerNF  map[string]int `json:"per_nf"` // rows per NF
	Usable map[string]int `json:"usable"` // rows per NF that are ready, not retiring, not down: what the agents may choose
	Posts  int            `json:"posts"`  // NF pods and gateway pods posted to
	Failed int            `json:"failed"`
}

type pushTarget struct{ pod, url string }

// buildView makes the table out of what the controller knows now. The gateway is
// not a row: nobody chooses it, and it serves no SBI.
func (c *controller) buildView() lbView {
	cfg, k, now := c.cfg.LB, c.pushRounds(), c.now()
	var list []*instance
	for _, in := range c.instances {
		if tunable(in.NF) && in.IP != "" { // a pod without an IP cannot be called anyway
			list = append(list, in)
		}
	}
	// By NF, then oldest first: with equal CPU the agents take the first row.
	slices.SortFunc(list, func(a, b *instance) int {
		if d := slices.Index(nfNames, a.NF) - slices.Index(nfNames, b.NF); d != 0 {
			return d
		}
		return olderFirst(a, b)
	})
	v := lbView{Enabled: cfg.Enabled, Seq: c.nextID(), Pick: cfg.Pick, SMFMax: cfg.SMFMaxInstances, Instances: make([]lbInstance, 0, len(list))}
	for _, in := range list {
		row := lbInstance{
			NF: in.NF, Pod: in.Name, Addr: net.JoinHostPort(in.IP, strconv.Itoa(cfg.SBIPort)), Index: -1,
			Ready:    in.missing() == "",
			Retiring: in.leaving,
			Down:     !in.Ready || in.fails >= cfg.DownAfterFailures,
			// Cores used, not divided by GOMAXPROCS (plan D11). A pod being drained
			// is no longer read; its last value stays, and nobody chooses it anyway.
			CPU: math.Round(in.cpuCores(k)*1000) / 1000,
		}
		switch in.NF {
		case "AMF":
			row.NGAPAddr = net.JoinHostPort(in.IP, strconv.Itoa(cfg.NGAPPort))
		case "SMF":
			if i, ok := c.lb.smfIndex[in.Name]; ok {
				row.Index = i
			}
		}
		// The drain is counted from the first push that tells the AMFs and the
		// gateway, not from the decision (plan 10.4).
		if dr := c.lb.drains[in.Name]; dr != nil && row.Retiring && dr.markedAt.IsZero() {
			dr.markedAt = now
		}
		v.Instances = append(v.Instances, row)
	}
	return v
}

// pushView sends the table every push_interval_ms, starting with the first
// round, so a new controller tells the NFs at once. The posts run in the
// background: the round does not wait for them.
func (c *controller) pushView(ctx context.Context) {
	if !c.cfg.LB.Enabled || (c.n-1)%int64(c.pushRounds()) != 0 {
		return
	}
	v := c.buildView()
	body, err := json.Marshal(v)
	if err != nil {
		log.Printf("lb: instance table: %v", err)
		return
	}
	line := lbPushLine{T: stamp(c.now()), Type: "lb_push", Round: c.n, Seq: v.Seq, Rows: len(v.Instances), PerNF: map[string]int{}, Usable: map[string]int{}}
	for _, r := range v.Instances {
		line.PerNF[r.NF]++
		if r.Ready && !r.Retiring && !r.Down {
			line.Usable[r.NF]++
		}
	}
	// Every pod with an IP: also one not ready yet, so that it has the table by the
	// time it is (lb_ready needs a table), and one being drained.
	var targets []pushTarget
	for _, in := range c.instances {
		if in.IP != "" {
			targets = append(targets, pushTarget{in.Name, c.agentURL(in.pod)})
		}
	}
	line.Posts = len(targets)
	go c.postView(ctx, body, targets, line)
}

// postView posts one table to every target at once, then logs the push. It runs
// in its own goroutine and touches no state of the deciding goroutine.
func (c *controller) postView(ctx context.Context, body []byte, targets []pushTarget, line lbPushLine) {
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	for i, t := range targets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, lbPushTimeout)
			defer cancel()
			errs[i] = c.agents.lbView(pctx, t.url, body)
		}()
	}
	wg.Wait()
	var bad []string
	for i, err := range errs {
		if err != nil {
			bad = append(bad, targets[i].pod+": "+err.Error())
		}
	}
	line.Failed = len(bad)
	c.samples.write(line)
	if len(bad) > 0 {
		c.logPushFailures(bad)
	}
}

// logPushFailures writes failed posts to the process log, at most once per
// lbFailLogEvery: a pod that is starting refuses every push for a while.
func (c *controller) logPushFailures(bad []string) {
	now, last := c.now().UnixNano(), c.lb.failLoggedAt.Load()
	if now-last < int64(lbFailLogEvery) || !c.lb.failLoggedAt.CompareAndSwap(last, now) {
		c.lb.failSkipped.Add(1)
		return
	}
	n := len(bad)
	if n > 3 {
		bad = append(bad[:3], fmt.Sprintf("%d more", n-3))
	}
	log.Printf("lb: %d post(s) of the instance table failed: %s (%d push(es) with failures since the last such line)",
		n, strings.Join(bad, "; "), c.lb.failSkipped.Swap(0))
}

// ---- SMF indexes (plan 14.3) -----------------------------------------------------

// assignSMFIndexes gives every SMF pod its index: the lowest one not given in
// this run, from 0 on. An index is never given to another pod, also after its pod
// is gone: that pod's sessions and TEIDs stay in the UPF (plan R16). A pod keeps
// its index over a restart of its process (same pod IP, so the same PFCP NodeID:
// the UPF drops the old sessions itself).
//
// A pod gets its index at its first reading, not when it shows up in the list,
// and only in a round in which every ready SMF has been read: after a restart of
// the controller, the indexes the SMFs already work with (lb_index) must all be
// known before a new pod gets one. An SMF whose readings keep failing stops
// holding the others up after down_after_failures rounds.
func (c *controller) assignSMFIndexes() {
	if !c.cfg.LB.Enabled {
		return
	}
	var smfs []*instance
	for _, in := range c.instances {
		if in.NF == "SMF" {
			smfs = append(smfs, in)
		}
	}
	slices.SortFunc(smfs, olderFirst)
	// What a process works with wins over what this controller thought: its
	// TEIDs and UE addresses are already in that range.
	for _, in := range smfs {
		if in.lbIndex == nil || *in.lbIndex < 0 {
			continue
		}
		i := *in.lbIndex
		if old, ok := c.lb.smfIndex[in.Name]; !ok || old != i {
			why := "learnt back from its agent"
			if ok {
				why = fmt.Sprintf("its agent works with it, not with %d", old)
			}
			c.lb.smfIndex[in.Name] = i
			c.note("smf_index", "SMF", in.Name, fmt.Sprintf("index %d: %s", i, why))
		}
		c.lb.nextIndex = max(c.lb.nextIndex, i+1)
	}
	for _, in := range smfs {
		if in.Ready && !in.leaving && in.boot == "" && in.fails < c.cfg.LB.DownAfterFailures {
			return // not read yet: it may already have an index
		}
	}
	limit := c.cfg.LB.SMFMaxInstances
	for _, in := range smfs {
		if _, ok := c.lb.smfIndex[in.Name]; ok || in.boot == "" {
			continue
		}
		if c.lb.nextIndex >= limit {
			if !c.lb.noIndex[in.Name] {
				c.lb.noIndex[in.Name] = true
				c.note("alert", "SMF", in.Name, fmt.Sprintf("no SMF index left (lb.smf_max_instances=%d): this SMF never gets ready for LB", limit))
			}
			continue
		}
		c.lb.smfIndex[in.Name] = c.lb.nextIndex
		c.note("smf_index", "SMF", in.Name, fmt.Sprintf("index %d: new pod", c.lb.nextIndex))
		c.lb.nextIndex++
	}
	if c.smfIndexesUsedUp() && !c.lb.usedUp {
		c.lb.usedUp = true
		c.note("alert", "SMF", "", fmt.Sprintf("all %d SMF indexes are given: no further SMF instance until the next deployment (plan 14.3)", limit))
	}
}

// smfIndexesUsedUp: a new SMF would get no index, so no SMF is added (plan 14.3).
func (c *controller) smfIndexesUsedUp() bool {
	return c.cfg.LB.Enabled && c.lb.nextIndex >= c.cfg.LB.SMFMaxInstances
}

// ---- scale-in in two steps (plan 10.4, E13) -----------------------------------

// drain is one scale-in with LB. The pod is told it is retiring and is marked
// retiring in the table, so the AMFs and the gateway give it no new UE; UEs bound
// to it still reach it. drain_timeout_s after the first push that marked it, it
// is deleted, the existing way (deleteFirst + scale). UEs still bound to it then
// lose their state (plan R2).
//
// A drain is not c.op: the one-at-a-time coordinator would stand still for the
// whole drain. Only its own NF waits: no scale-in (plan 10.4) and no scale-out of
// it until the drain is over, so two replica changes of one Deployment never
// race. Other NFs are scaled meanwhile.
type drain struct {
	nf, pod   string
	step      int
	markedAt  time.Time  // the first push with the pod retiring; zero = not pushed yet
	deletedAt time.Time  // when the deletion was carried out
	to        int        // replicas the deletion asked for
	done      chan error // result of the step running in the background
}

const (
	drainAnnouncing = iota // the retiring command is on its way
	drainWaiting           // told; waiting for drain_timeout_s after markedAt
	drainDeleting          // deleteFirst + scale on their way
	drainDeleted           // waiting for the pod to leave the list
)

func (c *controller) draining(nf string) bool {
	for _, dr := range c.lb.drains {
		if dr.nf == nf {
			return true
		}
	}
	return false
}

// startDrain is startScaleIn with LB. The scale_in line in
// autoscaler_decisions.txt is the retiring command; scale_in_delete follows.
func (c *controller) startDrain(ctx context.Context, victim *instance, d decision) {
	dr := &drain{nf: victim.NF, pod: victim.Name, step: drainAnnouncing, done: make(chan error, 1)}
	c.lb.drains[victim.Name] = dr
	d.Reason += fmt.Sprintf("; lb: retiring now, deleted %gs after the table marks it", c.cfg.LB.DrainTimeoutS)
	url, boot := c.agentURL(victim.pod), victim.boot
	go c.execute(ctx, d, func(ctx context.Context) error { return c.announceRemoval(ctx, url, boot, d.Pod) }, dr.done)
	c.waitForNewWindows(0) // as after a scale operation without LB
}

// followDrains moves every drain on by at most one step. It runs every round,
// also when the coordinator waits for c.op.
func (c *controller) followDrains(ctx context.Context) {
	now := c.now()
	for name, dr := range c.lb.drains {
		in := c.instances[name]
		switch dr.step {
		case drainAnnouncing, drainDeleting:
			var err error
			select {
			case err = <-dr.done:
			default:
				continue
			}
			if err != nil { // in the decision line already
				if in != nil {
					in.leaving = false // it takes new UEs again, from the next push
				}
				delete(c.lb.drains, name)
				continue
			}
			if dr.step == drainAnnouncing {
				dr.step = drainWaiting
				continue
			}
			c.services[dr.nf].changed(dr.to, now)
			dr.step, dr.deletedAt = drainDeleted, now
		case drainWaiting:
			wait := time.Duration(c.cfg.LB.DrainTimeoutS * float64(time.Second))
			svc := c.services[dr.nf]
			switch {
			case in == nil:
				c.note("alert", dr.nf, name, "the pod went away before its drain was over; nothing scaled in")
				delete(c.lb.drains, name)
			case dr.markedAt.IsZero() || now.Sub(dr.markedAt) < wait:
			case svc.replicas < 2: // somebody else changed the Deployment meanwhile
				c.note("alert", dr.nf, name, fmt.Sprintf("drain over, but the Deployment wants %d replica(s): not deleted", svc.replicas))
				in.leaving = false
				delete(c.lb.drains, name)
			default:
				dr.step, dr.to = drainDeleting, svc.replicas-1
				d := decision{ID: c.nextID(), Round: c.n, NF: dr.nf, Pod: name, Type: "scale_in_delete", From: svc.replicas, To: dr.to,
					Reason:  fmt.Sprintf("retiring in the table for %.1fs (lb.drain_timeout_s=%g)", now.Sub(dr.markedAt).Seconds(), c.cfg.LB.DrainTimeoutS),
					TDecide: stamp(now)}
				go c.execute(ctx, d, func(ctx context.Context) error { return c.dropPod(ctx, d.NF, d.Pod, d.To) }, dr.done)
			}
		case drainDeleted:
			late := now.Sub(dr.deletedAt) > time.Duration(c.cfg.Instance.ScaleOut.PodReadyTimeoutS*float64(time.Second))
			if in != nil && late {
				c.note("alert", dr.nf, name, fmt.Sprintf("still there %.0fs after its deletion", now.Sub(dr.deletedAt).Seconds()))
			}
			if in == nil || late {
				delete(c.lb.drains, name)
			}
		}
	}
}
