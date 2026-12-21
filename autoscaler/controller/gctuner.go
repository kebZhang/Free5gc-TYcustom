package main

// [GCT 1218] gctuner, the controller's side (modify_plan/AS_gctuner_plan_1218.md,
// sections 2, 5 and 6). It splits the node's memory into heap budgets for the NF
// instances and sends each instance its budget; the tuner inside the NF turns
// the budget into GOGC after every GC.
//
// One switch, gctuner.enabled, covers the controller and every instance: an NF
// starts without a tuner and only runs one when this file tells it to. All
// instances GC the same way: either every one runs a tuner, or none does.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"tycustom.local/autoscaler/policy"
)

// gcResetTimeout is how long one instance may take to stop its tuner and run a
// full GC, sweep included. A normal command gets 1 s; the AMF holds about 1 GB of
// live heap.
const gcResetTimeout = 30 * time.Second

// gcState is the controller's gctuner state. The deciding goroutine owns it, like
// the fields below the line in controller.
type gcState struct {
	memTotal    uint64 // MemTotal of the node in bytes; main sets it once
	allocated   bool   // an allocation happened since the start, a reset or a gctuner reset
	lastAlloc   time.Time
	members     string               // the instances of the last allocation, see memberKey
	pending     map[string]pendingGC // by pod: commands waiting for a round without another command
	unavailable string               // why no instance may run a tuner, as last logged
	resetting   bool
	resetReply  chan gcResetReport
}

// pendingGC is a gctuner command that could not go out in its own round.
type pendingGC struct {
	boot string
	cmd  agentGCTunerCmd
	d    decision
}

// forget makes the next round allocate as after a start.
func (g *gcState) forget() {
	g.allocated, g.lastAlloc, g.members, g.unavailable = false, time.Time{}, "", ""
	clear(g.pending)
}

// takeGC remembers what a reading says about the GC of the process.
func (in *instance) takeGC(m *agentMetrics) {
	in.read, in.configured = true, m.LastDecision.ID != 0
	in.tuner, in.heapLive = m.GCTuner, m.HeapLiveBytes
	in.heapMax = max(in.heapMax, m.HeapLiveBytes)
}

// decideGC runs at the end of every round, after all other decisions (5.2).
//
// An instance that did not answer in this round still counts, with its last
// reading: one silent instance must not stop the allocation for everybody.
func (c *controller) decideGC(ctx context.Context) {
	g, cfg := &c.gc, c.cfg.GCTuner
	c.sendPendingGC(ctx)
	live := c.gcInstances()
	why := "gctuner.enabled is false"
	if cfg.Enabled {
		why = gcUnavailable(live, g.memTotal)
		if why != "" && why != g.unavailable {
			c.note("alert", "ALL", "", "gctuner not used: "+why)
		}
	}
	if why != "" {
		// All or none: if one instance cannot run a tuner, no other runs one.
		g.unavailable, g.allocated, g.members = why, false, ""
		for _, in := range live {
			if in.tuner != nil && in.tuner.Enabled && !in.gcOffSent {
				in.gcOffSent = true // once per process; a refusal stays in the log
				c.queueGC(ctx, in, agentGCTunerCmd{Enabled: false},
					decision{Type: "gctuner_off", From: toMB(in.tuner.BudgetBytes), Reason: why})
			}
		}
		return
	}
	g.unavailable = ""

	// Not while an initial command is not through yet (the round after a new or
	// restarted process showed up): the agent refuses a command older than the
	// last one it carried out, so a budget that overtook the initial command
	// would leave the process without its initial GOMAXPROCS. Waiting for it,
	// instead of allocating without it, also saves a second allocation one round
	// later.
	members := live
	if len(members) == 0 {
		return
	}
	for _, in := range members {
		if !in.configured {
			return
		}
	}
	key := memberKey(members)
	trigger := "interval"
	switch {
	case !g.allocated:
		trigger = "start"
	case key != g.members:
		trigger = "instances"
	case c.now().Sub(g.lastAlloc) < time.Duration(cfg.AllocateIntervalS*float64(time.Second)):
		return
	}

	heaps := make([]uint64, len(members))
	for i, in := range members {
		heaps[i] = in.heapMax
	}
	total := cfg.Total(g.memTotal)
	budgets := policy.GCBudgets(total, heaps)
	for i, in := range members {
		from := 0
		if in.tuner.Enabled {
			from = toMB(in.tuner.BudgetBytes)
		}
		reason := fmt.Sprintf("%s: heap_max=%.1fMB share=%.2f%% total=%dMB expect_gogc=%d", trigger,
			float64(max(heaps[i], policy.MinHeapBytes))/(1<<20), 100*float64(budgets[i])/float64(total), toMB(total),
			policy.ExpectGOGC(budgets[i], heaps[i], cfg.MinGOGC, cfg.MaxGOGC))
		c.queueGC(ctx, in, agentGCTunerCmd{Enabled: true, BudgetBytes: budgets[i], MaxGOGC: cfg.MaxGOGC, MinGOGC: cfg.MinGOGC},
			decision{Type: "gctuner", From: from, To: toMB(budgets[i]), Reason: reason})
		in.heapMax, in.gcOffSent = in.heapLive, false // a new window starts with the newest reading
	}
	g.allocated, g.lastAlloc, g.members = true, c.now(), key
}

// gcInstances are the instances gctuner looks at: ready, not being removed, read
// at least once, [LB 1219] not the gateway (never commanded). Sorted by name,
// for a stable log.
func (c *controller) gcInstances() []*instance {
	var list []*instance
	for _, in := range c.instances {
		if in.Ready && !in.leaving && in.read && tunable(in.NF) {
			list = append(list, in)
		}
	}
	slices.SortFunc(list, func(a, b *instance) int { return strings.Compare(a.Name, b.Name) })
	return list
}

// gcUnavailable says why no instance may run a tuner now; empty if all may.
func gcUnavailable(live []*instance, memTotal uint64) string {
	if memTotal == 0 {
		return "the node's memory is unknown (/proc/meminfo)"
	}
	var old, env []string
	for _, in := range live {
		switch {
		case in.tuner == nil:
			old = append(old, in.Name)
		case in.tuner.Blocked != "":
			env = append(env, in.Name+" ("+in.tuner.Blocked+")")
		}
	}
	if len(env) > 0 {
		return "the environment sets the GC of " + strings.Join(env, ", ")
	}
	if len(old) > 0 {
		return "no gctuner in the agent of " + strings.Join(old, ", ") + " (NF image built before 12-18)"
	}
	return ""
}

// memberKey identifies a set of processes: a new pod, one gone or one restarted
// gives another key.
func memberKey(list []*instance) string {
	var b strings.Builder
	for _, in := range list {
		fmt.Fprintf(&b, "%s/%s ", in.Name, in.boot)
	}
	return b.String()
}

// queueGC sends a gctuner command now, or at the end of a later round if the
// instance already got a command in this round: two commands of one round can
// overtake each other, and the agent refuses the older one if the newer one came
// first. In the first round after a start or a reset nothing else is sent (the
// first reading of a process decides nothing), so the first budgets go out at
// once.
func (c *controller) queueGC(ctx context.Context, in *instance, cmd agentGCTunerCmd, d decision) {
	if in.cmdRound == c.n {
		c.gc.pending[in.Name] = pendingGC{boot: in.boot, cmd: cmd, d: d}
		return
	}
	delete(c.gc.pending, in.Name)
	c.send(ctx, in, agentCommand{BootID: in.boot, GCTuner: &cmd}, []decision{d}, c.now())
}

func (c *controller) sendPendingGC(ctx context.Context) {
	for name, p := range c.gc.pending {
		in := c.instances[name]
		switch {
		case in == nil || in.boot != p.boot || in.leaving:
			delete(c.gc.pending, name) // that process is gone; a new one is allocated anew
		case in.cmdRound != c.n:
			delete(c.gc.pending, name)
			c.send(ctx, in, agentCommand{BootID: in.boot, GCTuner: &p.cmd}, []decision{p.d}, c.now())
		}
	}
}

func toMB(b uint64) int { return int(b >> 20) }

// ---- POST /gctuner/reset (section 6) --------------------------------------------

type gcResetReport struct {
	OK        bool         `json:"ok"`
	Error     string       `json:"error,omitempty"`
	Instances []gcResetRow `json:"instances"`
}

type gcResetRow struct {
	Pod          string  `json:"pod"`
	NF           string  `json:"nf"`
	GOGC         int     `json:"gogc"`
	StartGOGC    int     `json:"start_gogc"`
	TunerEnabled bool    `json:"tuner_enabled"`
	GCMs         float64 `json:"gc_ms"`
	OK           bool    `json:"ok"`
	Error        string  `json:"error,omitempty"`
}

type gcTarget struct{ nf, pod, url, boot string }

// beginGCReset stops all decisions and starts the gctuner reset in the
// background: every instance stops its tuner, goes back to the GOGC it started
// with and runs one full GC. The round after it is done allocates as after a
// start.
func (c *controller) beginGCReset(ctx context.Context, reply chan gcResetReport) {
	if c.resetting || c.op != nil || c.gc.resetting {
		reply <- gcResetReport{Error: "a reset, a gctuner reset or an instance change is running; try again in a moment"}
		return
	}
	var ts []gcTarget
	for _, in := range c.gcInstances() {
		if in.tuner != nil {
			ts = append(ts, gcTarget{nf: in.NF, pod: in.Name, url: c.agentURL(in.pod), boot: in.boot})
		}
	}
	c.gc.resetting, c.gc.resetReply = true, reply
	go func() { c.gcResetDone <- c.gcReset(ctx, ts) }()
}

// gcReset sends "tuner off + forced GC" to every instance at once and checks the
// answers. It runs outside the deciding goroutine and touches none of its state.
func (c *controller) gcReset(ctx context.Context, ts []gcTarget) gcResetReport {
	rows := make([]gcResetRow, len(ts))
	var wg sync.WaitGroup
	for i, t := range ts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			row := gcResetRow{Pod: t.pod, NF: t.nf}
			cmd := agentCommand{DecisionID: c.nextID(), BootID: t.boot, GCTuner: &agentGCTunerCmd{Enabled: false}, ForceGC: true}
			r, err := c.agents.commandWithin(ctx, t.url, cmd, gcResetTimeout)
			if err != nil {
				row.Error = err.Error()
			} else {
				row.GOGC, row.StartGOGC = r.GOGC, r.StartGOGC
				row.TunerEnabled = r.GCTuner != nil && r.GCTuner.Enabled
				if r.GCMs != nil {
					row.GCMs = *r.GCMs
				}
				row.OK = r.GCTuner != nil && !row.TunerEnabled && r.GOGC == r.StartGOGC && r.GCMs != nil
			}
			rows[i] = row
		}()
	}
	wg.Wait()
	slices.SortFunc(rows, func(a, b gcResetRow) int {
		if d := slices.Index(nfNames, a.NF) - slices.Index(nfNames, b.NF); d != 0 {
			return d
		}
		return strings.Compare(a.Pod, b.Pod)
	})
	rep := gcResetReport{Instances: rows}
	var bad []string
	for _, r := range rows {
		if !r.OK {
			bad = append(bad, r.Pod)
		}
	}
	switch {
	case len(rows) == 0:
		rep.Error = "no NF instance with a gctuner agent was found"
	case len(bad) > 0:
		rep.Error = "not back at the start: " + strings.Join(bad, " ")
	}
	rep.OK = rep.Error == ""
	return rep
}

// endGCReset forgets the gctuner state, so the next reading of every instance is
// its first after the GC, and lets decisions run again.
func (c *controller) endGCReset(rep gcResetReport) {
	c.gc.resetting = false
	c.gc.forget()
	for _, in := range c.instances {
		in.read, in.heapMax, in.gcOffSent = false, 0, false
	}
	d := decision{ID: c.nextID(), Round: c.n, NF: "ALL", Type: "gctuner_reset", TDecide: stamp(c.now()), Result: "ok"}
	if !rep.OK {
		d.Result = rep.Error
	}
	c.decisions.write(d)
	c.gc.resetReply <- rep
}

// serveGCReset answers POST /gctuner/reset, which ~/force_gctuner_gc_1218.sh
// sends from inside this pod. It returns when the reset is finished.
func (c *controller) serveGCReset(w http.ResponseWriter, r *http.Request) {
	reply := make(chan gcResetReport, 1)
	select {
	case c.gcResetCh <- reply:
	case <-r.Context().Done():
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(<-reply)
}

// readMemTotal returns MemTotal of /proc/meminfo in bytes. Inside a pod without
// a memory limit, as the controller's, that is the node's memory.
func readMemTotal(path string) (uint64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		fields := strings.Fields(s.Text()) // MemTotal:       263930384 kB
		if len(fields) >= 2 && fields[0] == "MemTotal:" {
			kb, err := strconv.ParseUint(fields[1], 10, 64)
			if err != nil {
				return 0, fmt.Errorf("%s: %w", path, err)
			}
			return kb << 10, nil
		}
	}
	if err := s.Err(); err != nil {
		return 0, err
	}
	return 0, fmt.Errorf("%s: no MemTotal line", path)
}
