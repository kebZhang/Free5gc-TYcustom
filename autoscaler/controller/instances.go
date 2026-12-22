package main

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"tycustom.local/autoscaler/policy"
)

// This file is about the number of instances: rules 6.4 and 6.5 and the
// coordinator of section 5.3. The coordinator is small on purpose: one scale
// operation at a time. Cross-NF coordination, anti-oscillation or an SLA-driven
// order would go into decideInstances, between the verdict and the action.

// service is what is remembered about all instances of one NF together.
type service struct {
	replicas     int // instances wanted
	lastScaleOut time.Time
	scaleIn      policy.ScaleInState

	expect      int // set by this controller, not yet seen in the cluster list
	expectUntil time.Time

	// [LB 1221] keepInitial (initial.go)
	setting  chan error // result of the change to instance.initial on its way; nil = none
	setAfter time.Time  // no other such change before this
}

// changed notes that this controller has just set the replicas to n.
func (s *service) changed(n int, now time.Time) {
	s.replicas, s.expect, s.expectUntil = n, n, now.Add(5*time.Second)
}

// observe takes in the number of replicas the cluster reports. The list is up to
// a second old, so right after a change of our own an older number is ignored.
func (s *service) observe(n int, now time.Time) {
	if s.expect != 0 && n != s.expect && now.Before(s.expectUntil) {
		return
	}
	s.replicas, s.expect = n, 0
}

// scaleOp is one instance being added or removed.
type scaleOp struct {
	nf     string
	to     int
	victim string // the pod that has to go; empty when one is added
	began  time.Time
	sent   bool
	before map[string]bool // pods there were when an instance was added
}

// of returns the instances of one NF that can be asked, oldest first.
func (c *controller) of(nf string) []*instance {
	var list []*instance
	for _, in := range c.instances {
		if in.NF == nf && in.Ready && !in.leaving {
			list = append(list, in)
		}
	}
	slices.SortFunc(list, func(a, b *instance) int {
		if d := a.Created.Compare(b.Created); d != 0 {
			return d
		}
		return strings.Compare(a.Name, b.Name)
	})
	return list
}

func (c *controller) serviceWindow(nf string) policy.ServiceWindow {
	k := c.cfg.Instance.ScaleOut.Windows
	s := policy.ServiceWindow{NF: nf, Replicas: c.services[nf].replicas, Complete: true}
	for _, in := range c.of(nf) {
		if in.seen != c.n || len(in.windows) < k {
			s.Complete = false
		}
		s.SchedWait = append(s.SchedWait, in.schedWait(k))
	}
	return s
}

// tuned reports whether no instance has a connection or GOMAXPROCS change
// pending. An instance that did not answer this round does not count here; its NF
// is not scaled anyway.
func (c *controller) tuned() bool {
	for _, in := range c.instances {
		if in.seen != c.n || in.leaving || !tunable(in.NF) { // [LB 1219] the gateway is never tuned
			continue
		}
		if !in.proc.Settled(c.cfg.Proc) {
			return false
		}
		for host, st := range in.peers {
			if !st.Settled(in.conns[host], c.cfg.HTTP) {
				return false
			}
		}
	}
	return true
}

// lastEvents sums up the registrations finished in the last k rounds.
func (c *controller) lastEvents(k int) policy.EventWindow {
	t := policy.EventWindow{BaselineMs: c.cfg.Instance.BaselineMs[eventName]}
	for _, w := range c.events[max(0, len(c.events)-k):] {
		t.Done += w.Done
		t.LatencyMs += w.LatencyMs
	}
	return t
}

func (c *controller) decideInstances(ctx context.Context) {
	if c.op != nil && !c.opFinished() {
		return
	}
	if c.n < c.judgeFrom {
		return
	}
	// At most one of the two can want something: one needs a latency above
	// baseline x 1.5, the other one below baseline x 1.2.
	if c.decideScaleIn(ctx) {
		return
	}
	c.decideScaleOut(ctx)
}

func (c *controller) decideScaleIn(ctx context.Context) bool {
	now := c.now()
	for _, nf := range nfNames {
		svc, s, list := c.services[nf], c.serviceWindow(nf), c.of(nf)
		if len(list) >= 2 && list[len(list)-1].ngap > 0 {
			// An AMF with gNBs attached must stay. [LB 1219] With the N2 gateway
			// every AMF holds its association to it (ngap_conns counts it), so no
			// AMF is ever removed: exactly plan E16, AMF is not scaled in in this
			// version. To scale AMFs in later, skip this with LB on (plan 10.4).
			s.Complete = false
		}
		if c.draining(nf) {
			s.Complete = false // [LB 1219] one drain per NF at a time (plan 10.4)
		}
		if c.starting(nf) || svc.replicas <= c.initial(nf) {
			s.Complete = false // [LB 1221] never fewer than instance.initial
		}
		sinceScaleOut := 24 * time.Hour
		if !svc.lastScaleOut.IsZero() {
			sinceScaleOut = now.Sub(svc.lastScaleOut)
		}
		ok, reason := policy.DecideScaleIn(&svc.scaleIn, s, c.lastEvents(len(c.events)), sinceScaleOut, now, c.cfg.Instance)
		if ok {
			c.startScaleIn(ctx, list[len(list)-1], reason)
			return true
		}
	}
	return false
}

func (c *controller) decideScaleOut(ctx context.Context) {
	if len(c.cpuFree) == 0 {
		return
	}
	free := 0.0
	for _, f := range c.cpuFree {
		free += f / float64(len(c.cpuFree))
	}
	var services []policy.ServiceWindow
	for _, nf := range nfNames {
		if len(c.of(nf)) > 0 {
			s := c.serviceWindow(nf)
			// [LB 1219] An NF with a pod being drained is not judged: its
			// replicas would change twice at once. The other NFs are. [LB 1221] The
			// same while its first instances are still coming up.
			s.Complete = s.Complete && !c.draining(nf) && !c.starting(nf)
			services = append(services, s)
		}
	}
	cfg := c.cfg.Instance
	if c.smfIndexesUsedUp() {
		// [LB 1219] No index left for another SMF (plan 14.3): to the rule the SMF
		// is not allowed, so it goes on to the next NF, or alerts.
		cfg.Allow = maps.Clone(cfg.Allow)
		cfg.Allow["SMF"] = false
	}
	v := policy.DecideScaleOut(c.lastEvents(c.cfg.Instance.ScaleOut.Windows), c.tuned(), free, services, cfg)
	switch v.Action {
	case policy.Alert:
		if c.now().Sub(c.lastAlert) >= time.Second { // not ten times a second
			c.lastAlert = c.now()
			c.note("alert", v.NF, "", v.Reason)
		}
	case policy.ScaleOut:
		if !c.stepDown(ctx, v) {
			c.startScaleOut(ctx, v)
		}
	}
}

// note logs something that needs no command.
func (c *controller) note(kind, nf, podName, text string) {
	c.decisions.write(decision{ID: c.nextID(), Round: c.n, NF: nf, Pod: podName, Type: kind, Reason: text, TDecide: stamp(c.now()), Result: "ok"})
}

// stepDown lowers GOMAXPROCS of the NF that is about to get an instance, if the
// table knows a smaller value that is better (6.4). Then no instance is added now.
func (c *controller) stepDown(ctx context.Context, v policy.Verdict) bool {
	did := false
	for _, in := range c.of(v.NF) {
		rate := in.rate(c.decideRounds())
		target, ok, gain := policy.StepDown(in.NF, in.procs, rate, c.table, c.cfg.Proc)
		if !ok {
			continue
		}
		did = true
		c.send(ctx, in, agentCommand{BootID: in.boot, GOMAXPROCS: &target}, []decision{{Type: "gomaxprocs", From: in.procs, To: target,
			Reason: fmt.Sprintf("before adding an instance: req_rate=%.0f/s gain=%.2fms/UE; %s", rate, gain, v.Reason)}}, c.now())
		in.skipHTTPWindow()
	}
	if did {
		c.waitForNewWindows(1)
	}
	return did
}

// waitForNewWindows holds instance decisions back until scale_out.windows full
// windows have passed, not counting the next skip ones.
func (c *controller) waitForNewWindows(skip int64) {
	c.judgeFrom = c.n + skip + int64(c.cfg.Instance.ScaleOut.Windows)
}

func (c *controller) startScaleOut(ctx context.Context, v policy.Verdict) {
	from := c.services[v.NF].replicas
	d := decision{ID: c.nextID(), Round: c.n, NF: v.NF, Type: "scale_out", From: from, To: from + 1, Reason: v.Reason, TDecide: stamp(c.now())}
	if c.cfg.Mode != "act" {
		d.Result = "observe"
		c.decisions.write(d)
		c.waitForNewWindows(0)
		return
	}
	c.op = &scaleOp{nf: v.NF, to: d.To, began: c.now(), before: map[string]bool{}}
	for name := range c.instances {
		c.op.before[name] = true
	}
	go c.execute(ctx, d, func(ctx context.Context) error { return c.cluster.scale(ctx, d.NF, d.To) }, c.opDone)
}

func (c *controller) startScaleIn(ctx context.Context, victim *instance, reason string) {
	from := c.services[victim.NF].replicas
	d := decision{ID: c.nextID(), Round: c.n, NF: victim.NF, Pod: victim.Name, Type: "scale_in", From: from, To: from - 1, Reason: reason, TDecide: stamp(c.now())}
	if c.cfg.Mode == "observe" { // [LB 1221] mode off removes what is above instance.initial
		d.Result = "observe"
		c.decisions.write(d)
		return
	}
	victim.leaving = true
	if c.cfg.LB.Enabled {
		c.startDrain(ctx, victim, d) // [LB 1219] retiring first, deleted later (plan 10.4)
		return
	}
	c.op = &scaleOp{nf: victim.NF, to: d.To, victim: victim.Name, began: c.now()}
	url, boot := c.agentURL(victim.pod), victim.boot
	go c.execute(ctx, d, func(ctx context.Context) error { return c.removeInstance(ctx, url, boot, d.NF, d.Pod, d.To) }, c.opDone)
}

// execute carries out one instance change in the background, logs it and
// reports the result on done: c.opDone, or [LB 1219] the channel of a drain.
func (c *controller) execute(ctx context.Context, d decision, do func(context.Context) error, done chan<- error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	d.TSend = stamp(c.now())
	err := do(ctx)
	d.TReply, d.Result = stamp(c.now()), result(err)
	c.decisions.write(d)
	done <- err
}

// removeInstance makes podName the pod that goes and lowers the replicas. The pod
// drains itself when Kubernetes stops it (agent.Drain). Its agent is told
// beforehand: an NRF that thinks it is being restarted drops the registrations of
// the whole core when it stops.
func (c *controller) removeInstance(ctx context.Context, url, boot, nf, podName string, replicas int) error {
	if err := c.announceRemoval(ctx, url, boot, podName); err != nil {
		return err
	}
	return c.dropPod(ctx, nf, podName, replicas)
}

// announceRemoval and dropPod are the two halves of removeInstance; with LB a
// drain runs them drain_timeout_s apart (plan 10.4). [LB 1219]
func (c *controller) announceRemoval(ctx context.Context, url, boot, podName string) error {
	yes := true
	if _, err := c.agents.command(ctx, url, agentCommand{DecisionID: c.nextID(), BootID: boot, Retiring: &yes}); err != nil {
		return fmt.Errorf("announcing the removal to %s: %w", podName, err)
	}
	return nil
}

func (c *controller) dropPod(ctx context.Context, nf, podName string, replicas int) error {
	if err := c.cluster.deleteFirst(ctx, podName); err != nil {
		return err
	}
	return c.cluster.scale(ctx, nf, replicas)
}

// opFinished follows the running scale operation and ends it when the request
// failed, the new pod is ready (wait_pod_ready), the removed one is gone, or the
// timeout has passed.
func (c *controller) opFinished() bool {
	op, svc, cfg := c.op, c.services[c.op.nf], c.cfg.Instance.ScaleOut
	if !op.sent {
		select {
		case err := <-c.opDone:
			if err != nil {
				if in := c.instances[op.victim]; in != nil {
					in.leaving = false
				}
				return c.endOp()
			}
			op.sent = true
			svc.changed(op.to, c.now())
			if op.victim == "" {
				svc.lastScaleOut = c.now()
			}
		default:
			return false
		}
	}
	waited := c.now().Sub(op.began)
	late := waited > time.Duration(cfg.PodReadyTimeoutS*float64(time.Second))
	if op.victim != "" {
		if c.instances[op.victim] == nil || late {
			return c.endOp()
		}
		return false
	}
	for name, in := range c.instances {
		if in.NF == op.nf && in.Ready && !op.before[name] {
			c.note("pod_ready", op.nf, name, fmt.Sprintf("%.1fs after the decision", waited.Seconds()))
			return c.endOp()
		}
	}
	if late {
		c.note("alert", op.nf, "", fmt.Sprintf("the new instance is still not ready after %.0fs", waited.Seconds()))
	}
	if late || !cfg.WaitPodReady {
		return c.endOp()
	}
	return false
}

func (c *controller) endOp() bool {
	c.op = nil
	c.waitForNewWindows(0)
	return true
}

// ---- autoscaler_samples.txt --------------------------------------------------

type peerLine struct {
	Conns      int     `json:"conns"`
	Reqs       int64   `json:"reqs"`
	LockWaitUs float64 `json:"lock_wait_us"` // mean per request
}

// instanceLine is one window of one instance.
//
// The reading itself has the same four times as a command in
// autoscaler_decisions.txt: TSend (controller sends the request), TRecv (the
// agent got it), TDone (the agent read its counters and writes the answer),
// TReply (the controller has the whole answer, decoded). T is later: the answer
// has also been through the HTTP and GOMAXPROCS rules. All from one clock.
//
// Round is the controller's round, as in every line of both log files: a
// decision with the same round and pod was made from this reading.
type instanceLine struct {
	T         string              `json:"t"`
	Type      string              `json:"type"` // instance
	Round     int64               `json:"round"`
	NF        string              `json:"nf"`
	Pod       string              `json:"pod"`
	TSend     string              `json:"t_send"`
	TRecv     string              `json:"t_recv,omitempty"` // empty from an agent built before 12-18
	TDone     string              `json:"t_done,omitempty"`
	TReply    string              `json:"t_reply"`
	DtMs      float64             `json:"dt_ms"`
	Procs     int                 `json:"gomaxprocs"`
	ReqRate   float64             `json:"req_rate"`
	SchedWait float64             `json:"sched_wait"`
	CPUCores  float64             `json:"cpu_cores"` // cores this pod used
	CPUUtil   float64             `json:"cpu_util"`  // cpu_cores / gomaxprocs
	GC        int64               `json:"gc"`
	GOGC      int                 `json:"gogc"`                   // [GCT 1218] -1 = off; 0 from an agent without gctuner
	HeapMB    float64             `json:"heap_live_mb"`           // [GCT 1218] live heap at the end of the last GC
	BudgetMB  float64             `json:"gc_budget_mb,omitempty"` // [GCT 1218] only while its tuner runs
	HTTP      map[string]peerLine `json:"http"`
	Started   int64               `json:"reg_started,omitempty"` // AMF only, like the rest
	Done      int64               `json:"reg_done,omitempty"`
	MeanMs    float64             `json:"reg_mean_ms,omitempty"`
	Buckets   []int64             `json:"reg_buckets,omitempty"` // bounds: bucketsMs in autoscaler/agent/event.go
}

// fetchErrorLine is a reading that failed: no answer within timeout_ms, the pod
// is gone, or the agent refused. The next answer covers the longer window, so
// nothing is lost, but without this line the failure would leave no trace.
type fetchErrorLine struct {
	T      string `json:"t"`
	Type   string `json:"type"` // fetch_error
	Round  int64  `json:"round"`
	NF     string `json:"nf"`
	Pod    string `json:"pod"`
	TSend  string `json:"t_send"`
	TReply string `json:"t_reply"` // when the error came back
	Error  string `json:"error"`
}

func (c *controller) logFetchError(in *instance, f fetch, err error) {
	c.samples.write(fetchErrorLine{T: stamp(c.now()), Type: "fetch_error", Round: c.n, NF: in.NF, Pod: in.Name,
		TSend: stamp(f.sent), TReply: stamp(f.got), Error: err.Error()})
}

// roundLine is what the instance rules saw in one round.
type roundLine struct {
	T        string         `json:"t"`
	Type     string         `json:"type"` // round
	Round    int64          `json:"round"`
	CPUFree  float64        `json:"cpu_free"`
	Done     int64          `json:"reg_done"`    // last scale_out.windows windows
	MeanMs   float64        `json:"reg_mean_ms"` // last scale_out.windows windows
	Tuned    bool           `json:"tuned"`
	Replicas map[string]int `json:"replicas"`
}

func (c *controller) logInstance(in *instance, m, prev *agentMetrics, w window, peers map[string]peerLine, f fetch) {
	sec := w.dt.Seconds()
	l := instanceLine{
		T: stamp(c.now()), Type: "instance", Round: c.n, NF: in.NF, Pod: in.Name,
		TSend: stamp(f.sent), TRecv: m.Recv, TDone: m.Done, TReply: stamp(f.got),
		DtMs: round2(sec * 1e3), Procs: m.GOMAXPROCS,
		ReqRate: round2(float64(w.reqs) / sec), SchedWait: round2(w.schedSec / sec), CPUCores: round2(in.cpuCores(1)), CPUUtil: math.Round(in.cpuUtil(1)*1e4) / 1e4,
		GC: m.GCCycles - prev.GCCycles, HTTP: peers,
		GOGC: m.GOGC, HeapMB: round2(float64(m.HeapLiveBytes) / (1 << 20)),
	}
	if t := m.GCTuner; t != nil && t.Enabled {
		l.BudgetMB = round2(float64(t.BudgetBytes) / (1 << 20))
	}
	e, pe := m.Event[eventName], prev.Event[eventName]
	l.Started, l.Done = e.Started-pe.Started, e.Done-pe.Done
	if l.Done > 0 {
		l.MeanMs = round2(float64(e.LatencyNs-pe.LatencyNs) / 1e6 / float64(l.Done))
		for i, n := range e.Buckets {
			if i < len(pe.Buckets) {
				n -= pe.Buckets[i]
			}
			l.Buckets = append(l.Buckets, n)
		}
	}
	c.samples.write(l)
}

func (c *controller) logRound() {
	e := c.lastEvents(c.cfg.Instance.ScaleOut.Windows)
	l := roundLine{T: stamp(c.now()), Type: "round", Round: c.n, Done: e.Done, MeanMs: round2(e.MeanMs()), Tuned: c.tuned(), Replicas: map[string]int{}}
	if n := len(c.cpuFree); n > 0 {
		l.CPUFree = round2(c.cpuFree[n-1])
	}
	for nf, s := range c.services {
		if s.replicas > 0 {
			l.Replicas[nf] = s.replicas
		}
	}
	c.samples.write(l)
}
