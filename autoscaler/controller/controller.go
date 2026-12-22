package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"tycustom.local/autoscaler/policy"
)

// eventName is the one control-plane event whose latency is watched.
const eventName = "registration"

// schedTrackingPeriod: the Go runtime samples every 8th runnable->running
// transition, so the real waiting time is 8 times what the agent returns.
const schedTrackingPeriod = 8

// controller decides. One goroutine (run, or a test calling round) owns every
// field below the line and makes every decision. It waits for the network only
// while it collects the answers of one round, at most timeout_ms. Short-lived
// goroutines do all other waiting: one per instance and round to read its
// counters, one per command to send it.
type controller struct {
	cfg      *config
	table    *policy.Table
	cluster  cluster
	agents   *agentClient
	agentURL func(pod) string
	cpu      *cpuMeter
	now      func() time.Time

	decisions, samples *jsonLog

	latest    atomic.Pointer[snapshot] // refreshed once a second by watchCluster
	lastID    atomic.Int64
	resetCh   chan chan resetReport
	resetDone chan resetReport
	opDone    chan error

	gcResetCh   chan chan gcResetReport // [GCT 1218] POST /gctuner/reset
	gcResetDone chan gcResetReport

	status atomic.Pointer[coreStatus] // [LB 1221] as of the last round, for GET /status (initial.go)
	// --------------------------------------------------------------------------
	n         int64 // rounds so far; "round" in every line of both log files
	instances map[string]*instance
	services  map[string]*service
	events    []policy.EventWindow // newest last, one per round, as long as scale_in.hold_s
	cpuFree   []float64            // newest last, one per round, as long as scale_out.windows

	op         *scaleOp // instance being added or removed
	judgeFrom  int64    // no instance decision before this round
	lastAlert  time.Time
	resetting  bool
	resetReply chan resetReport

	gc gcState // [GCT 1218] gctuner.go
	lb lbState // [LB 1219] lb.go
}

// instance is everything remembered about one NF process: the "one controller
// per instance" of the plan.
type instance struct {
	pod
	boot    string
	prev    *agentMetrics
	windows []window // newest last
	seen    int64    // round of the newest window
	count   int64    // windows so far, to look the table up every k-th one
	procs   int
	ngap    int
	conns   map[string]int
	peers   map[string]*policy.PeerState
	proc    policy.ProcState
	leaving bool // being removed by a scale-in

	// [GCT 1218] gctuner, from the newest reading (takeGC).
	read       bool          // answered at least once
	configured bool          // its initial command was carried out (last_decision.id != 0)
	tuner      *agentGCTuner // nil: agent without gctuner
	heapLive   uint64        // live heap at the end of its last GC
	heapMax    uint64        // largest heapLive since the last allocation
	cmdRound   int64         // round of the last command sent to it
	gcOffSent  bool          // "switch the tuner off" already sent to this process

	// [LB 1219] for the instance table (lb.go)
	lbOK    bool  // the newest reading succeeded
	fails   int   // readings failed in a row
	lbReady *bool // lb_ready of the newest reading; nil from an agent built before 12-19
	lbIndex *int  // lb_index of the newest reading (SMF)
}

// window is what one instance did between two readings.
type window struct {
	dt       time.Duration
	reqs     int64
	schedSec float64 // goroutine-seconds spent waiting for a P (already x 8)
	cpuSec   float64 // CPU time the process used, user + system
}

func newController(cfg *config, table *policy.Table, cl cluster, decisions, samples *jsonLog) *controller {
	c := &controller{
		cfg: cfg, table: table, cluster: cl, agents: newAgentClient(),
		cpu: &cpuMeter{path: "/proc/stat"}, now: time.Now,
		decisions: decisions, samples: samples,
		resetCh: make(chan chan resetReport), resetDone: make(chan resetReport, 1), opDone: make(chan error, 1),
		gcResetCh: make(chan chan gcResetReport), gcResetDone: make(chan gcResetReport, 1),
		instances: map[string]*instance{}, services: map[string]*service{},
		gc: gcState{pending: map[string]pendingGC{}},
	}
	c.lb.smfIndex, c.lb.noIndex, c.lb.drains = map[string]int{}, map[string]bool{}, map[string]*drain{} // [LB 1219]
	c.agentURL = func(p pod) string { return fmt.Sprintf("http://%s:%d", p.IP, cfg.Sampling.AgentPort) }
	for _, nf := range nfNames {
		c.services[nf] = &service{}
	}
	return c
}

// run makes one round every interval until ctx ends.
func (c *controller) run(ctx context.Context) {
	go c.watchCluster(ctx)
	tick := time.NewTicker(time.Duration(c.cfg.Sampling.IntervalMs) * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			c.round(ctx)
		case reply := <-c.resetCh:
			c.beginReset(ctx, reply)
		case reply := <-c.gcResetCh:
			c.beginGCReset(ctx, reply)
		}
	}
}

func (c *controller) watchCluster(ctx context.Context) {
	for {
		lctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		s, err := c.cluster.snapshot(lctx)
		cancel()
		if err != nil {
			log.Printf("cannot list deployments and pods: %v", err)
		} else {
			c.latest.Store(s)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// nextID returns a decision id: the time in ms, but always above the last one.
// Agents refuse an id below the last they executed, so ids have to keep growing
// over a restart of the controller, which a plain counter would not.
func (c *controller) nextID() int64 {
	for {
		last := c.lastID.Load()
		id := max(c.now().UnixMilli(), last+1)
		if c.lastID.CompareAndSwap(last, id) {
			return id
		}
	}
}

// round is one window: read every instance at the same time; decide connections
// and GOMAXPROCS of an instance as soon as its answer is in; when all answers
// are in, or timeout_ms is over, decide about the number of instances.
func (c *controller) round(ctx context.Context) {
	c.n++
	select {
	case rep := <-c.resetDone:
		c.endReset(rep)
	case rep := <-c.gcResetDone:
		c.endGCReset(rep)
	default:
	}
	if s := c.latest.Load(); s != nil {
		c.applySnapshot(s)
	}
	c.events = keepLast(append(c.events, policy.EventWindow{}), c.holdRounds())

	type answer struct {
		name string
		m    *agentMetrics
		err  error
		f    fetch
	}
	rctx, cancel := context.WithTimeout(ctx, time.Duration(c.cfg.Sampling.TimeoutMs)*time.Millisecond)
	defer cancel()
	answers := make(chan answer, len(c.instances))
	asked := 0
	for name, in := range c.instances {
		if !in.Ready || in.leaving {
			continue
		}
		asked++
		go func(url string) {
			sent := c.now()
			m, err := c.agents.metrics(rctx, url)
			answers <- answer{name, m, err, fetch{sent: sent, got: c.now()}}
		}(c.agentURL(in.pod))
	}
	for ; asked > 0; asked-- {
		// Never waits longer than the timeout: every request ends with rctx.
		if a := <-answers; a.err == nil {
			c.onMetrics(ctx, c.instances[a.name], a.m, a.f)
		} else {
			in := c.instances[a.name]
			in.lbOK, in.fails = false, in.fails+1 // [LB 1219] for "ready" and "down" in the table
			c.logFetchError(in, a.f, a.err)
		}
	}
	c.assignSMFIndexes() // [LB 1219] once all answers of the round are in: see there

	if free, ok := c.cpu.free(); ok {
		c.cpuFree = keepLast(append(c.cpuFree, free), c.cfg.Instance.ScaleOut.Windows)
	}
	c.followDrains(ctx) // [LB 1219] scale-ins with LB, outside the one-at-a-time coordinator
	// [LB 1219] Mode off (only with lb.enabled) decides nothing: no tuning, no
	// scaling, no gctuner. [LB 1221] It keeps the initial number of instances.
	if !c.resetting && !c.gc.resetting {
		c.keepInitial(ctx)
		if !c.pushOnly() {
			c.decideInstances(ctx)
			c.decideGC(ctx) // [GCT 1218] last: it waits for rounds in which nothing else was sent
		}
	}
	c.pushView(ctx)   // [LB 1219] after the decisions: a scale-in of this round is in this push already
	c.publishStatus() // [LB 1221]
	c.logRound()
}

func keepLast[T any](s []T, n int) []T {
	if len(s) > n {
		s = slices.Delete(s, 0, len(s)-n)
	}
	return s
}

// holdRounds is how many rounds of events are kept.
func (c *controller) holdRounds() int {
	hold := int(math.Ceil(c.cfg.Instance.ScaleIn.HoldS * 1000 / float64(c.cfg.Sampling.IntervalMs)))
	return max(hold, c.cfg.Instance.ScaleOut.Windows)
}

// decideRounds is how many rounds lie between two looks at the table.
func (c *controller) decideRounds() int {
	return c.cfg.Proc.DecideIntervalMs / c.cfg.Sampling.IntervalMs
}

// windowsKept is how many windows an instance keeps: enough for the GOMAXPROCS
// rule, the scale-out rule and [LB 1219] the CPU of one push period.
func (c *controller) windowsKept() int {
	n := max(c.decideRounds(), c.cfg.Instance.ScaleOut.Windows)
	if c.cfg.LB.Enabled {
		n = max(n, c.pushRounds())
	}
	return n
}

func (c *controller) applySnapshot(s *snapshot) {
	alive := map[string]bool{}
	for _, p := range s.Pods {
		if !tunable(p.NF) && !c.cfg.LB.Enabled {
			continue // [LB 1219] the gateway is read only with LB; without it, all is as before
		}
		alive[p.Name] = true
		if in := c.instances[p.Name]; in != nil {
			in.pod = p
			continue
		}
		c.instances[p.Name] = &instance{pod: p, conns: map[string]int{}, peers: map[string]*policy.PeerState{}}
	}
	for name := range c.instances {
		if !alive[name] {
			delete(c.instances, name)
		}
	}
	for nf, n := range s.Replicas {
		if svc := c.services[nf]; svc != nil { // [LB 1219] only the NFs that are scaled have one
			svc.observe(n, c.now())
		}
	}
}

// fetch is when the controller asked an agent for its counters and when the
// whole answer was in (read and decoded), or the error came back. Taken in the
// goroutine that does the request, so the wait of the answer for the main loop
// is not in it.
type fetch struct {
	sent, got time.Time
}

// onMetrics takes in one instance's counters and decides its connections and
// GOMAXPROCS.
func (c *controller) onMetrics(ctx context.Context, in *instance, m *agentMetrics, f fetch) {
	in.procs, in.ngap = m.GOMAXPROCS, m.NGAPConns
	for host, p := range m.HTTP {
		in.conns[host] = p.Conns
	}
	if in.boot != m.BootID { // first contact, or the process restarted
		*in = instance{pod: in.pod, boot: m.BootID, prev: m, procs: in.procs, ngap: in.ngap, conns: in.conns, peers: map[string]*policy.PeerState{}}
		in.takeGC(m)
		in.takeLB(m) // [LB 1219]
		// An id of 0 means nobody has configured this process yet. Otherwise only
		// the controller restarted, and what was tuned stays; [LB 1221] not in mode
		// off, where every process runs with the initial values, also one that was
		// tuned before the switch to off. [LB 1219] The gateway is never commanded.
		if (m.LastDecision.ID == 0 || c.pushOnly()) && !c.resetting && tunable(in.NF) {
			c.sendInitial(ctx, in)
		}
		return
	}
	in.takeGC(m)
	in.takeLB(m) // [LB 1219]
	prev := in.prev
	w := window{
		dt:       time.Duration(m.UptimeNs - prev.UptimeNs),
		reqs:     m.ReqCount - prev.ReqCount,
		schedSec: (m.SchedTotalSec - prev.SchedTotalSec) * schedTrackingPeriod,
		cpuSec:   m.CPUSec - prev.CPUSec,
	}
	if w.dt <= 0 {
		return
	}
	in.prev, in.seen = m, c.n
	in.count++
	in.windows = keepLast(append(in.windows, w), c.windowsKept())

	e, pe := m.Event[eventName], prev.Event[eventName]
	now := &c.events[len(c.events)-1]
	now.Done += e.Done - pe.Done
	now.LatencyMs += float64(e.LatencyNs-pe.LatencyNs) / 1e6

	peers := map[string]peerLine{}
	if !c.resetting && !c.gc.resetting && tunable(in.NF) && !c.pushOnly() { // [LB 1219] not the gateway, nothing in mode off
		peers = c.tune(ctx, in, m, prev)
	}
	c.logInstance(in, m, prev, w, peers, f)
}

// tune runs the two per-instance rules (6.1 and 6.3) and sends what they want
// changed as one command.
func (c *controller) tune(ctx context.Context, in *instance, m, prev *agentMetrics) map[string]peerLine {
	decided := c.now()
	cmd := agentCommand{BootID: in.boot, HTTPConns: map[string]int{}}
	var changes []decision
	peers := map[string]peerLine{}
	for host, p := range m.HTTP {
		st := in.peers[host]
		if st == nil {
			st = &policy.PeerState{}
			in.peers[host] = st
		}
		w := policy.PeerWindow{WaitNs: p.WaitlockNs - prev.HTTP[host].WaitlockNs, Reqs: p.ReqCount - prev.HTTP[host].ReqCount, Conns: p.Conns}
		target, change, avgUs := policy.DecideHTTP(st, w, c.cfg.HTTP)
		peers[host] = peerLine{p.Conns, w.Reqs, round2(avgUs)}
		if change {
			cmd.HTTPConns[host] = target
			changes = append(changes, decision{Type: "http_conn", Target: host, From: p.Conns, To: target,
				Reason: fmt.Sprintf("lock_wait=%.1fus>%.1fus, window %d in a row", avgUs, c.cfg.HTTP.LockWaitThresholdUs, c.cfg.HTTP.WindowsOver)})
		}
	}
	if k := c.decideRounds(); in.count%int64(k) == 0 {
		rate := in.rate(k)
		target, change, gain := policy.DecideGOMAXPROCS(&in.proc, in.NF, m.GOMAXPROCS, rate, c.table, c.cfg.Proc)
		if change {
			cmd.GOMAXPROCS = &target
			changes = append(changes, decision{Type: "gomaxprocs", From: m.GOMAXPROCS, To: target,
				Reason: fmt.Sprintf("req_rate=%.0f/s gain=%.2fms/UE", rate, gain)})
			in.skipHTTPWindow()
		}
	}
	if len(changes) > 0 {
		c.send(ctx, in, cmd, changes, decided)
	}
	return peers
}

// skipHTTPWindow: the stop-the-world of a GOMAXPROCS change lengthens lock waits.
func (in *instance) skipHTTPWindow() {
	for _, st := range in.peers {
		st.SkipNext()
	}
}

// rate returns the request rate over the last k windows.
func (in *instance) rate(k int) float64 {
	return in.perSecond(k, func(w window) float64 { return float64(w.reqs) })
}

// schedWait returns the mean number of goroutines waiting for a P over the last
// k windows.
func (in *instance) schedWait(k int) float64 {
	return in.perSecond(k, func(w window) float64 { return w.schedSec })
}

// cpuCores returns how many CPU cores the instance used, mean over the last k
// windows. No rule uses it yet, it is logged and [LB 1219] is the cpu of the
// instance table.
func (in *instance) cpuCores(k int) float64 {
	return in.perSecond(k, func(w window) float64 { return w.cpuSec })
}

// cpuUtil is cpuCores as a share of GOMAXPROCS, the most cores a Go process can
// keep busy with its own code: 0.25 = a quarter of them. The pods have no CPU
// limit, so there is no limit to compare with.
func (in *instance) cpuUtil(k int) float64 {
	if in.procs <= 0 {
		return 0
	}
	return in.cpuCores(k) / float64(in.procs)
}

func (in *instance) perSecond(k int, value func(window) float64) float64 {
	var sum float64
	var dt time.Duration
	for _, w := range in.windows[max(0, len(in.windows)-k):] {
		sum, dt = sum+value(w), dt+w.dt
	}
	if dt <= 0 {
		return 0
	}
	return sum / dt.Seconds()
}

// initialCommand sets a process to the "initial" values of the config file.
// [GCT 1218] With withGC (its agent has a gctuner) that includes no tuner, GOGC
// back at the process's start value; the allocation switches it on again.
func (c *controller) initialCommand(nf, boot string, peers map[string]int, withGC bool) (cmd agentCommand, procs, conns int) {
	procs, conns = int(c.cfg.Proc.Initial.Get(nf)), c.cfg.HTTP.Initial
	cmd = agentCommand{BootID: boot, GOMAXPROCS: &procs, HTTPConnsDefault: &conns, HTTPConns: map[string]int{}}
	for host := range peers {
		cmd.HTTPConns[host] = conns
	}
	if withGC {
		cmd.GCTuner = &agentGCTunerCmd{Enabled: false}
	}
	return cmd, procs, conns
}

func (c *controller) sendInitial(ctx context.Context, in *instance) {
	cmd, procs, conns := c.initialCommand(in.NF, in.boot, in.conns, in.tuner != nil)
	c.send(ctx, in, cmd, []decision{{Type: "initial", From: in.procs, To: procs,
		Reason: fmt.Sprintf("new process: GOMAXPROCS %d, %d connection(s) per target", procs, conns)}}, c.now())
}

// send delivers one command from its own goroutine and logs one line per change.
// In observe mode it only logs.
func (c *controller) send(ctx context.Context, in *instance, cmd agentCommand, changes []decision, decided time.Time) {
	cmd.DecisionID = c.nextID()
	in.cmdRound = c.n // [GCT 1218] see queueGC
	for i := range changes {
		changes[i].ID, changes[i].Round, changes[i].NF, changes[i].Pod, changes[i].TDecide = cmd.DecisionID, c.n, in.NF, in.Name, stamp(decided)
	}
	if c.cfg.Mode == "observe" { // [LB 1221] mode off sends its initial commands
		for _, d := range changes {
			d.Result = "observe"
			c.decisions.write(d)
		}
		return
	}
	url := c.agentURL(in.pod)
	go func() {
		sent := c.now()
		r, err := c.agents.command(ctx, url, cmd)
		replied := c.now()
		for _, d := range changes {
			d.TSend, d.TRecv, d.TDone, d.TReply, d.Result = stamp(sent), r.Recv, r.Done, stamp(replied), result(err)
			c.decisions.write(d)
		}
	}()
}

func result(err error) string {
	if err != nil {
		return err.Error()
	}
	return "ok"
}

func round2(v float64) float64 { return math.Round(v*100) / 100 }
