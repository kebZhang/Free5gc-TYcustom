package lb

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Instance is one row of the instance table the controller pushes (plan 10.2).
type Instance struct {
	NF       string  `json:"nf"`                  // "UDM"
	Pod      string  `json:"pod"`                 // "free5gc-udm-7c9d..."
	Addr     string  `json:"addr"`                // pod IP : SBI port
	NGAPAddr string  `json:"ngap_addr,omitempty"` // AMF only: pod IP : NGAP port
	Index    int     `json:"index"`               // SMF: assigned by the controller; -1 = none
	Ready    bool    `json:"ready"`               // pod ready, last reading ok, agent reports lb_ready
	Retiring bool    `json:"retiring"`            // being scaled in: no new UE
	Down     bool    `json:"down"`                // readings failed down_after_failures times, or pod not running
	CPU      float64 `json:"cpu"`                 // cores used over the last push period (not / GOMAXPROCS, plan D11)
}

// View is one push of the table.
type View struct {
	Enabled bool  `json:"enabled"` // lb.enabled of autoscaler.yaml
	Seq     int64 `json:"seq"`     // grows with every push
	// Pick is lb.pick: how an instance is chosen for a new UE. PickRoundRobin, or
	// anything else (also "", from an older controller) for the lowest CPU. [LB 1221]
	Pick string `json:"pick,omitempty"`
	// SMFMax is lb.smf_max_instances: the number of shares each UE IP pool is
	// cut into; SMF number i uses share i (plan 14.2 S6). 0 = not sent.
	SMFMax    int        `json:"smf_max,omitempty"`
	Instances []Instance `json:"instances"`
}

// view is a View plus what is derived from it once, so that readers never lock.
type view struct {
	View
	byNF map[string][]int    // NF -> indexes into Instances, table order
	hdr  map[string][]string // addr -> []string{addr}, the prebuilt header value
	down *sync.Map           // addr -> struct{}: marked down locally since this view arrived
	at   time.Time
}

var (
	cur       atomic.Pointer[view]
	selfIP    atomic.Pointer[string]
	readyFlag atomic.Bool  // SetReady; true unless an NF says otherwise (SMF)
	usedIndex atomic.Int64 // the index this process uses (SMF); -1 = none
)

func init() {
	readyFlag.Store(true)
	usedIndex.Store(-1)
}

// On reports whether the newest table says LB is enabled. Before the first table
// it is false: a process starts with LB off (plan section 9). It decides only
// whether this process chooses instances and adds headers; headers that arrive
// are followed regardless (FromHeader).
func On() bool {
	v := cur.Load()
	return v != nil && v.Enabled
}

// HasView reports whether a table has arrived since the process started.
func HasView() bool { return cur.Load() != nil }

// Current returns the newest table, nil before the first one. Read only.
func Current() *View {
	if v := cur.Load(); v != nil {
		return &v.View
	}
	return nil
}

// SetReady sets this process's own readiness (SMF: false until it has its index
// and its PFCP associations). The agent reports Ready() as lb_ready.
func SetReady(ok bool) { readyFlag.Store(ok) }

// Ready is lb_ready: a table has arrived and SetReady says yes. A new pod is not
// chosen before it has a table: until then it does not know that LB is on (plan 7.1).
func Ready() bool { return HasView() && readyFlag.Load() }

// SetUsedIndex records the index this process works with (SMF); the agent
// reports it as lb_index, so a restarted controller learns it back (plan 10.3).
func SetUsedIndex(i int) { usedIndex.Store(int64(i)) }

// UsedIndex returns what SetUsedIndex stored, -1 if nothing.
func UsedIndex() int { return int(usedIndex.Load()) }

// SetSelfIP tells the package this pod's IP. agent.Start calls it with
// agent.PodIP(): this package must not import the agent (plan section 17 C2).
func SetSelfIP(ip string) { selfIP.Store(&ip) }

// Self returns this process's row of the newest table.
func Self() (Instance, bool) {
	v, ip := cur.Load(), selfIP.Load()
	if v == nil || ip == nil || *ip == "" {
		return Instance{}, false
	}
	for _, in := range v.Instances {
		if host, _, err := net.SplitHostPort(in.Addr); err == nil && host == *ip {
			return in, true
		}
	}
	return Instance{}, false
}

// HandleView is POST /agent/v1/lbview: replace the table. The agent routes it
// here. Answers 204, or 400 for a body it cannot read.
func HandleView(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	var in View
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&in); err != nil {
		http.Error(w, "bad view: "+err.Error(), http.StatusBadRequest)
		return
	}
	SetView(in)
	logView(t0, in.Seq, in.Enabled, len(in.Instances), time.Since(t0))
	w.WriteHeader(http.StatusNoContent)
}

// SetView installs a table. HandleView uses it; the gateway and tests may too.
func SetView(in View) {
	if old := cur.Load(); old != nil && in.Seq != 0 && in.Seq < old.Seq {
		return // an older push overtook a newer one
	}
	v := &view{View: in, byNF: map[string][]int{}, hdr: map[string][]string{}, down: &sync.Map{}, at: time.Now()}
	for i, inst := range in.Instances {
		v.byNF[inst.NF] = append(v.byNF[inst.NF], i)
		if inst.Addr != "" {
			v.hdr[inst.Addr] = []string{inst.Addr}
		}
	}
	cur.Store(v)
	warmNew(v)
}

// hdrValue returns the header value slice for addr: the one prebuilt for the
// current table, or a new one for an address the table does not know.
func hdrValue(addr string) []string {
	if v := cur.Load(); v != nil {
		if s, ok := v.hdr[addr]; ok {
			return s
		}
	}
	return []string{addr}
}

// PickRoundRobin is the value of lb.pick (View.Pick) for taking turns. [LB 1221]
const PickRoundRobin = "round_robin"

var turns sync.Map // NF -> *atomic.Uint64: round-robin choices made by this process

// Turn returns 0, 1, 2, ... for the successive round-robin choices of an nf
// instance in this process. The chooser takes candidate Turn(nf) % candidates.
func Turn(nf string) uint64 {
	n, ok := turns.Load(nf)
	if !ok {
		n, _ = turns.LoadOrStore(nf, new(atomic.Uint64))
	}
	return n.(*atomic.Uint64).Add(1) - 1
}

// Pick chooses an instance of nf for a new UE: among the rows that are ready,
// not retiring, not down and not marked down here, the one with the lowest CPU;
// a tie goes to the first in table order (plan E2, E11). [LB 1221] With lb.pick
// round_robin they take turns instead, in table order. For an NF this process
// calls itself, an instance whose connection is already warmed up is preferred
// (plan 7.1); only when none is warm does an unwarmed one count.
// false: no usable instance. The AMF may discover an instance through the NRF
// (plan E18) and record its address in the UE's chain.
func Pick(nf string) (Instance, bool) {
	v := cur.Load()
	if v == nil {
		return Instance{}, false
	}
	best, bestWarm, found := -1, false, false
	var buf [16]int
	turn := buf[:0] // the instances that take turns: all warm ones, or all if none is warm
	for _, i := range v.byNF[nf] {
		in := &v.Instances[i]
		if !in.Ready || in.Retiring || in.Down || in.Addr == "" {
			continue
		}
		if _, marked := v.down.Load(in.Addr); marked {
			continue
		}
		warm := warmedFor(nf, in.Addr)
		if v.Pick == PickRoundRobin {
			if warm && !bestWarm {
				turn, bestWarm = turn[:0], true
			}
			if warm == bestWarm {
				turn = append(turn, i)
			}
			continue
		}
		switch {
		case !found, warm && !bestWarm, warm == bestWarm && in.CPU < v.Instances[best].CPU:
			best, bestWarm, found = i, warm, true
		}
	}
	if len(turn) > 0 {
		best, found = turn[Turn(nf)%uint64(len(turn))], true
	}
	if !found {
		return Instance{}, false
	}
	return v.Instances[best], true
}

// NRFFallbackAllowed excludes known retiring or failed instances from new UE
// bindings even when discovery returns them. An SMF must additionally appear
// in the table as ready with an assigned index: NRF registration alone does
// not mean its PFCP association and resource partition are ready.
func NRFFallbackAllowed(nf, addr string) bool {
	v := cur.Load()
	if v == nil {
		return nf != "SMF"
	}
	if _, marked := v.down.Load(addr); marked {
		return false
	}
	for _, i := range v.byNF[nf] {
		in := &v.Instances[i]
		if in.Addr == addr {
			return !in.Retiring && !in.Down && (nf != "SMF" || in.Ready && in.Index >= 0)
		}
	}
	return nf != "SMF"
}

// MarkDown takes addr out of Pick in this process until the next table arrives.
func MarkDown(addr string) {
	if v := cur.Load(); v != nil {
		v.down.Store(addr, struct{}{})
	}
}

// ---- connection warm-up, plan 7.1 ------------------------------------------

// The HTTP/2 connections of the NFs are made by the first request to a peer.
// Calling pods directly, a UE whose request is the first one to a new pod would
// wait for the connection. So when a table brings a new instance of an NF this
// process calls, one request is sent to it in the background first.

// warmCfg is set once by SetWarmer; read without a lock (Pick runs per new UE).
type warmCfg struct {
	c       *http.Client
	callees map[string]bool
}

var (
	warmConf  atomic.Pointer[warmCfg]
	warmState sync.Map // addr -> *atomic.Int32: 1 warming, 2 warm
)

const (
	warming int32 = 1
	warmed  int32 = 2
)

// SetWarmer gives the package the HTTP client of the NF (the accesslog client,
// so the warm-up opens the very connection the UE requests will use) and the
// NFs it calls. Call it once at start-up; an NF that never calls another one
// with a per-UE choice can skip it.
func SetWarmer(c *http.Client, callees ...string) {
	w := &warmCfg{c: c, callees: map[string]bool{}}
	for _, nf := range callees {
		w.callees[nf] = true
	}
	warmConf.Store(w)
	if v := cur.Load(); v != nil {
		go warmNew(v)
	}
}

func isCallee(nf string) bool {
	w := warmConf.Load()
	return w != nil && w.c != nil && w.callees[nf]
}

// warmedFor: true if nf is not called from here (nothing to warm) or addr is warm.
func warmedFor(nf, addr string) bool {
	if !isCallee(nf) {
		return true
	}
	if s, ok := warmState.Load(addr); ok {
		return s.(*atomic.Int32).Load() == warmed
	}
	return false
}

func warmNew(v *view) {
	w := warmConf.Load()
	if w == nil || w.c == nil {
		return
	}
	c := w.c
	for _, in := range v.Instances {
		if in.Addr == "" || in.Down || !isCallee(in.NF) {
			continue
		}
		st := &atomic.Int32{}
		st.Store(warming)
		if _, loaded := warmState.LoadOrStore(in.Addr, st); loaded {
			continue
		}
		go warmOne(c, in.Addr, st)
	}
}

func warmOne(c *http.Client, addr string, st *atomic.Int32) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ok := false
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/lb-warmup", nil)
	if err == nil {
		var res *http.Response
		if res, err = c.Do(req); err == nil {
			res.Body.Close() // any status: the connection is up
			ok = true
		}
	}
	logWarm(addr, start, time.Now(), ok)
	if ok {
		st.Store(warmed)
		return
	}
	warmState.Delete(addr) // try again with the next table
}
