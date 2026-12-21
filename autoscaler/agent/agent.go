// Package agent is the part of the autoscaler that runs inside every NF process
// (modify_plan/Autoscaler_3cfg_1216.md, sections 3.1 and 4).
//
// It counts, answers and executes; it decides nothing:
//   - on the request path it only adds to a few atomic counters;
//   - GET  :7070/agent/v1/metrics returns those counters;
//   - POST :7070/agent/v1/config changes GOMAXPROCS or the number of HTTP/2
//     connections towards one target NF, switches the gctuner on (with a heap
//     budget) or off, or runs one forced GC (gctuner.go, [GCT 1218]).
//
// Every value returned is counted since the process started and never reset. The
// controller subtracts two readings, so a lost or late reading loses nothing.
//
// There is no background work: nobody asks, nothing runs. The counters on the
// request path follow the same rule, see Collecting. The port is separate from
// :6060 (pprof, trace, forced GC, schedstat) on purpose.
package agent

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"tycustom.local/autoscaler/agent/lb" // [LB 1219]
)

// Enabled is the compile-time switch of the agent, independent of
// accesslog.Enabled. false: nothing listens on :7070, AMF takes no registration
// timestamps, and every target NF keeps one connection.
// To turn the autoscaler off without building anything: "mode: off" in
// autoscaler/config/autoscaler.yaml, see Collecting.
const Enabled = true

// listenAddr must match sampling.agent_port in autoscaler/config/autoscaler.yaml.
const listenAddr = "0.0.0.0:7070"

// Options connects the agent to the process it lives in. The functions come from
// the local xnet fork (golang.org/x/net/http2); they are passed in so that this
// module depends on nothing but the standard library.
type Options struct {
	NF              string        // "UDR"
	InboundRequests func() uint64 // HTTP/2 requests received since start
	InboundActive   func() int64  // HTTP/2 requests being handled now
	GoAway          func()        // asks every peer to leave its connection to this process
}

var (
	opts      Options
	startTime = time.Now()
	bootID    = newBootID()

	// configMu serialises config commands and guards last.
	configMu sync.Mutex
	last     lastDecision

	retiring atomic.Bool

	collecting  atomic.Bool
	askedMu     sync.Mutex // guards the next two
	lastAsked   time.Time
	expireTimer *time.Timer
)

// collectFor is how long the NF goes on measuring after the last time the
// controller read the counters. Not a constant only because of the test.
var collectFor = 5 * time.Second

// Collecting reports whether a controller is reading the counters. Only then are
// send-lock waits and registration latencies measured: the first reading turns it
// on, and collectFor after the last one it goes off again. "mode: off" therefore
// needs no command to the NFs, it just stops the controller; no command can get
// lost, and an NF that restarts does not have to be told again.
//
// Requests received are counted all the time, because Drain needs that number too.
func Collecting() bool { return collecting.Load() }

// asked notes that the counters are being read, and reports whether they were
// already being collected before.
func asked() (before bool) {
	askedMu.Lock()
	defer askedMu.Unlock()
	lastAsked = time.Now()
	if expireTimer == nil {
		expireTimer = time.AfterFunc(collectFor, expire)
	} else {
		expireTimer.Reset(collectFor)
	}
	return collecting.Swap(true)
}

func expire() {
	askedMu.Lock()
	defer askedMu.Unlock()
	if time.Since(lastAsked) >= collectFor { // otherwise somebody asked just now
		collecting.Store(false)
	}
}

type lastDecision struct {
	ID   int64  `json:"id"` // 0: no command executed since the process started
	Recv string `json:"recv,omitempty"`
	Done string `json:"done,omitempty"`
}

func newBootID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%016x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

// Start opens :7070. Call it once, at the start of main().
func Start(o Options) {
	opts = o
	// [LB 1219] lb must not import this package (plan section 17 C2), so it is
	// told the pod IP and the NF name here.
	lb.SetSelfIP(PodIP())
	lb.SetNF(o.NF)
	if !Enabled {
		return
	}
	go func() {
		if err := http.ListenAndServe(listenAddr, handler()); err != nil {
			fmt.Fprintf(os.Stderr, "autoscaler agent on %s exited: %v\n", listenAddr, err)
		}
	}()
}

// Retiring reports whether the controller announced that this pod is about to be
// removed by a scale-in, as opposed to a restart of the NF.
func Retiring() bool { return retiring.Load() }

func handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /agent/v1/metrics", handleMetrics)
	mux.HandleFunc("POST /agent/v1/config", handleConfig)
	mux.HandleFunc("POST /agent/v1/lbview", lb.HandleView) // [LB 1219] the instance table, plan 10.3
	return mux
}

type metricsReply struct {
	NF       string `json:"nf"`
	BootID   string `json:"boot_id"`
	UptimeNs int64  `json:"uptime_ns"`
	// Wall-clock times of this reading, like recv/done of a command: Recv = the
	// request reached the handler, Done = the counters are read and the answer is
	// about to be written (the same instant as UptimeNs). The controller runs on
	// the same machine, so they can be subtracted from its own times.
	Recv          string                 `json:"recv"`
	Done          string                 `json:"done"`
	Collecting    bool                   `json:"collecting"` // before this reading, which turns it on
	LastDecision  lastDecision           `json:"last_decision"`
	GOMAXPROCS    int                    `json:"gomaxprocs"`
	ReqCount      uint64                 `json:"req_count"`
	HTTP          map[string]peerMetrics `json:"http"`
	SchedTotalSec float64                `json:"sched_total_sec"`
	CPUSec        float64                `json:"cpu_sec"`
	GCCycles      uint64                 `json:"gc_cycles"`
	GOGC          int                    `json:"gogc"`                 // now; -1 = off [GCT 1218]
	StartGOGC     int                    `json:"start_gogc"`           // what the process started with [GCT 1218]
	HeapLiveBytes uint64                 `json:"heap_live_bytes"`      // alive at the end of the last GC [GCT 1218]
	GCTuner       *gcTunerState          `json:"gctuner"`              // [GCT 1218]; missing in agents built before
	NGAPConns     *int32                 `json:"ngap_conns,omitempty"` // AMF only
	// [LB 1219] plan 10.3. lb_ready: a table has arrived and the NF says it can
	// take UEs (SMF: index known and PFCP associations up). lb_index: the
	// index this process works with (SMF), -1 = none.
	LBReady bool                   `json:"lb_ready"`
	LBIndex int                    `json:"lb_index"`
	Event   map[string]eventTotals `json:"event"`
	// Series is reserved for metrics the agent would have to sample faster than
	// the controller asks. None needs that today: totals are enough.
	Series map[string][]float64 `json:"series"`
}

func handleMetrics(w http.ResponseWriter, _ *http.Request) {
	recv := time.Now()
	before := asked()
	m := metricsReply{
		NF:         opts.NF,
		BootID:     bootID,
		Collecting: before,
		HTTP:       peerSnapshot(),
		Event:      eventSnapshot(),
		Series:     map[string][]float64{},
	}
	rt := readRuntime()
	m.SchedTotalSec, m.GCCycles = rt.schedTotalSec, rt.gcCycles
	m.GOGC, m.StartGOGC, m.HeapLiveBytes = rt.gogc, gcStart.gogc, rt.heapLive
	m.CPUSec = cpuSeconds()
	m.GOMAXPROCS = runtime.GOMAXPROCS(0)
	if opts.InboundRequests != nil {
		m.ReqCount = opts.InboundRequests()
	}
	if read := ngapConns.Load(); read != nil {
		n := (*read)()
		m.NGAPConns = &n
	}
	m.LBReady, m.LBIndex = lb.Ready(), lb.UsedIndex() // [LB 1219]
	configMu.Lock()
	m.LastDecision, m.GCTuner = last, gcTunerNow()
	configMu.Unlock()
	done := time.Now()
	m.UptimeNs = int64(done.Sub(startTime)) // monotonic, taken next to the counters
	m.Recv, m.Done = stamp(recv), stamp(done)
	writeJSON(w, http.StatusOK, m)
}

type configRequest struct {
	DecisionID       int64          `json:"decision_id"`
	BootID           string         `json:"boot_id"`
	GOMAXPROCS       *int           `json:"gomaxprocs"`
	HTTPConns        map[string]int `json:"http_conns"`
	HTTPConnsDefault *int           `json:"http_conns_default"`
	Retiring         *bool          `json:"retiring"`
	GCTuner          *gcTuner       `json:"gctuner"`  // [GCT 1218]
	ForceGC          bool           `json:"force_gc"` // [GCT 1218] one full GC after the rest is done
}

type configReply struct {
	DecisionID    int64          `json:"decision_id"`
	GOMAXPROCS    int            `json:"gomaxprocs"`
	HTTPConns     map[string]int `json:"http_conns"`
	Recv          string         `json:"recv"`
	Done          string         `json:"done"`
	GOGC          int            `json:"gogc"`            // [GCT 1218] after the command (and the GC)
	StartGOGC     int            `json:"start_gogc"`      // [GCT 1218]
	GCTuner       *gcTunerState  `json:"gctuner"`         // [GCT 1218]
	HeapLiveBytes uint64         `json:"heap_live_bytes"` // [GCT 1218]
	GCMs          *float64       `json:"gc_ms,omitempty"` // [GCT 1218] how long force_gc took; only there when it ran
}

// handleConfig executes one command. Every value is the wanted end state, never
// "one more", so a command sent twice does no harm. Nothing is changed unless
// the whole command is valid.
func handleConfig(w http.ResponseWriter, r *http.Request) {
	recv := time.Now()
	var c configRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		writeError(w, http.StatusBadRequest, "bad command: %v", err)
		return
	}

	configMu.Lock()
	reply, code, err := configure(c, recv)
	configMu.Unlock()
	if err != nil {
		writeError(w, code, "%v", err)
		return
	}
	// [GCT 1218] Outside configMu: a full GC can take a while, and readings
	// (handleMetrics takes configMu too) must not wait for it. Sent twice, it
	// only collects twice.
	if c.ForceGC {
		ms := forceGC()
		reply.GCMs = &ms
	}
	rt := readRuntime()
	reply.GOGC, reply.HeapLiveBytes = rt.gogc, rt.heapLive
	writeJSON(w, http.StatusOK, reply)
}

// configure checks the whole command, then carries it out. The caller holds
// configMu.
func configure(c configRequest, recv time.Time) (configReply, int, error) {
	if c.BootID != bootID {
		return configReply{}, http.StatusConflict, fmt.Errorf("boot_id is %s: the process restarted", bootID)
	}
	if c.DecisionID <= 0 || c.DecisionID < last.ID {
		return configReply{}, http.StatusConflict, fmt.Errorf("decision %d is older than %d", c.DecisionID, last.ID)
	}
	if c.GOMAXPROCS != nil && (*c.GOMAXPROCS < 1 || *c.GOMAXPROCS > runtime.NumCPU()) {
		return configReply{}, http.StatusBadRequest, fmt.Errorf("gomaxprocs %d is outside 1..%d", *c.GOMAXPROCS, runtime.NumCPU())
	}
	if c.HTTPConnsDefault != nil && !validConns(*c.HTTPConnsDefault) {
		return configReply{}, http.StatusBadRequest, fmt.Errorf("http_conns_default %d is outside 1..%d", *c.HTTPConnsDefault, MaxConns)
	}
	targets := make(map[string]*Peer, len(c.HTTPConns))
	for host, n := range c.HTTPConns {
		if !validConns(n) {
			return configReply{}, http.StatusBadRequest, fmt.Errorf("http_conns %s=%d is outside 1..%d", host, n, MaxConns)
		}
		p, ok := peers.Load(host)
		if !ok {
			return configReply{}, http.StatusNotFound, fmt.Errorf("no request was ever sent to %s", host)
		}
		targets[host] = p.(*Peer)
	}
	if c.GCTuner != nil {
		if code, err := checkGCTuner(*c.GCTuner); err != nil {
			return configReply{}, code, err
		}
	}

	reply := configReply{DecisionID: c.DecisionID, HTTPConns: map[string]int{}}
	if c.HTTPConnsDefault != nil {
		defaultConns.Store(int32(*c.HTTPConnsDefault))
	}
	for host, p := range targets {
		p.active.Store(int32(c.HTTPConns[host]))
		reply.HTTPConns[host] = c.HTTPConns[host]
	}
	// Only when it differs: every call stops the world, even one that changes nothing.
	if c.GOMAXPROCS != nil && *c.GOMAXPROCS != runtime.GOMAXPROCS(0) {
		runtime.GOMAXPROCS(*c.GOMAXPROCS)
	}
	if c.Retiring != nil {
		retiring.Store(*c.Retiring)
	}
	if c.GCTuner != nil {
		applyGCTuner(*c.GCTuner)
	}
	reply.GOMAXPROCS = runtime.GOMAXPROCS(0)
	reply.StartGOGC, reply.GCTuner = gcStart.gogc, gcTunerNow()
	reply.Recv, reply.Done = stamp(recv), stamp(time.Now())
	last = lastDecision{ID: c.DecisionID, Recv: reply.Recv, Done: reply.Done}
	return reply, http.StatusOK, nil
}

func validConns(n int) bool { return n >= 1 && n <= MaxConns }

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, format string, args ...any) {
	writeJSON(w, code, map[string]string{"error": fmt.Sprintf(format, args...)})
}
