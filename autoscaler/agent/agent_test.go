package agent

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// reset puts the package back into the state of a fresh process.
func reset() {
	opts = Options{NF: "UDM", InboundRequests: func() uint64 { return 42 }}
	last = lastDecision{}
	defaultConns.Store(1)
	peers.Clear()
	events.Clear()
	ngapConns.Store(nil)
	retiring.Store(false)
}

func get(t *testing.T) metricsReply {
	t.Helper()
	w := httptest.NewRecorder()
	handler().ServeHTTP(w, httptest.NewRequest("GET", "/agent/v1/metrics", nil))
	var m metricsReply
	if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &m) != nil {
		t.Fatalf("metrics: %d %s", w.Code, w.Body)
	}
	return m
}

func post(body map[string]any) (int, configReply) {
	raw, _ := json.Marshal(body)
	w := httptest.NewRecorder()
	handler().ServeHTTP(w, httptest.NewRequest("POST", "/agent/v1/config", bytes.NewReader(raw)))
	var r configReply
	_ = json.Unmarshal(w.Body.Bytes(), &r)
	return w.Code, r
}

func TestNextSlotUsesActiveSlotsInTurn(t *testing.T) {
	reset()
	p := PeerFor("udr:8000")
	if p.NextSlot() != 0 || p.NextSlot() != 0 {
		t.Fatal("one connection: every request must use slot 0")
	}
	p.active.Store(3)
	count := map[int]int{}
	for i := 0; i < 300; i++ {
		count[p.NextSlot()]++
	}
	if len(count) != 3 || count[0] != 100 || count[1] != 100 || count[2] != 100 {
		t.Fatalf("three connections: %v", count)
	}
}

func TestPeerForIsOnePerTarget(t *testing.T) {
	reset()
	var wg sync.WaitGroup
	got := make([]*Peer, 64)
	for i := range got {
		wg.Add(1)
		go func() { defer wg.Done(); got[i] = PeerFor("udr:8000") }()
	}
	wg.Wait()
	for _, p := range got {
		if p != got[0] {
			t.Fatal("two Peers for the same target")
		}
	}
}

func TestMetrics(t *testing.T) {
	reset()
	_, wait, reqs := LockCounters("udr:8000")
	wait.Add(5000)
	reqs.Add(2)
	EventStarted("registration")
	EventDone("registration", 10*time.Millisecond)
	EventDone("registration", 47*time.Millisecond)
	EventDone("registration", 3*time.Second)
	SetNGAPConns(func() int32 { return 7 })

	before := time.Now()
	m := get(t)
	if m.NF != "UDM" || m.ReqCount != 42 || m.GOMAXPROCS != runtime.GOMAXPROCS(0) || m.BootID == "" || m.UptimeNs <= 0 {
		t.Errorf("%+v", m)
	}
	recv, err1 := time.Parse(time.RFC3339Nano, m.Recv)
	done, err2 := time.Parse(time.RFC3339Nano, m.Done)
	if err1 != nil || err2 != nil || recv.Before(before.Truncate(time.Microsecond)) || done.Before(recv) || done.After(time.Now()) {
		t.Errorf("recv %q done %q", m.Recv, m.Done)
	}
	if p := m.HTTP["udr:8000"]; p != (peerMetrics{Conns: 1, ReqCount: 2, WaitlockNs: 5000}) {
		t.Errorf("peer: %+v", p)
	}
	e := m.Event["registration"]
	if e.Started != 1 || e.Done != 3 || e.LatencyNs != int64(3057*time.Millisecond) {
		t.Errorf("event: %+v", e)
	}
	if len(e.Buckets) != len(e.BoundsMs)+1 || e.Buckets[0] != 1 || e.Buckets[8] != 1 || e.Buckets[len(e.Buckets)-1] != 1 {
		t.Errorf("buckets: %v", e.Buckets)
	}
	if m.NGAPConns == nil || *m.NGAPConns != 7 {
		t.Errorf("ngap_conns: %v", m.NGAPConns)
	}
	if m.SchedTotalSec <= 0 {
		t.Errorf("sched_total_sec: %v", m.SchedTotalSec)
	}
}

// Reading the counters is what switches the collection on, and it goes off by
// itself when nobody reads them any more.
func TestCollectsOnlyWhileSomebodyReads(t *testing.T) {
	reset()
	setCollectFor := func(d time.Duration) { // and drop what earlier readings left behind
		askedMu.Lock()
		defer askedMu.Unlock()
		if expireTimer != nil {
			expireTimer.Stop()
		}
		expireTimer, collectFor = nil, d
		collecting.Store(false)
	}
	defer setCollectFor(collectFor)
	setCollectFor(200 * time.Millisecond)

	on, _, _ := LockCounters("udr:8000")
	if Collecting() || on.Load() {
		t.Fatal("a fresh process must not collect")
	}
	if get(t).Collecting {
		t.Error("the first reading must say that nothing was collected before it")
	}
	for i := 0; i < 8; i++ { // read every 50 ms, longer than collectFor in total
		time.Sleep(50 * time.Millisecond)
		if !Collecting() || !on.Load() || !get(t).Collecting {
			t.Fatalf("reading %d: not collecting", i)
		}
	}
	time.Sleep(500 * time.Millisecond)
	if Collecting() || on.Load() {
		t.Error("still collecting although nobody reads")
	}
	get(t)
	if !Collecting() {
		t.Error("a new reading must switch it on again")
	}
}

func TestConfig(t *testing.T) {
	reset()
	procs := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(procs)
	PeerFor("udr:8000")

	code, r := post(map[string]any{"decision_id": 100, "boot_id": bootID, "gomaxprocs": 1, "http_conns": map[string]int{"udr:8000": 4}, "http_conns_default": 2})
	if code != 200 || r.DecisionID != 100 || r.GOMAXPROCS != 1 || runtime.GOMAXPROCS(0) != 1 || r.HTTPConns["udr:8000"] != 4 || r.Recv == "" || r.Done == "" {
		t.Fatalf("%d %+v", code, r)
	}
	m := get(t)
	if m.HTTP["udr:8000"].Conns != 4 || m.LastDecision != (lastDecision{100, r.Recv, r.Done}) {
		t.Errorf("after the command: %+v", m)
	}
	if PeerFor("new:8000").active.Load() != 2 {
		t.Error("a new target must start with http_conns_default")
	}
	if code, _ := post(map[string]any{"decision_id": 100, "boot_id": bootID, "http_conns": map[string]int{"udr:8000": 4}}); code != 200 {
		t.Errorf("the same command again: %d", code)
	}
	if code, _ := post(map[string]any{"decision_id": 101, "boot_id": bootID, "http_conns": map[string]int{"udr:8000": 1}}); code != 200 || PeerFor("udr:8000").active.Load() != 1 {
		t.Error("the reset script must be able to go back to one connection")
	}
}

func TestConfigRejects(t *testing.T) {
	reset()
	procs := runtime.GOMAXPROCS(0)
	PeerFor("udr:8000")
	last.ID = 50
	for name, c := range map[string]struct {
		body map[string]any
		code int
	}{
		"other process":                     {map[string]any{"decision_id": 60, "boot_id": "x", "gomaxprocs": 1}, 409},
		"older decision":                    {map[string]any{"decision_id": 49, "boot_id": bootID, "gomaxprocs": 1}, 409},
		"no decision id":                    {map[string]any{"boot_id": bootID, "gomaxprocs": 1}, 409},
		"unknown field":                     {map[string]any{"decision_id": 60, "boot_id": bootID, "gomaxproc": 1}, 400},
		"gomaxprocs too high":               {map[string]any{"decision_id": 60, "boot_id": bootID, "gomaxprocs": runtime.NumCPU() + 1}, 400},
		"17 connections":                    {map[string]any{"decision_id": 60, "boot_id": bootID, "http_conns": map[string]int{"udr:8000": 17}}, 400},
		"unknown target":                    {map[string]any{"decision_id": 60, "boot_id": bootID, "http_conns": map[string]int{"smf:8000": 2}}, 404},
		"one bad value: nothing is applied": {map[string]any{"decision_id": 60, "boot_id": bootID, "gomaxprocs": 1, "http_conns": map[string]int{"udr:8000": 0}}, 400},
	} {
		if code, _ := post(c.body); code != c.code {
			t.Errorf("%s: %d, want %d", name, code, c.code)
		}
		if runtime.GOMAXPROCS(0) != procs || PeerFor("udr:8000").active.Load() != 1 || last.ID != 50 {
			t.Fatalf("%s: something was changed", name)
		}
	}
}

func TestRetiring(t *testing.T) {
	reset()
	if code, _ := post(map[string]any{"decision_id": 1, "boot_id": bootID, "retiring": true}); code != 200 || !Retiring() {
		t.Error("retiring not set")
	}
}

func TestWaitQuiet(t *testing.T) {
	const quiet = 40 * time.Millisecond
	var n atomic.Uint64
	var active atomic.Int64
	active.Store(1)
	go func() {
		time.Sleep(60 * time.Millisecond)
		n.Add(1)
		active.Store(0)
	}()
	begin := time.Now()
	waitQuiet(n.Load, active.Load, quiet, time.Second)
	if d := time.Since(begin); d < 95*time.Millisecond || d > 600*time.Millisecond {
		t.Errorf("returned after %v, want about 100 ms", d)
	}
	active.Store(1)
	begin = time.Now()
	waitQuiet(n.Load, active.Load, quiet, 100*time.Millisecond)
	if d := time.Since(begin); d < 95*time.Millisecond || d > 600*time.Millisecond {
		t.Errorf("a request that never ends: returned after %v, want the 100 ms limit", d)
	}
}
