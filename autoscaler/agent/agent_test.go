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
	applyGCTuner(gcTuner{}) // [GCT 1218] no tuner, GOGC back at the start value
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

// ---- [GCT 1218] gctuner ------------------------------------------------------
// These tests change GOGC of the test process itself, so none of them runs in
// parallel, and reset() puts the start value back.

// waitGOGC runs GCs until the tuner, which runs after a GC in the finalizer
// goroutine, has set want.
func waitGOGC(want int) bool {
	for range 200 {
		runtime.GC()
		time.Sleep(2 * time.Millisecond)
		if readRuntime().gogc == want {
			return true
		}
	}
	return false
}

func TestGCTuner(t *testing.T) {
	reset()
	defer reset()
	if gcStart.blocked != "" {
		t.Skipf("the test process runs with %s", gcStart.blocked)
	}
	start := readRuntime().gogc
	if start != gcStart.gogc || get(t).StartGOGC != start {
		t.Fatalf("start value: %d, gcStart %+v", start, gcStart)
	}
	if m := get(t); m.GCTuner == nil || m.GCTuner.Enabled {
		t.Fatalf("a fresh process must report a tuner that is off: %+v", m.GCTuner)
	}

	// 1 GiB is far above the heap of this test: the tuner goes to the maximum.
	code, r := post(map[string]any{"decision_id": 1, "boot_id": bootID,
		"gctuner": map[string]any{"enabled": true, "budget_bytes": 1 << 30, "max_gogc": 300, "min_gogc": 50}})
	if code != 200 || r.GCTuner == nil || !r.GCTuner.Enabled || r.GCTuner.BudgetBytes != 1<<30 || r.StartGOGC != start {
		t.Fatalf("on: %d %+v", code, r)
	}
	if !waitGOGC(300) {
		t.Fatalf("GOGC %d, want the maximum 300", readRuntime().gogc)
	}
	if m := get(t); m.GOGC != 300 || !m.GCTuner.Enabled || m.GCTuner.MaxGOGC != 300 || m.HeapLiveBytes == 0 {
		t.Errorf("metrics: gogc %d heap %d tuner %+v", m.GOGC, m.HeapLiveBytes, m.GCTuner)
	}

	// A new budget below the heap: the minimum. The tuner keeps running.
	if code, _ := post(map[string]any{"decision_id": 2, "boot_id": bootID,
		"gctuner": map[string]any{"enabled": true, "budget_bytes": 1, "max_gogc": 300, "min_gogc": 70}}); code != 200 {
		t.Fatalf("new budget: %d", code)
	}
	if !waitGOGC(70) {
		t.Fatalf("GOGC %d, want the minimum 70", readRuntime().gogc)
	}

	// Off: the start value at once, and later GCs leave it there.
	code, r = post(map[string]any{"decision_id": 3, "boot_id": bootID, "gctuner": map[string]any{"enabled": false}})
	if code != 200 || r.GCTuner.Enabled || r.GOGC != start {
		t.Fatalf("off: %d %+v", code, r)
	}
	for range 5 {
		runtime.GC()
		time.Sleep(2 * time.Millisecond)
	}
	if g := readRuntime().gogc; g != start {
		t.Errorf("GOGC %d after the tuner was stopped, want %d", g, start)
	}
	// Off again while nothing runs: nothing to do.
	if code, _ := post(map[string]any{"decision_id": 4, "boot_id": bootID, "gctuner": map[string]any{"enabled": false}}); code != 200 {
		t.Errorf("off twice: %d", code)
	}
}

func TestGCTunerRejects(t *testing.T) {
	reset()
	defer reset()
	procs := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(procs)
	saved := gcStart
	defer func() { gcStart = saved }()
	on := map[string]any{"enabled": true, "budget_bytes": 1 << 30, "max_gogc": 500, "min_gogc": 50}

	gcStart.blocked = "GOGC=off"
	if code, _ := post(map[string]any{"decision_id": 10, "boot_id": bootID, "gctuner": on, "gomaxprocs": 1}); code != 409 {
		t.Errorf("GOGC=off in the environment: %d, want 409", code)
	}
	if tuner.Enabled || runtime.GOMAXPROCS(0) != procs || last.ID != 0 {
		t.Fatal("a refused command changed something")
	}
	if code, r := post(map[string]any{"decision_id": 11, "boot_id": bootID, "gctuner": map[string]any{"enabled": false}}); code != 200 || r.GCTuner.Blocked != "GOGC=off" {
		t.Errorf("switching off must always work: %d %+v", code, r.GCTuner)
	}
	gcStart = saved

	for name, tc := range map[string]map[string]any{
		"no budget":  {"enabled": true, "max_gogc": 500, "min_gogc": 50},
		"min 0":      {"enabled": true, "budget_bytes": 1 << 30, "max_gogc": 500, "min_gogc": 0},
		"min > max":  {"enabled": true, "budget_bytes": 1 << 30, "max_gogc": 50, "min_gogc": 60},
		"misspelled": {"enabled": true, "budget": 1 << 30, "max_gogc": 500, "min_gogc": 50},
	} {
		if code, _ := post(map[string]any{"decision_id": 20, "boot_id": bootID, "gctuner": tc, "gomaxprocs": 1}); code != 400 {
			t.Errorf("%s: %d, want 400", name, code)
		}
		if tuner.Enabled || runtime.GOMAXPROCS(0) != procs || last.ID != 11 {
			t.Fatalf("%s: something was changed", name)
		}
	}
}

func TestForceGC(t *testing.T) {
	reset()
	defer reset()
	before := readRuntime().gcCycles
	code, r := post(map[string]any{"decision_id": 1, "boot_id": bootID, "gctuner": map[string]any{"enabled": false}, "force_gc": true})
	// gc_ms can be 0 on Windows, whose clock is coarse; being there is what counts.
	if code != 200 || r.GCMs == nil || *r.GCMs < 0 || r.GCTuner == nil || r.GCTuner.Enabled || r.GOGC != gcStart.gogc || r.StartGOGC != gcStart.gogc {
		t.Fatalf("%d %+v", code, r)
	}
	if readRuntime().gcCycles <= before {
		t.Error("no GC ran")
	}
	if code, r := post(map[string]any{"decision_id": 2, "boot_id": bootID}); code != 200 || r.GCMs != nil {
		t.Errorf("without force_gc: %d, gc_ms %v", code, r.GCMs)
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
