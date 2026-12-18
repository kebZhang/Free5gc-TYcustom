package policy

import (
	"math"
	"strings"
	"testing"
	"time"
)

var httpCfg = HTTPConfig{Enabled: true, Initial: 1, Max: 8, LockWaitThresholdUs: 10, WindowsOver: 2, SkipWindowsAfterAdd: 1, MinRequestsPerWindow: 10}

// A pair that stays above the threshold goes from 1 to 8 connections in 2.0 s:
// the first add after 2 windows, every later one after skip + 2 windows.
func TestHTTPRampTakesTwentyWindows(t *testing.T) {
	st, conns := &PeerState{}, 1
	for w := 1; w <= 40; w++ {
		target, change, _ := DecideHTTP(st, PeerWindow{WaitNs: 100 * 20_000, Reqs: 100, Conns: conns}, httpCfg)
		if change != (target != conns) {
			t.Fatalf("window %d: change=%v but target %d, conns %d", w, change, target, conns)
		}
		if conns < 8 && target > conns && (w-2)%3 != 0 {
			t.Fatalf("window %d: added too early", w)
		}
		if st.Settled(target, httpCfg) != (target == 8) {
			t.Fatalf("window %d: settled=%v with %d connections", w, st.Settled(target, httpCfg), target)
		}
		conns = target
		if w == 19 && conns != 7 || w == 20 && conns != 8 {
			t.Fatalf("window %d: %d connections", w, conns)
		}
	}
	if conns != 8 {
		t.Fatalf("went past the maximum: %d", conns)
	}
}

func TestHTTPNoAdd(t *testing.T) {
	over := PeerWindow{WaitNs: 100 * 20_000, Reqs: 100, Conns: 1}
	for name, windows := range map[string][]PeerWindow{
		"one window is not enough":  {over, {WaitNs: 100 * 9_000, Reqs: 100, Conns: 1}, over},
		"exactly the threshold":     {{WaitNs: 1_000_000, Reqs: 100, Conns: 1}, {WaitNs: 1_000_000, Reqs: 100, Conns: 1}},
		"too few requests to judge": {{WaitNs: 9 * 500_000, Reqs: 9, Conns: 1}, {WaitNs: 9 * 500_000, Reqs: 9, Conns: 1}},
		"no request":                {{Conns: 1}, {Conns: 1}, {Conns: 1}},
	} {
		st := &PeerState{}
		for i, w := range windows {
			if _, change, _ := DecideHTTP(st, w, httpCfg); change {
				t.Errorf("%s: added at window %d", name, i+1)
			}
		}
	}
}

func TestHTTPSkipAfterGOMAXPROCSChange(t *testing.T) {
	st := &PeerState{}
	over := PeerWindow{WaitNs: 100 * 20_000, Reqs: 100, Conns: 2}
	DecideHTTP(st, over, httpCfg)
	st.SkipNext()
	for i, want := range []bool{false, false, true} {
		if _, change, _ := DecideHTTP(st, over, httpCfg); change != want {
			t.Fatalf("window %d after the change: change=%v", i+1, change)
		}
	}
}

var procCfg = ProcConfig{Enabled: true, MinGainMsPerUE: PerNF{"default": 1}, ConfirmRounds: 2, MinGainBeforeScaleOutMs: 0.1}

func realTable(t *testing.T) *Table {
	t.Helper()
	tab, err := LoadTable("testdata/gomaxprocs_table.json")
	if err != nil {
		t.Fatal(err)
	}
	return tab
}

// Sweeps the request rate of one NF upwards and returns "rate:from->to" of every
// change, which is what section 6.3 of the plan lists.
func sweep(t *testing.T, nf string, start, from, to int) (changes []string, rates []int) {
	tab, st, cur := realTable(t), &ProcState{}, start
	for rate := from; rate <= to; rate += 10 {
		target, change, gain := DecideGOMAXPROCS(st, nf, cur, float64(rate), tab, procCfg)
		if change {
			if gain < 1 {
				t.Errorf("%s at %d/s: changed for %.2f ms", nf, rate, gain)
			}
			changes, rates = append(changes, nf+":"+itoa(cur)+"->"+itoa(target)), append(rates, rate)
			cur = target
		}
	}
	return changes, rates
}

func itoa(i int) string {
	return strings.TrimSpace(strings.Join([]string{string(rune('0' + i/100)), string(rune('0' + i/10%10)), string(rune('0' + i%10))}, ""))
}

func TestGOMAXPROCSOnTheRealTable(t *testing.T) {
	changes, rates := sweep(t, "UDR", 128, 1000, 20000)
	if len(changes) != 1 || changes[0] != "UDR:128->032" || rates[0] < 13900 || rates[0] > 14100 {
		t.Errorf("UDR from 128: %v at %v, want one change to 32 at about 14.0k/s", changes, rates)
	}
	for _, nf := range []string{"UDR", "UDM", "AUSF", "PCF"} {
		if changes, rates := sweep(t, nf, 32, 100, 20000); len(changes) != 0 {
			t.Errorf("%s from 32: unexpected changes %v at %v", nf, changes, rates)
		}
	}
}

func TestGOMAXPROCSConfirmAndUnknown(t *testing.T) {
	tab, st := realTable(t), &ProcState{}
	if st.Settled(procCfg) {
		t.Error("settled before the first decision")
	}
	if _, change, _ := DecideGOMAXPROCS(st, "UDR", 128, 16000, tab, procCfg); change || st.Settled(procCfg) {
		t.Error("first pick must not change anything yet, and must not count as settled")
	}
	DecideGOMAXPROCS(st, "UDR", 128, 5000, tab, procCfg) // load drops: start over
	if _, change, _ := DecideGOMAXPROCS(st, "UDR", 128, 16000, tab, procCfg); change {
		t.Error("the two picks were not in a row")
	}
	if target, change, _ := DecideGOMAXPROCS(st, "UDR", 128, 16000, tab, procCfg); !change || target != 32 {
		t.Errorf("second pick in a row: %d %v", target, change)
	}
	for _, c := range []struct {
		nf   string
		cur  int
		rate float64
	}{{"AMF", 128, 1e5}, {"UDR", 48, 16000}, {"UDR", 128, 9000}} {
		if _, _, ok := tab.Best(c.nf, c.cur, c.rate); ok {
			t.Errorf("Best(%v) should not know", c)
		}
	}
}

func TestFitTo(t *testing.T) {
	tab := realTable(t)
	tab.FitTo(128)
	if p := tab.NFs["UDR"].Points; len(p) != 3 {
		t.Errorf("128 CPUs: nothing should change, columns %v", p)
	}
	tab.FitTo(56)
	for nf, n := range tab.NFs {
		if len(n.Points) != 2 || n.Points[32] == nil || n.Points[56] == nil {
			t.Errorf("56 CPUs: %s has columns %v, want 32 and 56", nf, n.Points)
		}
	}
	full := realTable(t).NFs["UDR"].Points
	const rate = 14230.2 // a measured point of column 32
	want := interpolate(full[32], rate) + 0.75*(interpolate(full[64], rate)-interpolate(full[32], rate))
	if got := interpolate(tab.NFs["UDR"].Points[56], rate); got < want-0.01 || got > want+0.01 {
		t.Errorf("column 56 at %v/s = %v, want %v", rate, got, want)
	}
	if best, gain, ok := tab.Best("UDR", 56, 16000); !ok || best != 32 || gain <= 0 {
		t.Errorf("UDR on 56: %d %v %v, want 32", best, gain, ok)
	}
	tab = realTable(t)
	tab.FitTo(16)
	if len(tab.NFs) != 0 {
		t.Errorf("16 CPUs: no column fits, want no NF left: %v", tab.NFs)
	}
}

func TestStepDown(t *testing.T) {
	tab := realTable(t)
	for _, c := range []struct {
		nf     string
		cur    int
		rate   float64
		target int
		ok     bool
	}{
		{"UDR", 128, 10500, 64, true},
		{"UDR", 128, 11800, 128, false}, // gain below 0.1 ms
		{"UDR", 128, 12500, 32, true},
		{"UDR", 32, 10500, 32, false}, // best is 64: never up
		{"UDM", 32, 9600, 32, false},
		{"AMF", 128, 12500, 128, false}, // no table
	} {
		target, ok, gain := StepDown(c.nf, c.cur, c.rate, tab, procCfg)
		if target != c.target || ok != c.ok {
			t.Errorf("StepDown(%s, %d, %.0f) = %d %v (gain %.2f), want %d %v", c.nf, c.cur, c.rate, target, ok, gain, c.target, c.ok)
		}
	}
}

func instCfg() InstanceConfig {
	return InstanceConfig{
		Enabled: true, Max: 2, Allow: map[string]bool{"AMF": true, "UDM": true, "UDR": true, "AUSF": true},
		SchedWaitThreshold: PerNF{"default": 6}, CPUHeadroomMin: 0.2,
		ScaleOut: ScaleOutConfig{E2EFactor: 1.5, Windows: 3, MinEvents: 100, ImbalanceFactor: 0.8},
		ScaleIn:  ScaleInConfig{E2EFactor: 1.2, SchedWaitFactor: 0.6, HoldS: 5, MinEvents: 100, CooldownS: 30},
	}
}

func svc(nf string, replicas int, waits ...float64) ServiceWindow {
	return ServiceWindow{NF: nf, Replicas: replicas, SchedWait: waits, Complete: true}
}

func TestScaleOut(t *testing.T) {
	slow := EventWindow{Done: 300, LatencyMs: 300 * 50, BaselineMs: 29.5}
	busy := []ServiceWindow{svc("AMF", 1, 8.2), svc("UDR", 1, 7.6), svc("UDM", 1, 7.0), svc("AUSF", 1, 2.3)}
	for _, c := range []struct {
		name   string
		e2e    EventWindow
		tuned  bool
		cpu    float64
		svcs   []ServiceWindow
		mutate func(*InstanceConfig)
		action Action
		nf     string
	}{
		{"most overloaded first", slow, true, 0.4, busy, nil, ScaleOut, "AMF"},
		{"next one when the first is at max", slow, true, 0.4, append([]ServiceWindow{svc("AMF", 2, 9, 9)}, busy[1:]...), nil, ScaleOut, "UDR"},
		{"next one when the first is not allowed", slow, true, 0.4, busy, func(c *InstanceConfig) { c.Allow["AMF"] = false }, ScaleOut, "UDR"},
		{"per-NF threshold", slow, true, 0.4, busy, func(c *InstanceConfig) { c.SchedWaitThreshold = PerNF{"default": 6, "UDM": 1} }, ScaleOut, "UDM"},
		{"latency fine", EventWindow{300, 300 * 44, 29.5}, true, 0.4, busy, nil, None, ""},
		{"too few events", EventWindow{99, 99 * 80, 29.5}, true, 0.4, busy, nil, None, ""},
		{"HTTP or GOMAXPROCS still moving", slow, false, 0.4, busy, nil, None, ""},
		{"no CPU left", slow, true, 0.2, busy, nil, Alert, "AMF"},
		{"all at max", slow, true, 0.4, []ServiceWindow{svc("UDR", 2, 9, 9)}, nil, Alert, ""},
		{"one busy instance, one idle", slow, true, 0.4, []ServiceWindow{svc("UDR", 2, 9, 0)}, nil, Alert, ""},
		{"one instance just over, mean just under", slow, true, 0.4, []ServiceWindow{svc("UDR", 2, 6.5, 5)}, nil, None, ""},
		{"nobody over", slow, true, 0.4, []ServiceWindow{svc("UDR", 1, 3)}, nil, Alert, ""},
		{"data missing", slow, true, 0.4, []ServiceWindow{{NF: "UDR", Replicas: 1, SchedWait: []float64{9}}}, nil, None, ""},
		{"disabled", slow, true, 0.4, busy, func(c *InstanceConfig) { c.Enabled = false }, None, ""},
	} {
		cfg := instCfg()
		if c.mutate != nil {
			c.mutate(&cfg)
		}
		v := DecideScaleOut(c.e2e, c.tuned, c.cpu, c.svcs, cfg)
		if v.Action != c.action || v.NF != c.nf {
			t.Errorf("%s: got %d %q (%s), want %d %q", c.name, v.Action, v.NF, v.Reason, c.action, c.nf)
		}
		if v.Action != None && v.Reason == "" {
			t.Errorf("%s: no reason given", c.name)
		}
	}
}

func TestScaleIn(t *testing.T) {
	cfg, t0 := instCfg(), time.Unix(1000, 0)
	idle := EventWindow{BaselineMs: 29.5}
	// first returns after how many 100 ms rounds an instance is removed, -1 = not within 10 s.
	first := func(s ServiceWindow, e2e EventWindow, since time.Duration, breakAt int) int {
		st := &ScaleInState{}
		for i := 0; i <= 100; i++ {
			w := s
			if i == breakAt {
				w.SchedWait = []float64{9, 9}
			}
			if ok, _ := DecideScaleIn(st, w, e2e, since, t0.Add(time.Duration(i)*100*time.Millisecond), cfg); ok {
				return i
			}
		}
		return -1
	}
	if n := first(svc("UDR", 2, 1.5, 2), idle, time.Minute, -1); n != 50 {
		t.Errorf("removed after %d rounds, want 50 (5 s)", n)
	}
	if n := first(svc("UDR", 2, 1.5, 2), idle, time.Minute, 30); n != 81 {
		t.Errorf("a break at 3 s must restart the 5 s: removed after %d rounds, want 81", n)
	}
	for name, n := range map[string]int{
		"remaining instance would get 7": first(svc("UDR", 2, 3.5, 3.5), idle, time.Minute, -1),
		"one instance":                   first(svc("UDR", 1, 0), idle, time.Minute, -1),
		"cooldown":                       first(svc("UDR", 2, 0, 0), idle, 30*time.Second, -1),
		"latency above 1.2 x baseline":   first(svc("UDR", 2, 0, 0), EventWindow{100, 100 * 36, 29.5}, time.Minute, -1),
		"second instance not seen yet":   first(ServiceWindow{NF: "UDR", Replicas: 2, SchedWait: []float64{0}, Complete: true}, idle, time.Minute, -1),
	} {
		if n != -1 {
			t.Errorf("%s: removed after %d rounds", name, n)
		}
	}
}

// ---- [GCT 1218] gctuner ------------------------------------------------------

func TestGCBudgetsFollowTheHeaps(t *testing.T) {
	const gib = 1 << 30
	cfg := GCTunerConfig{MemRatio: 0.7, ReserveRatio: 0.5}
	total := cfg.Total(256 * gib)
	mem := uint64(256 * gib)
	if want := uint64(float64(mem) * 0.2); total < want-1 || total > want+1 {
		t.Fatalf("total %d, want %d", total, want)
	}
	heaps := []uint64{1 * gib, 128 << 20, 0} // AMF, UDM, a process without a GC yet
	b := GCBudgets(total, heaps)
	var sum uint64
	for _, v := range b {
		sum += v
	}
	if sum > total || total-sum > 3 {
		t.Errorf("budgets add up to %d, total is %d", sum, total)
	}
	// Same budget / heap for everybody, the third counted as 4 MiB.
	for i, h := range []uint64{1 * gib, 128 << 20, MinHeapBytes} {
		if r := float64(b[i]) / float64(h); math.Abs(r-float64(b[0])/float64(gib)) > 1e-6 {
			t.Errorf("instance %d: budget/heap %.4f, instance 0 %.4f", i, r, float64(b[0])/float64(gib))
		}
	}
}

func TestExpectGOGC(t *testing.T) {
	for _, c := range []struct {
		budget, heap uint64
		want         int
	}{
		{300 << 20, 100 << 20, 200},
		{10 << 30, 100 << 20, 500}, // the maximum
		{120 << 20, 100 << 20, 50}, // 20, below the minimum
		{100 << 20, 100 << 20, 50}, // the heap is at the budget
		{12 << 20, 0, 200},         // no GC yet: 4 MiB
	} {
		if got := ExpectGOGC(c.budget, c.heap, 50, 500); got != c.want {
			t.Errorf("budget %d heap %d: %d, want %d", c.budget, c.heap, got, c.want)
		}
	}
}
