package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"tycustom.local/autoscaler/policy"
)

const windowMs = 100

// fakeNF answers like the agent inside an NF. step lets it do 100 ms of work.
type fakeNF struct {
	mu  sync.Mutex
	srv *httptest.Server
	m   agentMetrics
	// work per window
	reqs      int64
	schedWait float64            // goroutines waiting for a P
	cores     float64            // CPU cores in use
	waitUs    map[string]float64 // mean lock wait per target, with 100 requests each
	regs      int64
	regMs     float64

	delay    time.Duration // before answering metrics
	retiring bool
	commands int

	// [GCT 1218] gctuner; only for an agent made with withGC
	gcOffs   int // commands that switched the tuner off
	forcedGC int
}

// withGC makes f an agent with a gctuner (built from 12-18 on) that has
// already been configured once, as after a restart of the controller.
func (f *fakeNF) withGC(heapMB uint64, blocked string) *fakeNF {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m.GCTuner = &agentGCTuner{Blocked: blocked}
	f.m.GOGC, f.m.StartGOGC, f.m.HeapLiveBytes = 100, 100, heapMB<<20
	if blocked == "GOGC=off" {
		f.m.GOGC, f.m.StartGOGC = -1, -1
	}
	f.m.LastDecision.ID = 1
	return f
}

func (f *fakeNF) tunerNow() agentGCTuner {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.m.GCTuner == nil {
		return agentGCTuner{}
	}
	return *f.m.GCTuner
}

// gcCommand does what the agent's gctuner does; false = refused.
func (f *fakeNF) gcCommand(w http.ResponseWriter, c agentCommand) bool {
	if c.GCTuner == nil {
		return true
	}
	t := f.m.GCTuner
	switch {
	case t == nil: // an agent from before 12-18 does not know the field
		http.Error(w, "unknown field gctuner", http.StatusBadRequest)
		return false
	case c.GCTuner.Enabled && t.Blocked != "":
		http.Error(w, "blocked", http.StatusConflict)
		return false
	case c.GCTuner.Enabled:
		g := c.GCTuner
		f.m.GCTuner = &agentGCTuner{Enabled: true, BudgetBytes: g.BudgetBytes, MaxGOGC: g.MaxGOGC, MinGOGC: g.MinGOGC}
		f.m.GOGC = policy.ExpectGOGC(g.BudgetBytes, f.m.HeapLiveBytes, g.MinGOGC, g.MaxGOGC)
	default:
		f.gcOffs++
		f.m.GCTuner = &agentGCTuner{Blocked: t.Blocked}
		f.m.GOGC = f.m.StartGOGC
	}
	return true
}

func newFakeNF(t *testing.T, nf string, procs int) *fakeNF {
	f := &fakeNF{waitUs: map[string]float64{}}
	f.m.NF, f.m.BootID, f.m.GOMAXPROCS, f.m.HTTP = nf, "boot-1", procs, map[string]agentPeer{}
	f.m.Event = map[string]struct {
		Started   int64   `json:"started"`
		Done      int64   `json:"done"`
		LatencyNs int64   `json:"latency_ns"`
		Buckets   []int64 `json:"buckets"`
	}{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /agent/v1/metrics", func(w http.ResponseWriter, r *http.Request) {
		recv := stamp(time.Now())
		f.mu.Lock()
		d := f.delay
		m := f.m
		m.Recv, m.Done = recv, stamp(time.Now())
		raw, _ := json.Marshal(m)
		f.mu.Unlock()
		time.Sleep(d)
		w.Write(raw)
	})
	mux.HandleFunc("POST /agent/v1/config", func(w http.ResponseWriter, r *http.Request) {
		var c agentCommand
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		f.mu.Lock()
		defer f.mu.Unlock()
		if err := dec.Decode(&c); err != nil || c.BootID != f.m.BootID || c.DecisionID < f.m.LastDecision.ID {
			http.Error(w, fmt.Sprintf("refused: %v %+v", err, c), http.StatusConflict)
			return
		}
		if !f.gcCommand(w, c) {
			return
		}
		f.commands++
		f.m.LastDecision.ID = c.DecisionID
		if c.GOMAXPROCS != nil {
			f.m.GOMAXPROCS = *c.GOMAXPROCS
		}
		for host, n := range c.HTTPConns {
			p := f.m.HTTP[host]
			p.Conns = n
			f.m.HTTP[host] = p
		}
		if c.Retiring != nil {
			f.retiring = *c.Retiring
		}
		now := stamp(time.Now())
		reply := agentReply{Recv: now, Done: now, GOGC: f.m.GOGC, StartGOGC: f.m.StartGOGC}
		if f.m.GCTuner != nil {
			t := *f.m.GCTuner
			reply.GCTuner = &t
		}
		if c.ForceGC {
			f.forcedGC++
			ms := 0.0 // a GC too short for the clock still counts
			reply.GCMs = &ms
		}
		json.NewEncoder(w).Encode(reply)
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeNF) step() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m.UptimeNs += windowMs * 1e6
	f.m.ReqCount += f.reqs
	f.m.SchedTotalSec += f.schedWait * windowMs / 1e3 / schedTrackingPeriod
	f.m.CPUSec += f.cores * windowMs / 1e3
	for host, us := range f.waitUs {
		p := f.m.HTTP[host]
		p.Conns = max(p.Conns, 1)
		p.ReqCount += 100
		p.WaitlockNs += int64(us * 1e3 * 100)
		f.m.HTTP[host] = p
	}
	e := f.m.Event[eventName]
	e.Done += f.regs
	e.LatencyNs += int64(float64(f.regs) * f.regMs * 1e6)
	f.m.Event[eventName] = e
}

func (f *fakeNF) get() (procs int, conns map[string]int, commands int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	conns = map[string]int{}
	for host, p := range f.m.HTTP {
		conns[host] = p.Conns
	}
	return f.m.GOMAXPROCS, conns, f.commands
}

// world is a fake cluster full of fake NFs plus the controller under test.
type world struct {
	t     *testing.T
	mu    sync.Mutex
	pods  map[string]*pod // by name
	nfs   map[string]*fakeNF
	want  map[string]int
	first string // pod to delete first
	made  int
	fail  error // returned by scale

	dir   string
	clock time.Time
	cfg   *config
	table *policy.Table
	c     *controller
}

func newWorld(t *testing.T, mutate func(*config)) *world {
	cfg, table, err := loadConfig("../config/autoscaler.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Mode = "act"
	// [GCT 1218] The tests from before gctuner count commands and log lines: they
	// run without it. The gctuner tests switch it on.
	cfg.GCTuner.Enabled = false
	if mutate != nil {
		mutate(cfg)
	}
	// Not t.TempDir: the log files stay open, and Windows cannot delete those.
	dir, err := os.MkdirTemp("", "autoscaler")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	w := &world{t: t, pods: map[string]*pod{}, nfs: map[string]*fakeNF{}, want: map[string]int{}, dir: dir, clock: time.Unix(1_800_000_000, 0), cfg: cfg, table: table}
	w.startController()
	return w
}

func (w *world) startController() {
	dec, err1 := openJSONLog(filepath.Join(w.dir, "decisions"))
	sam, err2 := openJSONLog(filepath.Join(w.dir, "samples"))
	if err1 != nil || err2 != nil {
		w.t.Fatal(err1, err2)
	}
	w.c = newController(w.cfg, w.table, w, dec, sam)
	w.c.agentURL = func(p pod) string { return w.nfs[p.Name].srv.URL }
	w.c.now = func() time.Time { w.mu.Lock(); defer w.mu.Unlock(); return w.clock }
	w.c.cpu.path = filepath.Join(w.dir, "stat")
	w.cpu(60)
	w.c.cpu.free()
	w.c.gc.memTotal = 256 << 30 // [GCT 1218] main reads /proc/meminfo
}

// cpu lets the machine run for 100 ticks of which idle are idle.
func (w *world) cpu(idle int) {
	old := []int{0, 0}
	if b, err := os.ReadFile(w.c.cpu.path); err == nil {
		fmt.Sscanf(string(b), "cpu %d 0 0 %d", &old[0], &old[1])
	}
	os.WriteFile(w.c.cpu.path, fmt.Appendf(nil, "cpu %d 0 0 %d 0 0 0 0 0 0\n", old[0]+100-idle, old[1]+idle), 0o644)
}

// add creates a ready instance.
func (w *world) add(nf string, procs int) *fakeNF {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.addLocked(nf, procs, true)
}

func (w *world) addLocked(nf string, procs int, ready bool) *fakeNF {
	w.made++
	name := fmt.Sprintf("%s-%d", deployment(nf), w.made)
	w.pods[name] = &pod{NF: nf, Name: name, Ready: ready, Created: w.clock.Add(time.Duration(w.made) * time.Millisecond)}
	w.nfs[name] = newFakeNF(w.t, nf, procs)
	w.want[nf] = max(w.want[nf], 1)
	return w.nfs[name]
}

func (w *world) snapshot(context.Context) (*snapshot, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := &snapshot{Replicas: map[string]int{}}
	for _, p := range w.pods {
		s.Pods = append(s.Pods, *p)
	}
	for nf, n := range w.want {
		s.Replicas[nf] = n
	}
	return s, nil
}

func (w *world) scale(_ context.Context, nf string, n int) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fail != nil {
		return w.fail
	}
	w.want[nf] = n
	for w.countLocked(nf) < n {
		w.addLocked(nf, 99, false)
	}
	for w.countLocked(nf) > n {
		victim := w.first
		if p := w.pods[victim]; p == nil || p.NF != nf {
			for name, p := range w.pods {
				if p.NF == nf {
					victim = name
				}
			}
		}
		delete(w.pods, victim)
	}
	return nil
}

func (w *world) deleteFirst(_ context.Context, name string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.first = name
	return nil
}

func (w *world) countLocked(nf string) (n int) {
	for _, p := range w.pods {
		if p.NF == nf {
			n++
		}
	}
	return n
}

func (w *world) count(nf string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.countLocked(nf)
}

func (w *world) allReady() {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, p := range w.pods {
		p.Ready = true
	}
}

// rounds lets 100 ms pass n times. After every round it waits until commands and
// scale requests sent by it have arrived, which in reality takes well below one
// window.
func (w *world) rounds(n int) {
	for range n {
		w.mu.Lock()
		w.clock = w.clock.Add(windowMs * time.Millisecond)
		nfs := []*fakeNF{}
		for name := range w.pods {
			nfs = append(nfs, w.nfs[name])
		}
		w.mu.Unlock()
		for _, f := range nfs {
			f.step()
		}
		w.cpu(40)
		s, _ := w.snapshot(context.Background())
		w.c.latest.Store(s)
		w.c.round(context.Background())
		time.Sleep(6 * time.Millisecond)
	}
}

// log returns the decision log so far, without the "initial" lines.
func (w *world) log() []decision {
	w.c.decisions.flush()
	raw, err := os.ReadFile(filepath.Join(w.dir, "decisions"))
	if err != nil {
		w.t.Fatal(err)
	}
	var ds []decision
	for line := range strings.Lines(string(raw)) {
		var d decision
		if err := json.Unmarshal([]byte(line), &d); err != nil {
			w.t.Fatalf("%v in %q", err, line)
		}
		if d.Type != "initial" {
			ds = append(ds, d)
		}
	}
	return ds
}

// samples returns the lines of autoscaler_samples.txt so far, of every type.
func (w *world) samples() []instanceLine {
	w.c.samples.flush()
	raw, err := os.ReadFile(filepath.Join(w.dir, "samples"))
	if err != nil {
		w.t.Fatal(err)
	}
	var ls []instanceLine
	for line := range strings.Lines(string(raw)) {
		var l instanceLine
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			w.t.Fatalf("%v in %q", err, line)
		}
		ls = append(ls, l)
	}
	return ls
}

func (w *world) summary() string {
	var s []string
	for _, d := range w.log() {
		s = append(s, fmt.Sprintf("%s:%s:%d->%d", d.NF, d.Type, d.From, d.To))
	}
	return strings.Join(s, " ")
}

const udrHost = "free5gc-udr-sbi:8000"

func TestNewProcessGetsInitialValues(t *testing.T) {
	w := newWorld(t, nil)
	amf, udr, udm := w.add("AMF", 1), w.add("UDR", 1), w.add("UDM", 1)
	udm.m.HTTP[udrHost] = agentPeer{Conns: 5}
	w.rounds(1)
	for nf, f := range map[*fakeNF]int{amf: 128, udr: 128, udm: 128} {
		if procs, _, n := nf.get(); procs != f || n != 1 {
			t.Errorf("%s: GOMAXPROCS %d after %d commands, want %d after 1", nf.m.NF, procs, n, f)
		}
	}
	if _, conns, _ := udm.get(); conns[udrHost] != 1 {
		t.Errorf("connections: %v", conns)
	}
	w.rounds(5)
	if _, _, n := udm.get(); n != 1 {
		t.Errorf("configured %d times", n)
	}
	// The process restarts: everything is back at its own defaults.
	udm.mu.Lock()
	udm.m.BootID, udm.m.LastDecision.ID, udm.m.GOMAXPROCS, udm.m.UptimeNs = "boot-2", 0, 7, 0
	udm.mu.Unlock()
	w.rounds(1)
	if procs, _, _ := udm.get(); procs != 128 {
		t.Errorf("after a restart: GOMAXPROCS %d", procs)
	}
}

// A node with 56 logical CPUs: every NF starts with 56 instead of 128, reset
// goes back to 56, and the UDR can still be brought down from there.
func TestFewerCPUsThanInitial(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Proc.MinGainMsPerUE["UDR"] = 0.5 })
	w.cfg.fitToNode(w.table, 56)
	nfs := map[string]*fakeNF{"AMF": w.add("AMF", 128), "UDR": w.add("UDR", 128), "UDM": w.add("UDM", 32)}
	want := map[string]int{"AMF": 56, "UDR": 56, "UDM": 56}
	w.rounds(3)
	for nf, f := range nfs {
		if procs, _, _ := f.get(); procs != want[nf] {
			t.Errorf("%s starts with %d, want %d", nf, procs, want[nf])
		}
	}
	nfs["UDR"].reqs = 1600 // 16.0k/s
	w.rounds(15)
	if procs, _, _ := nfs["UDR"].get(); procs != 32 {
		t.Errorf("UDR at 16000 requests/s runs with %d, want 32", procs)
	}
	rep := w.c.reset(context.Background())
	if !rep.OK {
		t.Errorf("reset: %+v", rep)
	}
	for _, r := range rep.NFs {
		if r.GOMAXPROCS != want[r.NF] {
			t.Errorf("after the reset %s has %d, want %d", r.NF, r.GOMAXPROCS, want[r.NF])
		}
	}
}

func TestConnectionsRampAndAreLogged(t *testing.T) {
	w := newWorld(t, nil)
	udm := w.add("UDM", 32)
	udm.waitUs[udrHost], udm.waitUs["free5gc-nrf-sbi:8000"] = 50, 1
	w.rounds(1 + 20) // the first reading gives no window yet
	if _, conns, _ := udm.get(); conns[udrHost] != 8 || conns["free5gc-nrf-sbi:8000"] != 1 {
		t.Fatalf("after 2.0 s: %v, want 8 to the UDR and 1 to the NRF", conns)
	}
	w.rounds(10)
	if _, conns, _ := udm.get(); conns[udrHost] != 8 {
		t.Fatalf("went past the maximum: %v", conns)
	}
	ds := w.log()
	if len(ds) != 7 {
		t.Fatalf("%d lines, want 7: %s", len(ds), w.summary())
	}
	for i, d := range ds {
		if d.NF != "UDM" || d.Type != "http_conn" || d.Target != udrHost || d.From != i+1 || d.To != i+2 || d.Result != "ok" ||
			d.TDecide == "" || d.TSend == "" || d.TRecv == "" || d.TDone == "" || d.TReply == "" || !strings.Contains(d.Reason, "50.0us") {
			t.Errorf("line %d: %+v", i, d)
		}
		if i > 0 && d.ID <= ds[i-1].ID {
			t.Errorf("ids do not grow: %d after %d", d.ID, ds[i-1].ID)
		}
	}
	// Every change of an instance finds, by round and pod, the reading it was
	// decided from, and was decided between the answer and the end of its rules.
	readings := map[[2]string]instanceLine{}
	for _, l := range w.samples() {
		if l.Type == "instance" {
			readings[[2]string{fmt.Sprint(l.Round), l.Pod}] = l
		}
	}
	for _, d := range ds {
		l, ok := readings[[2]string{fmt.Sprint(d.Round), d.Pod}]
		if !ok || d.Round == 0 {
			t.Errorf("no reading of %s in round %d", d.Pod, d.Round)
			continue
		}
		at := func(s string) time.Time { v, _ := time.Parse(time.RFC3339Nano, s); return v }
		if at(d.TDecide).Before(at(l.TReply)) || at(l.T).Before(at(d.TDecide)) {
			t.Errorf("round %d: answer %s, decided %s, rules done %s", d.Round, l.TReply, d.TDecide, l.T)
		}
	}

	// A restarted controller must leave the tuned values alone, and its commands
	// must not look older than the previous ones.
	w.startController()
	w.rounds(3)
	if _, conns, n := udm.get(); conns[udrHost] != 8 || n != 1+7 {
		t.Errorf("after a controller restart: %v, %d commands", conns, n)
	}
}

func TestGOMAXPROCSFollowsTheTable(t *testing.T) {
	w := newWorld(t, nil)
	udr, udm := w.add("UDR", 128), w.add("UDM", 128)
	udr.reqs, udm.reqs = 1600, 1100 // 16.0k/s; 11.0k/s, where 32 gains the UDM only ~0.5 ms per UE
	w.rounds(1 + 9)
	if procs, _, _ := udr.get(); procs != 128 {
		t.Fatal("changed before the second look at the table")
	}
	w.rounds(1)
	if procs, _, _ := udr.get(); procs != 32 {
		t.Fatalf("UDR runs with %d", procs)
	}
	w.rounds(30)
	if s := w.summary(); s != "UDR:gomaxprocs:128->32" {
		t.Errorf("decisions: %s", s)
	}
}

// Every pod has its own CPU usage, also two pods of the same NF, and a window
// that was missed is spread over the longer time, not lost.
func TestCPUUsagePerPod(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Proc.Initial["UDM"] = 32 })
	a, b := w.add("UDM", 32), w.add("UDM", 32)
	w.want["UDM"] = 2
	a.cores, b.cores = 8, 2
	w.rounds(4)
	b.mu.Lock()
	b.delay = 200 * time.Millisecond // no answer in this round
	b.mu.Unlock()
	w.rounds(1)
	b.mu.Lock()
	b.delay = 0
	b.mu.Unlock()
	w.rounds(1)
	want := map[string]float64{"free5gc-udm-1": 8, "free5gc-udm-2": 2}
	for name, cores := range want {
		in := w.c.instances[name]
		if got := in.cpuCores(3); math.Abs(got-cores) > 1e-6 {
			t.Errorf("%s: %v cores, want %v", name, got, cores)
		}
		if got := in.cpuUtil(3); math.Abs(got-cores/32) > 1e-6 {
			t.Errorf("%s: utilization %v, want %v", name, got, cores/32)
		}
	}

	w.c.samples.flush()
	raw, err := os.ReadFile(filepath.Join(w.dir, "samples"))
	if err != nil {
		t.Fatal(err)
	}
	lines, failed := map[string]int{}, map[string]int{}
	read := map[[2]any]bool{} // pod, round
	var failedRound int64
	for line := range strings.Lines(string(raw)) {
		var l instanceLine
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatal(err)
		}
		if l.Type == "fetch_error" {
			var e fetchErrorLine
			json.Unmarshal([]byte(line), &e)
			if e.TSend == "" || e.TReply == "" || e.Error == "" || e.Round == 0 {
				t.Errorf("fetch_error without its round, times or error: %s", line)
			}
			failed[e.Pod]++
			failedRound = e.Round
		}
		if l.Type != "instance" {
			continue
		}
		lines[l.Pod]++
		read[[2]any{l.Pod, l.Round}] = true
		if l.CPUCores != want[l.Pod] || l.CPUUtil != want[l.Pod]/32 {
			t.Errorf("%+v", l)
		}
		// The four times of the reading, in order where they come from one clock.
		var ts [4]time.Time
		for i, s := range []string{l.TSend, l.TRecv, l.TDone, l.TReply} {
			if ts[i], err = time.Parse(time.RFC3339Nano, s); err != nil {
				t.Fatalf("time %d of the reading: %q", i+1, s)
			}
		}
		if ts[2].Before(ts[1]) || ts[3].Before(ts[0]) {
			t.Errorf("times out of order: %s", line)
		}
	}
	if lines["free5gc-udm-1"] != 5 || lines["free5gc-udm-2"] != 4 {
		t.Errorf("lines per pod: %v, want 5 and 4", lines)
	}
	if len(failed) != 1 || failed["free5gc-udm-2"] != 1 {
		t.Errorf("fetch_error lines: %v, want one for free5gc-udm-2", failed)
	}
	if !read[[2]any{"free5gc-udm-1", failedRound}] || read[[2]any{"free5gc-udm-2", failedRound}] {
		t.Errorf("round %d of the fetch_error: udm-1 read %v, udm-2 read %v, want true and false",
			failedRound, read[[2]any{"free5gc-udm-1", failedRound}], read[[2]any{"free5gc-udm-2", failedRound}])
	}
}

func TestObserveOnlyLogs(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Mode = "observe" })
	amf, udr := w.add("AMF", 128), w.add("UDR", 128)
	udr.reqs, udr.waitUs["x:1"] = 1600, 50
	amf.regs, amf.regMs, amf.schedWait = 140, 60, 9
	w.rounds(40)
	for _, f := range []*fakeNF{amf, udr} {
		if procs, _, n := f.get(); procs != 128 || n != 0 {
			t.Errorf("%s was changed: %d, %d commands", f.m.NF, procs, n)
		}
	}
	if w.count("AMF") != 1 {
		t.Error("an instance was added")
	}
	seen := map[string]bool{}
	for _, d := range w.log() {
		seen[d.Type] = true
		if d.Result != "observe" || d.TSend != "" {
			t.Errorf("%+v", d)
		}
	}
	if !seen["http_conn"] || !seen["gomaxprocs"] {
		t.Errorf("nothing decided: %v", seen)
	}
}

// slowCore builds AMF, UDM, UDR and AUSF under the RQ1400 load of the plan's
// table: registrations take 60 ms and the waits are 8.2 / 7.0 / 7.6 / 2.3.
func slowCore(w *world, udrProcs int) (amf, udm, udr, ausf *fakeNF) {
	amf, udm, udr, ausf = w.add("AMF", 128), w.add("UDM", 32), w.add("UDR", udrProcs), w.add("AUSF", 32)
	amf.regs, amf.regMs = 140, 60
	amf.schedWait, udm.schedWait, udr.schedWait, ausf.schedWait = 8.2, 7.0, 7.6, 2.3
	return
}

func TestScaleOutOneAtATimeMostOverloadedFirst(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Proc.Initial["UDR"] = 32 })
	slowCore(w, 32)
	w.rounds(12)
	if s := w.summary(); s != "AMF:scale_out:1->2" {
		t.Fatalf("first: %s", s)
	}
	w.rounds(20)
	if w.count("AMF") != 2 || w.count("UDR") != 1 {
		t.Fatal("the next instance was added before the first one was ready")
	}
	w.allReady()
	w.rounds(10)
	if s := w.summary(); s != "AMF:scale_out:1->2 AMF:pod_ready:0->0 UDR:scale_out:1->2" {
		t.Fatalf("second: %s", s)
	}
	w.allReady()
	w.rounds(10)
	w.allReady()
	w.rounds(30)
	want := "AMF:scale_out:1->2 AMF:pod_ready:0->0 UDR:scale_out:1->2 UDR:pod_ready:0->0 UDM:scale_out:1->2 UDM:pod_ready:0->0"
	if s := w.summary(); !strings.HasPrefix(s, want) || strings.Count(s, "scale_out") != 3 || w.count("AUSF") != 1 {
		t.Fatalf("all: %s", s)
	}
	// The new instances get no request, so the mean is halved and only an alert remains.
	last := w.log()[len(w.log())-1]
	if last.Type != "alert" || !strings.Contains(last.Reason, "uneven") {
		t.Errorf("last line: %+v", last)
	}
	// New pods start with the initial values, not with whatever they booted with.
	for name, p := range w.pods {
		if procs, _, _ := w.nfs[name].get(); p.NF == "UDM" && procs != int(w.cfg.Proc.Initial.Get("UDM")) {
			t.Errorf("%s runs with %d", name, procs)
		}
	}
}

func TestWithoutWaitingForReady(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Proc.Initial["UDR"] = 32; c.Instance.ScaleOut.WaitPodReady = false })
	slowCore(w, 32)
	w.rounds(40)
	if w.count("AMF") != 2 || w.count("UDR") != 2 || w.count("UDM") != 2 || w.count("AUSF") != 1 {
		t.Errorf("%s", w.summary())
	}
	if n := strings.Count(w.summary(), "scale_out"); n != 3 {
		t.Errorf("%d scale-outs: %s", n, w.summary())
	}
}

func TestStepDownBeforeScaleOut(t *testing.T) {
	w := newWorld(t, func(c *config) { c.Instance.Allow["AMF"] = false })
	_, _, udr, _ := slowCore(w, 128)
	udr.reqs = 1250 // 12.5k/s: 32 is better by 0.28 ms, below the 1 ms of the normal rule
	w.rounds(6)     // all instances have looked at the table once after the 5th window
	if s := w.summary(); s != "UDR:gomaxprocs:128->32" {
		t.Fatalf("first: %s", s)
	}
	if d := w.log()[0]; !strings.HasPrefix(d.Reason, "before adding an instance") {
		t.Errorf("%+v", d)
	}
	if w.count("UDR") != 1 {
		t.Fatal("an instance was added as well")
	}
	w.rounds(3)
	if w.count("UDR") != 1 {
		t.Fatal("did not wait for 3 new windows")
	}
	w.rounds(1)
	if s := w.summary(); s != "UDR:gomaxprocs:128->32 UDR:scale_out:1->2" {
		t.Fatalf("still overloaded: %s", s)
	}
}

func TestNoScaleOutWhileConnectionsGrow(t *testing.T) {
	w := newWorld(t, nil)
	_, udm, _, _ := slowCore(w, 32)
	udm.waitUs[udrHost] = 50
	w.rounds(20)
	if s := w.summary(); strings.Contains(s, "scale_out") {
		t.Fatalf("added an instance during the ramp: %s", s)
	}
	w.rounds(5)
	if s := w.summary(); !strings.Contains(s, "AMF:scale_out") {
		t.Fatalf("nothing added after the ramp: %s", s)
	}
}

func TestScaleRequestFails(t *testing.T) {
	w := newWorld(t, nil)
	slowCore(w, 32)
	w.fail = fmt.Errorf("forbidden")
	w.rounds(12)
	ds := w.log()
	if len(ds) == 0 || ds[0].Type != "scale_out" || ds[0].Result != "forbidden" {
		t.Fatalf("%+v", ds)
	}
	w.mu.Lock()
	w.fail = nil
	w.mu.Unlock()
	w.rounds(8)
	if w.count("AMF") != 2 {
		t.Errorf("not tried again: %s", w.summary())
	}
}

func TestScaleInRemovesTheNewestAndTellsIt(t *testing.T) {
	w := newWorld(t, nil)
	amf := w.add("AMF", 128)
	amf.regs, amf.regMs = 20, 29
	old, fresh := w.add("NRF", 32), w.add("NRF", 32)
	gnb := w.add("AMF", 128)
	gnb.m.NGAPConns = 3
	w.want["NRF"], w.want["AMF"] = 2, 2
	w.rounds(52)
	if w.count("NRF") != 2 {
		t.Fatal("removed before the conditions held for 5 s")
	}
	w.rounds(8)
	if w.count("NRF") != 1 || !fresh.retiring || old.retiring {
		t.Fatalf("NRF pods %d, newest told %v, oldest told %v: %s", w.count("NRF"), fresh.retiring, old.retiring, w.summary())
	}
	w.rounds(80)
	if w.count("AMF") != 2 {
		t.Error("an AMF with gNBs attached was removed")
	}
	if s := w.summary(); s != "NRF:scale_in:2->1" {
		t.Errorf("decisions: %s", s)
	}
}

func TestSlowInstanceDoesNotHoldUpTheOthers(t *testing.T) {
	w := newWorld(t, nil)
	udm, udr := w.add("UDM", 32), w.add("UDR", 32)
	udm.waitUs[udrHost] = 50
	w.rounds(1)
	udr.mu.Lock()
	udr.delay = 400 * time.Millisecond
	udr.mu.Unlock()
	begin := time.Now()
	w.rounds(5)
	if d := time.Since(begin) / 5; d > 200*time.Millisecond {
		t.Errorf("a round took %v with one instance that does not answer in time", d)
	}
	if _, conns, _ := udm.get(); conns[udrHost] < 2 {
		t.Errorf("the other instance was not tuned: %v", conns)
	}
	// Nothing is lost: the next answer covers the gap with its real length.
	udr.mu.Lock()
	udr.delay = 0
	udr.mu.Unlock()
	w.rounds(1)
	for _, in := range w.c.instances {
		if last := in.windows[len(in.windows)-1]; in.NF == "UDR" && last.dt != 600*time.Millisecond {
			t.Errorf("window after the gap: %v, want 600ms", last.dt)
		}
	}
}

func TestReset(t *testing.T) {
	w := newWorld(t, nil)
	_, udm, udr, _ := slowCore(w, 128)
	udm.waitUs[udrHost], udr.reqs = 50, 1600
	w.rounds(32)
	w.allReady()
	w.rounds(4)
	if _, conns, _ := udm.get(); conns[udrHost] != 8 || w.count("AMF") != 2 {
		t.Fatalf("not where the test wants to start: %v, %s", conns, w.summary())
	}
	for _, f := range w.nfs { // the load is over
		f.mu.Lock()
		f.waitUs, f.reqs, f.regs, f.schedWait = map[string]float64{}, 0, 0, 0
		f.mu.Unlock()
	}
	reply := make(chan resetReport, 1)
	w.c.beginReset(context.Background(), reply)
	for range 200 {
		w.rounds(1)
		select {
		case rep := <-reply:
			if !rep.OK || len(rep.NFs) != 4 || rep.NFs[0].NF != "AMF" {
				t.Fatalf("%+v", rep)
			}
			for _, r := range rep.NFs {
				if r.Instances != 1 || r.GOMAXPROCS != int(w.cfg.Proc.Initial.Get(r.NF)) || !r.OK {
					t.Errorf("%+v", r)
				}
			}
			if rep.NFs[2].NF != "UDM" || rep.NFs[2].Conns[udrHost] != 1 {
				t.Errorf("%+v", rep.NFs[2])
			}
			if w.count("AMF") != 1 || w.c.services["AMF"].replicas > 1 {
				t.Error("AMF still has two instances")
			}
			ds := w.log()
			if d := ds[len(ds)-1]; d.Type != "reset" || d.Result != "ok" {
				t.Errorf("last line: %+v", d)
			}
			return
		default:
		}
	}
	t.Fatal("the reset never finished")
}

func TestKube(t *testing.T) {
	two := int32(2)
	mk := func(name string, ready corev1.ConditionStatus, deleted bool) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "free5gc"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}}}}
		if deleted {
			p.DeletionTimestamp, p.Finalizers = &metav1.Time{Time: time.Now()}, []string{"x"}
		}
		return p
	}
	api := fake.NewClientset(
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "free5gc-udr", Namespace: "free5gc"}, Spec: appsv1.DeploymentSpec{Replicas: &two}},
		&appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "free5gc-mongodb", Namespace: "free5gc"}, Spec: appsv1.DeploymentSpec{Replicas: &two}},
		mk("free5gc-udr-5d-a", corev1.ConditionTrue, false), mk("free5gc-udr-5d-b", corev1.ConditionFalse, false),
		mk("free5gc-udr-5d-c", corev1.ConditionTrue, true), mk("free5gc-mongodb-0", corev1.ConditionTrue, false), mk("free5gc-webui-1", corev1.ConditionTrue, false),
	)
	k, ctx := &kube{api: api, ns: "free5gc"}, context.Background()
	s, err := k.snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(s.Pods, func(a, b pod) int { return strings.Compare(a.Name, b.Name) })
	if len(s.Pods) != 2 || s.Pods[0].NF != "UDR" || !s.Pods[0].Ready || s.Pods[1].Ready || len(s.Replicas) != 1 || s.Replicas["UDR"] != 2 {
		t.Errorf("%+v", s)
	}
	if err := k.deleteFirst(ctx, "free5gc-udr-5d-a"); err != nil {
		t.Error(err)
	}
	if err := k.scale(ctx, "UDR", 1); err != nil {
		t.Error(err)
	}
	var scaled bool
	for _, a := range api.Actions() {
		scaled = scaled || a.Matches("patch", "deployments/scale")
	}
	if !scaled {
		t.Error("scale did not go through deployments/scale, the only thing the Role allows")
	}
}

func TestConfigErrors(t *testing.T) {
	raw, err := os.ReadFile("../config/autoscaler.yaml")
	if err != nil {
		t.Fatal(err)
	}
	table, _ := os.ReadFile("../config/gomaxprocs_table.json")
	for _, c := range []struct{ old, new, want string }{
		{"windows_over: 2", "window_over: 2", "window_over"},
		{"max: 8 ", "max: 17 ", "http_conn.max"},
		{"decide_interval_ms: 500", "decide_interval_ms: 450", "multiple"},
		{"initial: {default: 128}", "initial: {UDR: 48, default: 128}", "not a column"},
		{"initial: {default: 128}", "initial: {UDRR: 128, default: 128}", "unknown NF"},
		{"timeout_ms: 80", "timeout_ms: 100", "timeout_ms"},
		{"mode: act", "mode: on", "mode"},
		{"{default: 6}", "{UDM: 6}", "no default"},
		{"reserve_ratio: 0.35", "reserve_ratio: 0.7", "reserve_ratio"}, // [GCT 1218]
		{"min_gogc: 50", "min_gogc: 600", "min_gogc"},
		{"", "", ""},
	} {
		if !strings.Contains(string(raw), c.old) {
			t.Fatalf("the config file no longer contains %q", c.old)
		}
		dir := t.TempDir()
		path := filepath.Join(dir, "a.yaml")
		os.WriteFile(path, []byte(strings.Replace(string(raw), c.old, c.new, 1)), 0o644)
		os.WriteFile(filepath.Join(dir, "gomaxprocs_table.json"), table, 0o644)
		_, _, err := loadConfig(path)
		if (err == nil) != (c.want == "") || err != nil && !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q -> %q: %v", c.old, c.new, err)
		}
	}
}

// ---- [GCT 1218] gctuner --------------------------------------------------------

func gcWorld(t *testing.T, mutate func(*config)) *world {
	return newWorld(t, func(c *config) {
		c.GCTuner.Enabled = true
		if mutate != nil {
			mutate(c)
		}
	})
}

// gcLines returns the decision lines of one gctuner type.
func (w *world) gcLines(kind string) []decision {
	var out []decision
	for _, d := range w.log() {
		if d.Type == kind {
			out = append(out, d)
		}
	}
	return out
}

// The first round after a start already allocates, in proportion to the heaps,
// so every instance ends up with the same GOGC.
func TestGCTunerFirstRoundAllocates(t *testing.T) {
	w := gcWorld(t, nil)
	heaps := map[*fakeNF]uint64{w.add("AMF", 128).withGC(1024, ""): 1024, w.add("UDM", 128).withGC(128, ""): 128, w.add("UDR", 128).withGC(64, ""): 64}
	w.rounds(1)
	total := w.cfg.GCTuner.Total(w.c.gc.memTotal)
	if want := uint64(float64(w.c.gc.memTotal) * 0.35); total < want-1 || total > want+1 {
		t.Fatalf("total %d, want %d", total, want)
	}
	for f, heap := range heaps {
		tn := f.tunerNow()
		want := float64(total) * float64(heap) / (1024 + 128 + 64)
		if !tn.Enabled || tn.MaxGOGC != 500 || tn.MinGOGC != 50 || math.Abs(float64(tn.BudgetBytes)-want) > 2 {
			t.Errorf("%s: %+v, want a budget of %.0f", f.m.NF, tn, want)
		}
		if f.m.GOGC != 500 {
			t.Errorf("%s: GOGC %d, want 500", f.m.NF, f.m.GOGC)
		}
	}
	ds := w.gcLines("gctuner")
	if len(ds) != 3 {
		t.Fatalf("%d gctuner lines: %s", len(ds), w.summary())
	}
	for _, d := range ds {
		if !strings.HasPrefix(d.Reason, "start:") || !strings.Contains(d.Reason, "expect_gogc=500") || d.Round != 1 || d.Result != "ok" {
			t.Errorf("%+v", d)
		}
	}
	w.rounds(10)
	if n := len(w.gcLines("gctuner")); n != 3 {
		t.Errorf("%d gctuner lines after 10 more rounds, want still 3", n)
	}
	for _, l := range w.samples() {
		if l.Type == "instance" && l.Round == 11 && (l.GOGC != 500 || l.HeapMB == 0 || l.BudgetMB == 0) {
			t.Errorf("samples: %+v", l)
		}
	}
}

// A brand-new process gets its initial command first and its budget one round
// later, so the budget cannot overtake the initial command.
func TestGCTunerNewProcessWaitsForInitial(t *testing.T) {
	w := gcWorld(t, nil)
	udm := w.add("UDM", 7).withGC(100, "")
	udm.m.LastDecision.ID = 0
	w.rounds(1)
	if procs, _, n := udm.get(); procs != 128 || n != 1 || udm.tunerNow().Enabled {
		t.Fatalf("round 1: GOMAXPROCS %d, %d commands, tuner %+v", procs, n, udm.tunerNow())
	}
	w.rounds(1)
	if _, _, n := udm.get(); n != 2 || !udm.tunerNow().Enabled {
		t.Errorf("round 2: %d commands, tuner %+v", n, udm.tunerNow())
	}
}

func TestGCTunerAllocatesAgain(t *testing.T) {
	w := gcWorld(t, func(c *config) { c.GCTuner.AllocateIntervalS = 1 })
	amf, udm := w.add("AMF", 128).withGC(100, ""), w.add("UDM", 128).withGC(100, "")
	w.rounds(1)
	b0 := amf.tunerNow().BudgetBytes
	if b0 == 0 || udm.tunerNow().BudgetBytes != b0 {
		t.Fatalf("equal heaps, unequal budgets: %d %d", b0, udm.tunerNow().BudgetBytes)
	}
	// The AMF's heap grows for a moment: the largest reading counts.
	amf.mu.Lock()
	amf.m.HeapLiveBytes = 300 << 20
	amf.mu.Unlock()
	w.rounds(3)
	amf.mu.Lock()
	amf.m.HeapLiveBytes = 200 << 20
	amf.mu.Unlock()
	w.rounds(6)
	if amf.tunerNow().BudgetBytes != b0 {
		t.Fatal("allocated again before allocate_interval_s")
	}
	w.rounds(1) // 1 s after the first allocation
	if got := float64(amf.tunerNow().BudgetBytes) / float64(udm.tunerNow().BudgetBytes); math.Abs(got-3) > 1e-6 {
		t.Errorf("AMF/UDM budget %.3f, want 3 (largest heap 300 MB vs 100 MB)", got)
	}
	// Another instance, and a restarted process: allocated again at once.
	udr := w.add("UDR", 128).withGC(100, "")
	w.rounds(1)
	if !udr.tunerNow().Enabled {
		t.Error("the new instance got no budget")
	}
	udm.mu.Lock()
	udm.m.BootID, udm.m.LastDecision.ID, udm.m.GCTuner, udm.m.UptimeNs = "boot-2", 0, &agentGCTuner{}, 0
	udm.mu.Unlock()
	w.rounds(2) // initial command, then the budget
	if !udm.tunerNow().Enabled {
		t.Error("the restarted process got no budget")
	}
	seen := map[string]int{}
	for _, d := range w.gcLines("gctuner") {
		seen[strings.SplitN(d.Reason, ":", 2)[0]]++
	}
	if seen["start"] != 2 || seen["interval"] != 2 || seen["instances"] != 6 {
		t.Errorf("triggers: %v", seen)
	}
}

// All instances GC the same way: one that cannot run a tuner stops all of them.
func TestGCTunerAllOrNothing(t *testing.T) {
	w := gcWorld(t, nil)
	amf, udm := w.add("AMF", 128).withGC(100, ""), w.add("UDM", 128).withGC(100, "")
	w.rounds(1)
	if !amf.tunerNow().Enabled || !udm.tunerNow().Enabled {
		t.Fatal("not allocated")
	}
	w.add("UDR", 128).withGC(100, "GOGC=off")
	w.rounds(3)
	for _, f := range []*fakeNF{amf, udm} {
		if tn := f.tunerNow(); tn.Enabled || f.m.GOGC != 100 || f.gcOffs != 1 {
			t.Errorf("%s still runs a tuner next to a GOGC=off instance: %+v, GOGC %d, %d offs", f.m.NF, tn, f.m.GOGC, f.gcOffs)
		}
	}
	alerts := w.gcLines("alert")
	if len(alerts) != 1 || !strings.Contains(alerts[0].Reason, "GOGC=off") {
		t.Errorf("alerts: %+v", alerts)
	}
	if n := len(w.gcLines("gctuner_off")); n != 2 {
		t.Errorf("%d gctuner_off lines, want 2", n)
	}

	// An agent without gctuner is just as much a reason.
	w2 := gcWorld(t, nil)
	a := w2.add("AMF", 128).withGC(100, "")
	w2.add("UDM", 128) // older image
	w2.rounds(3)
	if a.tunerNow().Enabled {
		t.Error("tuner on next to an agent without gctuner")
	}
	if al := w2.gcLines("alert"); len(al) != 1 || !strings.Contains(al[0].Reason, "no gctuner") {
		t.Errorf("alerts: %+v", al)
	}
}

func TestGCTunerSwitchedOff(t *testing.T) {
	w := newWorld(t, nil) // gctuner.enabled: false
	amf := w.add("AMF", 128).withGC(100, "")
	amf.m.GCTuner, amf.m.GOGC = &agentGCTuner{Enabled: true, BudgetBytes: 1 << 30, MaxGOGC: 500, MinGOGC: 50}, 500
	w.rounds(5)
	if tn := amf.tunerNow(); tn.Enabled || amf.m.GOGC != 100 || amf.gcOffs != 1 {
		t.Errorf("a running tuner was not switched off: %+v, GOGC %d, %d offs", tn, amf.m.GOGC, amf.gcOffs)
	}
	if ds := w.gcLines("gctuner_off"); len(ds) != 1 || ds[0].From != 1024 || len(w.gcLines("alert")) != 0 {
		t.Errorf("log: %s", w.summary())
	}
}

func TestGCTunerObserveOnlyLogs(t *testing.T) {
	w := gcWorld(t, func(c *config) { c.Mode = "observe" })
	amf := w.add("AMF", 128).withGC(100, "")
	w.rounds(5)
	ds := w.gcLines("gctuner")
	if amf.tunerNow().Enabled || len(ds) != 1 || ds[0].Result != "observe" {
		t.Errorf("tuner %+v, log %s", amf.tunerNow(), w.summary())
	}
}

// A budget for an instance that already got a command in this round waits for
// the next round.
func TestGCTunerWaitsForAFreeRound(t *testing.T) {
	w := gcWorld(t, nil)
	udm := w.add("UDM", 128).withGC(100, "")
	w.rounds(1)
	var in *instance
	for _, i := range w.c.instances {
		in = i
	}
	in.cmdRound = w.c.n
	w.c.queueGC(context.Background(), in, agentGCTunerCmd{Enabled: true, BudgetBytes: 7 << 20, MaxGOGC: 500, MinGOGC: 50}, decision{Type: "gctuner", To: 7})
	time.Sleep(6 * time.Millisecond)
	if len(w.c.gc.pending) != 1 || udm.tunerNow().BudgetBytes == 7<<20 {
		t.Fatal("sent in a round that already had a command")
	}
	w.rounds(1)
	if len(w.c.gc.pending) != 0 || udm.tunerNow().BudgetBytes != 7<<20 {
		t.Errorf("not sent in the next round: pending %d, tuner %+v", len(w.c.gc.pending), udm.tunerNow())
	}
}

// force_gctuner_gc_1218.sh: every tuner off, GOGC back, one GC each, then the
// controller starts over as after a start.
func TestGCTunerReset(t *testing.T) {
	w := gcWorld(t, nil)
	amf, udm := w.add("AMF", 128).withGC(100, ""), w.add("UDM", 128).withGC(50, "")
	w.rounds(1)
	reply := make(chan gcResetReport, 1)
	w.c.beginGCReset(context.Background(), reply)
	other := make(chan resetReport, 1)
	w.c.beginReset(context.Background(), other)
	if rep := <-other; rep.Error == "" {
		t.Error("a full reset was started during a gctuner reset")
	}
	for range 100 {
		w.rounds(1)
		select {
		case rep := <-reply:
			if !rep.OK || len(rep.Instances) != 2 || rep.Instances[0].NF != "AMF" {
				t.Fatalf("%+v", rep)
			}
			for _, r := range rep.Instances {
				if r.TunerEnabled || r.GOGC != 100 || r.StartGOGC != 100 || !r.OK {
					t.Errorf("%+v", r)
				}
			}
			for _, f := range []*fakeNF{amf, udm} {
				if f.forcedGC != 1 || f.gcOffs != 1 {
					t.Errorf("%s: %d forced GCs, %d offs", f.m.NF, f.forcedGC, f.gcOffs)
				}
			}
			if ds := w.gcLines("gctuner_reset"); len(ds) != 1 || ds[0].Result != "ok" {
				t.Errorf("log: %s", w.summary())
			}
			// The same round already allocated again, as after a start.
			if !amf.tunerNow().Enabled || !udm.tunerNow().Enabled {
				t.Error("not allocated again after the reset")
			}
			if n := len(w.gcLines("gctuner")); n != 4 {
				t.Errorf("%d gctuner lines, want 2 before and 2 after the reset", n)
			}
			return
		default:
		}
	}
	t.Fatal("the gctuner reset never finished")
}

// reset_autoscaler.sh switches every tuner off too, and checks it.
func TestResetSwitchesGCTunerOff(t *testing.T) {
	w := gcWorld(t, nil)
	amf := w.add("AMF", 128).withGC(100, "")
	w.rounds(1)
	reply := make(chan resetReport, 1)
	w.c.beginReset(context.Background(), reply)
	for range 100 {
		w.rounds(1)
		select {
		case rep := <-reply:
			if !rep.OK || amf.gcOffs != 1 {
				t.Fatalf("%+v, %d offs", rep, amf.gcOffs)
			}
			w.rounds(1)
			if !amf.tunerNow().Enabled {
				t.Error("not allocated again after the reset")
			}
			return
		default:
		}
	}
	t.Fatal("the reset never finished")
}

func TestReadMemTotal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "meminfo")
	os.WriteFile(path, []byte("MemFree:  100 kB\nMemTotal:       263930384 kB\n"), 0o644)
	if n, err := readMemTotal(path); err != nil || n != 263930384<<10 {
		t.Errorf("%d %v", n, err)
	}
	os.WriteFile(path, []byte("MemFree:  100 kB\n"), 0o644)
	if _, err := readMemTotal(path); err == nil {
		t.Error("no MemTotal line, but no error")
	}
}

// A config file from before 12-18, without the gctuner section, still works.
func TestConfigWithoutGCTuner(t *testing.T) {
	raw, _ := os.ReadFile("../config/autoscaler.yaml")
	table, _ := os.ReadFile("../config/gomaxprocs_table.json")
	s := string(raw)
	i, j := strings.Index(s, "# [GCT 1218]"), strings.Index(s, "\nlog:")
	if i < 0 || j < i {
		t.Fatal("cannot find the gctuner section")
	}
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(s[:i]+s[j+1:]), 0o644)
	os.WriteFile(filepath.Join(dir, "gomaxprocs_table.json"), table, 0o644)
	if c, _, err := loadConfig(filepath.Join(dir, "a.yaml")); err != nil || c.GCTuner.Enabled {
		t.Errorf("%v, enabled=%v", err, c != nil && c.GCTuner.Enabled)
	}
}
