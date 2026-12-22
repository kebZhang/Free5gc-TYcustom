package main

// [LB 1219] Tests of lb.go and of what LB changes elsewhere in the controller.

import (
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// lbRec records the tables posted to one fake agent.
type lbRec struct {
	mu    sync.Mutex
	views []lbView
}

// wait returns the n-th table (from 1), waiting for it: posts run in the background.
func (r *lbRec) wait(t *testing.T, n int) lbView {
	t.Helper()
	for range 200 {
		r.mu.Lock()
		if len(r.views) >= n {
			v := r.views[n-1]
			r.mu.Unlock()
			return v
		}
		r.mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("table %d never arrived", n)
	return lbView{}
}

func (r *lbRec) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.views)
}

func lbWorld(t *testing.T, mutate func(*config)) *world {
	return newWorld(t, func(c *config) {
		c.LB.Enabled = true
		if mutate != nil {
			mutate(c)
		}
	})
}

// addLB adds a ready instance with a pod IP whose agent also takes the table.
func (w *world) addLB(nf string) (*fakeNF, *lbRec, string) {
	f := w.add(nf, 128)
	w.mu.Lock()
	name := fmt.Sprintf("%s-%d", deployment(nf), w.made)
	w.pods[name].IP = fmt.Sprintf("10.0.0.%d", w.made)
	w.mu.Unlock()
	rec := &lbRec{}
	inner := f.srv.Config.Handler // no request has reached it yet
	f.srv.Config.Handler = http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/agent/v1/lbview" {
			inner.ServeHTTP(rw, r)
			return
		}
		var v lbView
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		if err := dec.Decode(&v); err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		rec.mu.Lock()
		rec.views = append(rec.views, v)
		rec.mu.Unlock()
		rw.WriteHeader(http.StatusNoContent)
	})
	return f, rec, name
}

func (w *world) setPodReady(name string, ready bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pods[name].Ready = ready
}

func (f *fakeNF) set(change func(m *agentMetrics)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(&f.m)
}

func boolp(b bool) *bool { return &b }
func intp(i int) *int    { return &i }

// lbPushes returns the lb_push lines once there are at least n.
func (w *world) lbPushes(t *testing.T, n int) []lbPushLine {
	t.Helper()
	for range 200 {
		w.c.samples.flush()
		raw, err := os.ReadFile(filepath.Join(w.dir, "samples"))
		if err != nil {
			t.Fatal(err)
		}
		var ls []lbPushLine
		for line := range strings.Lines(string(raw)) {
			var l lbPushLine
			if err := json.Unmarshal([]byte(line), &l); err != nil {
				t.Fatalf("%v in %q", err, line)
			}
			if l.Type == "lb_push" {
				ls = append(ls, l)
			}
		}
		if len(ls) >= n {
			return ls
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("fewer than %d lb_push lines", n)
	return nil
}

func (w *world) decisionsOf(kind string) []decision {
	var out []decision
	for _, d := range w.log() {
		if d.Type == kind {
			out = append(out, d)
		}
	}
	return out
}

// loadLB loads the shipped config file with replacements.
func loadLB(t *testing.T, pairs ...string) (*config, error) {
	t.Helper()
	raw, err := os.ReadFile("../config/autoscaler.yaml")
	if err != nil {
		t.Fatal(err)
	}
	table, _ := os.ReadFile("../config/gomaxprocs_table.json")
	s := string(raw)
	for i := 0; i < len(pairs); i += 2 {
		if !strings.Contains(s, pairs[i]) {
			t.Fatalf("the config file no longer contains %q", pairs[i])
		}
		s = strings.Replace(s, pairs[i], pairs[i+1], 1)
	}
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "a.yaml"), []byte(s), 0o644)
	os.WriteFile(filepath.Join(dir, "gomaxprocs_table.json"), table, 0o644)
	c, _, err := loadConfig(filepath.Join(dir, "a.yaml"))
	return c, err
}

const lbOn = "  enabled: false               # THE SWITCH of the load balancer"

var lbOnPair = []string{lbOn, strings.Replace(lbOn, "false", "true ", 1)}

func TestLBConfig(t *testing.T) {
	c, err := loadLB(t)
	if err != nil || c.LB.Enabled || c.LB != defaultLB() {
		t.Fatalf("shipped file: %v, %+v", err, c.LB)
	}
	if d := defaultLB(); d.Pick != "cpu" || d.PushIntervalMs != 1000 || d.SBIPort != 8000 || d.NGAPPort != 38412 || d.DownAfterFailures != 3 || d.DrainTimeoutS != 5 || d.SMFMaxInstances != 4 {
		t.Errorf("defaults: %+v", d)
	}
	// A file without the section (older than 12-19) still loads, with the defaults.
	raw, _ := os.ReadFile("../config/autoscaler.yaml")
	i := strings.Index(string(raw), "# [LB 1219] plan")
	if i < 0 {
		t.Fatal("cannot find the lb section")
	}
	if c, err := loadLB(t, string(raw[i:]), ""); err != nil || c.LB != defaultLB() {
		t.Errorf("without the section: %v, %+v", err, c)
	}
	// A key left out keeps its default.
	if c, err := loadLB(t, append(slices.Clone(lbOnPair), "  drain_timeout_s: 5 ", "  # drain_timeout_s: 1 ")...); err != nil || !c.LB.Enabled || c.LB.DrainTimeoutS != 5 {
		t.Errorf("without drain_timeout_s: %v, %+v", err, c)
	}
	for _, tc := range []struct {
		on       bool
		old, new string
		want     string
	}{
		{true, "push_interval_ms: 1000", "push_interval_ms: 150", "push_interval_ms"},
		{true, "push_interval_ms: 1000", "push_interval_ms: 50", "push_interval_ms"},
		{false, "push_interval_ms: 1000", "push_interval_ms: 150", ""}, // not looked at while off
		{true, "sbi_port: 8000", "sbi_port: 0", "sbi_port"},
		{true, "ngap_port: 38412", "ngap_port: 70000", "ngap_port"},
		{true, "down_after_failures: 3", "down_after_failures: 0", "down_after_failures"},
		{true, "drain_timeout_s: 5 ", "drain_timeout_s: -1 ", "drain_timeout_s"},
		{true, "smf_max_instances: 4", "smf_max_instances: 0", "smf_max_instances"},
		{true, "smf_max_instances: 4", "smf_max_instances: 257", "smf_max_instances"},
		{true, "pick: cpu ", "pick: round_robin ", ""}, // [LB 1221]
		{true, "pick: cpu ", "pick: rr ", "lb.pick"},
		{false, "sbi_port: 8000", "sbi_prot: 8000", "sbi_prot"}, // unknown names are errors
		{false, "mode: act", "mode: off", "mode"},               // off without LB: apply_config.sh stops the controller
		{true, "mode: act", "mode: off", ""},                    // off with LB: push only
		{true, "", "", ""},
	} {
		pairs := []string{tc.old, tc.new}
		if tc.on {
			pairs = append(pairs, lbOnPair...)
		}
		c, err := loadLB(t, pairs...)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("on=%v %q -> %q: %v", tc.on, tc.old, tc.new, err)
		}
		if err == nil && c.LB.Enabled != tc.on {
			t.Errorf("on=%v: enabled=%v", tc.on, c.LB.Enabled)
		}
	}
}

// The controller's JSON of the table is the agent's: same Go names, same JSON names.
func TestLBViewMatchesAgent(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "../agent/lb/view.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	agent := map[string]map[string]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		ts, ok := n.(*ast.TypeSpec)
		if !ok {
			return true
		}
		st, ok := ts.Type.(*ast.StructType)
		if !ok || ts.Name.Name != "Instance" && ts.Name.Name != "View" {
			return false
		}
		fields := map[string]string{}
		for _, fl := range st.Fields.List {
			tag := ""
			if fl.Tag != nil {
				tag = reflect.StructTag(strings.Trim(fl.Tag.Value, "`")).Get("json")
			}
			for _, name := range fl.Names {
				fields[name.Name] = tag
			}
		}
		agent[ts.Name.Name] = fields
		return false
	})
	for name, typ := range map[string]reflect.Type{"Instance": reflect.TypeFor[lbInstance](), "View": reflect.TypeFor[lbView]()} {
		ours := map[string]string{}
		for i := range typ.NumField() {
			ours[typ.Field(i).Name] = typ.Field(i).Tag.Get("json")
		}
		if !maps.Equal(ours, agent[name]) {
			t.Errorf("%s: controller %v, agent %v", name, ours, agent[name])
		}
	}
}

func TestLBTable(t *testing.T) {
	w := lbWorld(t, nil)
	amf, _, _ := w.addLB("AMF")
	udmA, _, _ := w.addLB("UDM")
	udmB, _, _ := w.addLB("UDM")
	_, _, smfName := w.addLB("SMF")
	_, gw, _ := w.addLB("N2GW")
	w.want["UDM"] = 2
	amf.set(func(m *agentMetrics) { m.LBReady = boolp(true) })
	udmA.cores, udmB.cores = 2, 0.5
	udmB.set(func(m *agentMetrics) { m.LBReady = boolp(false) }) // e.g. no table yet
	// The SMF's agent is older and sends no lb_ready: counts as ready.

	w.rounds(1)
	v := gw.wait(t, 1) // the gateway gets the table too, round 1 already
	if !v.Enabled || v.Seq == 0 || v.Pick != "cpu" || v.SMFMax != 4 || len(v.Instances) != 4 {
		t.Fatalf("first table: %+v", v)
	}
	want := []lbInstance{
		{NF: "AMF", Pod: "free5gc-amf-1", Addr: "10.0.0.1:8000", NGAPAddr: "10.0.0.1:38412", Index: -1, Ready: true},
		{NF: "UDM", Pod: "free5gc-udm-2", Addr: "10.0.0.2:8000", Index: -1, Ready: true},
		{NF: "UDM", Pod: "free5gc-udm-3", Addr: "10.0.0.3:8000", Index: -1},
		{NF: "SMF", Pod: "free5gc-smf-4", Addr: "10.0.0.4:8000", Index: 0, Ready: true},
	}
	for i, row := range v.Instances {
		if row != want[i] {
			t.Errorf("row %d: %+v, want %+v", i, row, want[i])
		}
	}

	w.rounds(10) // round 11: the second push, CPU over its 10 windows
	v2 := gw.wait(t, 2)
	if v2.Seq <= v.Seq {
		t.Errorf("seq %d after %d", v2.Seq, v.Seq)
	}
	if a, b := v2.Instances[1].CPU, v2.Instances[2].CPU; math.Abs(a-2) > 1e-9 || math.Abs(b-0.5) > 1e-9 {
		t.Errorf("cpu %v and %v, want 2 and 0.5", a, b)
	}

	// UDM a stops answering, the SMF's pod is not ready: both down, not ready.
	udmA.mu.Lock()
	udmA.delay = 200 * time.Millisecond
	udmA.mu.Unlock()
	w.setPodReady(smfName, false)
	w.rounds(2)
	if in := w.c.instances["free5gc-udm-2"]; in.fails != 2 {
		t.Fatalf("%d failed readings, want 2", in.fails)
	}
	w.rounds(8) // round 21
	v3 := gw.wait(t, 3)
	if r := v3.Instances[1]; !r.Down || r.Ready {
		t.Errorf("UDM without answers: %+v", r)
	}
	if r := v3.Instances[3]; !r.Down || r.Ready || r.Index != 0 {
		t.Errorf("SMF not ready: %+v", r)
	}
	udmA.mu.Lock()
	udmA.delay = 0
	udmA.mu.Unlock()
	w.setPodReady(smfName, true)
	w.rounds(10) // round 31
	v4 := gw.wait(t, 4)
	if r := v4.Instances[1]; r.Down || !r.Ready {
		t.Errorf("UDM answers again: %+v", r)
	}

	ls := w.lbPushes(t, 4)
	if len(ls) != 4 {
		t.Fatalf("%d lb_push lines, want 4", len(ls))
	}
	for i, l := range ls {
		if l.Round != int64(1+10*i) || l.Rows != 4 || l.Posts != 5 || l.Failed != 0 || l.PerNF["UDM"] != 2 || l.Seq == 0 {
			t.Errorf("lb_push %d: %+v", i, l)
		}
	}
	if u := ls[2].Usable; u["UDM"] != 0 || u["SMF"] != 0 || u["AMF"] != 1 {
		t.Errorf("usable in round 21: %v", u)
	}
	if u := ls[3].Usable; u["UDM"] != 1 || u["SMF"] != 1 {
		t.Errorf("usable in round 31: %v", u)
	}
}

func TestLBSMFIndexes(t *testing.T) {
	w := lbWorld(t, nil) // smf_max_instances: 4
	_, _, a := w.addLB("SMF")
	smfB, _, b := w.addLB("SMF")
	w.want["SMF"] = 2
	w.rounds(1)
	if got := w.c.lb.smfIndex; got[a] != 0 || got[b] != 1 || len(got) != 2 {
		t.Fatalf("indexes %v", got)
	}
	// a goes, c comes: c does not get a's index.
	w.mu.Lock()
	delete(w.pods, a)
	w.mu.Unlock()
	smfC, _, c := w.addLB("SMF")
	w.rounds(1)
	if got := w.c.lb.smfIndex[c]; got != 2 {
		t.Fatalf("new pod got %d, want 2", got)
	}
	w.rounds(1)
	if n := len(w.decisionsOf("smf_index")); n != 3 {
		t.Errorf("%d smf_index lines, want 3", n)
	}

	// The controller restarts. The SMFs work with the indexes from the table; c
	// answers late in the first round, and the new pod e must not take 2 meanwhile.
	smfB.set(func(m *agentMetrics) { m.LBIndex = intp(1) })
	smfC.set(func(m *agentMetrics) { m.LBIndex = intp(2) })
	smfC.mu.Lock()
	smfC.delay = 200 * time.Millisecond
	smfC.mu.Unlock()
	w.startController()
	_, _, e := w.addLB("SMF")
	w.rounds(1)
	if _, ok := w.c.lb.smfIndex[e]; ok || w.c.lb.smfIndex[b] != 1 {
		t.Fatalf("round 1 after the restart: %v", w.c.lb.smfIndex)
	}
	smfC.mu.Lock()
	smfC.delay = 0
	smfC.mu.Unlock()
	w.rounds(1)
	if got := w.c.lb.smfIndex; got[b] != 1 || got[c] != 2 || got[e] != 3 {
		t.Fatalf("after learning back: %v", got)
	}
	if al := w.decisionsOf("alert"); len(al) != 1 || !strings.Contains(al[0].Reason, "all 4 SMF indexes") {
		t.Errorf("alerts: %+v", al)
	}
	// No index left for f: it gets none, once alerted, and its row says -1.
	_, gw, _ := w.addLB("N2GW")
	_, _, f := w.addLB("SMF")
	w.rounds(10)
	if _, ok := w.c.lb.smfIndex[f]; ok {
		t.Errorf("a fifth SMF got an index: %v", w.c.lb.smfIndex)
	}
	if al := w.decisionsOf("alert"); len(al) != 2 || al[1].Pod != f || !strings.Contains(al[1].Reason, "no SMF index left") {
		t.Errorf("alerts: %+v", al)
	}
	v := gw.wait(t, 1)
	for _, r := range v.Instances {
		if r.Pod == f && r.Index != -1 || r.Pod == e && r.Index != 3 {
			t.Errorf("row %+v", r)
		}
	}
}

// With all SMF indexes given the SMF is not scaled out; with one left it is.
func TestLBSMFIndexLimitBlocksScaleOut(t *testing.T) {
	for _, limit := range []int{1, 2} {
		w := lbWorld(t, func(c *config) { c.LB.SMFMaxInstances = limit })
		amf, _, _ := w.addLB("AMF")
		smf, _, _ := w.addLB("SMF")
		amf.regs, amf.regMs = 140, 60
		smf.schedWait = 9
		w.rounds(15)
		scaled := strings.Contains(w.summary(), "SMF:scale_out")
		if scaled != (limit == 2) {
			t.Errorf("smf_max_instances=%d: %s", limit, w.summary())
		}
		if limit == 1 {
			blocked := false
			for _, d := range w.decisionsOf("alert") {
				blocked = blocked || strings.Contains(d.Reason, "not allowed: SMF=")
			}
			if !blocked {
				t.Errorf("no alert about the SMF: %s", w.summary())
			}
		}
	}
}

// A scale-in with LB: retiring at once, marked in the next table, deleted
// drain_timeout_s after that mark; meanwhile another NF is scaled out.
func TestLBTwoStepScaleIn(t *testing.T) {
	w := lbWorld(t, func(c *config) { c.Proc.Initial["UDR"] = 32 })
	amf, _, _ := w.addLB("AMF")
	amf.regs, amf.regMs = 20, 29
	old, _, oldName := w.addLB("NRF")
	fresh, _, freshName := w.addLB("NRF")
	udr, gw, _ := w.addLB("UDR")
	w.want["NRF"] = 2
	for range 80 {
		w.rounds(1)
		if w.c.lb.drains[freshName] != nil {
			break
		}
	}
	dr := w.c.lb.drains[freshName]
	if dr == nil {
		t.Fatalf("no scale-in: %s", w.summary())
	}
	if w.c.op != nil {
		t.Error("the drain holds the coordinator")
	}
	// The load changes: the UDR needs another instance, during the drain.
	amf.regs, amf.regMs, udr.schedWait = 140, 60, 9
	for range 20 {
		if !dr.markedAt.IsZero() {
			break
		}
		w.rounds(1)
	}
	if dr.markedAt.IsZero() || !fresh.retiring || old.retiring {
		t.Fatalf("marked %v, newest told %v, oldest told %v", dr.markedAt, fresh.retiring, old.retiring)
	}
	mark := dr.markedAt
	for w.c.now().Sub(mark) < 4900*time.Millisecond {
		w.rounds(1)
		if w.count("NRF") != 2 {
			t.Fatalf("deleted %v after the mark", w.c.now().Sub(mark))
		}
		if w.c.decideScaleIn(context.Background()) {
			t.Fatal("another scale-in of the NRF during its drain")
		}
	}
	w.rounds(1) // drain_timeout_s after the mark
	if w.count("NRF") != 1 || w.pods[freshName] != nil || w.pods[oldName] == nil {
		t.Fatalf("not the newest NRF deleted at %v after the mark: %s", w.c.now().Sub(mark), w.summary())
	}
	w.rounds(2)
	if len(w.c.lb.drains) != 0 || w.c.services["NRF"].replicas != 1 {
		t.Errorf("drain not over: %v, replicas %d", w.c.lb.drains, w.c.services["NRF"].replicas)
	}

	// The table marked it retiring until it was gone.
	retiring := 0
	for i := 1; i <= gw.count(); i++ {
		for _, r := range gw.wait(t, i).Instances {
			if r.Pod == freshName && r.Retiring {
				retiring++
			}
		}
	}
	if retiring != 6 {
		t.Errorf("%d tables marked the pod retiring, want 6 (5 s / 1 s, and the one of the mark)", retiring)
	}
	var kinds []string
	for _, d := range w.log() {
		if d.Type == "scale_in" || d.Type == "scale_in_delete" || d.Type == "scale_out" {
			kinds = append(kinds, d.NF+":"+d.Type)
			if d.Result != "ok" || d.Type == "scale_in_delete" && (d.From != 2 || d.To != 1 || d.Pod != freshName) {
				t.Errorf("%+v", d)
			}
		}
	}
	if s := strings.Join(kinds, " "); s != "NRF:scale_in UDR:scale_out NRF:scale_in_delete" {
		t.Errorf("decisions: %s", s)
	}
}

// The scale-in fails at the retiring command: the pod stays and takes new UEs again.
func TestLBDrainAnnounceFails(t *testing.T) {
	w := lbWorld(t, nil)
	amf, _, _ := w.addLB("AMF")
	amf.regs, amf.regMs = 20, 29
	w.addLB("NRF")
	fresh, _, freshName := w.addLB("NRF")
	w.want["NRF"] = 2
	// Configured long ago by a "newer" decision: its agent refuses every command.
	fresh.set(func(m *agentMetrics) { m.LastDecision.ID = 1 << 62 })
	for range 80 {
		w.rounds(1)
		if w.c.lb.drains[freshName] != nil {
			break
		}
	}
	if w.c.lb.drains[freshName] == nil {
		t.Fatalf("no scale-in: %s", w.summary())
	}
	w.rounds(2)
	if len(w.c.lb.drains) != 0 || w.c.instances[freshName] == nil || w.c.instances[freshName].leaving || w.count("NRF") != 2 {
		t.Errorf("after a refused retiring command: drains %v, %s", w.c.lb.drains, w.summary())
	}
	if ds := w.decisionsOf("scale_in"); len(ds) != 1 || !strings.HasPrefix(ds[0].Result, "announcing the removal") {
		t.Errorf("%+v", ds)
	}
}

// The gateway is read and gets the table, but never a command, a budget or a
// place in the rules; a reset leaves it alone.
func TestLBGatewayNeverCommanded(t *testing.T) {
	w := lbWorld(t, func(c *config) { c.GCTuner.Enabled = true })
	amf, _, _ := w.addLB("AMF")
	amf.withGC(100, "")
	gwNF, gw, gwName := w.addLB("N2GW") // no gctuner in its agent, never configured
	gwNF.reqs, gwNF.schedWait, gwNF.waitUs["free5gc-amf:38412"] = 1600, 20, 50
	w.rounds(15)
	if _, _, n := gwNF.get(); n != 0 {
		t.Errorf("the gateway got %d commands", n)
	}
	if gw.count() < 2 {
		t.Errorf("the gateway got %d tables", gw.count())
	}
	if !amf.tunerNow().Enabled {
		t.Error("the gateway, without a gctuner, kept the AMF from getting a budget")
	}
	if !w.c.tuned() {
		t.Error("the never tuned gateway blocks scale-out")
	}
	for _, d := range w.log() {
		if d.NF == "N2GW" || d.Pod == gwName {
			t.Errorf("decision about the gateway: %+v", d)
		}
	}
	lines := 0
	for _, l := range w.samples() {
		if l.Type == "instance" && l.NF == "N2GW" {
			lines++
		}
	}
	if lines < 10 {
		t.Errorf("%d instance lines of the gateway", lines)
	}

	reply := make(chan resetReport, 1)
	w.c.beginReset(context.Background(), reply)
	for range 100 {
		w.rounds(1)
		select {
		case rep := <-reply:
			if !rep.OK || len(rep.NFs) != 1 || rep.NFs[0].NF != "AMF" {
				t.Fatalf("%+v", rep)
			}
			if _, _, n := gwNF.get(); n != 0 {
				t.Errorf("the reset sent the gateway %d commands", n)
			}
			return
		default:
		}
	}
	t.Fatal("the reset never finished")
}

// Mode off with LB: read, push, give SMF indexes and [LB 1221] the initial
// values, once; nothing else.
func TestLBModeOffOnlyPushes(t *testing.T) {
	w := lbWorld(t, func(c *config) { c.Mode = "off"; c.GCTuner.Enabled = true })
	amf, _, _ := w.addLB("AMF")
	amf.withGC(100, "")
	amf.set(func(m *agentMetrics) { m.LastDecision.ID = 0 })
	udm, _, _ := w.addLB("UDM")
	udr, _, _ := w.addLB("UDR")
	_, gw, _ := w.addLB("SMF")
	amf.regs, amf.regMs, udr.schedWait, udr.reqs, udm.waitUs[udrHost] = 140, 60, 9, 1600, 50
	w.rounds(25)
	for _, f := range []*fakeNF{amf, udm, udr} {
		if _, _, n := f.get(); n != 1 {
			t.Errorf("%s got %d commands, want only the initial one", f.m.NF, n)
		}
	}
	if s := w.summary(); s != "SMF:smf_index:0->0" {
		t.Errorf("decisions: %s", s)
	}
	if gw.count() != 3 {
		t.Errorf("%d tables, want 3", gw.count())
	}
	if v := gw.wait(t, 3); len(v.Instances) != 4 || v.Instances[3].Index != 0 {
		t.Errorf("%+v", v)
	}
}

// Without LB the gateway's pod is not even read, and nothing is pushed.
func TestLBOffNoGateway(t *testing.T) {
	w := newWorld(t, nil)
	w.addLB("AMF")
	gwNF, gw, _ := w.addLB("N2GW")
	w.rounds(12)
	if _, ok := w.c.instances["free5gc-n2gw-2"]; ok {
		t.Error("the gateway is read without LB")
	}
	if _, _, n := gwNF.get(); n != 0 || gw.count() != 0 || len(w.lbPushesNow(t)) != 0 {
		t.Errorf("commands %d, tables %d", n, gw.count())
	}
}

// lbPushesNow returns the lb_push lines written so far, without waiting.
func (w *world) lbPushesNow(t *testing.T) []lbPushLine {
	w.c.samples.flush()
	raw, _ := os.ReadFile(filepath.Join(w.dir, "samples"))
	var ls []lbPushLine
	for line := range strings.Lines(string(raw)) {
		var l lbPushLine
		if json.Unmarshal([]byte(line), &l) == nil && l.Type == "lb_push" {
			ls = append(ls, l)
		}
	}
	return ls
}
