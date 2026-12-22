package main

// [LB 1221] Tests of initial.go: the number of instances at the start, mode off
// as the load balancer on its own, and GET /status.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"tycustom.local/autoscaler/policy"
)

func TestInitialInstancesConfig(t *testing.T) {
	const shipped = "initial: {default: 1} "
	for _, tc := range []struct {
		lb      bool
		mode    string
		initial string
		want    string // in the error; empty = accepted
	}{
		{false, "act", "initial: {default: 1} ", ""},
		{true, "off", "initial: {default: 1, AMF: 2, UDM: 3, SMF: 4} ", ""}, // instance.max does not count in mode off
		{true, "off", "initial: {UDM: 2} ", ""},                             // no default: the others 1
		{true, "off", "initial: {default: 2, NRF: 1} ", ""},
		{true, "act", "initial: {default: 1, UDM: 2} ", ""},
		{true, "act", "initial: {default: 1, UDM: 3} ", "instance.max"},
		{true, "off", "initial: {default: 2} ", "only one NRF"},
		{true, "off", "initial: {default: 1, SMF: 5} ", "smf_max_instances"},
		{true, "off", "initial: {default: 1, UDM: 1.5} ", "whole number"},
		{true, "off", "initial: {default: 1, UDM: 0} ", "below 1"},
		{true, "off", "initial: {default: 1, UPF: 2} ", "unknown NF"},
		{false, "act", "initial: {default: 1, UDM: 2} ", "needs lb.enabled"},
	} {
		pairs := []string{shipped, tc.initial, "mode: act", "mode: " + tc.mode}
		if tc.lb {
			pairs = append(pairs, lbOnPair...)
		}
		_, err := loadLB(t, pairs...)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("lb=%v %s %s: %v", tc.lb, tc.mode, tc.initial, err)
		}
	}
	// A file from before 12-22 has no instance.initial: 1 for every NF.
	c, err := loadLB(t, "  "+shipped, "  # ")
	if err != nil || c.Instance.Initial.Get("UDM") != 1 || c.Instance.Initial.Get("NRF") != 1 {
		t.Errorf("without instance.initial: %v, %v", err, c)
	}
}

// initialWorld is a core with one instance per NF, LB on.
func initialWorld(t *testing.T, mode string, initial policy.PerNF) *world {
	w := lbWorld(t, func(c *config) {
		c.Mode = mode
		c.Instance.Initial = initial
	})
	return w
}

func (w *world) status(t *testing.T) coreStatus {
	t.Helper()
	rec := httptest.NewRecorder()
	w.c.serveStatus(rec, nil)
	var s coreStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	return s
}

// upAll makes every pod ready, with an IP, and AMFs with the gateway connected.
func (w *world) upAll() {
	w.allReady()
	w.mu.Lock()
	defer w.mu.Unlock()
	i := 0
	for name, p := range w.pods {
		i++
		if p.IP == "" {
			p.IP = fmt.Sprintf("10.0.1.%d", i)
		}
		if p.NF == "AMF" {
			w.nfs[name].set(func(m *agentMetrics) { m.NGAPConns = 1 })
		}
	}
}

// Mode off: every NF gets its instance.initial instances at once, keeps them
// under any load, and gets them back when somebody else changes the replicas.
func TestModeOffKeepsInitialInstances(t *testing.T) {
	w := initialWorld(t, "off", policy.PerNF{"default": 1, "AMF": 2, "UDM": 3, "SMF": 2})
	if s := w.status(t); s.Ready || len(s.Waiting) != 1 {
		t.Errorf("before the first round: %+v", s)
	}
	amf, _, _ := w.addLB("AMF")
	udm, _, _ := w.addLB("UDM")
	udr, _, _ := w.addLB("UDR")
	w.addLB("SMF")
	udm.waitUs[udrHost] = 50 // over the limit of the connection rule
	w.rounds(2)
	counts := func() string {
		return fmt.Sprintf("AMF %d UDM %d UDR %d SMF %d", w.count("AMF"), w.count("UDM"), w.count("UDR"), w.count("SMF"))
	}
	if s := counts(); s != "AMF 2 UDM 3 UDR 1 SMF 2" {
		t.Fatalf("after two rounds: %s", s)
	}
	if s := w.status(t); s.Ready || !slices.ContainsFunc(s.Waiting, func(l string) bool { return strings.Contains(l, "the pod is not ready") }) {
		t.Errorf("with pods not ready: %+v", s)
	}
	w.upAll()
	w.rounds(3)
	s := w.status(t)
	if s.Ready || len(s.Waiting) != 1 || !strings.HasPrefix(s.Waiting[0], "N2 gateway") {
		t.Errorf("without a gateway: %+v", s)
	}
	w.addLB("N2GW")
	amf.set(func(m *agentMetrics) { m.NGAPConns = 0 })
	w.rounds(2)
	if s := w.status(t); s.Ready || len(s.Waiting) != 1 || !strings.Contains(s.Waiting[0], "gateway is not connected") {
		t.Errorf("one AMF without the gateway: %+v", s)
	}
	amf.set(func(m *agentMetrics) { m.NGAPConns = 1 })
	w.rounds(1)
	s = w.status(t)
	idx := []int{}
	for _, i := range s.SMFIndex {
		idx = append(idx, i)
	}
	slices.Sort(idx)
	if !s.Ready || len(s.Waiting) != 0 || len(s.Extra) != 0 || !slices.Equal(idx, []int{0, 1}) {
		t.Errorf("complete: %+v", s)
	}

	// Load that would make mode act add instances and connections, then none, for
	// longer than scale_in.hold_s: nothing changes.
	amf.regs, amf.regMs, udr.schedWait, udr.reqs = 140, 60, 9, 1600
	w.rounds(20)
	amf.regs, udr.schedWait, udr.reqs = 0, 0, 0
	w.rounds(70)
	if s := counts(); s != "AMF 2 UDM 3 UDR 1 SMF 2" {
		t.Errorf("under load and without: %s", s)
	}
	for name, f := range w.nfs {
		procs, conns, n := f.get()
		if strings.Contains(name, "n2gw") {
			if n != 0 {
				t.Errorf("the gateway got %d commands", n)
			}
			continue
		}
		if n != 1 || procs != 128 || len(conns) > 0 && conns[udrHost] != 1 {
			t.Errorf("%s: %d commands, GOMAXPROCS %d, %v", name, n, procs, conns)
		}
	}

	// helm upgrade: replicas 1 again. Back to 3, without waiting for anything else.
	w.scale(context.Background(), "UDM", 1)
	w.rounds(2)
	if w.count("UDM") != 3 {
		t.Errorf("%d UDMs after somebody set 1", w.count("UDM"))
	}
	if s := w.status(t); s.Ready {
		t.Error("ready with two new UDMs that are not")
	}
}

// Mode off after a mode act that tuned and scaled: initial values and initial
// instances again, the newest ones go, with a drain.
func TestModeOffAfterAct(t *testing.T) {
	w := initialWorld(t, "off", policy.PerNF{"default": 1})
	udm, _, udmName := w.addLB("UDM")
	w.addLB("UDM")
	w.addLB("UDM")
	w.want["UDM"] = 3
	udm.set(func(m *agentMetrics) { // tuned by an earlier controller
		m.LastDecision.ID, m.GOMAXPROCS = 7, 32
		m.HTTP[udrHost] = agentPeer{Conns: 8}
	})
	w.rounds(1)
	if procs, conns, _ := udm.get(); procs != 128 || conns[udrHost] != 1 {
		t.Errorf("GOMAXPROCS %d, %v", procs, conns)
	}
	if s := w.status(t); s.Ready || len(s.Extra) != 2 || slices.Contains(s.Extra, udmName) {
		t.Errorf("status: %+v", s)
	}
	w.rounds(40)
	if n := w.count("UDM"); n != 3 {
		t.Errorf("%d UDMs before the first drain is over", n)
	}
	w.rounds(110) // two drains of 5 s, one after the other
	if w.count("UDM") != 1 || w.pods[udmName] == nil {
		t.Fatalf("not the oldest UDM left: %s", w.summary())
	}
	if s := w.summary(); s != "UDM:scale_in:3->2 UDM:scale_in_delete:3->2 UDM:scale_in:2->1 UDM:scale_in_delete:2->1" {
		t.Errorf("decisions: %s", s)
	}
}

// A pod above instance.initial that never got ready goes without a drain; an NF
// with 0 replicas was switched off by hand and stays off.
func TestModeOffOddCases(t *testing.T) {
	w := initialWorld(t, "off", policy.PerNF{"default": 1, "CHF": 2})
	w.addLB("UDM")
	_, _, bad := w.addLB("UDM")
	w.setPodReady(bad, false)
	w.first = bad // what Kubernetes does: pods that are not ready go first
	w.want["UDM"] = 2
	w.mu.Lock()
	w.want["CHF"] = 0
	w.mu.Unlock()
	w.rounds(3)
	if w.count("UDM") != 1 || w.pods[bad] != nil || w.count("CHF") != 0 {
		t.Errorf("UDM %d, CHF %d: %s", w.count("UDM"), w.count("CHF"), w.summary())
	}
	// A change that fails is tried again, but not in every round.
	w.fail = fmt.Errorf("no")
	w.want["CHF"] = 1
	w.rounds(30)
	if n := len(w.decisionsOf("scale_out")); n != 1 {
		t.Errorf("%d tries in 3 s", n)
	}
	w.fail = nil
	w.rounds(25)
	if w.count("CHF") != 2 {
		t.Errorf("%d CHFs", w.count("CHF"))
	}
}

// Mode act: instances are added up to instance.initial at the start, and
// scale-in stops there; above it, it works as before.
func TestActNeverBelowInitial(t *testing.T) {
	w := initialWorld(t, "act", policy.PerNF{"default": 1, "UDM": 2})
	w.addLB("AMF")
	w.addLB("UDM")
	w.addLB("UDR")
	w.addLB("UDR")
	w.want["UDR"] = 2
	w.rounds(2)
	w.upAll()
	if w.count("UDM") != 2 {
		t.Fatalf("%d UDMs: %s", w.count("UDM"), w.summary())
	}
	w.rounds(130) // no load: the UDR goes back to 1, the UDM stays
	if w.count("UDM") != 2 || w.count("UDR") != 1 {
		t.Errorf("UDM %d, UDR %d: %s", w.count("UDM"), w.count("UDR"), w.summary())
	}
}

// Mode observe changes nothing, also not the number of instances.
func TestObserveLeavesInitialInstances(t *testing.T) {
	w := initialWorld(t, "observe", policy.PerNF{"default": 1, "UDM": 2})
	udm, _, _ := w.addLB("UDM")
	w.rounds(10)
	if _, _, n := udm.get(); n != 0 || w.count("UDM") != 1 {
		t.Errorf("%d commands, %d UDMs", n, w.count("UDM"))
	}
}

// A reset goes to instance.initial from both sides and reports every instance.
func TestResetToInitialInstances(t *testing.T) {
	w := initialWorld(t, "act", policy.PerNF{"default": 1, "UDM": 2, "PCF": 2})
	w.addLB("AMF")
	_, _, a := w.addLB("UDM")
	_, _, b := w.addLB("UDM")
	_, _, c := w.addLB("UDM")
	w.addLB("PCF")
	w.want["UDM"] = 3
	w.first = c
	w.cfg.Mode = "observe" // so that the controller itself leaves the numbers alone
	w.rounds(3)
	if s := w.status(t); !slices.Equal(s.Extra, []string{c}) {
		t.Errorf("extra pods: %v, want %s", s.Extra, c)
	}
	reply := make(chan resetReport, 1)
	w.c.beginReset(context.Background(), reply)
	for range 300 {
		w.rounds(1)
		w.upAll() // the PCF that the reset adds
		select {
		case rep := <-reply:
			var got []string
			for _, r := range rep.NFs {
				got = append(got, fmt.Sprintf("%s %d %v", r.NF, r.Instances, r.OK))
			}
			if want := "AMF 1 true,UDM 2 true,UDM 2 true,PCF 2 true,PCF 2 true"; !rep.OK || strings.Join(got, ",") != want {
				t.Errorf("%s\nwant %s: %+v", strings.Join(got, ","), want, rep)
			}
			if w.count("UDM") != 2 || w.count("PCF") != 2 || w.pods[a] == nil || w.pods[b] == nil {
				t.Errorf("UDM %d, PCF %d", w.count("UDM"), w.count("PCF"))
			}
			return
		default:
		}
	}
	t.Fatal("the reset never finished")
}
