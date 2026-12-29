package gw

import (
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/ngaptest"
	"tycustom.local/n2gw/internal/ngapx"
)

// [N2 conns 1229] The associations to the AMFs, with AMFs that answer HELLO and
// NG Setup like the real one (NFs/amf/internal/ngap/service/service.go).

type fakeAMF struct {
	mu     sync.Mutex
	addr   string
	num    uint32 // 0: takes the number it is offered
	conns  []*fakeConn
	refuse bool

	dialing, maxDialing atomic.Int64
}

func (m *fakeAMF) dial() (Conn, error) {
	n := m.dialing.Add(1)
	defer m.dialing.Add(-1)
	for {
		old := m.maxDialing.Load()
		if n <= old || m.maxDialing.CompareAndSwap(old, n) {
			break
		}
	}
	time.Sleep(time.Millisecond)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse {
		return nil, errors.New("refused")
	}
	f := newFake(fmt.Sprintf("%s/%d", m.addr, len(m.conns)))
	f.in = make(chan []byte, 1024)
	f.onTx = func(b []byte) { m.answer(f, b) }
	m.conns = append(m.conns, f)
	return f, nil
}

func (m *fakeAMF) answer(f *fakeConn, b []byte) {
	h, body, _ := lb.ParseFrameHdr(b)
	switch h.Type {
	case lb.FrameHello:
		m.mu.Lock()
		if m.num == 0 {
			m.num = binary.BigEndian.Uint32(body)
		}
		ack := make([]byte, lb.FrameHdrLen+4)
		lb.PutFrameHdr(ack, lb.FrameHdr{Type: lb.FrameHelloAck})
		binary.BigEndian.PutUint32(ack[lb.FrameHdrLen:], m.num)
		m.mu.Unlock()
		f.in <- ack
	case lb.FrameNGAP:
		if pdu, proc, ok := ngapx.Head(body); ok && pdu == ngapx.Initiating && proc == ngapx.ProcNGSetup {
			f.in <- frameOf(h.GnbID, 0, ngaptest.Encode(ngaptest.NGSetupResponse()))
		}
	}
}

func frameOf(gnbNum uint32, ueKey uint64, ngap []byte) []byte {
	b := make([]byte, lb.FrameHdrLen+len(ngap))
	lb.PutFrameHdr(b, lb.FrameHdr{Type: lb.FrameNGAP, GnbID: gnbNum, UEKey: ueKey, Seq: 1})
	copy(b[lb.FrameHdrLen:], ngap)
	return b
}

// open returns the associations that are not closed.
func (m *fakeAMF) open() (out []*fakeConn) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, f := range m.conns {
		if !f.closed.Load() {
			out = append(out, f)
		}
	}
	return
}

// gnbsOn returns the numbers of the gNBs whose messages were sent on f, and how
// many NG Setup Requests.
func gnbsOn(f *fakeConn) (gnbs []uint32, setups int) {
	for _, b := range f.msgs() {
		h, body, _ := lb.ParseFrameHdr(b)
		if h.Type != lb.FrameNGAP {
			continue
		}
		if !slices.Contains(gnbs, h.GnbID) {
			gnbs = append(gnbs, h.GnbID)
		}
		if _, proc, _ := ngapx.Head(body); proc == ngapx.ProcNGSetup {
			setups++
		}
	}
	return
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not reached: %s", what)
		}
	}
}

func startGW(t *testing.T, conns int, amfs ...*fakeAMF) *Gateway {
	t.Helper()
	by := map[string]*fakeAMF{}
	v := lb.View{Enabled: true, Pick: lb.PickRoundRobin}
	for _, m := range amfs {
		by[m.addr] = m
		v.Instances = append(v.Instances, lb.Instance{NF: "AMF", NGAPAddr: m.addr, Ready: true})
	}
	g := New(Config{ConnsPerAMF: conns, LogPath: filepath.Join(t.TempDir(), "log"),
		PollEvery: 2 * time.Millisecond, ReconnectEvery: 20 * time.Millisecond,
		Dial: func(a string) (Conn, error) {
			if m := by[a]; m != nil {
				return m.dial()
			}
			return nil, errors.New("not an AMF of this test") // lb's table is global
		}})
	lb.SetView(v)
	g.Start()
	t.Cleanup(func() { lb.SetView(lb.View{Enabled: true}); g.Close() })
	return g
}

// connectGNBs connects n gNBs that send NG Setup at once.
func connectGNBs(g *Gateway, n int) (out []*fakeConn) {
	for range n {
		f := newFake("gnb")
		f.in = make(chan []byte, 64)
		f.in <- ngaptest.Encode(ngaptest.NGSetupRequest())
		out = append(out, f)
		go g.serveGNB(f)
	}
	return
}

// usable reports whether every connected gNB can send new UEs to every AMF.
func usable(g *Gateway, gnbs int, nums ...int) bool {
	n := 0
	for _, gn := range *g.gnbs.Load() {
		if gn == nil {
			continue
		}
		n++
		for _, num := range nums {
			if a := g.connTo(num, gn.num); a == nil || !a.takesNewUE(gn.num) {
				return false
			}
		}
	}
	return n == gnbs
}

func TestOneAssociationPerGNB(t *testing.T) {
	const gnbs = 1000
	m1, m2 := &fakeAMF{addr: "10.0.0.1:38412", num: 1}, &fakeAMF{addr: "10.0.0.2:38412", num: 2}
	g := startGW(t, 0, m1, m2)

	// Without any gNB each AMF already has one: the controller waits for it.
	eventually(t, "both AMFs numbered", func() bool { return g.amfByNum(1) != nil && g.amfByNum(2) != nil })
	time.Sleep(20 * time.Millisecond)
	if a, b := len(m1.open()), len(m2.open()); a != 1 || b != 1 {
		t.Fatalf("associations without a gNB: %d and %d", a, b)
	}

	fg := connectGNBs(g, gnbs)
	eventually(t, "every gNB set up on both AMFs", func() bool { return usable(g, gnbs, 1, 2) })
	for _, m := range []*fakeAMF{m1, m2} {
		open := m.open()
		if len(open) != gnbs+1 {
			t.Fatalf("%s: %d associations", m.addr, len(open))
		}
		if d := m.maxDialing.Load(); d > maxDials {
			t.Fatalf("%s: %d connects at once", m.addr, d)
		}
		seen := map[uint32]bool{}
		for i, f := range open {
			on, setups := gnbsOn(f)
			if i == 0 { // the first one belongs to no gNB
				if len(on) != 0 {
					t.Fatalf("association 0 carries gNBs %v", on)
				}
				continue
			}
			if len(on) != 1 || setups != 1 || seen[on[0]] {
				t.Fatalf("%s: gNBs %v, %d NG Setup Request(s)", f.name, on, setups)
			}
			seen[on[0]] = true
		}
	}
	for i, f := range fg {
		eventually(t, "an NG Setup Response at every gNB", func() bool { return len(f.msgs()) > 0 })
		if n := len(f.msgs()); n != 1 {
			t.Fatalf("gNB connection %d got %d NG Setup Responses", i, n)
		}
	}

	// New UEs in turn, each on its gNB's own association; the answer comes back
	// to the same gNB.
	for i, f := range fg {
		f.in <- ngaptest.Encode(ngaptest.InitialUEMessage(int64(i+1), 30, nil))
	}
	newUEs := func(m *fakeAMF) (n int) {
		for _, f := range m.open()[1:] {
			for _, b := range f.msgs() {
				h, body, _ := lb.ParseFrameHdr(b)
				if _, proc, _ := ngapx.Head(body); proc == ngapx.ProcInitialUEMessage {
					n++
					if on, _ := gnbsOn(f); len(on) != 1 || on[0] != h.GnbID {
						t.Fatalf("%s: gNBs %v", f.name, on)
					}
				}
			}
		}
		return
	}
	eventually(t, "all new UEs forwarded", func() bool { return newUEs(m1)+newUEs(m2) == gnbs })
	if a, b := newUEs(m1), newUEs(m2); a != gnbs/2 || b != gnbs/2 {
		t.Fatalf("new UEs per AMF: %d and %d", a, b)
	}
	last := m2.open()[gnbs]
	on, _ := gnbsOn(last)
	last.in <- frameOf(on[0], 200001, ngaptest.Encode(ngaptest.DownlinkNASTransport(200001, 7)))
	target := g.gnbByNum(on[0]).c.(*fakeConn)
	eventually(t, "downlink at the gNB", func() bool { return len(target.msgs()) == 2 })

	// A gNB leaves: its two associations close, the others stay.
	fg[0].Close()
	eventually(t, "associations of the gNB closed", func() bool { return len(m1.open()) == gnbs && len(m2.open()) == gnbs })
	if !usable(g, gnbs-1, 1, 2) {
		t.Fatal("another gNB lost an AMF")
	}

	// One association breaks: only its gNB loses that AMF, and gets it back with
	// NG Setup replayed.
	broken := m1.open()[5]
	on, _ = gnbsOn(broken)
	before := g.connTo(1, on[0])
	broken.Close()
	eventually(t, "association reopened", func() bool {
		a := g.connTo(1, on[0])
		return a != nil && a != before && a.takesNewUE(on[0])
	})
	if n := len(m1.open()); n != gnbs || g.amfByNum(1) == nil || !usable(g, gnbs-1, 1, 2) {
		t.Fatalf("after the reconnect: %d associations", n)
	}

	// The AMF process restarts: all its associations end, the new process gets
	// an unused number and every gNB again.
	m1.mu.Lock()
	m1.num, m1.refuse = 0, true
	m1.mu.Unlock()
	for _, f := range m1.open() {
		f.Close()
	}
	eventually(t, "AMF 1 forgotten", func() bool { return g.amfByNum(1) == nil })
	if !usable(g, gnbs-1, 2) {
		t.Fatal("AMF 2 was affected")
	}
	time.Sleep(50 * time.Millisecond) // loops of the gNBs' associations end meanwhile
	m1.mu.Lock()
	m1.refuse = false
	m1.mu.Unlock()
	number := func() int { m1.mu.Lock(); defer m1.mu.Unlock(); return int(m1.num) }
	eventually(t, "restarted AMF usable", func() bool { n := number(); return n != 0 && usable(g, gnbs-1, 2, n) })
	if n := len(m1.open()); n != gnbs || number() <= 2 {
		t.Fatalf("restarted AMF: number %d, %d associations", number(), n)
	}

	// Out of the instance table and gone: nothing keeps trying to connect.
	lb.SetView(lb.View{Enabled: true, Pick: lb.PickRoundRobin, Instances: []lb.Instance{{NF: "AMF", NGAPAddr: m2.addr, Ready: true}}})
	time.Sleep(20 * time.Millisecond)
	for _, f := range m1.open() {
		f.Close()
	}
	eventually(t, "AMF 1 given up", func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.targets[m1.addr] == nil
	})
	if len(m1.open()) != 0 || !usable(g, gnbs-1, 2) {
		t.Fatal("after AMF 1 left the table")
	}

	// All gNBs leave (end of a run), then a second run.
	for _, f := range fg {
		f.Close()
	}
	eventually(t, "only association 0 left", func() bool { return len(m2.open()) == 1 })
	connectGNBs(g, 50)
	eventually(t, "second run set up", func() bool { return usable(g, 50, 2) && len(m2.open()) == 51 })
	if m2.num != 2 {
		t.Fatalf("AMF 2 became number %d", m2.num)
	}
}

// N shared associations: gNB number % N.
func TestSharedAssociations(t *testing.T) {
	const gnbs, conns = 40, 4
	m := &fakeAMF{addr: "10.0.0.1:38412"}
	g := startGW(t, conns, m)
	eventually(t, "all associations open", func() bool { return len(m.open()) == conns })
	fg := connectGNBs(g, gnbs)
	eventually(t, "every gNB set up", func() bool { return usable(g, gnbs, 1) })
	total := 0
	for _, f := range m.open() {
		on, setups := gnbsOn(f)
		for _, n := range on {
			if n%conns != on[0]%conns {
				t.Fatalf("%s carries gNBs %v", f.name, on)
			}
		}
		if setups != len(on) {
			t.Fatalf("%s: %d NG Setup Requests for %d gNBs", f.name, setups, len(on))
		}
		total += len(on)
	}
	if total != gnbs {
		t.Fatalf("%d gNBs on all associations", total)
	}
	fg[0].Close() // GNB_DOWN, the association stays
	eventually(t, "GNB_DOWN", func() bool {
		for _, f := range m.open() {
			if h, _, _ := lb.ParseFrameHdr(f.last(t)); h.Type == lb.FrameGNBDown {
				return true
			}
		}
		return false
	})
	if n := len(m.open()); n != conns {
		t.Fatalf("%d associations after a gNB left", n)
	}
}
