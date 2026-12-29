package gw

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/free5gc/ngap/ngapType"

	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/ngaptest"
	"tycustom.local/n2gw/internal/sctpx"
)

// ---- fake association ----------------------------------------------------------

type fakeConn struct {
	name  string
	keep  bool          // record what is sent (false: only count, for the allocation test)
	onTx  func([]byte)  // [N2 conns 1229] called with every message sent, may be nil
	full  atomic.Bool   // TrySend answers ErrWouldBlock
	gate  chan struct{} // non-nil: a blocking Send waits until it is closed
	in    chan []byte   // what Recv returns
	count atomic.Int64

	mu   sync.Mutex
	sent [][]byte

	closeOnce sync.Once
	closed    atomic.Bool
}

func newFake(name string) *fakeConn {
	return &fakeConn{name: name, keep: true, in: make(chan []byte, 16)}
}

func (f *fakeConn) Recv(b []byte) (sctpx.Msg, error) {
	m, ok := <-f.in
	if !ok {
		return sctpx.Msg{}, io.EOF
	}
	return sctpx.Msg{N: copy(b, m), KIn: time.Now().UnixNano()}, nil
}

func (f *fakeConn) record(b []byte) error {
	if f.closed.Load() {
		return sctpx.ErrClosed
	}
	f.count.Add(1)
	if f.keep {
		f.mu.Lock()
		f.sent = append(f.sent, bytes.Clone(b))
		f.mu.Unlock()
	}
	if f.onTx != nil {
		f.onTx(b)
	}
	return nil
}

func (f *fakeConn) Send(b []byte) error {
	if f.gate != nil {
		<-f.gate
	}
	return f.record(b)
}

func (f *fakeConn) TrySend(b []byte) error {
	if f.full.Load() {
		return sctpx.ErrWouldBlock
	}
	return f.record(b)
}

func (f *fakeConn) Close() error {
	f.closeOnce.Do(func() { f.closed.Store(true); close(f.in) })
	return nil
}

func (f *fakeConn) RemoteAddr() string { return f.name }

func (f *fakeConn) msgs() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]byte(nil), f.sent...)
}

func (f *fakeConn) last(t *testing.T) []byte {
	t.Helper()
	m := f.msgs()
	if len(m) == 0 {
		t.Fatalf("%s: nothing sent", f.name)
	}
	return m[len(m)-1]
}

// ---- helpers -------------------------------------------------------------------

// newGW: one association per AMF, shared by all gNBs. One per gNB is tested in
// conns_test.go. [N2 conns 1229]
func newGW(t *testing.T) *Gateway {
	t.Helper()
	return New(Config{
		ConnsPerAMF: 1,
		LogPath:     filepath.Join(t.TempDir(), "N2GW_log.txt"),
		Dial:        func(string) (Conn, error) { return nil, errors.New("no dialing in tests") },
	})
}

type amfRow struct {
	addr              string
	cpu               float64
	retiring, unready bool
}

func setView(rows ...amfRow) {
	v := lb.View{Enabled: true} // Seq 0 is always installed
	for _, r := range rows {
		v.Instances = append(v.Instances, lb.Instance{NF: "AMF", Addr: r.addr + "-sbi", NGAPAddr: r.addr,
			Ready: !r.unready, Retiring: r.retiring, CPU: r.cpu})
	}
	lb.SetView(v)
}

// addAMF attaches a fake AMF and answers its HELLO with num.
func addAMF(t *testing.T, g *Gateway, addr string, num uint32) (*amfConn, *fakeConn) {
	t.Helper()
	f := newFake(addr)
	a, err := g.attachAMF(addr, 0, f)
	if err != nil {
		t.Fatal(err)
	}
	h, body, ok := lb.ParseFrameHdr(f.msgs()[0])
	if !ok || h.Type != lb.FrameHello || len(body) != 4 {
		t.Fatalf("first frame to the AMF is not HELLO: %+v % x", h, body)
	}
	if !g.helloAck(a, binary.BigEndian.AppendUint32(nil, num), 0) {
		t.Fatalf("HELLO_ACK %d refused", num)
	}
	return a, f
}

func ul(t *testing.T, g *Gateway, gn *gnb, p ngapType.NGAPPDU) {
	t.Helper()
	b := ngaptest.Encode(p)
	f := make([]byte, lb.FrameHdrLen+len(b))
	copy(f[lb.FrameHdrLen:], b)
	g.uplink(gn, f, 1, 2, 0)
}

var dlSeq uint64

func dl(g *Gateway, a *amfConn, gnbNum uint32, ueKey uint64, p ngapType.NGAPPDU) []byte {
	b := ngaptest.Encode(p)
	dlSeq++
	g.downlink(a, lb.FrameHdr{Type: lb.FrameNGAP, GnbID: gnbNum, UEKey: ueKey, Seq: dlSeq}, b, 1, 2, 0)
	return b
}

// frame checks that a frame sent to an AMF is NGAP from gNB gnbNum with key, and returns its NGAP part.
func frame(t *testing.T, b []byte, gnbNum uint32, key uint64) []byte {
	t.Helper()
	h, body, ok := lb.ParseFrameHdr(b)
	if !ok || h.Type != lb.FrameNGAP || h.GnbID != gnbNum || h.UEKey != key || h.Seq == 0 {
		t.Fatalf("frame %+v, want NGAP gnb %d key %#x", h, gnbNum, key)
	}
	return body
}

func drain(g *Gateway) []rec {
	var out []rec
	g.ring.Drain(func(r *rec) { out = append(out, *r) })
	return out
}

func lastRec(t *testing.T, g *Gateway) rec {
	t.Helper()
	rs := drain(g)
	if len(rs) == 0 {
		t.Fatal("no log record")
	}
	return rs[len(rs)-1]
}

func wantRoute(t *testing.T, g *Gateway, route, why uint8) rec {
	t.Helper()
	r := lastRec(t, g)
	if r.route != route || r.why != why {
		t.Fatalf("route %s/%s, want %s/%s (%+v)", routeNames[r.route], whyNames[r.why], routeNames[route], whyNames[why], r)
	}
	return r
}

var tmsiOf = func(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

// ---- tests -----------------------------------------------------------------------

func TestUplinkRouting(t *testing.T) {
	g := newGW(t)
	a1, f1 := addAMF(t, g, "10.0.0.1:38412", 1)
	a2, f2 := addAMF(t, g, "10.0.0.2:38412", 2)
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 2}, amfRow{addr: "10.0.0.2:38412", cpu: 1})
	gc := newFake("gnb")
	gn := g.addGNB(gc)
	if gn.num != 1 {
		t.Fatalf("first gNB number %d", gn.num)
	}

	// NG Setup goes to both AMFs.
	setup := ngaptest.Encode(ngaptest.NGSetupRequest())
	ul(t, g, gn, ngaptest.NGSetupRequest())
	for _, f := range []*fakeConn{f1, f2} {
		if !bytes.Equal(frame(t, f.last(t), gn.num, lb.UEKeyGNB(gn.num)), setup) {
			t.Fatal("NG Setup Request changed on the way")
		}
	}
	if r := wantRoute(t, g, routeBcast, 0); r.amf != -1 || r.tx0 == 0 || r.tx1 < r.tx0 {
		t.Fatalf("bcast record %+v", r)
	}

	// No AMF has answered NG Setup for this gNB yet: no AMF for a new UE.
	ul(t, g, gn, ngaptest.InitialUEMessage(7, 30, nil))
	wantRoute(t, g, routeDrop, whyNoAMF)

	// The first reply reaches the gNB, the second is dropped.
	resp := dl(g, a2, gn.num, 0, ngaptest.NGSetupResponse())
	wantRoute(t, g, routeFwd, 0)
	dl(g, a1, gn.num, 0, ngaptest.NGSetupResponse())
	wantRoute(t, g, routeDedup, 0)
	if m := gc.msgs(); len(m) != 1 || !bytes.Equal(m[0], resp) {
		t.Fatalf("gNB got %d messages", len(m))
	}

	// New UE: lowest CPU (AMF 2).
	ul(t, g, gn, ngaptest.InitialUEMessage(7, 30, nil))
	frame(t, f2.last(t), gn.num, lb.UEKeyRAN(gn.num, 7))
	if r := wantRoute(t, g, routeNew, 0); r.amf != 2 || r.ranUe != 7 || r.amfUe != -1 || r.pdu != 0 || r.proc != 15 {
		t.Fatalf("new UE record %+v", r)
	}

	// AMF UE NGAP ID 100005 belongs to AMF 1, whatever its CPU.
	ul(t, g, gn, ngaptest.UplinkNASTransport(100005, 7))
	frame(t, f1.last(t), gn.num, 100005)
	if r := wantRoute(t, g, routeNGAPID, 0); r.amf != 1 || r.amfUe != 100005 {
		t.Fatalf("ngapid record %+v", r)
	}

	// 5G-TMSI of AMF 1 goes back to AMF 1; of an unknown AMF 7 it is a new UE.
	ul(t, g, gn, ngaptest.InitialUEMessage(8, 30, tmsiOf(100009)))
	frame(t, f1.last(t), gn.num, lb.UEKeyRAN(gn.num, 8))
	wantRoute(t, g, routeTMSI, 0)
	ul(t, g, gn, ngaptest.InitialUEMessage(9, 30, tmsiOf(700001)))
	frame(t, f2.last(t), gn.num, lb.UEKeyRAN(gn.num, 9))
	wantRoute(t, g, routeTMSIMiss, 0)

	// An AMF UE NGAP ID of no connected AMF is dropped.
	ul(t, g, gn, ngaptest.UEContextReleaseComplete(500001, 7))
	if r := wantRoute(t, g, routeDrop, whyNoAMF); r.amf != 5 {
		t.Fatalf("drop record %+v", r)
	}
	// Error Indication with UE ids follows the AMF id; without, it is broadcast.
	ul(t, g, gn, ngaptest.ErrorIndication(200003, 9))
	frame(t, f2.last(t), gn.num, 200003)
	wantRoute(t, g, routeNGAPID, 0)
	ul(t, g, gn, ngaptest.ErrorIndication(-1, -1))
	wantRoute(t, g, routeBcast, 0)
	// RAN id only, not an InitialUEMessage: no route.
	ul(t, g, gn, ngaptest.ErrorIndication(-1, 9))
	wantRoute(t, g, routeDrop, whyNoUERoute)

	// Downlink is forwarded byte for byte, without the frame header.
	down := dl(g, a2, gn.num, 200001, ngaptest.DownlinkNASTransport(200001, 7))
	if !bytes.Equal(gc.last(t), down) {
		t.Fatal("downlink NGAP changed on the way")
	}
	if r := wantRoute(t, g, routeFwd, 0); r.amfUe != 200001 || r.ranUe != -1 || r.amf != 2 || r.dir != dirDL {
		t.Fatalf("downlink record %+v", r)
	}

	// Retiring AMF 2: new UEs go to AMF 1, its own UEs still reach it.
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 2}, amfRow{addr: "10.0.0.2:38412", cpu: 1, retiring: true})
	ul(t, g, gn, ngaptest.InitialUEMessage(10, 30, nil))
	frame(t, f1.last(t), gn.num, lb.UEKeyRAN(gn.num, 10))
	ul(t, g, gn, ngaptest.UplinkNASTransport(200001, 7))
	frame(t, f2.last(t), gn.num, 200001)

	// AMF Status Indication from AMF 1 is swallowed and AMF 1 takes no new UE.
	n := len(gc.msgs())
	dl(g, a1, gn.num, 0, ngaptest.AMFStatusIndication())
	wantRoute(t, g, routeSwallow, 0)
	dl(g, a1, gn.num, 0, ngaptest.OverloadStart())
	wantRoute(t, g, routeSwallow, 0)
	if len(gc.msgs()) != n || !a1.amf.exiting.Load() {
		t.Fatal("AMF Status Indication reached the gNB")
	}
	ul(t, g, gn, ngaptest.InitialUEMessage(11, 30, nil))
	wantRoute(t, g, routeDrop, whyNoAMF) // AMF 1 exiting, AMF 2 retiring
	ul(t, g, gn, ngaptest.UplinkNASTransport(100005, 7))
	frame(t, f1.last(t), gn.num, 100005) // but its UEs still reach it
}

// [LB 1221] lb.pick round_robin: new UEs go to the usable AMFs in turn, whatever
// their CPU; UEs that have an AMF still go to theirs. No allocation either (P5).
func TestRoundRobin(t *testing.T) {
	g := newGW(t)
	view := lb.View{Enabled: true, Pick: lb.PickRoundRobin}
	var fakes []*fakeConn
	gn := g.addGNB(newFake("gnb"))
	ul(t, g, gn, ngaptest.NGSetupRequest())
	for i, addr := range []string{"10.0.0.1:38412", "10.0.0.2:38412", "10.0.0.3:38412"} {
		a, f := addAMF(t, g, addr, uint32(i+1))
		dl(g, a, gn.num, 0, ngaptest.NGSetupResponse())
		f.keep = false
		f.count.Store(0)
		fakes = append(fakes, f)
		view.Instances = append(view.Instances, lb.Instance{NF: "AMF", NGAPAddr: addr, Ready: true, CPU: float64(i)})
	}
	lb.SetView(view)
	send := func(n int) (got [3]int64) {
		t.Helper()
		var before [3]int64
		for i, f := range fakes {
			before[i] = f.count.Load()
		}
		for ue := range n {
			ul(t, g, gn, ngaptest.InitialUEMessage(int64(ue+1), 30, nil))
		}
		for i, f := range fakes {
			got[i] = f.count.Load() - before[i]
		}
		return got
	}
	if got := send(30); got != [3]int64{10, 10, 10} {
		t.Fatalf("30 new UEs: %v", got)
	}
	ul(t, g, gn, ngaptest.UplinkNASTransport(300005, 7))
	if n := fakes[2].count.Load(); n != 11 {
		t.Fatalf("AMF 3 got %d messages, want 10 and that of its own UE", n)
	}
	view.Instances = slices.Clone(view.Instances) // a gateway of another test may still read the old table
	view.Instances[1].Retiring = true
	lb.SetView(view)
	if got := send(30); got != [3]int64{15, 0, 15} {
		t.Fatalf("with AMF 2 retiring: %v", got)
	}

	b := ngaptest.Encode(ngaptest.InitialUEMessage(3, 40, nil))
	msg := make([]byte, lb.FrameHdrLen+len(b))
	copy(msg[lb.FrameHdrLen:], b)
	if n := testing.AllocsPerRun(1000, func() { g.uplink(gn, msg, 1, 2, 0) }); n != 0 {
		t.Errorf("%.1f allocations per new UE", n)
	}
}

func TestReplayAndLateAMF(t *testing.T) {
	g := newGW(t)
	gc := newFake("gnb")
	gn := g.addGNB(gc)

	// The gNB asks before any AMF is up: the request is kept.
	ul(t, g, gn, ngaptest.NGSetupRequest())
	wantRoute(t, g, routeBcast, 0)

	// The first AMF gets it as a replay; its answer is the gNB's first one, so
	// it is forwarded.
	a1, f1 := addAMF(t, g, "10.0.0.1:38412", 1)
	if !bytes.Equal(frame(t, f1.last(t), gn.num, lb.UEKeyGNB(gn.num)), ngaptest.Encode(ngaptest.NGSetupRequest())) {
		t.Fatal("replayed request differs")
	}
	if r := wantRoute(t, g, routeReplay, 0); r.amf != 1 || r.gnb != gn.num || r.proc != 21 {
		t.Fatalf("replay record %+v", r)
	}
	dl(g, a1, gn.num, 0, ngaptest.NGSetupResponse())
	wantRoute(t, g, routeFwd, 0)

	// A later AMF with lower CPU: replayed to, not usable before it answers,
	// its answer is not forwarded.
	a3, f3 := addAMF(t, g, "10.0.0.3:38412", 3)
	frame(t, f3.last(t), gn.num, lb.UEKeyGNB(gn.num))
	drain(g)
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 5}, amfRow{addr: "10.0.0.3:38412", cpu: 0})
	ul(t, g, gn, ngaptest.InitialUEMessage(1, 30, nil))
	frame(t, f1.last(t), gn.num, lb.UEKeyRAN(gn.num, 1))
	drain(g)
	dl(g, a3, gn.num, 0, ngaptest.NGSetupResponse())
	wantRoute(t, g, routeDedup, 0)
	if len(gc.msgs()) != 1 {
		t.Fatal("replayed NG Setup Response reached the gNB")
	}
	ul(t, g, gn, ngaptest.InitialUEMessage(2, 30, nil))
	frame(t, f3.last(t), gn.num, lb.UEKeyRAN(gn.num, 2))

	// An AMF that refused NG Setup never gets new UEs of that gNB.
	a4, _ := addAMF(t, g, "10.0.0.4:38412", 4)
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 5}, amfRow{addr: "10.0.0.3:38412", cpu: 1}, amfRow{addr: "10.0.0.4:38412", cpu: 0})
	dl(g, a4, gn.num, 0, ngaptest.NGSetupFailure())
	ul(t, g, gn, ngaptest.InitialUEMessage(3, 30, nil))
	frame(t, f3.last(t), gn.num, lb.UEKeyRAN(gn.num, 3))
}

func TestReplyToAMFInitiated(t *testing.T) {
	g := newGW(t)
	a1, f1 := addAMF(t, g, "10.0.0.1:38412", 1)
	_, f2 := addAMF(t, g, "10.0.0.2:38412", 2)
	gc := newFake("gnb")
	gn := g.addGNB(gc)

	reset := dl(g, a1, gn.num, 0, ngaptest.NGReset())
	if !bytes.Equal(gc.last(t), reset) {
		t.Fatal("AMF-initiated NG Reset not forwarded")
	}
	n1, n2 := len(f1.msgs()), len(f2.msgs())
	ul(t, g, gn, ngaptest.NGResetAcknowledge())
	if r := wantRoute(t, g, routeReply, 0); r.amf != 1 {
		t.Fatalf("reply record %+v", r)
	}
	if len(f1.msgs()) != n1+1 || len(f2.msgs()) != n2 {
		t.Fatal("reply did not go to the initiating AMF only")
	}
	frame(t, f1.last(t), gn.num, lb.UEKeyGNB(gn.num))

	// A reply nobody asked for is dropped.
	gn2 := g.addGNB(newFake("gnb2"))
	ul(t, g, gn2, ngaptest.NGResetAcknowledge())
	wantRoute(t, g, routeDrop, whyNoReply)
}

func TestBacklogKeepsOrder(t *testing.T) {
	g := newGW(t)
	_, f2 := addAMF(t, g, "10.0.0.2:38412", 2)
	gn := g.addGNB(newFake("gnb"))
	before := len(f2.msgs())

	f2.gate = make(chan struct{})
	f2.full.Store(true)
	ul(t, g, gn, ngaptest.UplinkNASTransport(200001, 1)) // EAGAIN: queued, writer blocks in Send
	f2.full.Store(false)
	ul(t, g, gn, ngaptest.UplinkNASTransport(200002, 2)) // must queue behind, not overtake
	if rs := drain(g); len(rs) != 0 {
		t.Fatalf("queued messages logged by the reader: %+v", rs)
	}
	close(f2.gate)
	deadline := time.Now().Add(5 * time.Second)
	for len(f2.msgs()) < before+2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	m := f2.msgs()[before:]
	if len(m) != 2 {
		t.Fatalf("%d messages sent", len(m))
	}
	frame(t, m[0], gn.num, 200001)
	frame(t, m[1], gn.num, 200002)
	var rs []rec
	for len(rs) < 2 && time.Now().Before(deadline) {
		rs = append(rs, drain(g)...)
		time.Sleep(time.Millisecond)
	}
	if len(rs) != 2 || !rs[0].queued || !rs[1].queued || rs[0].amfUe != 200001 || rs[1].tx1 == 0 {
		t.Fatalf("records %+v", rs)
	}
}

func TestBacklogLimit(t *testing.T) {
	g := New(Config{ConnsPerAMF: 1, LogPath: filepath.Join(t.TempDir(), "x"), BacklogMax: 1,
		Dial: func(string) (Conn, error) { return nil, errors.New("no") }})
	_, f2 := addAMF(t, g, "10.0.0.2:38412", 2)
	gn := g.addGNB(newFake("gnb"))
	f2.gate = make(chan struct{})
	f2.full.Store(true)
	ul(t, g, gn, ngaptest.UplinkNASTransport(200001, 1)) // the writer takes it and blocks
	b := &g.connTo(2, gn.num).bl
	queued := func() int { b.mu.Lock(); defer b.mu.Unlock(); return len(b.q) - b.head }
	deadline := time.Now().Add(5 * time.Second)
	for b.n.Load() != 1 || queued() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("writer did not take the first message")
		}
		time.Sleep(time.Millisecond)
	}
	ul(t, g, gn, ngaptest.UplinkNASTransport(200002, 1)) // fills the backlog
	ul(t, g, gn, ngaptest.UplinkNASTransport(200003, 1)) // over the limit
	wantRoute(t, g, routeDrop, whyBacklogFull)
	if g.blDropped.Load() != 1 {
		t.Fatalf("backlog drops %d", g.blDropped.Load())
	}
	close(f2.gate)
}

// [DL backlog 1221] A gNB that does not read holds up only itself: the AMF
// reader goes on to other gNBs, and the slow gNB gets its messages in order
// once it reads again.
func TestDownlinkBacklog(t *testing.T) {
	g := newGW(t)
	a1, _ := addAMF(t, g, "10.0.0.1:38412", 1)
	slow, fast := newFake("gnb-slow"), newFake("gnb-fast")
	gs, gf := g.addGNB(slow), g.addGNB(fast)
	drain(g)

	slow.gate = make(chan struct{})
	slow.full.Store(true)
	m1 := dl(g, a1, gs.num, 100001, ngaptest.DownlinkNASTransport(100001, 1)) // EAGAIN: queued, the writer blocks in Send
	slow.full.Store(false)
	m2 := dl(g, a1, gs.num, 100001, ngaptest.DownlinkNASTransport(100001, 2)) // must queue behind m1, not overtake it
	m3 := dl(g, a1, gf.num, 100002, ngaptest.DownlinkNASTransport(100002, 1)) // another gNB: sent at once
	if got := fast.msgs(); len(got) != 1 || !bytes.Equal(got[0], m3) {
		t.Fatalf("the other gNB got %d message(s) while one gNB was stuck", len(got))
	}
	if r := lastRec(t, g); r.queued || r.route != routeFwd || r.gnb != gf.num || r.tx1 == 0 {
		t.Fatalf("record of the direct send %+v", r)
	}
	if len(slow.msgs()) != 0 {
		t.Fatal("the stuck gNB got a message before it read again")
	}

	close(slow.gate)
	deadline := time.Now().Add(5 * time.Second)
	for len(slow.msgs()) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	m := slow.msgs()
	if len(m) != 2 || !bytes.Equal(m[0], m1) || !bytes.Equal(m[1], m2) {
		t.Fatalf("stuck gNB got %d message(s), or out of order", len(m))
	}
	var rs []rec
	for len(rs) < 2 && time.Now().Before(deadline) {
		rs = append(rs, drain(g)...)
		time.Sleep(time.Millisecond)
	}
	if len(rs) != 2 || !rs[0].queued || !rs[1].queued || rs[0].dir != dirDL || rs[0].gnb != gs.num ||
		rs[0].route != routeFwd || rs[1].tx1 == 0 {
		t.Fatalf("records %+v", rs)
	}
}

func TestDownlinkBacklogLimit(t *testing.T) {
	g := New(Config{ConnsPerAMF: 1, LogPath: filepath.Join(t.TempDir(), "x"), GNBBacklogMax: 1,
		Dial: func(string) (Conn, error) { return nil, errors.New("no") }})
	a1, _ := addAMF(t, g, "10.0.0.1:38412", 1)
	slow := newFake("gnb")
	gs := g.addGNB(slow)
	slow.gate = make(chan struct{})
	slow.full.Store(true)
	dl(g, a1, gs.num, 100001, ngaptest.DownlinkNASTransport(100001, 1)) // the writer takes it and blocks
	b := &gs.bl
	queued := func() int { b.mu.Lock(); defer b.mu.Unlock(); return len(b.q) - b.head }
	deadline := time.Now().Add(5 * time.Second)
	for b.n.Load() != 1 || queued() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("writer did not take the first message")
		}
		time.Sleep(time.Millisecond)
	}
	dl(g, a1, gs.num, 100001, ngaptest.DownlinkNASTransport(100001, 1)) // fills the backlog
	dl(g, a1, gs.num, 100001, ngaptest.DownlinkNASTransport(100001, 1)) // over the limit
	wantRoute(t, g, routeDrop, whyBacklogFull)
	if g.dlBlDropped.Load() != 1 || g.blDropped.Load() != 0 {
		t.Fatalf("gNB backlog drops %d, AMF backlog drops %d", g.dlBlDropped.Load(), g.blDropped.Load())
	}
	close(slow.gate)
}

func TestGNBDownAndAMFGone(t *testing.T) {
	g := newGW(t)
	a1, f1 := addAMF(t, g, "10.0.0.1:38412", 1)
	_, f2 := addAMF(t, g, "10.0.0.2:38412", 2)
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 0}, amfRow{addr: "10.0.0.2:38412", cpu: 1})
	gc := newFake("gnb")
	gn := g.addGNB(gc)
	ul(t, g, gn, ngaptest.NGSetupRequest())
	dl(g, a1, gn.num, 0, ngaptest.NGSetupResponse())

	g.dropAMF(a1, io.EOF)
	ul(t, g, gn, ngaptest.UplinkNASTransport(100001, 1))
	wantRoute(t, g, routeDrop, whyNoAMF)
	ul(t, g, gn, ngaptest.InitialUEMessage(5, 30, tmsiOf(100002)))
	wantRoute(t, g, routeDrop, whyNoAMF) // tmsi_miss, and AMF 2 has not set up the gNB
	if _, ok := (*g.byAddr.Load())["10.0.0.1:38412"]; ok {
		t.Fatal("dropped AMF still in byAddr")
	}

	g.removeGNB(gn)
	h, body, ok := lb.ParseFrameHdr(f2.last(t))
	if !ok || h.Type != lb.FrameGNBDown || h.GnbID != gn.num || len(body) != 0 {
		t.Fatalf("GNB_DOWN %+v", h)
	}
	if n := len(f1.msgs()); n != 2 { // HELLO, NG Setup Request; nothing after it was dropped
		t.Fatalf("dropped AMF got %d messages", n)
	}
	if !gc.closed.Load() || g.gnbByNum(gn.num) != nil {
		t.Fatal("gNB not removed")
	}
	if g2 := g.addGNB(newFake("gnb-b")); g2.num != gn.num+1 {
		t.Fatalf("gNB number reused: %d", g2.num)
	}
}

func TestAMFNumbers(t *testing.T) {
	g := newGW(t)
	a, f := addAMF(t, g, "10.0.0.1:38412", 7) // an AMF that already had number 7
	if a.amf.num.Load() != 7 || binary.BigEndian.Uint32(f.msgs()[0][lb.FrameHdrLen:]) != 1 {
		t.Fatal("HELLO / HELLO_ACK numbers")
	}
	f2 := newFake("b")
	b, _ := g.attachAMF("10.0.0.2:38412", 0, f2)
	if s := binary.BigEndian.Uint32(f2.msgs()[0][lb.FrameHdrLen:]); s != 8 {
		t.Fatalf("suggested %d after an ACK of 7", s)
	}
	if g.helloAck(b, binary.BigEndian.AppendUint32(nil, 7), 0) {
		t.Fatal("two AMFs with number 7")
	}
	if g.helloAck(b, []byte{0, 0, 0, 0}, 0) || g.helloAck(b, []byte{1}, 0) {
		t.Fatal("bad HELLO_ACK accepted")
	}
}

// The reader loops themselves, with fake associations.
func TestReaderLoops(t *testing.T) {
	g := newGW(t)
	fa := newFake("10.0.0.1:38412")
	done := make(chan struct{})
	go func() { g.serveAMF("10.0.0.1:38412", 0, fa); close(done) }()
	ack := make([]byte, lb.FrameHdrLen+4)
	lb.PutFrameHdr(ack, lb.FrameHdr{Type: lb.FrameHelloAck})
	binary.BigEndian.PutUint32(ack[lb.FrameHdrLen:], 1)
	fa.in <- ack
	deadline := time.Now().Add(5 * time.Second)
	for g.amfByNum(1) == nil {
		if time.Now().After(deadline) {
			t.Fatal("HELLO_ACK not handled")
		}
		time.Sleep(time.Millisecond)
	}

	fg := newFake("gnb")
	gdone := make(chan struct{})
	go func() { g.serveGNB(fg); close(gdone) }()
	fg.in <- ngaptest.Encode(ngaptest.NGSetupRequest())
	for len(fa.msgs()) < 2 {
		if time.Now().After(deadline) {
			t.Fatal("NG Setup Request not forwarded")
		}
		time.Sleep(time.Millisecond)
	}
	resp := ngaptest.Encode(ngaptest.NGSetupResponse())
	f := make([]byte, lb.FrameHdrLen+len(resp))
	lb.PutFrameHdr(f, lb.FrameHdr{Type: lb.FrameNGAP, GnbID: 1, Seq: 1})
	copy(f[lb.FrameHdrLen:], resp)
	fa.in <- f
	for len(fg.msgs()) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("NG Setup Response not forwarded")
		}
		time.Sleep(time.Millisecond)
	}
	fg.Close() // gNB goes away: GNB_DOWN to the AMF
	<-gdone
	if h, _, _ := lb.ParseFrameHdr(fa.last(t)); h.Type != lb.FrameGNBDown {
		t.Fatalf("last frame to the AMF: %+v", h)
	}
	fa.Close()
	<-done
	if g.amfByNum(1) != nil {
		t.Fatal("AMF still registered after its association ended")
	}
}

// Plan 5.6 P3: no allocation per forwarded message, log record included.
func TestNoAllocations(t *testing.T) {
	g := newGW(t)
	a1, f1 := addAMF(t, g, "10.0.0.1:38412", 1)
	setView(amfRow{addr: "10.0.0.1:38412", cpu: 0})
	gc := newFake("gnb")
	gn := g.addGNB(gc)
	ul(t, g, gn, ngaptest.NGSetupRequest())
	dl(g, a1, gn.num, 0, ngaptest.NGSetupResponse())
	f1.keep, gc.keep = false, false

	mk := func(p ngapType.NGAPPDU) []byte {
		b := ngaptest.Encode(p)
		f := make([]byte, lb.FrameHdrLen+len(b))
		copy(f[lb.FrameHdrLen:], b)
		return f
	}
	initUE := mk(ngaptest.InitialUEMessage(3, 40, nil))
	upNAS := mk(ngaptest.UplinkNASTransport(100001, 3))
	down := ngaptest.Encode(ngaptest.DownlinkNASTransport(100001, 3))
	hdr := lb.FrameHdr{Type: lb.FrameNGAP, GnbID: gn.num, UEKey: 100001, Seq: 9}
	for name, fn := range map[string]func(){
		"uplink new UE":   func() { g.uplink(gn, initUE, 1, 2, 0) },
		"uplink ngapid":   func() { g.uplink(gn, upNAS, 1, 2, 0) },
		"downlink to gNB": func() { g.downlink(a1, hdr, down, 1, 2, 0) },
	} {
		if n := testing.AllocsPerRun(1000, fn); n != 0 {
			t.Errorf("%s: %.1f allocations per message", name, n)
		}
		drain(g)
	}
	if f1.count.Load() < 2000 || gc.count.Load() < 1000 {
		t.Fatalf("sent %d / %d", f1.count.Load(), gc.count.Load())
	}
}

func TestLogLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "N2GW_log.txt")
	g := New(Config{ConnsPerAMF: 1, LogPath: path, Dial: func(string) (Conn, error) { return nil, errors.New("no") }})
	lb.SetView(lb.View{Enabled: true}) // no AMF rows: the manager has nothing to dial
	g.Start()
	a1, _ := addAMF(t, g, "10.0.0.1:38412", 1)
	gn := g.addGNB(newFake("gnb"))
	ul(t, g, gn, ngaptest.NGSetupRequest())
	dl(g, a1, gn.num, 0, ngaptest.NGSetupResponse())
	ul(t, g, gn, ngaptest.UEContextReleaseComplete(900001, 1)) // dropped: no AMF 9
	time.Sleep(30 * time.Millisecond)
	g.Close()

	fh, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	var lines []map[string]any
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("not JSON: %s: %v", sc.Text(), err)
		}
		lines = append(lines, m)
	}
	var routes []any
	sawSummary := false
	for _, m := range lines {
		if m["type"] == "summary" {
			sawSummary = true
			if m["ul"] == nil || m["backlog_max"] == nil || m["ring_dropped"].(float64) != 0 ||
				m["gnb_backlog_dropped"] == nil || m["gnb_backlog_max"] == nil || m["amf_conns"] == nil { // [DL backlog 1221]
				t.Fatalf("summary %v", m)
			}
			continue
		}
		routes = append(routes, m["route"])
		for _, k := range []string{"nf", "dir", "gnb", "amf", "seq", "proc", "pdu", "amf_ue_id", "ran_ue_id",
			"route", "kin", "rx", "tx0", "tx1", "queued", "full_decode"} {
			if _, ok := m[k]; !ok {
				t.Fatalf("line without %s: %v", k, m)
			}
		}
	}
	if len(routes) != 3 || routes[0] != "bcast" || routes[1] != "fwd" || routes[2] != "drop" || !sawSummary {
		t.Fatalf("routes %v summary %v (%d lines)", routes, sawSummary, len(lines))
	}
	last := lines[len(lines)-2]
	if last["route"] != "drop" || last["why"] != "no_amf" || last["amf_ue_id"].(float64) != 900001 {
		t.Fatalf("drop line %v", last)
	}
}
