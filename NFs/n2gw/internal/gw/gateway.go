// Package gw is the N2 gateway ([LB 1219], modify_plan/LB_plan_1219.md section 5,
// logging 16.0-16.3): gNBs connect only to it, and it keeps SCTP associations to
// every AMF instance and forwards NGAP between them.
//
// [N2 conns 1229] Associations to one AMF (plan 20): number 0 opens first, gets
// the AMF number (HELLO) and belongs to no gNB; then one more for every connected
// gNB, which carries only that gNB's messages, as if the gNB were connected to
// the AMF directly. It is opened when the gNB connects and closed when it leaves.
// Config.ConnsPerAMF = N instead shares N associations: gNB number % N.
// Until 12-29 all gNBs shared one.
//
// Uplink (gNB -> AMF), plan 5.3. One reader goroutine per gNB reads a message
// into buf[21:], parses it with the light parser (ngapx, P1), picks the AMF,
// writes the 21-byte frame header (lb/frame.go) into buf[:21] and sends
// buf[:21+n], all on that goroutine (P2, P3):
//   - InitialUEMessage with FiveG-S-TMSI: the AMF numbered 5G-TMSI/100000; if it
//     is not connected (or has not set up this gNB) as a new UE (tmsi_miss);
//   - InitialUEMessage without it (new UE): among the AMFs that are handshaked
//     (HELLO_ACK), have answered NG Setup for this gNB, are not exiting (sent
//     AMF Status Indication) and are Ready, not Retiring, not Down in the
//     instance table (lb.Current()): the lowest CPU, a tie goes to the first,
//     or [LB 1221] each in turn (lb.pick: round_robin);
//   - with AMF-UE-NGAP-ID: the AMF numbered id/100000 (retiring ones too);
//   - non-UE request (NG Setup, RAN Configuration Update, NG Reset, Error
//     Indication without UE ids, ...): every handshaked AMF; NG Setup Request is
//     kept per gNB for replay to AMFs that connect later;
//   - non-UE reply to an AMF-initiated procedure: the AMF recorded for
//     (gNB, procedure code).
//
// Sends to an AMF use MSG_DONTWAIT; on EAGAIN the message is copied into that
// association's backlog, which its own writer goroutine sends blocking and in
// order (P8).
//
// Downlink (AMF -> gNB), plan 5.4. One reader goroutine per association reads a frame,
// looks only at the frame header and the first two NGAP bytes, and sends
// buf[21:] to the gNB by number: replies to broadcast requests are forwarded
// once per gNB (dedup), AMF Status Indication / Overload Start, Stop / AMF
// Configuration Update are swallowed (E23), and AMF-initiated non-UE procedures
// are recorded for the reply routing above.
//
// [LB 1219 DL backlog 1221] Sends to a gNB work like sends to an AMF: MSG_DONTWAIT,
// and on EAGAIN the message goes into that gNB's own backlog and writer
// goroutine. Before, the AMF reader sent blocking, so one gNB that stopped
// reading stopped that AMF's downlink to every gNB, and then the AMF's own
// writes to the gateway.
//
// AMF numbers come from the HELLO handshake (plan 5.4, E3) and are never reused
// in this process. The forwarding paths take no lock and allocate nothing
// (P4, P5); membership changes (connect, disconnect, HELLO_ACK) are the only
// users of Gateway.mu and publish copy-on-write snapshots read atomically.
//
// Every forwarded (or dropped) message is one fixed-size record in a lock-free
// ring (lb.Ring); a writer goroutine formats them into N2GW_log every 10 ms
// (plan 16.0, 16.3; log.go).
package gw

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/sctpx"
)

// LogEnabled is the compile-time switch of N2GW_log (plan 16.0, 5.6 P6). false:
// no ring, no writer goroutine, no file, no clock reads on the forwarding path,
// and main does not turn on SO_TIMESTAMPNS.
const LogEnabled = true

const (
	// maxMsg is the receive buffer of each reader goroutine. NGAP messages of
	// registration and PDU session setup are a few hundred bytes to a few KiB.
	maxMsg = 256 << 10
	// maxFrame is the same for a reader of an AMF association. [N2 conns 1229]
	// Smaller: there is one per gNB and AMF.
	maxFrame = 64 << 10

	// maxDials is how many associations to one AMF are opened at the same time.
	// [N2 conns 1229] The AMF's accept queue holds 128 (syscall.SOMAXCONN); one
	// more would be refused.
	maxDials = 64

	defaultBacklogMax     = 65536 // P8: per AMF association; beyond it a message is dropped and logged
	defaultGNBBacklogMax  = 65536 // [DL backlog 1221] the same, per gNB
	defaultReconnectEvery = time.Second
	defaultPollEvery      = 100 * time.Millisecond
	defaultHelloWarnAfter = 5 * time.Second
)

// Conn is one SCTP association. *sctpx.Conn implements it; the tests use a fake.
type Conn interface {
	Recv(b []byte) (sctpx.Msg, error) // one reader at a time
	Send(b []byte) error              // blocking; safe from many goroutines
	TrySend(b []byte) error           // MSG_DONTWAIT; sctpx.ErrWouldBlock when full
	Close() error
	RemoteAddr() string
}

// Config of a Gateway; zero durations and sizes take the defaults above.
type Config struct {
	Dial           func(addr string) (Conn, error) // connect to an AMF's NGAP address
	LogPath        string                          // N2GW_log
	ReconnectEvery time.Duration                   // between attempts to (re)connect an AMF
	PollEvery      time.Duration                   // how often the instance table is checked for AMFs
	HelloWarnAfter time.Duration                   // log when an AMF has not answered HELLO by then
	BacklogMax     int                             // P8 bound, per AMF association
	GNBBacklogMax  int                             // [DL backlog 1221] the same bound, per gNB
	ConnsPerAMF    int                             // [N2 conns 1229] 0: one per gNB; N: N shared by all gNBs
}

// Gateway holds the gNB and AMF associations.
type Gateway struct {
	cfg Config

	// mu serialises membership changes only: gNB/AMF connect and disconnect,
	// HELLO_ACK, NG Setup Request storage, AMF numbering, sessions. The
	// forwarding paths never take it.
	mu      sync.Mutex
	nextGnb uint32             // last gNB number handed out; numbers start at 1 and are never reused
	nextAMF uint32             // next AMF number to suggest in HELLO; starts at 1, never reused
	targets map[string]*target // AMF NGAP address -> its (re)connect loops

	// Copy-on-write snapshots, replaced under mu, read without a lock.
	gnbs   atomic.Pointer[[]*gnb]          // index = gNB number
	amfs   atomic.Pointer[[]*amf]          // index = AMF number (after HELLO_ACK)
	byAddr atomic.Pointer[map[string]*amf] // NGAP address -> AMF with a live association

	ulSeq       atomic.Uint64 // the gateway's sequence number of uplink frames (plan 5.2)
	shardSeq    atomic.Uint64 // gives every producer goroutine its own ring shard
	fullDecodes atomic.Uint64 // light parser failed, full decode used (plan 5.6 P1)
	blDropped   atomic.Uint64 // messages dropped because an AMF's backlog was full (P8)
	dlBlDropped atomic.Uint64 // [DL backlog 1221] messages dropped because a gNB's backlog was full

	ring    *lb.Ring[rec] // N2GW_log records; nil when !LogEnabled
	logStop chan struct{}
	logDone chan struct{}
	started atomic.Bool
}

// gnb is one connected gNB.
type gnb struct {
	num uint32
	c   Conn

	// setupReq is the NGAP bytes of its last NG Setup Request, replayed to every
	// AMF that connects later (plan 5.4). Under Gateway.mu; never modified in
	// place, so a reader may keep using a slice it took under the lock.
	setupReq []byte

	// pending[proc]: the gNB sent a broadcast request (NG Setup, RAN
	// Configuration Update, NG Reset) whose first reply is still to be forwarded
	// (plan E4). The first reply clears it; later ones are dropped (dedup).
	pending [256]atomic.Bool

	// replyTo[proc]: number of the AMF that last started the non-UE procedure
	// proc towards this gNB; the gNB's reply goes back there (plan 5.3, E4).
	replyTo [256]atomic.Uint32

	// bl holds what could not be sent to this gNB without blocking; its writer
	// goroutine runs from addGNB to removeGNB. [DL backlog 1221]
	bl backlog
}

// sendDL sends one NGAP message to the gNB, never blocking the AMF reader that
// calls it: see send. Several AMF readers may call it at once; each AMF's own
// messages keep their order, and messages of different AMFs belong to different
// UEs, so their relative order does not matter. [DL backlog 1221]
func (gn *gnb) sendDL(msg []byte, r *rec) (queued bool, why uint8) {
	return send(gn.c, &gn.bl, msg, r, true)
}

// amf is one AMF instance with at least one live association. [N2 conns 1229]
// When the last one ends it is forgotten; the next connect makes a new one.
type amf struct {
	addr    string        // NGAP address
	suggest uint32        // the number HELLO offers it; never offered to another AMF
	num     atomic.Uint32 // its number, from the first HELLO_ACK; 0 before
	exiting atomic.Bool   // sent AMF Status Indication: no new UEs (plan 5.4, E23)
	live    int           // associations attached; under Gateway.mu

	// conns[slot] is the association of that slot, nil if there is none. An
	// element is replaced in place, the slice only to grow it; both under
	// Gateway.mu. Read without a lock.
	conns atomic.Pointer[[]atomic.Pointer[amfConn]]
}

func (a *amf) conn(slot uint32) *amfConn {
	s := *a.conns.Load()
	if uint64(slot) >= uint64(len(s)) {
		return nil
	}
	return s[slot].Load()
}

// setConn: under Gateway.mu.
func (a *amf) setConn(slot uint32, c *amfConn) {
	s := *a.conns.Load()
	if int(slot) >= len(s) {
		grown := make([]atomic.Pointer[amfConn], max(2*len(s), int(slot)+1))
		for i := range s {
			grown[i].Store(s[i].Load())
		}
		s = grown
		a.conns.Store(&s)
	}
	s[slot].Store(c)
}

// amfConn is one association with one AMF instance. A reconnect makes a new one.
type amfConn struct {
	amf  *amf
	slot uint32 // see slotOf
	c    Conn

	up   atomic.Bool // HELLO_ACK received and the association alive
	gone atomic.Bool // the association ended

	// setup is a bitset over gNB numbers: the AMF answered that gNB's NG Setup
	// Request successfully. Only then may new UEs of that gNB go to it: the AMF
	// drops UE messages of a gNB it has no context for (plan 5.4). Written by
	// this association's reader goroutine only (copy-on-write).
	setup atomic.Pointer[[]uint64]

	bl backlog
}

func newAMFConn(p *amf, slot uint32, c Conn, limit int, dropped *atomic.Uint64) *amfConn {
	a := &amfConn{amf: p, slot: slot, c: c}
	empty := []uint64{}
	a.setup.Store(&empty)
	a.bl.init(limit, dropped)
	return a
}

func (a *amfConn) setupDone(g uint32) bool {
	s := *a.setup.Load()
	w := int(g / 64)
	return w < len(s) && s[w]&(1<<(g%64)) != 0
}

func (a *amfConn) markSetup(g uint32) {
	if a.setupDone(g) {
		return
	}
	old := *a.setup.Load()
	w := int(g / 64)
	n := make([]uint64, max(len(old), w+1))
	copy(n, old)
	n[w] |= 1 << (g % 64)
	a.setup.Store(&n)
}

// takesUE: a UE of gNB g that belongs to this AMF (by its 5G-TMSI) can be sent here.
func (a *amfConn) takesUE(g uint32) bool { return a.up.Load() && a.setupDone(g) }

// takesNewUE: this AMF may be chosen for a new UE of gNB g (the instance-table
// conditions are checked by pickNew).
func (a *amfConn) takesNewUE(g uint32) bool { return a.takesUE(g) && !a.amf.exiting.Load() }

// target is one AMF NGAP address of the instance table. Every slot in slots has
// its own connect/reconnect loop (runSession).
type target struct {
	addr    string
	dialing chan struct{} // holds one element per connect in progress, at most maxDials
	failing atomic.Bool   // the last connect failed; logged once per failure streak

	// under Gateway.mu
	wanted bool // in the table and not Down
	slots  map[uint32]bool
}

// New makes a Gateway; Start begins its background work.
func New(cfg Config) *Gateway {
	if cfg.ReconnectEvery <= 0 {
		cfg.ReconnectEvery = defaultReconnectEvery
	}
	if cfg.PollEvery <= 0 {
		cfg.PollEvery = defaultPollEvery
	}
	if cfg.HelloWarnAfter <= 0 {
		cfg.HelloWarnAfter = defaultHelloWarnAfter
	}
	if cfg.BacklogMax <= 0 {
		cfg.BacklogMax = defaultBacklogMax
	}
	if cfg.GNBBacklogMax <= 0 {
		cfg.GNBBacklogMax = defaultGNBBacklogMax
	}
	if cfg.ConnsPerAMF < 0 {
		cfg.ConnsPerAMF = 0
	}
	g := &Gateway{cfg: cfg, nextAMF: 1, targets: map[string]*target{}}
	g.gnbs.Store(&[]*gnb{})
	g.amfs.Store(&[]*amf{})
	g.byAddr.Store(&map[string]*amf{})
	if LogEnabled {
		g.ring = lb.NewRing[rec](ringShards, ringPerShard)
		g.logStop, g.logDone = make(chan struct{}), make(chan struct{})
	}
	return g
}

// Start runs the N2GW_log writer and the loop that connects to the AMFs of the
// instance table.
func (g *Gateway) Start() {
	if !g.started.CompareAndSwap(false, true) {
		return
	}
	if LogEnabled {
		go g.writeLog()
	}
	go g.manageAMFs()
}

// Close flushes N2GW_log. The associations are left to the process exit.
func (g *Gateway) Close() {
	if LogEnabled && g.started.Load() {
		select {
		case <-g.logStop:
		default:
			close(g.logStop)
		}
		<-g.logDone
	}
}

// Serve accepts gNB associations until accept fails.
func (g *Gateway) Serve(accept func() (Conn, error)) error {
	for {
		c, err := accept()
		if err != nil {
			return err
		}
		go g.serveGNB(c)
	}
}

func nowNs() int64 { return time.Now().UnixNano() }

// ---- snapshots ---------------------------------------------------------------

func (g *Gateway) gnbByNum(n uint32) *gnb {
	s := *g.gnbs.Load()
	if uint64(n) >= uint64(len(s)) {
		return nil
	}
	return s[n]
}

func (g *Gateway) amfByNum(n int) *amf {
	s := *g.amfs.Load()
	if n <= 0 || n >= len(s) {
		return nil
	}
	return s[n]
}

// slotOf returns which association to an AMF carries the messages of gNB gnbNum:
// always the same one, so they keep their order. [N2 conns 1229] gNB numbers
// start at 1, so with one association per gNB slot 0 belongs to no gNB.
func (g *Gateway) slotOf(gnbNum uint32) uint32 {
	if n := g.cfg.ConnsPerAMF; n > 0 {
		return gnbNum % uint32(n)
	}
	return gnbNum
}

// connTo returns the association with AMF number n that carries gNB gnbNum, nil
// if there is none.
func (g *Gateway) connTo(n int, gnbNum uint32) *amfConn {
	a := g.amfByNum(n)
	if a == nil {
		return nil
	}
	return a.conn(g.slotOf(gnbNum))
}

// slotInUse: under mu.
func (g *Gateway) slotInUse(slot uint32) bool {
	return slot == 0 || g.cfg.ConnsPerAMF > 0 || g.gnbByNum(slot) != nil
}

// hasNumber: the AMF at addr is connected and has its number. Under mu.
func (g *Gateway) hasNumber(addr string) bool {
	a := (*g.byAddr.Load())[addr]
	return a != nil && a.num.Load() != 0
}

// addGNB numbers a new gNB association (from 1, never reused, plan 5.2).
func (g *Gateway) addGNB(c Conn) *gnb {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextGnb++
	gn := &gnb{num: g.nextGnb, c: c}
	gn.bl.init(g.cfg.GNBBacklogMax, &g.dlBlDropped) // [DL backlog 1221]
	old := *g.gnbs.Load()
	s := make([]*gnb, int(gn.num)+1)
	copy(s, old)
	s[gn.num] = gn
	g.gnbs.Store(&s)
	go g.runBacklog(c, &gn.bl, g.shardSeq.Add(1)) // [DL backlog 1221] idle until a send to this gNB would block
	if g.cfg.ConnsPerAMF == 0 {                   // [N2 conns 1229] its own association to every AMF
		for _, t := range g.targets {
			if t.wanted && g.hasNumber(t.addr) { // otherwise helloAck starts it
				g.startSession(t, gn.num)
			}
		}
	}
	return gn
}

// removeGNB forgets a gNB and tells every AMF (plan 5.4): [N2 conns 1229] by
// closing the gNB's own association, or with GNB_DOWN on a shared one.
func (g *Gateway) removeGNB(gn *gnb) {
	g.mu.Lock()
	old := *g.gnbs.Load()
	if int(gn.num) < len(old) && old[gn.num] == gn {
		s := make([]*gnb, len(old))
		copy(s, old)
		s[gn.num] = nil
		g.gnbs.Store(&s)
	}
	gn.setupReq = nil
	g.mu.Unlock()
	if lost := gn.bl.kill(); lost > 0 { // [DL backlog 1221] stops its writer too
		log.Printf("gNB %d: %d queued downlink message(s) dropped", gn.num, lost)
	}
	_ = gn.c.Close()

	n := 0
	if g.cfg.ConnsPerAMF == 0 { // [N2 conns 1229] attachAMF refuses this gNB's slot from here on
		for _, p := range *g.byAddr.Load() {
			if a := p.conn(gn.num); a != nil {
				_ = a.c.Close() // its reader goroutine sees it and calls dropAMF
				n++
			}
		}
		log.Printf("gNB %d (%s) disconnected; its association to %d AMF(s) closed", gn.num, gn.c.RemoteAddr(), n)
		return
	}
	for _, a := range g.usableConns(gn.num) {
		f := make([]byte, lb.FrameHdrLen)
		lb.PutFrameHdr(f, lb.FrameHdr{Type: lb.FrameGNBDown, GnbID: gn.num, UEKey: lb.UEKeyGNB(gn.num), Seq: g.ulSeq.Add(1)})
		// Through the backlog path, so it stays behind this gNB's earlier messages.
		if _, why := a.sendUL(f, &rec{}, false); why == 0 {
			n++
		}
	}
	log.Printf("gNB %d (%s) disconnected; GNB_DOWN sent to %d AMF(s)", gn.num, gn.c.RemoteAddr(), n)
}

// ---- AMF associations ----------------------------------------------------------

// manageAMFs connects to every AMF that appears in the instance table and is not
// Down (plan 5.4). It polls the table pointer, which costs one atomic load.
func (g *Gateway) manageAMFs() {
	t := time.NewTicker(g.cfg.PollEvery)
	defer t.Stop()
	var last *lb.View
	for range t.C {
		v := lb.Current()
		if v == nil || v == last {
			continue
		}
		last = v
		want := map[string]bool{}
		for _, in := range v.Instances {
			if in.NF == "AMF" && in.NGAPAddr != "" && !in.Down {
				want[in.NGAPAddr] = true
			}
		}
		g.mu.Lock()
		for addr := range want {
			t := g.targets[addr]
			if t == nil {
				t = &target{addr: addr, dialing: make(chan struct{}, maxDials), slots: map[uint32]bool{}}
				g.targets[addr] = t
			}
			t.wanted = true
			g.startSessions(t)
		}
		for addr, t := range g.targets {
			if !want[addr] {
				// Left alone while connected (it may still carry UEs, and a
				// dying pod closes it anyway); only (re)connects stop.
				t.wanted = false
			}
		}
		g.mu.Unlock()
	}
}

// startSessions starts the connect loops an AMF needs and does not have yet.
// [N2 conns 1229] First only slot 0; the others follow when its HELLO_ACK is
// there (helloAck), so the AMF has its number and its ID range before any gNB is
// set up on it. Under mu.
func (g *Gateway) startSessions(t *target) {
	if !t.wanted {
		return
	}
	g.startSession(t, 0)
	if !g.hasNumber(t.addr) {
		return
	}
	for slot := 1; slot < g.cfg.ConnsPerAMF; slot++ {
		g.startSession(t, uint32(slot))
	}
	if g.cfg.ConnsPerAMF == 0 {
		for _, gn := range *g.gnbs.Load() {
			if gn != nil {
				g.startSession(t, gn.num)
			}
		}
	}
}

func (g *Gateway) startSession(t *target, slot uint32) {
	if !t.slots[slot] {
		t.slots[slot] = true
		go g.runSession(t, slot)
	}
}

// runSession opens the association of one slot of an AMF, serves it until it
// ends, and tries again every ReconnectEvery while it is still needed.
func (g *Gateway) runSession(t *target, slot uint32) {
	for {
		g.mu.Lock()
		// [N2 conns 1229] Not needed: the AMF or the gNB is gone, or the AMF has
		// no number (any more); then slot 0 reconnects and helloAck starts this one again.
		if !t.wanted || !g.slotInUse(slot) || slot != 0 && !g.hasNumber(t.addr) {
			delete(t.slots, slot)
			if !t.wanted && len(t.slots) == 0 {
				delete(g.targets, t.addr)
			}
			g.mu.Unlock()
			if slot == 0 {
				log.Printf("AMF %s: left the instance table or is down; not reconnecting", t.addr)
			}
			return
		}
		g.mu.Unlock()
		t.dialing <- struct{}{}
		c, err := g.cfg.Dial(t.addr)
		<-t.dialing
		if err != nil {
			if !t.failing.Swap(true) { // once per failure streak, not every second
				log.Printf("AMF %s: connect failed: %v (retrying every %v)", t.addr, err, g.cfg.ReconnectEvery)
			}
		} else {
			t.failing.Store(false)
			g.serveAMF(t.addr, slot, c)
		}
		time.Sleep(g.cfg.ReconnectEvery)
	}
}

// errNotNeeded: the gNB left, or the AMF was lost, while its association was
// being opened. [N2 conns 1229]
var errNotNeeded = errors.New("association not needed any more")

// attachAMF registers a new association and sends HELLO (plan 5.4). The first one
// of an AMF offers the next unused AMF number; it is consumed even if the AMF
// answers with its own, so two AMFs connecting at once can never be offered the
// same one. [N2 conns 1229] The later ones offer the number the AMF already has.
func (g *Gateway) attachAMF(addr string, slot uint32, c Conn) (*amfConn, error) {
	g.mu.Lock()
	if slot != 0 && (!g.slotInUse(slot) || !g.hasNumber(addr)) {
		g.mu.Unlock()
		_ = c.Close()
		return nil, errNotNeeded
	}
	p := (*g.byAddr.Load())[addr]
	first := p == nil
	if first {
		p = &amf{addr: addr, suggest: g.nextAMF}
		p.conns.Store(&[]atomic.Pointer[amfConn]{})
		g.nextAMF++
		m := maps.Clone(*g.byAddr.Load())
		m[addr] = p
		g.byAddr.Store(&m)
	}
	a := newAMFConn(p, slot, c, g.cfg.BacklogMax, &g.blDropped)
	p.setConn(slot, a)
	p.live++
	suggest := p.suggest
	if num := p.num.Load(); num != 0 {
		suggest = num
	}
	g.mu.Unlock()

	go g.runBacklog(c, &a.bl, g.shardSeq.Add(1))

	hello := make([]byte, lb.FrameHdrLen+4)
	lb.PutFrameHdr(hello, lb.FrameHdr{Type: lb.FrameHello})
	binary.BigEndian.PutUint32(hello[lb.FrameHdrLen:], suggest)
	if err := c.Send(hello); err != nil {
		return a, err
	}
	if first { // not one line per gNB
		log.Printf("AMF %s: connected, HELLO suggests number %d", addr, suggest)
	}
	return a, nil
}

var errHello = errors.New("bad HELLO_ACK")

// serveAMF is the downlink reader goroutine of one AMF association.
func (g *Gateway) serveAMF(addr string, slot uint32, c Conn) {
	a, err := g.attachAMF(addr, slot, c)
	if err == errNotNeeded {
		return
	}
	if err != nil {
		g.dropAMF(a, err)
		return
	}
	warn := time.AfterFunc(g.cfg.HelloWarnAfter, func() {
		if !a.up.Load() && !a.gone.Load() {
			log.Printf("AMF %s, association %d: no HELLO_ACK after %v (does this AMF build speak the gateway frames?)", addr, slot, g.cfg.HelloWarnAfter)
		}
	})
	defer warn.Stop()

	shard := g.shardSeq.Add(1)
	buf := make([]byte, maxFrame)
	for {
		m, rerr := c.Recv(buf)
		if rerr != nil {
			if rerr == sctpx.ErrTooBig {
				log.Printf("AMF %s: message larger than %d bytes dropped", addr, maxFrame)
				continue
			}
			err = rerr
			break
		}
		if m.Notification {
			if m.Down {
				err = io.EOF
				break
			}
			continue
		}
		var rx int64
		if LogEnabled {
			rx = nowNs()
		}
		h, body, ok := lb.ParseFrameHdr(buf[:m.N])
		if !ok {
			g.put(shard, &rec{dir: dirDL, amf: int32(a.amf.num.Load()), route: routeDrop, why: whyBadFrame, kin: m.KIn, rx: rx, amfUe: -1, ranUe: -1})
			continue
		}
		switch h.Type {
		case lb.FrameNGAP:
			g.downlink(a, h, body, m.KIn, rx, shard)
		case lb.FrameHelloAck:
			if !g.helloAck(a, body, shard) {
				err = errHello
			}
		default:
			log.Printf("AMF %s: unexpected frame type %d ignored", addr, h.Type)
		}
		if err != nil {
			break
		}
	}
	g.dropAMF(a, err)
}

// helloAck takes the AMF number the AMF uses (plan 5.4), replays the stored NG
// Setup Requests of this association's gNBs to it, and from then on includes it
// in broadcasts. false: the association must be closed. [N2 conns 1229] The
// first one of an AMF also starts the AMF's other associations.
func (g *Gateway) helloAck(a *amfConn, body []byte, shard uint64) bool {
	p := a.amf
	if len(body) < 4 {
		log.Printf("AMF %s: HELLO_ACK of %d bytes", p.addr, len(body))
		return false
	}
	num := binary.BigEndian.Uint32(body)
	if num == 0 {
		log.Printf("AMF %s: HELLO_ACK with number 0", p.addr)
		return false
	}
	if a.up.Load() {
		if cur := p.num.Load(); cur != num {
			log.Printf("AMF %s: second HELLO_ACK says %d, keeping %d", p.addr, num, cur)
		}
		return true
	}

	type replay struct {
		gnb uint32
		req []byte
	}
	var todo []replay
	g.mu.Lock()
	cur := p.num.Load()
	if cur != 0 && cur != num {
		g.mu.Unlock()
		log.Printf("AMF %s: HELLO_ACK says %d on association %d, but this AMF is number %d; closing", p.addr, num, a.slot, cur)
		return false
	}
	if cur == 0 {
		if old := g.amfByNum(int(num)); old != nil {
			g.mu.Unlock()
			log.Printf("AMF %s: HELLO_ACK claims number %d, which %s already has; closing", p.addr, num, old.addr)
			return false
		}
		p.num.Store(num)
		if num >= g.nextAMF {
			g.nextAMF = num + 1 // max known + 1; numbers are never handed out twice
		}
		old := *g.amfs.Load()
		s := make([]*amf, max(len(old), int(num)+1))
		copy(s, old)
		s[num] = p
		g.amfs.Store(&s)
	}
	// Marked up and the stored requests taken under the same lock that guards
	// storing them (uplink broadcast): a concurrent NG Setup is either in this
	// snapshot or its broadcast sees this association as up, never both.
	a.up.Store(true)
	for _, gn := range *g.gnbs.Load() {
		if gn != nil && gn.setupReq != nil && g.slotOf(gn.num) == a.slot {
			todo = append(todo, replay{gn.num, gn.setupReq})
		}
	}
	if t := g.targets[p.addr]; t != nil && cur == 0 {
		g.startSessions(t)
	}
	g.mu.Unlock()
	if cur == 0 { // not one line per gNB
		log.Printf("AMF %s: is AMF number %d", p.addr, num)
	}

	for _, it := range todo {
		f := make([]byte, lb.FrameHdrLen+len(it.req))
		r := rec{dir: dirUL, gnb: it.gnb, amf: int32(num), seq: g.ulSeq.Add(1), proc: procNGSetup,
			pdu: pduInitiating, route: routeReplay, amfUe: -1, ranUe: -1}
		lb.PutFrameHdr(f, lb.FrameHdr{Type: lb.FrameNGAP, GnbID: it.gnb, UEKey: lb.UEKeyGNB(it.gnb), Seq: r.seq})
		copy(f[lb.FrameHdrLen:], it.req)
		if LogEnabled {
			r.tx0 = nowNs()
		}
		queued, why := a.sendUL(f, &r, true)
		if queued {
			continue
		}
		if why != 0 {
			r.route, r.why = routeDrop, why
		}
		if LogEnabled {
			r.tx1 = nowNs()
		}
		g.put(shard, &r)
	}
	return true
}

// dropAMF forgets an association: no more messages go to it (they are dropped
// and logged), its backlog is thrown away, and the socket is closed (plan 5.4).
// [N2 conns 1229] Only the gNBs of this association lose the AMF; the AMF itself
// is forgotten with its last association.
func (g *Gateway) dropAMF(a *amfConn, err error) {
	a.up.Store(false)
	if a.gone.Swap(true) {
		return
	}
	p := a.amf
	g.mu.Lock()
	p.setConn(a.slot, nil)
	p.live--
	last := p.live == 0
	num := p.num.Load()
	if last {
		m := maps.Clone(*g.byAddr.Load())
		delete(m, p.addr)
		g.byAddr.Store(&m)
		if num != 0 {
			s := append([]*amf(nil), *g.amfs.Load()...)
			s[num] = nil
			g.amfs.Store(&s)
		}
	}
	expected := !g.slotInUse(a.slot) // its gNB left: removeGNB closed it and logged that
	g.mu.Unlock()
	lost := a.bl.kill()
	_ = a.c.Close()
	if last {
		log.Printf("AMF %s (number %d) disconnected: %v; %d queued message(s) dropped", p.addr, num, err, lost)
	} else if !expected || lost > 0 {
		log.Printf("AMF %s (number %d): association %d ended: %v; %d queued message(s) dropped", p.addr, num, a.slot, err, lost)
	}
}

// ---- backlog (plan 5.6 P8) -------------------------------------------------------

// backlog holds what could not be sent to one peer (an AMF, or [DL backlog 1221]
// a gNB) without blocking. n counts the queued messages plus the one being sent;
// while it is not 0, every new message to this peer queues behind, so the order
// of each sender's messages holds.
type backlog struct {
	n    atomic.Int64
	max  atomic.Int64 // largest n since the last N2GW_log summary
	kick chan struct{}
	dead chan struct{}

	dropped *atomic.Uint64 // full-backlog drops of every peer of this kind: Gateway.blDropped (AMFs) or .dlBlDropped (gNBs)

	mu    sync.Mutex // guards the rest; only taken on the slow path
	q     []blItem
	head  int
	limit int
	gone  bool
}

type blItem struct {
	b   []byte
	r   rec
	log bool
}

func (b *backlog) init(limit int, dropped *atomic.Uint64) {
	b.kick = make(chan struct{}, 1)
	b.dead = make(chan struct{})
	b.limit = limit
	b.dropped = dropped
}

// sendUL sends one uplink frame to the AMF: see send.
func (a *amfConn) sendUL(frame []byte, r *rec, logIt bool) (queued bool, why uint8) {
	return send(a.c, &a.bl, frame, r, logIt)
}

// send sends one message on c: directly with MSG_DONTWAIT, or through bl when
// that would block or when messages are already waiting. The caller never
// blocks. queued: bl's writer took it (and logs r when logIt). why != 0: dropped.
func send(c Conn, bl *backlog, msg []byte, r *rec, logIt bool) (queued bool, why uint8) {
	if bl.n.Load() == 0 {
		err := c.TrySend(msg)
		if err == nil {
			return false, 0
		}
		if err != sctpx.ErrWouldBlock {
			return false, whySendErr
		}
	}
	return bl.push(msg, r, logIt)
}

func (b *backlog) push(frame []byte, r *rec, logIt bool) (bool, uint8) {
	b.mu.Lock()
	if b.gone {
		b.mu.Unlock()
		return false, whySendErr
	}
	if len(b.q)-b.head >= b.limit {
		b.mu.Unlock()
		b.dropped.Add(1)
		return false, whyBacklogFull
	}
	b.q = append(b.q, blItem{b: bytes.Clone(frame), r: *r, log: logIt})
	n := b.n.Add(1)
	b.mu.Unlock()
	for {
		m := b.max.Load()
		if n <= m || b.max.CompareAndSwap(m, n) {
			break
		}
	}
	select {
	case b.kick <- struct{}{}:
	default:
	}
	return true, 0
}

func (b *backlog) pop() (blItem, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.head == len(b.q) {
		b.q, b.head = b.q[:0], 0
		return blItem{}, false
	}
	it := b.q[b.head]
	b.q[b.head] = blItem{}
	b.head++
	return it, true
}

// kill drops whatever is queued and stops the writer. Returns how many were dropped.
func (b *backlog) kill() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.gone {
		return 0
	}
	b.gone = true
	lost := len(b.q) - b.head
	b.q, b.head = nil, 0
	close(b.dead)
	return lost
}

// runBacklog is the writer goroutine of one peer's backlog: one per AMF
// association and [DL backlog 1221] one per gNB. It is idle (blocked on kick) unless the peer's
// send buffer filled up; the normal path never wakes it. Its blocking Send only
// ever holds up messages to this one peer.
func (g *Gateway) runBacklog(c Conn, bl *backlog, shard uint64) {
	for {
		select {
		case <-bl.kick:
		case <-bl.dead:
			return
		}
		for {
			it, ok := bl.pop()
			if !ok {
				break
			}
			err := c.Send(it.b)
			var tx1 int64
			if LogEnabled {
				tx1 = nowNs()
			}
			// Only now: until this message is in the kernel, new ones queue behind it.
			bl.n.Add(-1)
			if it.log {
				it.r.queued, it.r.tx1 = true, tx1
				if err != nil {
					it.r.route, it.r.why = routeDrop, whySendErr
				}
				g.put(shard, &it.r)
			}
			if err != nil {
				_ = c.Close() // the reader goroutine sees it and calls dropAMF / removeGNB
				return
			}
		}
	}
}
