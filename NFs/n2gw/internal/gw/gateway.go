// Package gw is the N2 gateway ([LB 1219], modify_plan/LB_plan_1219.md section 5,
// logging 16.0-16.3): gNBs connect only to it, and it keeps one SCTP association
// to every AMF instance and forwards NGAP between them.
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
// AMF's backlog, which its own writer goroutine sends blocking and in order (P8).
//
// Downlink (AMF -> gNB), plan 5.4. One reader goroutine per AMF reads a frame,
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

	defaultBacklogMax     = 65536 // P8: per AMF; beyond it a message is dropped and logged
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
	BacklogMax     int                             // P8 bound, per AMF
	GNBBacklogMax  int                             // [DL backlog 1221] the same bound, per gNB
}

// Gateway holds the gNB and AMF associations.
type Gateway struct {
	cfg Config

	// mu serialises membership changes only: gNB/AMF connect and disconnect,
	// HELLO_ACK, NG Setup Request storage, AMF numbering, sessions. The
	// forwarding paths never take it.
	mu       sync.Mutex
	nextGnb  uint32              // last gNB number handed out; numbers start at 1 and are never reused
	nextAMF  uint32              // next AMF number to suggest in HELLO; starts at 1, never reused
	sessions map[string]*session // AMF NGAP address -> its (re)connect loop

	// Copy-on-write snapshots, replaced under mu, read without a lock.
	gnbs   atomic.Pointer[[]*gnb]              // index = gNB number
	amfs   atomic.Pointer[[]*amfConn]          // index = AMF number (after HELLO_ACK)
	byAddr atomic.Pointer[map[string]*amfConn] // NGAP address -> live association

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

// amfConn is one association with one AMF instance. A reconnect makes a new one.
type amfConn struct {
	addr string
	c    Conn

	num     atomic.Uint32 // AMF number from HELLO_ACK; 0 before
	up      atomic.Bool   // HELLO_ACK received and the association alive
	exiting atomic.Bool   // sent AMF Status Indication: no new UEs (plan 5.4, E23)
	gone    atomic.Bool   // the association ended

	// setup is a bitset over gNB numbers: the AMF answered that gNB's NG Setup
	// Request successfully. Only then may new UEs of that gNB go to it: the AMF
	// drops UE messages of a gNB it has no context for (plan 5.4). Written by
	// this AMF's reader goroutine only (copy-on-write).
	setup atomic.Pointer[[]uint64]

	bl backlog
}

func newAMFConn(addr string, c Conn, limit int, dropped *atomic.Uint64) *amfConn {
	a := &amfConn{addr: addr, c: c}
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
func (a *amfConn) takesNewUE(g uint32) bool { return a.takesUE(g) && !a.exiting.Load() }

// session is the connect/reconnect loop of one AMF NGAP address.
type session struct {
	addr   string
	wanted bool // under Gateway.mu: in the table and not Down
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
	g := &Gateway{cfg: cfg, nextAMF: 1, sessions: map[string]*session{}}
	g.gnbs.Store(&[]*gnb{})
	g.amfs.Store(&[]*amfConn{})
	g.byAddr.Store(&map[string]*amfConn{})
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

func (g *Gateway) amfByNum(n int) *amfConn {
	s := *g.amfs.Load()
	if n <= 0 || n >= len(s) {
		return nil
	}
	return s[n]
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
	return gn
}

// removeGNB forgets a gNB and tells every AMF with GNB_DOWN (plan 5.4).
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
	for _, a := range *g.amfs.Load() {
		if a == nil || !a.up.Load() {
			continue
		}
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
			if s := g.sessions[addr]; s != nil {
				s.wanted = true
				continue
			}
			s := &session{addr: addr, wanted: true}
			g.sessions[addr] = s
			go g.runSession(s)
		}
		for addr, s := range g.sessions {
			if !want[addr] {
				// Left alone while connected (it may still carry UEs, and a
				// dying pod closes it anyway); only reconnects stop.
				s.wanted = false
			}
		}
		g.mu.Unlock()
	}
}

// runSession connects to one AMF, serves the association until it ends, and
// tries again every ReconnectEvery while the AMF is still wanted.
func (g *Gateway) runSession(s *session) {
	failing := false
	for {
		g.mu.Lock()
		if !s.wanted {
			delete(g.sessions, s.addr)
			g.mu.Unlock()
			log.Printf("AMF %s: left the instance table or is down; not reconnecting", s.addr)
			return
		}
		g.mu.Unlock()
		c, err := g.cfg.Dial(s.addr)
		if err != nil {
			if !failing { // once per failure streak, not every second
				log.Printf("AMF %s: connect failed: %v (retrying every %v)", s.addr, err, g.cfg.ReconnectEvery)
			}
			failing = true
		} else {
			failing = false
			g.serveAMF(s.addr, c)
		}
		time.Sleep(g.cfg.ReconnectEvery)
	}
}

// attachAMF registers a new association and sends HELLO with the next unused
// AMF number (plan 5.4). The number is consumed even if the AMF answers with
// its own, so two AMFs connecting at once can never be offered the same one.
func (g *Gateway) attachAMF(addr string, c Conn) (*amfConn, error) {
	a := newAMFConn(addr, c, g.cfg.BacklogMax, &g.blDropped)
	g.mu.Lock()
	m := maps.Clone(*g.byAddr.Load())
	m[addr] = a
	g.byAddr.Store(&m)
	suggest := g.nextAMF
	g.nextAMF++
	g.mu.Unlock()

	go g.runBacklog(c, &a.bl, g.shardSeq.Add(1))

	hello := make([]byte, lb.FrameHdrLen+4)
	lb.PutFrameHdr(hello, lb.FrameHdr{Type: lb.FrameHello})
	binary.BigEndian.PutUint32(hello[lb.FrameHdrLen:], suggest)
	if err := c.Send(hello); err != nil {
		return a, err
	}
	log.Printf("AMF %s: connected, HELLO suggests number %d", addr, suggest)
	return a, nil
}

var errHello = errors.New("bad HELLO_ACK")

// serveAMF is the downlink reader goroutine of one AMF association.
func (g *Gateway) serveAMF(addr string, c Conn) {
	a, err := g.attachAMF(addr, c)
	if err != nil {
		g.dropAMF(a, err)
		return
	}
	warn := time.AfterFunc(g.cfg.HelloWarnAfter, func() {
		if !a.up.Load() && !a.gone.Load() {
			log.Printf("AMF %s: no HELLO_ACK after %v (does this AMF build speak the gateway frames?)", addr, g.cfg.HelloWarnAfter)
		}
	})
	defer warn.Stop()

	shard := g.shardSeq.Add(1)
	buf := make([]byte, maxMsg)
	for {
		m, rerr := c.Recv(buf)
		if rerr != nil {
			if rerr == sctpx.ErrTooBig {
				log.Printf("AMF %s: message larger than %d bytes dropped", addr, maxMsg)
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
			g.put(shard, &rec{dir: dirDL, amf: int32(a.num.Load()), route: routeDrop, why: whyBadFrame, kin: m.KIn, rx: rx, amfUe: -1, ranUe: -1})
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
// Setup Requests to it, and from then on includes it in broadcasts. false: the
// association must be closed.
func (g *Gateway) helloAck(a *amfConn, body []byte, shard uint64) bool {
	if len(body) < 4 {
		log.Printf("AMF %s: HELLO_ACK of %d bytes", a.addr, len(body))
		return false
	}
	num := binary.BigEndian.Uint32(body)
	if num == 0 {
		log.Printf("AMF %s: HELLO_ACK with number 0", a.addr)
		return false
	}
	if cur := a.num.Load(); cur != 0 {
		if cur != num {
			log.Printf("AMF %s: second HELLO_ACK says %d, keeping %d", a.addr, num, cur)
		}
		return true
	}

	type replay struct {
		gnb uint32
		req []byte
	}
	var todo []replay
	g.mu.Lock()
	if old := g.amfByNum(int(num)); old != nil && old != a {
		g.mu.Unlock()
		log.Printf("AMF %s: HELLO_ACK claims number %d, which %s already has; closing", a.addr, num, old.addr)
		return false
	}
	a.num.Store(num)
	if num >= g.nextAMF {
		g.nextAMF = num + 1 // max known + 1; numbers are never handed out twice
	}
	old := *g.amfs.Load()
	s := make([]*amfConn, max(len(old), int(num)+1))
	copy(s, old)
	s[num] = a
	g.amfs.Store(&s)
	// Marked up and the stored requests taken under the same lock that guards
	// storing them (uplink broadcast): a concurrent NG Setup is either in this
	// snapshot or its broadcast already sees this AMF as up.
	a.up.Store(true)
	for _, gn := range *g.gnbs.Load() {
		if gn != nil && gn.setupReq != nil {
			todo = append(todo, replay{gn.num, gn.setupReq})
		}
	}
	g.mu.Unlock()
	log.Printf("AMF %s: is AMF number %d; replaying %d NG Setup Request(s)", a.addr, num, len(todo))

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
func (g *Gateway) dropAMF(a *amfConn, err error) {
	a.up.Store(false)
	a.gone.Store(true)
	g.mu.Lock()
	if (*g.byAddr.Load())[a.addr] == a {
		m := maps.Clone(*g.byAddr.Load())
		delete(m, a.addr)
		g.byAddr.Store(&m)
	}
	num := a.num.Load()
	if g.amfByNum(int(num)) == a {
		old := *g.amfs.Load()
		s := make([]*amfConn, len(old))
		copy(s, old)
		s[num] = nil
		g.amfs.Store(&s)
	}
	g.mu.Unlock()
	lost := a.bl.kill()
	_ = a.c.Close()
	log.Printf("AMF %s (number %d) disconnected: %v; %d queued message(s) dropped", a.addr, num, err, lost)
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

// runBacklog is the writer goroutine of one peer's backlog: one per AMF and
// [DL backlog 1221] one per gNB. It is idle (blocked on kick) unless the peer's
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
