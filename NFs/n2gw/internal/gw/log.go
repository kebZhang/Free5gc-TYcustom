package gw

import (
	"bufio"
	"log"
	"os"
	"strconv"
	"time"
)

// N2GW_log (plan 16.3), JSON Lines, one line per message the gateway forwarded
// or dropped:
//
//	{"nf":"N2GW","dir":"UL","gnb":1,"amf":2,"seq":17,"proc":15,"pdu":"initiating",
//	 "amf_ue_id":null,"ran_ue_id":5,"route":"new","kin":"...","rx":"...",
//	 "tx0":"...","tx1":"...","queued":false,"full_decode":false}
//
//   - dir: UL (gNB -> AMF) / DL (AMF -> gNB).
//   - gnb, amf: gNB number; AMF number (-1: uplink broadcast, or not known).
//   - seq: the frame header's sequence number; uplink the gateway's, downlink
//     the AMF's (join with AMF_gw_log on seq, downlink on (amf, seq)).
//   - proc, pdu: NGAP procedure code; initiating / successful / unsuccessful.
//   - amf_ue_id, ran_ue_id: uplink from the light parser; downlink amf_ue_id is
//     the frame header's UE key and ran_ue_id is null. null = not in the message.
//   - route: UL new / ngapid / tmsi / tmsi_miss / bcast / reply / replay (NG
//     Setup Request replayed to an AMF that connected later), DL fwd / dedup /
//     swallow; both directions drop, with "why": parse, no_amf, no_reply,
//     no_ue_route, backlog_full, send_err, no_gnb, bad_frame.
//   - kin: the kernel received it (SO_TIMESTAMPNS; "" if the kernel gave none or
//     for a replay); rx: recvmsg returned; tx0: send started (parse and pick
//     done); tx1: send returned. For queued=true (P8 backlog) tx1 is when the
//     backlog writer's send returned. Times are RFC3339Nano UTC like every other
//     TYcustom log; "" = not taken.
//   - full_decode: the light parser failed and ngap.Decoder was used.
//
// Plus one summary line per second:
//
//	{"nf":"N2GW","type":"summary","t":"...","ul":N,"dl":N,"drop":N,"queued":N,
//	 "ring_dropped":N,"full_decode":N,"backlog_dropped":N,"backlog_max":{"1":0},
//	 "gnb_backlog_dropped":N,"gnb_backlog_max":N,"gnbs":1,"amfs_up":2,"amf_conns":4}
//
// ul, dl, drop, queued count the records written since the previous summary;
// ring_dropped (records lost because the ring was full), full_decode and
// backlog_dropped are totals since the start; backlog_max is the longest
// backlog of each AMF (by number) since the previous summary: [N2 conns 1229] of
// any one of its associations. amfs_up: AMFs with a usable association;
// amf_conns: usable associations to all AMFs, (gnbs + 1) x amfs_up with one per gNB.
// [DL backlog 1221] gnb_backlog_dropped: downlink messages dropped because a
// gNB's backlog was full, total since the start; gnb_backlog_max: the longest
// backlog of any gNB since the previous summary. A downlink line with
// queued=true went through its gNB's backlog (tx1 = when its writer sent it).
//
// Plan 16.0: on the forwarding path only clocks are read and one fixed-size
// record is copied into the ring (no formatting, no lock, no allocation, no
// goroutine woken). Everything else happens here, on the writer goroutine.

const (
	envLogPath     = "N2GW_LOG_PATH"
	DefaultLogPath = "/tmp/N2GW_log.txt"

	ringShards   = 32   // shard = producer goroutine (reader or backlog writer)
	ringPerShard = 4096 // 4096 records per producer per 10 ms drain >> any real rate
	drainEvery   = 10 * time.Millisecond
)

// rec is one N2GW_log record: numbers and times only.
type rec struct {
	kin, rx, tx0, tx1 int64 // unix ns; 0 = not taken
	seq               uint64
	amfUe, ranUe      int64 // -1 = absent
	gnb               uint32
	amf               int32
	dir, route, why   uint8
	proc, pdu         uint8
	queued, full      bool
}

const (
	dirUL uint8 = iota
	dirDL
)

const (
	pduInitiating uint8 = 0
	procNGSetup   uint8 = 21
)

const (
	routeNone uint8 = iota
	routeNew
	routeNGAPID
	routeTMSI
	routeTMSIMiss
	routeBcast
	routeReply
	routeReplay
	routeFwd
	routeDedup
	routeSwallow
	routeDrop
)

const (
	whyNone uint8 = iota
	whyParse
	whyNoAMF
	whyNoReply
	whyNoUERoute
	whyBacklogFull
	whySendErr
	whyNoGNB
	whyBadFrame
)

var (
	dirNames   = [...]string{dirUL: "UL", dirDL: "DL"}
	pduNames   = [...]string{"initiating", "successful", "unsuccessful", "?"}
	routeNames = [...]string{routeNone: "", routeNew: "new", routeNGAPID: "ngapid", routeTMSI: "tmsi",
		routeTMSIMiss: "tmsi_miss", routeBcast: "bcast", routeReply: "reply", routeReplay: "replay",
		routeFwd: "fwd", routeDedup: "dedup", routeSwallow: "swallow", routeDrop: "drop"}
	whyNames = [...]string{whyNone: "", whyParse: "parse", whyNoAMF: "no_amf", whyNoReply: "no_reply",
		whyNoUERoute: "no_ue_route", whyBacklogFull: "backlog_full", whySendErr: "send_err",
		whyNoGNB: "no_gnb", whyBadFrame: "bad_frame"}
)

// put hands a record to the log writer: one copy into this producer's ring
// shard; dropped and counted if the shard is full.
func (g *Gateway) put(shard uint64, r *rec) {
	if LogEnabled {
		g.ring.Put(shard, r)
	}
}

// LogPath returns $N2GW_LOG_PATH or the default.
func LogPath() string {
	if p := os.Getenv(envLogPath); p != "" {
		return p
	}
	return DefaultLogPath
}

type counts struct{ ul, dl, drop, queued uint64 }

// writeLog is the writer goroutine: every 10 ms it drains the ring, formats
// into one reused buffer and writes through bufio; once a second a summary.
func (g *Gateway) writeLog() {
	defer close(g.logDone)
	path := g.cfg.LogPath
	if path == "" {
		path = DefaultLogPath
	}
	var w *bufio.Writer
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Printf("N2GW_log %s: %v; records are drained and discarded", path, err)
	} else {
		defer f.Close()
		w = bufio.NewWriterSize(f, 1<<20)
	}
	line := make([]byte, 0, 512)
	var c counts
	emit := func(r *rec) {
		if r.route == routeDrop {
			c.drop++
		}
		if r.dir == dirUL {
			c.ul++
		} else {
			c.dl++
		}
		if r.queued {
			c.queued++
		}
		if w != nil {
			line = appendRec(line[:0], r)
			_, _ = w.Write(line)
		}
	}
	tick := time.NewTicker(drainEvery)
	defer tick.Stop()
	next := time.Now().Add(time.Second)
	for {
		stopping := false
		select {
		case <-tick.C:
		case <-g.logStop:
			stopping = true
		}
		n := g.ring.Drain(emit)
		if now := time.Now(); stopping || !now.Before(next) {
			if w != nil {
				line = g.appendSummary(line[:0], now, &c)
				_, _ = w.Write(line)
			}
			c = counts{}
			next = now.Add(time.Second)
			n++
		}
		if n > 0 && w != nil {
			_ = w.Flush()
		}
		if stopping {
			return
		}
	}
}

func appendRec(b []byte, r *rec) []byte {
	b = append(b, `{"nf":"N2GW","dir":"`...)
	b = append(b, dirNames[r.dir&1]...)
	b = append(b, `","gnb":`...)
	b = strconv.AppendUint(b, uint64(r.gnb), 10)
	b = append(b, `,"amf":`...)
	b = strconv.AppendInt(b, int64(r.amf), 10)
	b = append(b, `,"seq":`...)
	b = strconv.AppendUint(b, r.seq, 10)
	b = append(b, `,"proc":`...)
	b = strconv.AppendUint(b, uint64(r.proc), 10)
	b = append(b, `,"pdu":"`...)
	b = append(b, pduNames[r.pdu&3]...)
	b = append(b, `","amf_ue_id":`...)
	b = appendID(b, r.amfUe)
	b = append(b, `,"ran_ue_id":`...)
	b = appendID(b, r.ranUe)
	b = append(b, `,"route":"`...)
	if int(r.route) < len(routeNames) {
		b = append(b, routeNames[r.route]...)
	}
	b = append(b, '"')
	if r.why != whyNone && int(r.why) < len(whyNames) {
		b = append(b, `,"why":"`...)
		b = append(b, whyNames[r.why]...)
		b = append(b, '"')
	}
	b = appendTime(b, `,"kin":`, r.kin)
	b = appendTime(b, `,"rx":`, r.rx)
	b = appendTime(b, `,"tx0":`, r.tx0)
	b = appendTime(b, `,"tx1":`, r.tx1)
	b = append(b, `,"queued":`...)
	b = strconv.AppendBool(b, r.queued)
	b = append(b, `,"full_decode":`...)
	b = strconv.AppendBool(b, r.full)
	return append(b, "}\n"...)
}

func appendID(b []byte, id int64) []byte {
	if id < 0 {
		return append(b, "null"...)
	}
	return strconv.AppendInt(b, id, 10)
}

func appendTime(b []byte, key string, ns int64) []byte {
	b = append(b, key...)
	b = append(b, '"')
	if ns != 0 {
		b = time.Unix(0, ns).UTC().AppendFormat(b, time.RFC3339Nano)
	}
	return append(b, '"')
}

func (g *Gateway) appendSummary(b []byte, now time.Time, c *counts) []byte {
	b = append(b, `{"nf":"N2GW","type":"summary","t":"`...)
	b = now.UTC().AppendFormat(b, time.RFC3339Nano)
	b = append(b, `","ul":`...)
	b = strconv.AppendUint(b, c.ul, 10)
	b = append(b, `,"dl":`...)
	b = strconv.AppendUint(b, c.dl, 10)
	b = append(b, `,"drop":`...)
	b = strconv.AppendUint(b, c.drop, 10)
	b = append(b, `,"queued":`...)
	b = strconv.AppendUint(b, c.queued, 10)
	b = append(b, `,"ring_dropped":`...)
	b = strconv.AppendUint(b, g.ring.Dropped(), 10)
	b = append(b, `,"full_decode":`...)
	b = strconv.AppendUint(b, g.fullDecodes.Load(), 10)
	b = append(b, `,"backlog_dropped":`...)
	b = strconv.AppendUint(b, g.blDropped.Load(), 10)
	b = append(b, `,"backlog_max":{`...)
	up, conns, first := 0, 0, true
	for num, p := range *g.amfs.Load() {
		if p == nil {
			continue
		}
		before, longest := conns, int64(0)
		s := *p.conns.Load()
		for i := range s {
			if a := s[i].Load(); a != nil {
				if a.up.Load() {
					conns++
				}
				longest = max(longest, a.bl.max.Swap(0))
			}
		}
		if conns > before {
			up++
		}
		if !first {
			b = append(b, ',')
		}
		first = false
		b = append(b, '"')
		b = strconv.AppendInt(b, int64(num), 10)
		b = append(b, `":`...)
		b = strconv.AppendInt(b, longest, 10)
	}
	// [DL backlog 1221] one number over all gNBs, not one per gNB (there may be
	// a thousand): the longest gNB backlog since the previous summary.
	gnbs, gnbMax := 0, int64(0)
	for _, gn := range *g.gnbs.Load() {
		if gn != nil {
			gnbs++
			gnbMax = max(gnbMax, gn.bl.max.Swap(0))
		}
	}
	b = append(b, `},"gnb_backlog_dropped":`...)
	b = strconv.AppendUint(b, g.dlBlDropped.Load(), 10)
	b = append(b, `,"gnb_backlog_max":`...)
	b = strconv.AppendInt(b, gnbMax, 10)
	b = append(b, `,"gnbs":`...)
	b = strconv.AppendInt(b, int64(gnbs), 10)
	b = append(b, `,"amfs_up":`...)
	b = strconv.AppendInt(b, int64(up), 10)
	b = append(b, `,"amf_conns":`...)
	b = strconv.AppendInt(b, int64(conns), 10)
	return append(b, "}\n"...)
}
