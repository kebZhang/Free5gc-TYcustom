package gw

import (
	"bytes"
	"io"
	"log"

	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/ngapx"
	"tycustom.local/n2gw/internal/sctpx"
)

// serveGNB is the uplink reader goroutine of one gNB (plan 5.6 P2): read,
// parse, pick, write, log, all here; nothing is handed to another goroutine
// on the normal path.
func (g *Gateway) serveGNB(c Conn) {
	gn := g.addGNB(c)
	log.Printf("gNB %d connected from %s", gn.num, c.RemoteAddr())
	shard := g.shardSeq.Add(1)
	// One buffer for the life of the association. The message is read at
	// offset 21 so the frame header can be written in front of it (P3).
	buf := make([]byte, lb.FrameHdrLen+maxMsg)
	for {
		m, err := c.Recv(buf[lb.FrameHdrLen:])
		if err != nil {
			if err == sctpx.ErrTooBig {
				log.Printf("gNB %d: message larger than %d bytes dropped", gn.num, maxMsg)
				continue
			}
			if err != io.EOF && err != sctpx.ErrClosed {
				log.Printf("gNB %d: receive: %v", gn.num, err)
			}
			break
		}
		if m.Notification {
			if m.Down {
				break
			}
			continue
		}
		var rx int64
		if LogEnabled {
			rx = nowNs()
		}
		g.uplink(gn, buf[:lb.FrameHdrLen+m.N], m.KIn, rx, shard)
	}
	g.removeGNB(gn)
}

// uplink routes one message from gNB gn. frame[:21] is free for the header,
// frame[21:] is the NGAP PDU as received. Plan 5.3.
func (g *Gateway) uplink(gn *gnb, frame []byte, kin, rx int64, shard uint64) {
	msg := frame[lb.FrameHdrLen:]
	info, full, ok := ngapx.Parse(msg)
	if full {
		g.fullDecodes.Add(1)
	}
	r := rec{dir: dirUL, gnb: gn.num, amf: -1, seq: g.ulSeq.Add(1), kin: kin, rx: rx,
		amfUe: -1, ranUe: -1, full: full}
	if ok {
		r.pdu, r.proc = info.PDU, info.Proc
		if info.HasAMFUeID {
			r.amfUe = int64(info.AMFUeID)
		}
		if info.HasRANUeID {
			r.ranUe = int64(info.RANUeID)
		}
	}

	var target *amfConn
	key := lb.UEKeyGNB(gn.num) // non-UE messages
	switch {
	case !ok:
		r.route, r.why = routeDrop, whyParse

	case info.PDU == ngapx.Initiating && info.Proc == ngapx.ProcInitialUEMessage:
		// Same key as AMF's ExtractUEID (RAN id), made unique across gNBs.
		if info.HasRANUeID {
			key = lb.UEKeyRAN(gn.num, info.RANUeID)
		}
		r.route = routeNew
		if info.HasTMSI {
			r.route = routeTMSIMiss
			if a := g.connTo(lb.AMFOf(uint64(info.TMSI)), gn.num); a != nil && a.takesUE(gn.num) {
				target, r.route = a, routeTMSI
			}
		}
		if target == nil {
			target = g.pickNew(gn.num)
		}
		if target == nil {
			r.route, r.why = routeDrop, whyNoAMF
		}

	case info.HasAMFUeID:
		key = lb.UEKeyAMF(int64(info.AMFUeID))
		n := lb.AMFOf(info.AMFUeID)
		r.route, r.amf = routeNGAPID, int32(n)
		// Retiring or exiting AMFs still get the UEs they own.
		if target = g.connTo(n, gn.num); target == nil || !target.up.Load() {
			target, r.route, r.why = nil, routeDrop, whyNoAMF
		}

	case info.HasRANUeID:
		// UE-associated but without an AMF UE NGAP ID and not an
		// InitialUEMessage: the gateway keeps no RAN-id table to route it.
		r.route, r.why = routeDrop, whyNoUERoute

	case info.PDU == ngapx.Initiating:
		r.route = routeBcast

	default:
		// Reply to an AMF-initiated non-UE procedure.
		n := int(gn.replyTo[info.Proc].Load())
		r.route, r.amf = routeReply, int32(n)
		if target = g.connTo(n, gn.num); target == nil || !target.up.Load() {
			target, r.route, r.why = nil, routeDrop, whyNoReply
		}
	}
	if r.route == routeDrop {
		g.put(shard, &r)
		return
	}

	lb.PutFrameHdr(frame, lb.FrameHdr{Type: lb.FrameNGAP, GnbID: gn.num, UEKey: key, Seq: r.seq})
	if r.route == routeBcast {
		g.broadcast(gn, info.Proc, frame, &r)
	} else {
		r.amf = int32(target.amf.num.Load())
		if LogEnabled {
			r.tx0 = nowNs()
		}
		queued, why := target.sendUL(frame, &r, true)
		if queued {
			return // the backlog writer logs it once it is sent
		}
		if why != 0 {
			r.route, r.why = routeDrop, why
		}
		if LogEnabled {
			r.tx1 = nowNs()
		}
	}
	g.put(shard, &r)
}

// isBcastRequest: a gNB-initiated non-UE request whose replies are deduplicated
// (plan 5.4, E4).
func isBcastRequest(proc uint8) bool {
	return proc == ngapx.ProcNGSetup || proc == ngapx.ProcRANConfigurationUpdate || proc == ngapx.ProcNGReset
}

// broadcast sends a non-UE request to every handshaked AMF (plan 5.3). One log
// record for all copies, amf = -1.
func (g *Gateway) broadcast(gn *gnb, proc uint8, frame []byte, r *rec) {
	if isBcastRequest(proc) {
		// Before sending, and before the request is stored below (helloAck may
		// replay it at once): a fast reply must find it.
		gn.pending[proc].Store(true)
	}
	var to []*amfConn
	if proc == ngapx.ProcNGSetup {
		// Stored under the lock helloAck takes, together with the choice of the
		// AMFs it goes to here, so an AMF that becomes usable meanwhile gets it
		// exactly once: here or as a replay. [N2 conns 1229] It could be both
		// before; with an association per gNB the two happen at the same time
		// for every gNB.
		req := bytes.Clone(frame[lb.FrameHdrLen:])
		g.mu.Lock()
		gn.setupReq = req
		to = g.usableConns(gn.num)
		g.mu.Unlock()
	} else {
		to = g.usableConns(gn.num)
	}
	if LogEnabled {
		r.tx0 = nowNs()
	}
	for _, a := range to {
		if queued, _ := a.sendUL(frame, r, false); queued {
			r.queued = true
		}
	}
	if LogEnabled {
		r.tx1 = nowNs()
	}
}

// usableConns returns the handshaked association of gNB gnbNum to every AMF.
func (g *Gateway) usableConns(gnbNum uint32) (out []*amfConn) {
	for _, p := range *g.amfs.Load() {
		if p == nil {
			continue
		}
		if a := p.conn(g.slotOf(gnbNum)); a != nil && a.up.Load() {
			out = append(out, a)
		}
	}
	return out
}

// pickNew chooses the AMF for a new UE of gNB gnbNum (plan 5.5, E11): among the
// AMF rows of the newest instance table that are Ready, not Retiring and not
// Down, whose association for this gNB is handshaked and has set it up, and which
// are not exiting, the lowest CPU; a tie goes to the first row. [LB 1221] With lb.pick
// round_robin these AMFs take turns instead, in table order. No lock: the table
// and the address map are atomic snapshots (P5).
func (g *Gateway) pickNew(gnbNum uint32) *amfConn {
	v := lb.Current()
	if v == nil {
		return nil
	}
	amfs, slot := *g.byAddr.Load(), g.slotOf(gnbNum)
	var best *amfConn
	var bestCPU float64
	var buf [16]*amfConn
	turn := buf[:0] // the AMFs that take turns
	for i := range v.Instances {
		in := &v.Instances[i]
		if in.NF != "AMF" || !in.Ready || in.Retiring || in.Down {
			continue
		}
		p := amfs[in.NGAPAddr]
		if p == nil {
			continue
		}
		a := p.conn(slot)
		if a == nil || !a.takesNewUE(gnbNum) {
			continue
		}
		if v.Pick == lb.PickRoundRobin {
			turn = append(turn, a)
			continue
		}
		if best == nil || in.CPU < bestCPU {
			best, bestCPU = a, in.CPU
		}
	}
	if len(turn) > 0 {
		best = turn[lb.Turn("AMF")%uint64(len(turn))]
	}
	return best
}
