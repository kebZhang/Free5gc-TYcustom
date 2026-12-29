package gw

import (
	"log"

	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/ngapx"
)

// nonUEProc marks the NGAP procedures that use non-UE-associated signalling
// (TS 38.413: interface management, warning message transmission, non-UE NRPPa
// and configuration transfer, Paging; Error Indication when it carries no UE
// ids). A downlink initiatingMessage of one of these with UE key 0 is an
// AMF-initiated non-UE procedure: the gNB's reply must go back to that AMF
// (plan 5.4).
var nonUEProc = func() (t [256]bool) {
	for _, p := range []uint8{
		0,  // AMF Configuration Update
		1,  // AMF Status Indication
		5,  // Downlink Non-UE Associated NRPPa Transport
		6,  // Downlink RAN Configuration Transfer
		9,  // Error Indication (without UE ids)
		20, // NG Reset
		21, // NG Setup
		22, // Overload Start
		23, // Overload Stop
		24, // Paging
		31, // Private Message
		32, // PWS Cancel
		33, // PWS Failure Indication
		34, // PWS Restart Indication
		35, // RAN Configuration Update
		47, // Uplink Non-UE Associated NRPPa Transport
		48, // Uplink RAN Configuration Transfer
		51, // Write-Replace Warning
	} {
		t[p] = true
	}
	return
}()

// downlink handles one NGAP frame from AMF a: the header says which gNB, the
// first two NGAP bytes say what it is; the rest is forwarded without decoding
// (plan 5.4).
func (g *Gateway) downlink(a *amfConn, h lb.FrameHdr, msg []byte, kin, rx int64, shard uint64) {
	num := a.amf.num.Load()
	r := rec{dir: dirDL, gnb: h.GnbID, amf: int32(num), seq: h.Seq, kin: kin, rx: rx, amfUe: -1, ranUe: -1}
	if h.UEKey != 0 {
		r.amfUe = int64(h.UEKey) // the AMF puts the AMF UE NGAP ID there
	}
	pdu, proc, ok := ngapx.Head(msg)
	if !ok {
		r.route, r.why = routeDrop, whyBadFrame
		g.put(shard, &r)
		return
	}
	r.pdu, r.proc = pdu, proc
	gn := g.gnbByNum(h.GnbID)

	r.route = routeFwd
	if pdu == ngapx.Initiating {
		switch proc {
		case ngapx.ProcAMFStatusIndication:
			// All AMFs share one GUAMI: forwarded, it would tell the gNB that
			// every AMF is gone (E23). This AMF gets no new UEs from now on;
			// messages of its UEs still reach it until the association ends.
			if !a.amf.exiting.Swap(true) {
				log.Printf("AMF %s (number %d): AMF Status Indication swallowed; no new UEs for it", a.amf.addr, num)
			}
			r.route = routeSwallow
		case ngapx.ProcOverloadStart, ngapx.ProcOverloadStop, ngapx.ProcAMFConfigurationUpdate:
			r.route = routeSwallow // same reason; free5gc does not send these today
		default:
			if h.UEKey == 0 && nonUEProc[proc] && gn != nil {
				gn.replyTo[proc].Store(num)
			}
		}
	} else if isBcastRequest(proc) {
		// A reply to a broadcast request of this gNB (or to a replay).
		if proc == ngapx.ProcNGSetup && pdu == ngapx.Successful {
			a.markSetup(h.GnbID) // now new UEs of this gNB may go to a
		}
		// Only the first reply per request reaches the gNB. A replayed NG Setup
		// finds pending clear and is dropped, unless the gNB is still waiting
		// for its very first answer (no AMF was up when it asked).
		if gn == nil || !gn.pending[proc].CompareAndSwap(true, false) {
			r.route = routeDedup
		}
	}

	if r.route == routeFwd {
		if gn == nil {
			r.route, r.why = routeDrop, whyNoGNB
		} else {
			if LogEnabled {
				r.tx0 = nowNs()
			}
			// One send(2), no lock: every AMF reader may write to this gNB at
			// once, SCTP keeps each message whole (P4).
			// [DL backlog 1221] The blocking send below let a gNB that did not
			// read hold this AMF's whole downlink. Now MSG_DONTWAIT; on EAGAIN the
			// message waits in this gNB's backlog and its writer logs it when sent.
			// [OFF 1221]
			// if err := gn.c.Send(msg); err != nil {
			// 	r.route, r.why = routeDrop, whySendErr
			// }
			queued, why := gn.sendDL(msg, &r)
			if queued {
				return
			}
			if why != 0 {
				r.route, r.why = routeDrop, why
			}
			if LogEnabled {
				r.tx1 = nowNs()
			}
		}
	}
	g.put(shard, &r)
}
