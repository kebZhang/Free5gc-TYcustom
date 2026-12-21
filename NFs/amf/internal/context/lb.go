package context

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/free5gc/amf/internal/logger"
	"tycustom.local/autoscaler/agent/lb"
)

// [LB 1219] The AMF chooses, for every new UE, the instance of each NF that will
// serve it, and sends that choice down the call chain in x-ty-* headers
// (modify_plan/LB_plan_1219.md, 7.3). Every other NF only follows the headers.
//
// Time spent choosing is reported in lb_inj_ns of the first request that uses
// the choice (plan 16.5 L1): the chain pick in the request to the AUSF, the SMF
// pick in CreateSmContext, an NSSF pick in that NSSF request. AMF_worker_log only
// has lines for three registration messages, so the SMF pick, made while a PDU
// session request is handled, could not be put there.

// LBPath returns the part of the chain a request carries.
func (ue *AmfUe) LBPath() lb.Path {
	return lb.Path{UDM: ue.LBUdm, UDR: ue.LBUdr, PCF: ue.LBPcf, CHF: ue.LBChf}
}

// LBCtx returns ctx carrying what a request from this UE to dst must carry, plus
// the pick time not reported yet. Call it in a consumer function after
// GetTokenCtx (plan 7.2). A UE without LB gets ctx back unchanged.
func (ue *AmfUe) LBCtx(ctx context.Context, dst string) context.Context {
	if ue == nil || !ue.LBOn {
		return ctx
	}
	return lb.WithPathOnFail(ctx, ue.LBPath().For(dst), atomic.SwapInt64(&ue.lbPendingNs, 0), ue.lbOnFail)
}

// lbOnFail is called by the RoundTripper when a request of this UE failed.
func (ue *AmfUe) lbOnFail(addr string, transport bool) {
	if !transport {
		addr = "" // the target answered: it is up, a hop behind it may not be
	}
	logger.CtxLog.Warnf("[LB] request to %s failed (transport=%v): clearing the UE's chain (E19)", addr, transport)
	ue.LBFailed(addr)
}

func (ue *AmfUe) addPickNs(t0 time.Time) {
	atomic.AddInt64(&ue.lbPendingNs, lb.Since(t0))
}

// LBPickChain chooses AUSF, UDM, UDR, PCF and CHF for this UE at once (plan 7.3:
// before the AUSF is chosen). Fields already set stay: a UE keeps its chain until
// its context goes. A missing address is resolved by the AMF's NRF consumer
// before its first use, then stored in the same field (E18).
func (ue *AmfUe) LBPickChain() {
	if !ue.LBOn {
		return
	}
	if ue.LBAusf != "" && ue.LBUdm != "" && ue.LBUdr != "" && ue.LBPcf != "" && ue.LBChf != "" {
		return
	}
	t0 := time.Now()
	pick := func(nf string, field *string) {
		if *field != "" {
			return
		}
		if in, ok := lb.Pick(nf); ok {
			*field = in.Addr
		} else {
			logger.CtxLog.Warnf("[LB] no usable %s instance in the table, the NRF chooses it for this UE", nf)
		}
	}
	pick("AUSF", &ue.LBAusf)
	pick("UDM", &ue.LBUdm)
	pick("UDR", &ue.LBUdr)
	pick("PCF", &ue.LBPcf)
	pick("CHF", &ue.LBChf)
	ue.addPickNs(t0)
}

// LBPickSMF returns the SMF of this UE, choosing it with the first PDU session:
// all sessions of a UE go to one SMF (E15 3). "" = no LB or no usable SMF.
func (ue *AmfUe) LBPickSMF() string {
	if !ue.LBOn {
		return ""
	}
	if ue.LBSmf == "" {
		t0 := time.Now()
		if in, ok := lb.Pick("SMF"); ok {
			ue.LBSmf = in.Addr
		}
		ue.addPickNs(t0)
	}
	return ue.LBSmf
}

// LBPickNSSF chooses an NSSF for one request. The NSSF keeps no UE state, so it
// is chosen again every time and never stored in the chain (plan 7.3).
func (ue *AmfUe) LBPickNSSF() string {
	if !ue.LBOn {
		return ""
	}
	t0 := time.Now()
	in, ok := lb.Pick("NSSF")
	ue.addPickNs(t0)
	if !ok {
		return ""
	}
	return in.Addr
}

// LBFailed handles a failed request to addr (E19): addr is not chosen again by
// this process until the next table, and the whole chain of the UE is cleared,
// because the AMF cannot tell which hop behind its direct target failed. The UE
// gets a new chain at its next authentication.
func (ue *AmfUe) LBFailed(addr string) {
	if !ue.LBOn {
		return
	}
	if addr != "" {
		lb.MarkDown(addr)
	}
	ue.LBAusf, ue.LBUdm, ue.LBUdr, ue.LBPcf, ue.LBChf, ue.LBSmf = "", "", "", "", "", ""
}
