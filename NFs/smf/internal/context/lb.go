package context

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/free5gc/smf/internal/logger"
	"github.com/free5gc/util/idgenerator"
	"tycustom.local/autoscaler/agent/lb"
)

// [LB 1219] Several SMFs on one UPF (modify_plan/LB_plan_1219.md section 14).
//
// Each SMF instance gets a number (index) from the controller, in the table it
// pushes. With LB on, an SMF takes no PDU session before it has applied its
// index once:
//   - S5: its TEIDs come from [i*2^24+1, (i+1)*2^24-1], so two SMFs never hand
//     the UPF the same local TEID;
//   - S6: every dynamic UE IP pool is cut into smf_max equal shares and it uses
//     share i only (the rest is reserved in the pool, the pool's subnet stays
//     the whole one, so the UPF's DNN route still covers it);
//   - S2 (in InitSmfContext): its PFCP NodeID and addresses are its pod IP, so
//     the UPF keeps the SMFs apart and sends reports to the right one.
//
// It reports lb_ready only when the index is applied and every UPF is
// associated (S3); before that the controller does not mark it ready and the
// AMF does not choose it. With LB off nothing here changes anything.

var (
	lbApplied atomic.Bool
	// The deployment script derives this from autoscaler.yaml's lb.enabled.
	// It distinguishes LB disabled from an LB SMF still waiting for a view.
	lbExpectedOn = os.Getenv("TY_LB_ENABLED") == "true"
	// Serializes association changes and publishing LB readiness. Session
	// admission reads the resulting atomic flag without taking this lock.
	lbAssociationMu sync.Mutex
)

// LBReadyForSessions reports whether a PDU session may be created now: always
// with LB off, otherwise only after resources and PFCP are both ready.
func LBReadyForSessions() bool {
	if lb.On() {
		return lbApplied.Load() && lb.Ready()
	}
	return !lbExpectedOn && !lbApplied.Load()
}

// startLB is called once from InitSmfContext.
func startLB() {
	lb.SetReady(false) // until lbStep has looked; see Ready() in lb/view.go
	go func() {
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		for range tick.C {
			lbStep()
		}
	}()
}

func lbStep() {
	if !lb.On() {
		// With no enabled view, the agent must not advertise readiness. In
		// particular, the first enabled view can arrive between lbStep calls.
		lb.SetReady(false)
		return
	}
	if !lbApplied.Load() {
		self, ok := lb.Self()
		if !ok || self.Index < 0 {
			lb.SetReady(false)
			return
		}
		shares := 0
		if v := lb.Current(); v != nil {
			shares = v.SMFMax
		}
		if err := applyLBIndex(self.Index, shares); err != nil {
			logger.CtxLog.Errorf("[LB] cannot use SMF number %d: %v", self.Index, err)
			lb.SetReady(false)
			return
		}
		lbApplied.Store(true)
		lb.SetUsedIndex(self.Index)
	}
	refreshLBReady()
}

func applyLBIndex(i, shares int) error {
	if shares <= 0 {
		shares = 4 // lb.smf_max_instances default, in case the table does not carry it
		logger.CtxLog.Warnf("[LB] the table has no smf_max, cutting UE IP pools into %d shares", shares)
	}
	if i < 0 || i >= shares || i > 255 {
		return fmt.Errorf("number %d is outside 0..%d", i, min(shares, 256)-1)
	}
	// S5: no session exists yet (503 until lbApplied), so the generator can be replaced.
	first, last := int64(i)<<24+1, int64(i+1)<<24-1
	// S6
	upi := GetUserPlaneInformation()
	upi.Mu.Lock()
	defer upi.Mu.Unlock()
	for name, node := range upi.UPFs {
		if node.UPF == nil {
			continue
		}
		for _, sn := range node.UPF.SNssaiInfos {
			for _, dnn := range sn.DnnList {
				for _, p := range dnn.UeIPPools {
					lo, hi, err := p.restrictToShare(i, shares)
					if err != nil {
						return fmt.Errorf("UPF %s DNN %s pool %s: %w", name, dnn.Dnn, p.ueSubNet, err)
					}
					logger.CtxLog.Infof("[LB] UPF %s DNN %s: UE IPs %s..%s of %s", name, dnn.Dnn,
						uint32ToIP(uint32(lo)), uint32ToIP(uint32(hi)), p.ueSubNet)
				}
			}
		}
	}
	TeidGenerator = idgenerator.NewGenerator(first, last)
	logger.CtxLog.Infof("[LB] SMF number %d: TEIDs %d..%d, UE IP share %d of %d", i, first, last, i, shares)
	return nil
}

// restrictToShare reserves everything outside share i of n of this pool, so
// Allocate hands out addresses of that share only. Reserving twice is harmless.
func (ueIPPool *UeIPPool) restrictToShare(i, n int) (lo, hi int, err error) {
	minA, maxA := ueIPPool.pool.Min(), ueIPPool.pool.Max()
	size := (maxA - minA + 1) / n
	if size < 4 {
		return 0, 0, fmt.Errorf("too small for %d shares", n)
	}
	lo, hi = minA+i*size, minA+(i+1)*size-1
	if i == n-1 {
		hi = maxA
	}
	if lo > minA {
		if err = ueIPPool.pool.Reserve(minA, lo-1); err != nil {
			return 0, 0, err
		}
	}
	if hi < maxA {
		if err = ueIPPool.pool.Reserve(hi+1, maxA); err != nil {
			return 0, 0, err
		}
	}
	return lo, hi, nil
}

// StartPFCPAssociation installs the context only after the UPF accepted PFCP
// Association Setup. The readiness check observes this under the same lock.
func (upf *UPF) StartPFCPAssociation(parent context.Context) {
	lbAssociationMu.Lock()
	defer lbAssociationMu.Unlock()
	upf.AssociationContext, upf.CancelAssociation = context.WithCancel(parent)
}

// StopPFCPAssociation removes admission readiness as soon as an association
// is canceled, rather than waiting for the next 100 ms LB tick.
func (upf *UPF) StopPFCPAssociation() {
	lbAssociationMu.Lock()
	defer lbAssociationMu.Unlock()
	upf.CancelAssociation()
	lb.SetReady(false)
}

func refreshLBReady() {
	upi := GetUserPlaneInformation()
	upi.Mu.RLock()
	defer upi.Mu.RUnlock()
	lbAssociationMu.Lock()
	defer lbAssociationMu.Unlock()
	for _, node := range upi.UPFs {
		if node.UPF == nil || node.UPF.IsAssociated() != nil {
			lb.SetReady(false)
			return
		}
	}
	lb.SetReady(len(upi.UPFs) > 0)
}
