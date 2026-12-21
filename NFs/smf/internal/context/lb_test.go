package context

import (
	"context"
	"testing"

	"github.com/free5gc/smf/pkg/factory"
	"tycustom.local/autoscaler/agent/lb"
)

func TestLBSessionAdmissionRequiresPartitionAndAssociation(t *testing.T) {
	oldExpected, oldApplied := lbExpectedOn, lbApplied.Load()
	oldUPI, oldTEIDs := GetSelf().UserPlaneInformation, TeidGenerator
	oldIndex := lb.UsedIndex()
	oldView := lb.Current()
	t.Cleanup(func() {
		lbExpectedOn = oldExpected
		lbApplied.Store(oldApplied)
		GetSelf().UserPlaneInformation, TeidGenerator = oldUPI, oldTEIDs
		lb.SetUsedIndex(oldIndex)
		lb.SetSelfIP("")
		if oldView == nil {
			lb.SetView(lb.View{})
		} else {
			lb.SetView(*oldView)
		}
		lb.SetReady(false)
	})
	lbExpectedOn = true
	lbApplied.Store(false)
	lb.SetReady(false)
	lb.SetSelfIP("10.0.0.2")
	lb.SetView(lb.View{})
	lbStep()
	if LBReadyForSessions() || lb.Ready() {
		t.Fatal("LB SMF admitted sessions before the enabled view")
	}

	ipPool := NewUEIPPool(&factory.UEIPPool{Cidr: "192.0.2.0/24"})
	assoc, cancel := context.WithCancel(context.Background())
	cancel()
	upf := &UPF{
		AssociationContext: assoc,
		CancelAssociation:  cancel,
		SNssaiInfos:        []*SnssaiUPFInfo{{DnnList: []*DnnUPFInfoItem{{Dnn: "internet", UeIPPools: []*UeIPPool{ipPool}}}}},
	}
	GetSelf().UserPlaneInformation = &UserPlaneInformation{UPFs: map[string]*UPNode{"upf": {UPF: upf}}}

	// Receiving the first LB view must not publish ready before lbStep runs.
	lb.SetView(lb.View{Enabled: true, SMFMax: 4, Instances: []lb.Instance{{NF: "SMF", Addr: "10.0.0.2:8000", Index: 1}}})
	if lb.Ready() || LBReadyForSessions() {
		t.Fatal("LB SMF advertised readiness before partition initialization")
	}
	lbStep()
	if !lbApplied.Load() || lb.Ready() || LBReadyForSessions() {
		t.Fatal("partition should be applied, but association is still missing")
	}
	if teid, err := GenerateTEID(); err != nil || teid != 1<<24+1 {
		t.Fatalf("wrong TEID partition: %d, %v", teid, err)
	}
	if ip := ipPool.Allocate(nil); ip.String() != "192.0.2.64" {
		t.Fatalf("wrong UE IP partition: %s", ip)
	}

	upf.StartPFCPAssociation(context.Background())
	lbStep()
	if !lb.Ready() || !LBReadyForSessions() {
		t.Fatal("initialized SMF with associated UPF is not ready")
	}
	upf.StopPFCPAssociation()
	if lb.Ready() || LBReadyForSessions() {
		t.Fatal("SMF still ready after losing PFCP association")
	}
}
