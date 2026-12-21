package context

import (
	"net/http"
	"strings"
	"time"

	"tycustom.local/autoscaler/agent/lb"
)

// LBSetUdr stores x-ty-udr of an incoming request as the UDR of this SUPI, so
// that getUdrURI uses it instead of asking the NRF; a newer value replaces the
// older one (plan 7.5, D12). It returns the time it took, for lb_ns (plan 16.5
// L3); 0 when the request carries no x-ty-udr or id is not a SUPI. [LB 1219]
//
// The UE context it may create here would otherwise be created a little later
// by getUdrURI, so lb_ns slightly overstates what LB adds.
func (context *UDMContext) LBSetUdr(h http.Header, id string) int64 {
	v := h[lb.HdrUDR]
	if len(v) == 0 || v[0] == "" || !(strings.HasPrefix(id, "imsi-") || strings.HasPrefix(id, "nai-")) {
		return 0
	}
	t0 := time.Now()
	ue, ok := context.UdmUeFindBySupi(id)
	if !ok {
		n := new(UdmUeContext)
		n.Init()
		n.Supi = id
		actual, _ := context.UdmUePool.LoadOrStore(id, n)
		ue = actual.(*UdmUeContext)
	}
	ue.UdrUri = lb.APIRoot(v[0])
	return lb.Since(t0)
}
