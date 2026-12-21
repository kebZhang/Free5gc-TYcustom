package processor

import (
	"time"

	"github.com/gin-gonic/gin"

	ausf_context "github.com/free5gc/ausf/internal/context"
	"tycustom.local/autoscaler/agent/lb"
)

// [LB 1219] plan 7.4 and 16.5 L3.

// addLBNs adds the time since t0 to lb_ns of this request's inbound log line.
func addLBNs(c *gin.Context, t0 time.Time) {
	c.Set(lb.GinKeyNs, c.GetInt64(lb.GinKeyNs)+lb.Since(t0))
}

// lbConfirm takes x-ty-udr of a confirmation request: a newer value replaces
// the stored one (plan D12).
func lbConfirm(c *gin.Context, uc *ausf_context.AusfUeContext) {
	t0 := time.Now()
	if u := lb.FromHeader(c.Request.Header).UDR; u != "" && uc != nil {
		uc.LBUdr = u
	}
	addLBNs(c, t0)
}
