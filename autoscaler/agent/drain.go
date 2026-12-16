package agent

import (
	"net"
	"time"
)

// Not in the config file: they must also hold when the controller is gone.
const (
	drainSettle = 1 * time.Second  // for kube-proxy to stop sending new connections here
	drainQuiet  = 1 * time.Second  // no request running or arriving for this long = done
	drainMax    = 10 * time.Second // give up waiting after this
)

// Drain takes this instance out of service without dropping a request. Call it
// when the process is told to stop, BEFORE the SBI server is closed:
//
//  1. deregister from the NRF (nil: nothing to deregister);
//  2. wait until kube-proxy has removed the pod from the Service;
//  3. ask every peer to move to another connection (HTTP/2 GOAWAY). Their next
//     dial of the Service name reaches a remaining instance;
//  4. keep serving until no request has run or arrived for drainQuiet. The server
//     still accepts connections meanwhile, so a UE that did the first step of
//     authentication here can do the second one here as well.
//
// The pod gets terminationGracePeriodSeconds (30 s by default) for all of it.
func Drain(deregister func()) {
	if deregister != nil {
		deregister()
	}
	if !Enabled || opts.InboundRequests == nil || opts.InboundActive == nil {
		return
	}
	time.Sleep(drainSettle)
	if opts.GoAway != nil {
		opts.GoAway()
	}
	waitQuiet(opts.InboundRequests, opts.InboundActive, drainQuiet, drainMax)
}

func waitQuiet(requests func() uint64, active func() int64, quiet, limit time.Duration) {
	seen := requests()
	begin := time.Now()
	lastBusy := begin
	for time.Since(lastBusy) < quiet && time.Since(begin) < limit {
		time.Sleep(quiet / 20)
		if n := requests(); n != seen || active() > 0 {
			seen, lastBusy = n, time.Now()
		}
	}
}

// PodIP returns the first non-loopback IPv4 address of this pod, "" if none.
func PodIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && n.IP.IsGlobalUnicast() {
			return n.IP.String()
		}
	}
	return ""
}
