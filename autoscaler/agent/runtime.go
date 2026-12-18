package agent

import (
	"math"
	"runtime/metrics"
	"sync"
)

var (
	runtimeMu      sync.Mutex
	runtimeSamples = []metrics.Sample{
		{Name: "/sched/latencies:seconds"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/gc/gogc:percent"},    // [GCT 1218]
		{Name: "/gc/heap/live:bytes"}, // [GCT 1218]
	}
)

// runtimeReading is what readRuntime returns.
type runtimeReading struct {
	schedTotalSec float64 // time goroutines spent runnable but not running, since start
	gcCycles      uint64  // finished GC cycles since start
	gogc          int     // GOGC now; -1 = off [GCT 1218]
	heapLive      uint64  // heap still alive at the end of the last GC [GCT 1218]
}

// readRuntime reads the runtime's own counters. None of them stops the world.
//
// The runtime samples only every 8th transition (gTrackingPeriod), so the real
// waiting time is 8 times schedTotalSec; the controller multiplies. Same bucket
// midpoints as /debug/schedstat on :6060, so the two can be compared.
func readRuntime() runtimeReading {
	runtimeMu.Lock()
	defer runtimeMu.Unlock()
	metrics.Read(runtimeSamples)
	var r runtimeReading
	h := runtimeSamples[0].Value.Float64Histogram()
	for i, n := range h.Counts {
		if n == 0 {
			continue
		}
		lo, hi := h.Buckets[i], h.Buckets[i+1]
		if math.IsInf(lo, -1) {
			lo = hi
		}
		if math.IsInf(hi, +1) {
			hi = lo
		}
		r.schedTotalSec += float64(n) * (lo + hi) / 2
	}
	r.gcCycles = runtimeSamples[1].Value.Uint64()
	r.gogc = gogcValue(runtimeSamples[2].Value.Uint64())
	r.heapLive = runtimeSamples[3].Value.Uint64()
	return r
}
