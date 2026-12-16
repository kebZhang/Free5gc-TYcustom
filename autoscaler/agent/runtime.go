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
	}
)

// readRuntime returns the total time goroutines spent runnable but not running,
// and the number of finished GC cycles, both since process start.
//
// The runtime samples only every 8th transition (gTrackingPeriod), so the real
// time is 8 times the value returned; the controller multiplies. Same bucket
// midpoints as /debug/schedstat on :6060, so the two can be compared.
func readRuntime() (schedTotalSec float64, gcCycles uint64) {
	runtimeMu.Lock()
	defer runtimeMu.Unlock()
	metrics.Read(runtimeSamples)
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
		schedTotalSec += float64(n) * (lo + hi) / 2
	}
	return schedTotalSec, runtimeSamples[1].Value.Uint64()
}
