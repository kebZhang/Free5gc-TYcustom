package policy

// [GCT 1218] The gctuner rule: how the controller splits the node's memory into
// heap budgets for the NF instances (modify_plan/AS_gctuner_plan_1218.md,
// section 5.2). The per-GC step, budget -> GOGC, runs inside every NF (the
// library copied into autoscaler/agent/gctuner); ExpectGOGC repeats its formula
// only for the log.

import "math"

// GCTunerConfig is the gctuner section of the config file. Without the section
// Enabled is false and nothing else is used.
type GCTunerConfig struct {
	Enabled           bool    `yaml:"enabled"`
	AllocateIntervalS float64 `yaml:"allocate_interval_s"`
	MemRatio          float64 `yaml:"mem_ratio"`
	ReserveRatio      float64 `yaml:"reserve_ratio"`
	MaxGOGC           int     `yaml:"max_gogc"`
	MinGOGC           int     `yaml:"min_gogc"`
}

// MinHeapBytes stands in for the heap of a process that has not finished a GC
// yet (its live heap reads 0): 4 MiB, the smallest heap goal of the Go runtime
// at GOGC=100.
const MinHeapBytes = 4 << 20

// Total is what all NF instances together get: node memory x mem_ratio minus
// node memory x reserve_ratio.
func (c GCTunerConfig) Total(memTotal uint64) uint64 {
	return uint64(float64(memTotal) * (c.MemRatio - c.ReserveRatio))
}

// GCBudgets splits total among the instances in proportion to their heaps,
// each counted as at least MinHeapBytes. heaps and the result have the same
// order.
func GCBudgets(total uint64, heaps []uint64) []uint64 {
	h := make([]float64, len(heaps))
	sum := 0.0
	for i, v := range heaps {
		h[i] = float64(max(v, MinHeapBytes))
		sum += h[i]
	}
	out := make([]uint64, len(heaps))
	for i := range h {
		out[i] = uint64(float64(total) * h[i] / sum) // float: total x heap overflows a uint64
	}
	return out
}

// ExpectGOGC is the GOGC the library would set for this budget and heap:
// (budget - heap) / heap x 100, limited to [lo, hi], and lo when the heap is at
// or above the budget. Only for the log: the tuner itself measures HeapInuse,
// which also holds unswept objects and is a little more than the live heap.
func ExpectGOGC(budget, heap uint64, lo, hi int) int {
	heap = max(heap, MinHeapBytes)
	if budget <= heap {
		return lo
	}
	g := math.Floor(float64(budget-heap) / float64(heap) * 100)
	return int(math.Min(math.Max(g, float64(lo)), float64(hi)))
}
