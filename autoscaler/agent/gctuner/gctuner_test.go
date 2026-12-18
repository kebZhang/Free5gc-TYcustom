package gctuner

// [GCT 1218] Tests of the two changes made to the copy of bytedance/gopkg
// v0.1.4 (see the top of mem.go and tuner.go). They change GOGC of the test
// process and put it back.

import (
	"runtime"
	"runtime/debug"
	"testing"
	"time"
)

// mem.go reads through runtime/metrics what ReadMemStats calls HeapInuse.
func TestReadMemoryInuseIsHeapInuse(t *testing.T) {
	for range 3 {
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		got := readMemoryInuse()
		// Nothing much is allocated in between: allow a few spans.
		if d := int64(got) - int64(ms.HeapInuse); d > -(1<<20) && d < 1<<20 {
			return
		}
		t.Logf("HeapInuse %d, runtime/metrics %d", ms.HeapInuse, got)
	}
	t.Error("runtime/metrics does not give HeapInuse")
}

// The formula is the library's own.
func TestCalcGCPercent(t *testing.T) {
	defer SetMaxGCPercent(SetMaxGCPercent(400))
	defer SetMinGCPercent(SetMinGCPercent(60))
	for _, c := range []struct {
		inuse, threshold uint64
		want             uint32
	}{
		{100, 300, 200}, // (300-100)/100 x 100
		{100, 1000, 400},
		{100, 150, 60}, // 50, below the minimum
		{100, 100, 60}, // the heap is at the budget
		{100, 50, 60},
		{0, 100, defaultGCPercent},
	} {
		if got := calcGCPercent(c.inuse, c.threshold); got != c.want {
			t.Errorf("inuse %d threshold %d: %d, want %d", c.inuse, c.threshold, got, c.want)
		}
	}
}

// Once Tuning(0) has returned, no callback sets GOGC any more, so what the
// caller puts back afterwards stays.
func TestNoGOGCAfterStop(t *testing.T) {
	defer debug.SetGCPercent(debug.SetGCPercent(100))
	defer SetMaxGCPercent(SetMaxGCPercent(400))
	for range 20 {
		Tuning(1 << 40)
		runtime.GC() // its callback may still be running while we stop
		Tuning(0)
		debug.SetGCPercent(100)
		runtime.GC()
		runtime.GC()
		time.Sleep(time.Millisecond)
		if g := debug.SetGCPercent(100); g != 100 {
			t.Fatalf("GOGC %d after the tuner was stopped", g)
		}
	}
}
