package agent

import (
	"sync"
	"sync/atomic"
	"time"
)

// bucketsMs are the upper bounds of the latency histogram; one more bucket takes
// everything above the last bound. The histogram is only recorded (for p95/p99
// later on), no rule uses it.
var bucketsMs = [...]int64{10, 15, 20, 25, 30, 35, 40, 45, 50, 60, 70, 80, 100, 125, 150, 200, 300, 500, 1000, 2000}

// event holds the totals of one kind of control-plane event, e.g. "registration".
type event struct {
	started, done, latencyNs atomic.Int64
	buckets                  [len(bucketsMs) + 1]atomic.Int64
}

var events sync.Map // name -> *event

func eventFor(name string) *event {
	if e, ok := events.Load(name); ok {
		return e.(*event)
	}
	e, _ := events.LoadOrStore(name, &event{})
	return e.(*event)
}

// EventStarted counts one event that has just begun.
func EventStarted(name string) { eventFor(name).started.Add(1) }

// EventDone counts one event that finished after d.
func EventDone(name string, d time.Duration) {
	e := eventFor(name)
	e.done.Add(1)
	e.latencyNs.Add(int64(d))
	i := 0
	for i < len(bucketsMs) && d > time.Duration(bucketsMs[i])*time.Millisecond {
		i++
	}
	e.buckets[i].Add(1)
}

type eventTotals struct {
	Started   int64   `json:"started"`
	Done      int64   `json:"done"`
	LatencyNs int64   `json:"latency_ns"`
	BoundsMs  []int64 `json:"bounds_ms"`
	Buckets   []int64 `json:"buckets"` // not cumulative; one longer than bounds_ms
}

func eventSnapshot() map[string]eventTotals {
	m := map[string]eventTotals{}
	events.Range(func(k, v any) bool {
		e := v.(*event)
		t := eventTotals{Started: e.started.Load(), Done: e.done.Load(), LatencyNs: e.latencyNs.Load(), BoundsMs: bucketsMs[:]}
		for i := range e.buckets {
			t.Buckets = append(t.Buckets, e.buckets[i].Load())
		}
		m[k.(string)] = t
		return true
	})
	return m
}

var ngapConns atomic.Pointer[func() int32]

// SetNGAPConns hands over the function that reads the number of connected gNBs.
// AMF only: an AMF instance with gNBs attached must not be removed.
func SetNGAPConns(read func() int32) { ngapConns.Store(&read) }
