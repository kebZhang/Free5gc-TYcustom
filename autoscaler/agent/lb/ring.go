package lb

import (
	"sync/atomic"
)

// Ring is the buffer the gateway and AMF latency logs write into (plan 16.0): a
// producer reserves a slot with one atomic add, copies a fixed-size record in and
// marks the slot full. No lock, no allocation, no goroutine is woken. One
// consumer (the log writer) drains it on a timer. When a shard is full the
// record is dropped and counted; the request is never held up.
//
// It is split into shards so that producers on different cores rarely touch
// the same cache line; the caller picks the shard (a sequence number, a worker
// number), any value is fine.
//
// Each shard is the bounded queue of D. Vyukov: slot i of round r is free when
// its seq is i+r*size, and full when it is i+r*size+1.
type Ring[T any] struct {
	shards  []ringShard[T]
	mask    uint64 // shards-1
	dropped atomic.Uint64
}

type ringSlot[T any] struct {
	seq atomic.Uint64
	v   T
}

type ringShard[T any] struct {
	_    [64]byte // keep tail off the previous shard's cache line
	tail atomic.Uint64
	_    [56]byte
	head uint64 // consumer only
	mask uint64
	buf  []ringSlot[T]
}

// NewRing makes a ring of shards x perShard slots; both are rounded up to a
// power of two.
func NewRing[T any](shards, perShard int) *Ring[T] {
	ns, np := pow2(shards), pow2(perShard)
	r := &Ring[T]{shards: make([]ringShard[T], ns), mask: uint64(ns - 1)}
	for i := range r.shards {
		s := &r.shards[i]
		s.mask = uint64(np - 1)
		s.buf = make([]ringSlot[T], np)
		for j := range s.buf {
			s.buf[j].seq.Store(uint64(j))
		}
	}
	return r
}

func pow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

// Put copies v into shard hint%shards. false: that shard was full, v is dropped.
func (r *Ring[T]) Put(hint uint64, v *T) bool {
	s := &r.shards[hint&r.mask]
	pos := s.tail.Load()
	for {
		slot := &s.buf[pos&s.mask]
		seq := slot.seq.Load()
		switch d := int64(seq) - int64(pos); {
		case d == 0:
			if s.tail.CompareAndSwap(pos, pos+1) {
				slot.v = *v
				slot.seq.Store(pos + 1)
				return true
			}
			pos = s.tail.Load()
		case d < 0:
			r.dropped.Add(1)
			return false
		default:
			pos = s.tail.Load()
		}
	}
}

// Drain hands every full slot to fn, shard by shard, and frees it. Only one
// goroutine may drain. Returns how many records it took.
func (r *Ring[T]) Drain(fn func(*T)) int {
	n := 0
	for i := range r.shards {
		s := &r.shards[i]
		for {
			slot := &s.buf[s.head&s.mask]
			if slot.seq.Load() != s.head+1 {
				break
			}
			fn(&slot.v)
			var zero T
			slot.v = zero
			slot.seq.Store(s.head + s.mask + 1)
			s.head++
			n++
		}
	}
	return n
}

// Dropped returns how many records were dropped because a shard was full.
func (r *Ring[T]) Dropped() uint64 { return r.dropped.Load() }
