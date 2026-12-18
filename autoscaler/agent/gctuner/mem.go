// Copyright 2022 ByteDance Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// [GCT 1218] Modified copy of github.com/bytedance/gopkg v0.1.4,
// util/gctuner/mem.go (modify_plan/AS_gctuner_plan_1218.md, section 3).
// The original reads runtime.MemStats.HeapInuse with runtime.ReadMemStats,
// which stops the world on every call (runtime/mstats.go, stopTheWorld), so
// the tuner added one stop-the-world to every GC cycle. This version reads the
// same quantity through runtime/metrics, which does not stop the world:
// /memory/classes/heap/objects + /memory/classes/heap/unused is the memory in
// in-use heap spans, which is what HeapInuse counts (runtime/metrics.go,
// unused = inHeap - inObjects). Read without stopping the world, the two can
// differ by what is allocated in between. The original was:
//
//	var memStats runtime.MemStats
//
//	func readMemoryInuse() uint64 {
//		runtime.ReadMemStats(&memStats)
//		return memStats.HeapInuse
//	}

package gctuner

import (
	"runtime/metrics"
	"sync"
)

var (
	memMu      sync.Mutex // the tuner calls from one goroutine only; tests may not
	memSamples = []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
	}
)

// readMemoryInuse returns the heap in use, as runtime.MemStats.HeapInuse: heap
// objects, live or not yet swept, plus the unused part of their spans.
func readMemoryInuse() uint64 {
	memMu.Lock()
	defer memMu.Unlock()
	metrics.Read(memSamples)
	return memSamples[0].Value.Uint64() + memSamples[1].Value.Uint64()
}
