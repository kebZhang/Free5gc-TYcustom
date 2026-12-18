package agent

// [GCT 1218] GOGC of this process, run by the gctuner copied from
// github.com/bytedance/gopkg v0.1.4 into ./gctuner
// (modify_plan/AS_gctuner_plan_1218.md, section 4).
//
// The controller decides the budget and sends it with a config command; this
// file only switches the library on and off. After every GC the library turns
// budget and heap into GOGC with its own formula. That per-GC step is the one
// thing the agent does by itself: a GC can end at any time, the controller only
// asks every 100 ms.
//
// A process starts without a tuner, with the GOGC its environment gave it
// (default 100). Off switch: gctuner.enabled in autoscaler/config/autoscaler.yaml.

import (
	"fmt"
	"math"
	"net/http"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"time"

	"tycustom.local/autoscaler/agent/gctuner"
)

// gcStart is read when the package is initialised, before main runs: what the
// environment set, before anybody changed anything.
var gcStart = readGCStart()

type gcStartState struct {
	gogc    int    // GOGC the process started with; -1 = off
	blocked string // why no tuner may run in this process; empty = it may
}

func readGCStart() gcStartState {
	s := []metrics.Sample{{Name: "/gc/gogc:percent"}, {Name: "/gc/gomemlimit:bytes"}}
	metrics.Read(s)
	st := gcStartState{gogc: gogcValue(s[0].Value.Uint64())}
	switch {
	case st.gogc < 0:
		// GOGC=off (noGC runs). The library reads GOGC with ParseInt, takes "off"
		// for 100, and would switch the GC back on after the next forced GC.
		st.blocked = "GOGC=off"
	case s[1].Value.Uint64() < math.MaxInt64:
		st.blocked = "GOMEMLIMIT" // the environment limits the heap itself
	}
	return st
}

// gogcValue turns /gc/gogc:percent into GOGC. The runtime keeps GOGC as an int32
// and the metric hands its bits out as a uint64, so off (-1) reads 2^64-1.
func gogcValue(v uint64) int {
	if v > math.MaxInt32 {
		return -1
	}
	return int(v)
}

// gcTuner is what the controller asks for, and what runs.
type gcTuner struct {
	Enabled     bool   `json:"enabled"`
	BudgetBytes uint64 `json:"budget_bytes,omitempty"` // the library's threshold
	MaxGOGC     int    `json:"max_gogc,omitempty"`
	MinGOGC     int    `json:"min_gogc,omitempty"`
}

// gcTunerState is what metrics and command answers report.
type gcTunerState struct {
	gcTuner
	Blocked string `json:"blocked,omitempty"`
}

var tuner gcTuner // what runs now; guarded by configMu

// checkGCTuner returns the HTTP status and the reason when c cannot be carried
// out. Switching off is always possible.
func checkGCTuner(c gcTuner) (int, error) {
	if !c.Enabled {
		return 0, nil
	}
	if gcStart.blocked != "" {
		return http.StatusConflict, fmt.Errorf("no gctuner here: %s is set by the environment", gcStart.blocked)
	}
	if c.BudgetBytes == 0 || c.MinGOGC < 1 || c.MaxGOGC < c.MinGOGC || c.MaxGOGC > math.MaxInt32 {
		return http.StatusBadRequest, fmt.Errorf("gctuner needs budget_bytes > 0 and 1 <= min_gogc <= max_gogc, got %+v", c)
	}
	return 0, nil
}

// applyGCTuner carries out a checked command. The caller holds configMu: the
// library keeps its one tuner in a plain global.
func applyGCTuner(c gcTuner) {
	if !c.Enabled {
		if tuner.Enabled {
			gctuner.Tuning(0)                // stops the tuner, but leaves GOGC where it was
			debug.SetGCPercent(gcStart.gogc) // so put back what the process started with
		}
		// Not calling Tuning(0) when nothing runs: the library would create an
		// idle tuner for it.
		tuner = gcTuner{}
		return
	}
	gctuner.SetMinGCPercent(uint32(c.MinGOGC))
	gctuner.SetMaxGCPercent(uint32(c.MaxGOGC))
	gctuner.Tuning(c.BudgetBytes) // the first call starts the tuner, later ones only change the budget
	tuner = c
}

// gcTunerNow reports the tuner. The caller holds configMu.
func gcTunerNow() *gcTunerState {
	return &gcTunerState{gcTuner: tuner, Blocked: gcStart.blocked}
}

// forceGC runs one full collection, sweep included, and returns its duration.
func forceGC() float64 {
	begin := time.Now()
	runtime.GC()
	return float64(time.Since(begin).Nanoseconds()) / 1e6
}
