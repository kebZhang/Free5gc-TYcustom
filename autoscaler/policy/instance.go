package policy

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// ServiceWindow is one NF service (all its instances) over the last few windows.
type ServiceWindow struct {
	NF       string
	Replicas int // instances wanted now
	// SchedWait holds, per instance, the mean number of goroutines waiting for a
	// P: (delta of sched_total_sec) x 8 / window length.
	SchedWait []float64
	Complete  bool // every instance delivered every window
}

func (s ServiceWindow) sum() float64 {
	t := 0.0
	for _, v := range s.SchedWait {
		t += v
	}
	return t
}

// EventWindow sums up the control-plane events of one kind that finished in a
// period.
type EventWindow struct {
	Done       int64
	LatencyMs  float64 // sum
	BaselineMs float64
}

// MeanMs returns the mean latency, 0 without events.
func (e EventWindow) MeanMs() float64 {
	if e.Done == 0 {
		return 0
	}
	return e.LatencyMs / float64(e.Done)
}

// Action is what the instance rule wants.
type Action int

const (
	None     Action = iota
	ScaleOut        // add one instance of Verdict.NF
	Alert           // slow, but adding an instance is not possible or would not help
)

// Verdict is the result of DecideScaleOut.
type Verdict struct {
	Action Action
	NF     string
	Reason string
}

// DecideScaleOut decides whether one more instance is needed and of which NF
// (section 6.4). tuned: no instance still has an HTTP connection or GOMAXPROCS
// change pending. cpuFree: idle fraction of the machine.
func DecideScaleOut(e2e EventWindow, tuned bool, cpuFree float64, services []ServiceWindow, c InstanceConfig) Verdict {
	o := c.ScaleOut
	if !c.Enabled || e2e.Done < o.MinEvents || e2e.MeanMs() <= e2e.BaselineMs*o.E2EFactor {
		return Verdict{}
	}
	if !tuned {
		return Verdict{}
	}
	e2eText := fmt.Sprintf("e2e=%.1fms>%.1fms", e2e.MeanMs(), e2e.BaselineMs*o.E2EFactor)

	type over struct {
		s          ServiceWindow
		avg, ratio float64
	}
	var overs []over
	var imbalance []string
	incomplete, watch := false, false
	for _, s := range services {
		if !s.Complete || len(s.SchedWait) == 0 {
			incomplete = true
			continue
		}
		thr := c.SchedWaitThreshold.Get(s.NF)
		avg := s.sum() / float64(len(s.SchedWait))
		if avg > thr {
			overs = append(overs, over{s, avg, avg / thr})
			continue
		}
		for _, v := range s.SchedWait {
			if v > thr {
				if avg < o.ImbalanceFactor*thr {
					imbalance = append(imbalance, fmt.Sprintf("%s(max %.1f, mean %.1f)", s.NF, v, avg))
				} else {
					watch = true
				}
				break
			}
		}
	}

	sort.Slice(overs, func(i, j int) bool { return overs[i].ratio > overs[j].ratio })
	var blocked []string
	for _, v := range overs {
		text := fmt.Sprintf("%s=%.1f", v.s.NF, v.avg)
		if !c.Allow[v.s.NF] || v.s.Replicas >= c.Max {
			blocked = append(blocked, text)
			continue
		}
		if cpuFree <= c.CPUHeadroomMin {
			return Verdict{Alert, v.s.NF, fmt.Sprintf("%s, sched_wait %s, but only %.0f%% CPU free", e2eText, text, cpuFree*100)}
		}
		return Verdict{ScaleOut, v.s.NF, fmt.Sprintf("%s, sched_wait %s>%.1f, cpu_free=%.0f%%",
			e2eText, text, c.SchedWaitThreshold.Get(v.s.NF), cpuFree*100)}
	}
	switch {
	case len(blocked) > 0:
		return Verdict{Alert, "", e2eText + ", sched_wait over threshold only in NFs at max instances or not allowed: " + strings.Join(blocked, " ")}
	case len(imbalance) > 0:
		return Verdict{Alert, "", e2eText + ", load is uneven inside " + strings.Join(imbalance, " ")}
	case watch || incomplete:
		return Verdict{}
	}
	return Verdict{Alert, "", e2eText + ", but no NF is over its sched_wait threshold: bottleneck is elsewhere (MongoDB, RAN, UPF)"}
}

// ScaleInState remembers since when a service has met the scale-in conditions.
type ScaleInState struct {
	since time.Time
}

// DecideScaleIn decides whether one instance of s can go (section 6.5). e2e must
// cover the last HoldS seconds. The conditions have to hold for HoldS seconds
// without a break.
func DecideScaleIn(st *ScaleInState, s ServiceWindow, e2e EventWindow, sinceScaleOut time.Duration, now time.Time, c InstanceConfig) (bool, string) {
	i := c.ScaleIn
	n := len(s.SchedWait)
	limit := i.SchedWaitFactor * c.SchedWaitThreshold.Get(s.NF)
	perInstance := 0.0
	ok := c.Enabled && c.Allow[s.NF] && s.Complete && n >= 2 && s.Replicas >= 2 &&
		sinceScaleOut > time.Duration(i.CooldownS*float64(time.Second)) &&
		(e2e.Done < i.MinEvents || e2e.MeanMs() < e2e.BaselineMs*i.E2EFactor)
	if ok {
		perInstance = s.sum() / float64(n-1)
		ok = perInstance < limit
	}
	if !ok {
		st.since = time.Time{}
		return false, ""
	}
	if st.since.IsZero() {
		st.since = now
	}
	if now.Sub(st.since) < time.Duration(i.HoldS*float64(time.Second)) {
		return false, ""
	}
	st.since = time.Time{}
	return true, fmt.Sprintf("e2e=%.1fms (%d events), sched_wait with one instance less=%.1f<%.1f", e2e.MeanMs(), e2e.Done, perInstance, limit)
}
