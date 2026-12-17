package policy

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"sort"
)

// Table is the offline load -> GOMAXPROCS -> latency table written by
// cloudlab/Ty_log/Free5gc/Autoscaler/GOMAXPROCS_table/build_table.py.
type Table struct {
	NFs map[string]NFTable `json:"nfs"`
}

// NFTable is the table of one NF. Points maps a GOMAXPROCS value to its measured
// [requests/s, us per request] points, sorted by request rate.
type NFTable struct {
	RequestsPerUE float64              `json:"requests_per_ue"`
	Points        map[int][][2]float64 `json:"points"`
}

// LoadTable reads and checks the table file.
func LoadTable(path string) (*Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	t := &Table{}
	if err := json.Unmarshal(raw, t); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	for nf, n := range t.NFs {
		if n.RequestsPerUE <= 0 || len(n.Points) == 0 {
			return nil, fmt.Errorf("%s: %s has no requests_per_ue or no points", path, nf)
		}
		for procs, pts := range n.Points {
			if procs < 1 || len(pts) == 0 || !sort.SliceIsSorted(pts, func(i, j int) bool { return pts[i][0] < pts[j][0] }) {
				return nil, fmt.Errorf("%s: %s GOMAXPROCS %d: points missing or not sorted by request rate", path, nf, procs)
			}
		}
	}
	return t, nil
}

// FitTo prepares the table for a node with this many logical CPUs. Columns above
// that number go away: no process may be told to use them. The number itself
// becomes a column, estimated on a straight line between the two measured columns
// around it (56 CPUs: between 32 and 64), so that an NF running with it can still
// be compared. An NF whose columns are all above it has no data here and is
// dropped, so its GOMAXPROCS is never changed.
func (t *Table) FitTo(cpus int) {
	for nf, n := range t.NFs {
		below, above := 0, 0 // the nearest columns, 0 = none
		for procs := range n.Points {
			if procs <= cpus {
				below = max(below, procs)
			} else if above == 0 || procs < above {
				above = procs
			}
		}
		if above == 0 {
			continue
		}
		if below != 0 && below != cpus {
			lo, hi := n.Points[below], n.Points[above]
			share := float64(cpus-below) / float64(above-below)
			var pts [][2]float64
			for _, p := range lo {
				pts = append(pts, [2]float64{p[0], p[1] + share*(interpolate(hi, p[0])-p[1])})
			}
			n.Points[cpus] = pts
		}
		maps.DeleteFunc(n.Points, func(procs int, _ [][2]float64) bool { return procs > cpus })
		if len(n.Points) == 0 {
			delete(t.NFs, nf)
		}
	}
}

// Best returns the GOMAXPROCS with the lowest latency at this request rate and
// how much one UE gains by moving there from cur, in ms. ok is false when the
// table cannot tell: NF or cur not in the table, or a rate below its first row.
// Above the last row the last row is used.
func (t *Table) Best(nf string, cur int, rate float64) (best int, gainMs float64, ok bool) {
	n, found := t.NFs[nf]
	if !found || n.Points[cur] == nil {
		return cur, 0, false
	}
	for _, pts := range n.Points {
		if rate < pts[0][0] {
			return cur, 0, false
		}
	}
	best, bestUs := cur, interpolate(n.Points[cur], rate)
	curUs := bestUs
	for procs, pts := range n.Points {
		us := interpolate(pts, rate)
		if us < bestUs || (us == bestUs && procs < best) {
			best, bestUs = procs, us
		}
	}
	return best, (curUs - bestUs) * n.RequestsPerUE / 1e3, true
}

func interpolate(pts [][2]float64, x float64) float64 {
	i := sort.Search(len(pts), func(i int) bool { return pts[i][0] >= x })
	switch {
	case i == 0:
		return pts[0][1]
	case i == len(pts):
		return pts[len(pts)-1][1]
	}
	a, b := pts[i-1], pts[i]
	return a[1] + (b[1]-a[1])*(x-a[0])/(b[0]-a[0])
}

// ProcState is the memory of the GOMAXPROCS rule for one instance.
type ProcState struct {
	pick    int  // value picked last time, 0 = none
	rounds  int  // how many times in a row it was picked
	settled bool // last decision: nothing to change
}

// DecideGOMAXPROCS returns the GOMAXPROCS one instance should run with at this
// request rate. It moves away from cur only for a gain of at least MinGainMsPerUE,
// picked ConfirmRounds times in a row, because every change stops the world.
func DecideGOMAXPROCS(st *ProcState, nf string, cur int, rate float64, t *Table, c ProcConfig) (target int, change bool, gainMs float64) {
	best, gain, ok := t.Best(nf, cur, rate)
	if !c.Enabled || !ok || best == cur || gain < c.MinGainMsPerUE.Get(nf) {
		*st = ProcState{settled: true}
		return cur, false, gain
	}
	st.settled = false
	if st.pick == best {
		st.rounds++
	} else {
		st.pick, st.rounds = best, 1
	}
	if st.rounds < c.ConfirmRounds {
		return cur, false, gain
	}
	st.pick, st.rounds = 0, 0
	return best, true, gain
}

// Settled reports whether the last decision was "nothing to change". It is false
// before the first decision.
func (st *ProcState) Settled(c ProcConfig) bool { return !c.Enabled || st.settled }

// StepDown is checked right before an instance is added: if a SMALLER GOMAXPROCS
// gains a UE more than MinGainBeforeScaleOutMs, take it instead of the new
// instance. It never goes up.
func StepDown(nf string, cur int, rate float64, t *Table, c ProcConfig) (target int, ok bool, gainMs float64) {
	best, gain, known := t.Best(nf, cur, rate)
	if !c.Enabled || !known || best >= cur || gain <= c.MinGainBeforeScaleOutMs {
		return cur, false, gain
	}
	return best, true, gain
}
