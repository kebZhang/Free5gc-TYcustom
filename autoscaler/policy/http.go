package policy

// PeerWindow is what one NF instance measured towards one target NF in one window.
type PeerWindow struct {
	WaitNs int64 // time its requests spent waiting for the connection's send lock
	Reqs   int64 // requests that got the lock
	Conns  int   // connections in use now
}

// PeerState is the memory of the HTTP rule for one (instance, target) pair.
type PeerState struct {
	over int // consecutive windows above the threshold
	skip int // windows still to be ignored
	// pending: the last window was above the threshold or was skipped, so it is
	// not known yet whether the current number of connections is enough.
	pending bool
}

// SkipNext makes the rule ignore the next window, whatever it measures. Used
// after a GOMAXPROCS change: its stop-the-world lengthens the lock wait.
func (st *PeerState) SkipNext() {
	st.over, st.pending = 0, true
	if st.skip < 1 {
		st.skip = 1
	}
}

// DecideHTTP returns the number of connections this pair should use. change is
// true only when that differs from w.Conns. avgUs is the mean lock wait.
//
// Add one connection after WindowsOver consecutive windows above the threshold,
// then ignore SkipWindowsAfterAdd windows. Never removes one.
func DecideHTTP(st *PeerState, w PeerWindow, c HTTPConfig) (target int, change bool, avgUs float64) {
	if w.Reqs > 0 {
		avgUs = float64(w.WaitNs) / float64(w.Reqs) / 1e3
	}
	if !c.Enabled {
		return w.Conns, false, avgUs
	}
	if st.skip > 0 {
		st.skip--
		st.over = 0
		return w.Conns, false, avgUs
	}
	if w.Reqs < c.MinRequestsPerWindow || avgUs <= c.LockWaitThresholdUs {
		st.over, st.pending = 0, false
		return w.Conns, false, avgUs
	}
	st.over++
	st.pending = true
	if st.over < c.WindowsOver || w.Conns >= c.Max {
		return w.Conns, false, avgUs
	}
	st.over = 0
	st.skip = c.SkipWindowsAfterAdd
	return w.Conns + 1, true, avgUs
}

// Settled reports whether this pair needs no further connection for now: it is
// at the maximum, or its last window was judged and was not above the threshold.
// No instance is added before every pair is settled.
func (st *PeerState) Settled(conns int, c HTTPConfig) bool {
	return !c.Enabled || conns >= c.Max || !st.pending
}
