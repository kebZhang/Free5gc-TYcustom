package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// Reset brings the core back to the start of an experiment (section 5.7): one
// instance per NF, http_conn.initial connections, gomaxprocs.initial, and
// [GCT 1218] no gctuner (GOGC at its start value; without a forced GC, that is
// force_gctuner_gc_1218.sh). It works in observe mode too, because somebody
// asked for it. [LB 1219] So does mode off with lb.enabled. The gateway is
// left alone: it is never commanded.

type resetReport struct {
	OK    bool       `json:"ok"`
	Error string     `json:"error,omitempty"`
	NFs   []resetRow `json:"nfs"`
}

type resetRow struct {
	NF         string         `json:"nf"`
	Instances  int            `json:"instances"`
	GOMAXPROCS int            `json:"gomaxprocs"`
	Conns      map[string]int `json:"http_conns"`
	OK         bool           `json:"ok"`
}

// beginReset stops all decisions and starts the work in the background.
func (c *controller) beginReset(ctx context.Context, reply chan resetReport) {
	if c.resetting || c.op != nil || c.gc.resetting || len(c.lb.drains) > 0 { // [LB 1219] a drain is a removal too
		reply <- resetReport{Error: "an instance is being added or removed, or another reset (or gctuner reset) is running; try again in a moment"}
		return
	}
	c.resetting, c.resetReply = true, reply
	go func() {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		c.resetDone <- c.reset(ctx)
	}()
}

// endReset forgets everything learned before the reset and lets decisions run
// again. [LB 1219] Not the SMF indexes: one is never given twice in a run.
func (c *controller) endReset(rep resetReport) {
	c.instances = map[string]*instance{}
	for _, nf := range nfNames {
		c.services[nf] = &service{}
	}
	c.events, c.cpuFree, c.lastAlert = nil, nil, time.Time{}
	c.gc.forget() // [GCT 1218] the next round allocates as after a start
	c.waitForNewWindows(1)
	c.resetting = false
	d := decision{ID: c.nextID(), Round: c.n, NF: "ALL", Type: "reset", TDecide: stamp(c.now()), Result: "ok"}
	if !rep.OK {
		d.Result = rep.Error
	}
	c.decisions.write(d)
	c.resetReply <- rep
}

func (c *controller) reset(ctx context.Context) resetReport {
	rep := resetReport{}
	s, err := c.cluster.snapshot(ctx)
	if err == nil {
		err = c.removeExtraInstances(ctx, s)
	}
	if err == nil {
		s, err = c.waitForSinglePods(ctx)
	}
	if err != nil {
		rep.Error = err.Error()
		return rep
	}
	var bad []string
	for _, p := range s.Pods {
		if !tunable(p.NF) {
			continue // [LB 1219] the gateway
		}
		row, err := c.resetInstance(ctx, p)
		if err != nil {
			bad = append(bad, fmt.Sprintf("%s: %v", p.Name, err))
		} else if !row.OK {
			bad = append(bad, p.NF+" did not take the initial values")
		}
		rep.NFs = append(rep.NFs, row)
	}
	slices.SortFunc(rep.NFs, func(a, b resetRow) int { return slices.Index(nfNames, a.NF) - slices.Index(nfNames, b.NF) })
	rep.OK, rep.Error = len(bad) == 0, strings.Join(bad, "; ")
	return rep
}

// removeExtraInstances scales every NF down to one instance, newest pods first,
// so the one that was there at the start stays. [LB 1219] At once also with LB,
// no drain: a reset runs without load.
func (c *controller) removeExtraInstances(ctx context.Context, s *snapshot) error {
	for nf, n := range s.Replicas {
		if n <= 1 || !tunable(nf) {
			continue
		}
		pods := slices.DeleteFunc(slices.Clone(s.Pods), func(p pod) bool { return p.NF != nf })
		slices.SortFunc(pods, func(a, b pod) int { return b.Created.Compare(a.Created) })
		for i := 0; i < len(pods)-1; i++ {
			p := pods[i]
			if !p.Ready {
				continue // never served anything; the scale below takes it away
			}
			m, err := c.agents.metrics(ctx, c.agentURL(p))
			if err != nil {
				return fmt.Errorf("%s: %w", p.Name, err)
			}
			if err := c.removeInstance(ctx, c.agentURL(p), m.BootID, nf, p.Name, len(pods)-1-i); err != nil {
				return err
			}
		}
		if err := c.cluster.scale(ctx, nf, 1); err != nil {
			return err
		}
	}
	return nil
}

func (c *controller) waitForSinglePods(ctx context.Context) (*snapshot, error) {
	for {
		s, err := c.cluster.snapshot(ctx)
		if err != nil {
			return nil, err
		}
		count, waiting := map[string]int{}, []string{}
		for _, p := range s.Pods {
			if !tunable(p.NF) {
				continue // [LB 1219] the gateway is not reset, nor waited for
			}
			count[p.NF]++
			if count[p.NF] > 1 || !p.Ready {
				waiting = append(waiting, p.Name)
			}
		}
		if len(waiting) == 0 {
			return s, nil
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("still not down to one ready pod per NF: %s", strings.Join(waiting, " "))
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// resetInstance sends the initial values and reads back what the process really
// runs with.
func (c *controller) resetInstance(ctx context.Context, p pod) (resetRow, error) {
	row := resetRow{NF: p.NF, Instances: 1, Conns: map[string]int{}}
	url := c.agentURL(p)
	m, err := c.agents.metrics(ctx, url)
	if err != nil {
		return row, err
	}
	peers := map[string]int{}
	for host := range m.HTTP {
		peers[host] = 0
	}
	cmd, procs, conns := c.initialCommand(p.NF, m.BootID, peers, m.GCTuner != nil)
	cmd.DecisionID = c.nextID()
	if _, err := c.agents.command(ctx, url, cmd); err != nil {
		return row, err
	}
	if m, err = c.agents.metrics(ctx, url); err != nil {
		return row, err
	}
	row.GOMAXPROCS, row.OK = m.GOMAXPROCS, m.GOMAXPROCS == procs
	// [GCT 1218] no tuner, and GOGC what the process started with
	row.OK = row.OK && (m.GCTuner == nil || !m.GCTuner.Enabled && m.GOGC == m.StartGOGC)
	for host, peer := range m.HTTP {
		row.Conns[host] = peer.Conns
		row.OK = row.OK && peer.Conns == conns
	}
	return row, nil
}

// serveReset answers POST /reset, which ~/reset_autoscaler.sh sends from inside
// this pod. It returns when the reset is finished.
func (c *controller) serveReset(w http.ResponseWriter, r *http.Request) {
	reply := make(chan resetReport, 1)
	select {
	case c.resetCh <- reply:
	case <-r.Context().Done():
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(<-reply)
}
