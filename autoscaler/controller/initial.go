package main

// [LB 1221] The number of instances at the start (instance.initial), and the
// question every script has to ask before an experiment: is the core complete?
//
// With mode off and lb.enabled this is all the controller does besides the
// instance table: the load balancer with a fixed number of instances per NF.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// setAgainAfter: a change to instance.initial that failed, or that somebody else
// undid (helm upgrade sets every Deployment back to 1), is repeated this often.
const setAgainAfter = 5 * time.Second

// initial is how many instances nf has at the start.
func (c *controller) initial(nf string) int { return int(c.cfg.Instance.Initial.Get(nf)) }

// starting reports whether nf does not have its first instances yet: nothing is
// decided about it until then.
func (c *controller) starting(nf string) bool {
	svc := c.services[nf]
	return svc.setting != nil || svc.replicas < c.initial(nf) || len(c.of(nf)) < c.initial(nf)
}

// keepInitial brings every NF to instance.initial. Mode act: never fewer, the
// rules decide about more. Mode off: never more either. Mode observe changes
// nothing.
//
// It does not go through c.op, the one-at-a-time coordinator: at a start several
// NFs get their instances at once.
func (c *controller) keepInitial(ctx context.Context) {
	if c.cfg.Mode == "observe" {
		return
	}
	for _, nf := range nfNames {
		svc, want, now := c.services[nf], c.initial(nf), c.now()
		if svc.setting != nil {
			select {
			case err := <-svc.setting:
				svc.setting = nil
				if err == nil { // an error is in the decision line
					svc.changed(want, now)
				}
			default:
				continue
			}
		}
		// 0 replicas: not deployed, or switched off by hand.
		if svc.replicas == 0 || now.Before(svc.setAfter) || c.draining(nf) || c.op != nil && c.op.nf == nf {
			continue
		}
		reason := fmt.Sprintf("instance.initial is %d", want)
		switch list := c.of(nf); {
		case svc.replicas < want:
			c.setReplicas(ctx, nf, want, "scale_out", reason)
		case !c.pushOnly() || svc.replicas == want:
		case len(list) <= want: // the ones above it never got ready: Kubernetes removes those first
			c.setReplicas(ctx, nf, want, "scale_in", reason)
		default: // one at a time, the newest first, with a drain
			if victim := list[len(list)-1]; victim.boot != "" {
				c.startScaleIn(ctx, victim, reason)
				svc.setAfter = now.Add(setAgainAfter)
			}
		}
	}
}

func (c *controller) setReplicas(ctx context.Context, nf string, n int, kind, reason string) {
	svc, now := c.services[nf], c.now()
	svc.setting, svc.setAfter = make(chan error, 1), now.Add(setAgainAfter)
	d := decision{ID: c.nextID(), Round: c.n, NF: nf, Type: kind, From: svc.replicas, To: n, Reason: reason, TDecide: stamp(now)}
	go c.execute(ctx, d, func(ctx context.Context) error { return c.cluster.scale(ctx, nf, n) }, svc.setting)
}

// extraPods are the pods of nf above instance.initial, the newest first: the
// ones a reset removes.
func (c *controller) extraPods(s *snapshot, nf string) []pod {
	pods := slices.DeleteFunc(slices.Clone(s.Pods), func(p pod) bool { return p.NF != nf })
	// Newest first; pods added together have the same creation time (in seconds).
	slices.SortFunc(pods, func(a, b pod) int {
		if d := b.Created.Compare(a.Created); d != 0 {
			return d
		}
		return strings.Compare(b.Name, a.Name)
	})
	return pods[:max(0, len(pods)-c.initial(nf))]
}

// ---- GET /status ---------------------------------------------------------------

// coreStatus is the answer to GET /status. apply_config.sh and
// reset_autoscaler.sh wait for ready before they say that a run can start.
type coreStatus struct {
	Ready    bool           `json:"ready"`     // every NF has its instances and all of them can take UEs
	Waiting  []string       `json:"waiting"`   // what is still missing
	Extra    []string       `json:"extra"`     // pods above instance.initial
	SMFIndex map[string]int `json:"smf_index"` // of the SMF pods there are now
}

// publishStatus works out the status once a round, for serveStatus.
func (c *controller) publishStatus() {
	st := &coreStatus{Waiting: []string{}, Extra: []string{}, SMFIndex: map[string]int{}}
	wait := func(format string, args ...any) { st.Waiting = append(st.Waiting, fmt.Sprintf(format, args...)) }
	s := c.latest.Load()
	if s == nil {
		wait("the controller has not seen the cluster yet")
		c.status.Store(st)
		return
	}
	if c.resetting {
		wait("a reset is running")
	}
	lb, gateway := c.cfg.LB.Enabled, false
	for _, in := range c.instances {
		gateway = gateway || !tunable(in.NF) && in.missing() == ""
	}
	if lb && !gateway {
		wait("N2 gateway: not deployed or not ready")
	}
	for _, nf := range nfNames {
		for _, p := range c.extraPods(s, nf) {
			st.Extra = append(st.Extra, p.Name)
		}
		var list []*instance
		for _, in := range c.instances {
			if in.NF == nf {
				list = append(list, in)
			}
		}
		slices.SortFunc(list, olderFirst)

		want := c.services[nf].replicas
		if want > 0 && c.pushOnly() {
			want = c.initial(nf)
		} else if want > 0 && c.cfg.Mode == "act" {
			want = max(want, c.initial(nf))
		}
		if len(list) != want {
			wait("%s: %d pod(s), %d wanted", nf, len(list), want)
		}
		for _, in := range list {
			if i, ok := c.lb.smfIndex[in.Name]; ok {
				st.SMFIndex[in.Name] = i
			}
			switch {
			case lb && in.missing() != "":
				wait("%s: %s", in.Name, in.missing())
			case !in.Ready || !in.lbOK:
				wait("%s: not ready or its agent does not answer", in.Name)
			case c.cfg.Mode != "observe" && !in.configured:
				wait("%s: does not have its initial values yet", in.Name)
			case lb && nf == "AMF" && in.ngap == 0:
				wait("%s: the N2 gateway is not connected to it", in.Name)
			}
		}
	}
	st.Ready = len(st.Waiting) == 0
	c.status.Store(st)
}

func (c *controller) serveStatus(w http.ResponseWriter, _ *http.Request) {
	st := c.status.Load()
	if st == nil {
		st = &coreStatus{Waiting: []string{"the controller has just started"}}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}
