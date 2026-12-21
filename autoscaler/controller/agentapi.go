package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"
)

// The two calls the agent answers; see autoscaler/agent/agent.go.

type agentMetrics struct {
	NF           string `json:"nf"`
	BootID       string `json:"boot_id"`
	UptimeNs     int64  `json:"uptime_ns"`
	Recv         string `json:"recv"` // the agent got this request; empty from an agent built before 12-18
	Done         string `json:"done"` // the agent read its counters and wrote the answer
	LastDecision struct {
		ID   int64  `json:"id"`
		Recv string `json:"recv"`
		Done string `json:"done"`
	} `json:"last_decision"`
	GOMAXPROCS    int                  `json:"gomaxprocs"`
	ReqCount      int64                `json:"req_count"`
	HTTP          map[string]agentPeer `json:"http"`
	SchedTotalSec float64              `json:"sched_total_sec"`
	CPUSec        float64              `json:"cpu_sec"`
	GCCycles      int64                `json:"gc_cycles"`
	GOGC          int                  `json:"gogc"`            // [GCT 1218] -1 = off
	StartGOGC     int                  `json:"start_gogc"`      // [GCT 1218]
	HeapLiveBytes uint64               `json:"heap_live_bytes"` // [GCT 1218] alive at the end of the last GC
	GCTuner       *agentGCTuner        `json:"gctuner"`         // [GCT 1218] nil: agent built before, no gctuner
	NGAPConns     int                  `json:"ngap_conns"`
	// [LB 1219] plan 10.3. Pointers: an agent built before 12-19 sends neither.
	LBReady *bool `json:"lb_ready"` // it has a table and can take UEs; nil counts as true
	LBIndex *int  `json:"lb_index"` // SMF: the index the process works with, -1 = none
	Event   map[string]struct {
		Started   int64   `json:"started"`
		Done      int64   `json:"done"`
		LatencyNs int64   `json:"latency_ns"`
		Buckets   []int64 `json:"buckets"`
	} `json:"event"`
}

// agentGCTuner is the gctuner an agent reports (autoscaler/agent/gctuner.go).
type agentGCTuner struct {
	Enabled     bool   `json:"enabled"`
	BudgetBytes uint64 `json:"budget_bytes"`
	MaxGOGC     int    `json:"max_gogc"`
	MinGOGC     int    `json:"min_gogc"`
	Blocked     string `json:"blocked"` // set: the environment rules GC there (GOGC=off, GOMEMLIMIT)
}

// agentGCTunerCmd switches an agent's gctuner on, with a budget, or off.
type agentGCTunerCmd struct {
	Enabled     bool   `json:"enabled"`
	BudgetBytes uint64 `json:"budget_bytes,omitempty"`
	MaxGOGC     int    `json:"max_gogc,omitempty"`
	MinGOGC     int    `json:"min_gogc,omitempty"`
}

type agentPeer struct {
	Conns      int   `json:"conns"`
	ReqCount   int64 `json:"req_count"`
	WaitlockNs int64 `json:"waitlock_ns"`
}

type agentCommand struct {
	DecisionID       int64          `json:"decision_id"`
	BootID           string         `json:"boot_id"`
	GOMAXPROCS       *int           `json:"gomaxprocs,omitempty"`
	HTTPConns        map[string]int `json:"http_conns,omitempty"`
	HTTPConnsDefault *int           `json:"http_conns_default,omitempty"`
	Retiring         *bool          `json:"retiring,omitempty"`
	// [GCT 1218] Only for agents whose metrics carry gctuner: older ones refuse
	// any field they do not know.
	GCTuner *agentGCTunerCmd `json:"gctuner,omitempty"`
	ForceGC bool             `json:"force_gc,omitempty"`
}

type agentReply struct {
	Recv      string        `json:"recv"`
	Done      string        `json:"done"`
	GOGC      int           `json:"gogc"`       // [GCT 1218] after the command and the GC
	StartGOGC int           `json:"start_gogc"` // [GCT 1218]
	GCTuner   *agentGCTuner `json:"gctuner"`    // [GCT 1218]
	GCMs      *float64      `json:"gc_ms"`      // [GCT 1218] only when force_gc ran
}

// refused is an answer other than 200: trying again would not help.
type refused struct{ text string }

func (e refused) Error() string { return e.text }

type agentClient struct{ http *http.Client }

func newAgentClient() *agentClient {
	return &agentClient{&http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 4, IdleConnTimeout: time.Minute}}}
}

func (a *agentClient) metrics(ctx context.Context, base string) (*agentMetrics, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/agent/v1/metrics", nil)
	if err != nil {
		return nil, err
	}
	m := &agentMetrics{}
	return m, a.do(req, m)
}

// command sends c, once more if the first try got no answer. Sending the same
// end state twice does no harm.
func (a *agentClient) command(ctx context.Context, base string, c agentCommand) (agentReply, error) {
	return a.commandWithin(ctx, base, c, time.Second)
}

// commandWithin is command with another limit per try. [GCT 1218] A forced GC
// of a large heap can take longer than the one second of a normal command.
func (a *agentClient) commandWithin(ctx context.Context, base string, c agentCommand, perTry time.Duration) (agentReply, error) {
	body, err := json.Marshal(c)
	if err != nil {
		return agentReply{}, err
	}
	var r agentReply
	for try := 0; ; try++ {
		tctx, cancel := context.WithTimeout(ctx, perTry)
		req, err := http.NewRequestWithContext(tctx, http.MethodPost, base+"/agent/v1/config", bytes.NewReader(body))
		if err == nil {
			err = a.do(req, &r)
		}
		cancel()
		if _, no := err.(refused); err == nil || no || try == 1 {
			return r, err
		}
	}
}

// lbView posts the instance table (POST /agent/v1/lbview, plan 10.2). The agent
// answers 204. [LB 1219]
func (a *agentClient) lbView(ctx context.Context, base string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/agent/v1/lbview", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 512))
	if res.StatusCode/100 != 2 {
		return refused{fmt.Sprintf("%d %s", res.StatusCode, bytes.TrimSpace(raw))}
	}
	return nil
}

func (a *agentClient) do(req *http.Request, out any) error {
	res, err := a.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK {
		return refused{fmt.Sprintf("%d %s", res.StatusCode, bytes.TrimSpace(raw))}
	}
	return json.Unmarshal(raw, out)
}
