package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"path/filepath"
	"slices"

	"gopkg.in/yaml.v3"

	"tycustom.local/autoscaler/policy"
)

// nfNames are the NFs that carry the agent. Deployment and pods of "UDR" are
// called free5gc-udr and free5gc-udr-<hash>.
var nfNames = []string{"AMF", "AUSF", "UDM", "UDR", "PCF", "NRF", "NSSF", "SMF", "CHF"}

// sampledNFs [LB 1219] carry the agent too but are only read and sent the
// instance table, never commanded, tuned or scaled: the N2 gateway (plan 10.2),
// Deployment free5gc-n2gw. Read only while lb.enabled; nfNames stays the list of
// NFs the rules and the config file talk about.
var sampledNFs = []string{"N2GW"}

// tunable reports whether nf is one of nfNames, the NFs the controller may
// command. [LB 1219]
func tunable(nf string) bool { return slices.Contains(nfNames, nf) }

// agentNFs are all NFs whose pods are looked for. [LB 1219]
func agentNFs() []string { return append(slices.Clone(nfNames), sampledNFs...) }

// maxConns is agent.MaxConns, the size of the pool compiled into the NFs.
const maxConns = 16

// config is autoscaler/config/autoscaler.yaml.
type config struct {
	Mode     string `yaml:"mode"`
	Sampling struct {
		IntervalMs int `yaml:"interval_ms"`
		TimeoutMs  int `yaml:"timeout_ms"`
		AgentPort  int `yaml:"agent_port"`
	} `yaml:"sampling"`
	HTTP     policy.HTTPConfig     `yaml:"http_conn"`
	Proc     policy.ProcConfig     `yaml:"gomaxprocs"`
	Instance policy.InstanceConfig `yaml:"instance"`
	GCTuner  policy.GCTunerConfig  `yaml:"gctuner"` // [GCT 1218] no section = enabled: false
	LB       lbConfig              `yaml:"lb"`      // [LB 1219] no section = enabled: false
	Log      struct {
		Dir string `yaml:"dir"`
	} `yaml:"log"`
}

// lbConfig is the lb section (plan 10.1). [LB 1219]
type lbConfig struct {
	Enabled           bool    `yaml:"enabled"`
	Pick              string  `yaml:"pick"` // [LB 1221] pickCPU or pickRoundRobin
	PushIntervalMs    int     `yaml:"push_interval_ms"`
	SBIPort           int     `yaml:"sbi_port"`
	NGAPPort          int     `yaml:"ngap_port"`
	DownAfterFailures int     `yaml:"down_after_failures"`
	DrainTimeoutS     float64 `yaml:"drain_timeout_s"`
	SMFMaxInstances   int     `yaml:"smf_max_instances"`
}

// Values of lb.pick, the same as in autoscaler/agent/lb/view.go. [LB 1221]
const (
	pickCPU        = "cpu"
	pickRoundRobin = "round_robin"
)

// defaultLB is what a key left out of the lb section, or the whole section left
// out (an older file), means. [LB 1219]
func defaultLB() lbConfig {
	return lbConfig{Pick: pickCPU, PushIntervalMs: 1000, SBIPort: 8000, NGAPPort: 38412, DownAfterFailures: 3, DrainTimeoutS: 5, SMFMaxInstances: 4}
}

// loadConfig reads the config file and the table it names (relative to it).
// Unknown names are errors.
func loadConfig(path string) (*config, *policy.Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	c := &config{LB: defaultLB()}                   // [LB 1219] keys the file leaves out keep these
	c.Instance.Initial = policy.PerNF{"default": 1} // [LB 1221] a file without instance.initial means 1
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(c); err != nil && !errors.Is(err, io.EOF) {
		return nil, nil, fmt.Errorf("%s: %w", path, err)
	}
	table, err := policy.LoadTable(filepath.Join(filepath.Dir(path), c.Proc.TableFile))
	if err != nil {
		return nil, nil, err
	}
	if err := c.check(table); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, table, nil
}

// fitToNode adapts the settings to a node with fewer logical CPUs than
// gomaxprocs.initial asks for: such an NF starts with all the node has. The
// agents refuse anything above that number.
func (c *config) fitToNode(table *policy.Table, cpus int) {
	for nf, v := range c.Proc.Initial {
		if v > float64(cpus) {
			log.Printf("gomaxprocs.initial %s: %v -> %d, this node has %d logical CPUs", nf, v, cpus, cpus)
			c.Proc.Initial[nf] = float64(cpus)
		}
	}
	table.FitTo(cpus)
}

func (c *config) check(table *policy.Table) error {
	var errs []error
	need := func(ok bool, format string, args ...any) {
		if !ok {
			errs = append(errs, fmt.Errorf(format, args...))
		}
	}
	perNF := func(name string, p policy.PerNF, min float64) {
		_, ok := p["default"]
		need(ok, "%s: no default", name)
		for nf, v := range p {
			need(nf == "default" || slices.Contains(nfNames, nf), "%s: unknown NF %q", name, nf)
			need(v >= min, "%s: %s=%v is below %v", name, nf, v, min)
		}
	}
	// "off" never gets here: apply_config.sh stops the controller instead.
	// [LB 1219] Except with lb.enabled: then the controller has to run anyway and
	// in mode off only pushes the instance table, assigns SMF indexes (plan E7,
	// 10.2) and [LB 1221] keeps the "initial" values (initial.go).
	need(c.Mode == "act" || c.Mode == "observe" || c.Mode == "off" && c.LB.Enabled,
		"mode must be off, observe or act; the controller cannot run with %q (off only with lb.enabled)", c.Mode)
	s := c.Sampling
	need(s.IntervalMs >= 10, "sampling.interval_ms must be at least 10")
	need(s.TimeoutMs > 0 && s.TimeoutMs < s.IntervalMs, "sampling.timeout_ms must be between 1 and interval_ms-1")
	need(s.AgentPort > 0 && s.AgentPort < 65536, "sampling.agent_port is not a port")

	h := c.HTTP
	need(h.Max >= 1 && h.Max <= maxConns, "http_conn.max must be 1..%d", maxConns)
	need(h.Initial >= 1 && h.Initial <= h.Max, "http_conn.initial must be 1..max")
	need(h.LockWaitThresholdUs > 0, "http_conn.lockwait_threshold_us must be above 0")
	need(h.WindowsOver >= 1, "http_conn.windows_over must be at least 1")
	need(h.SkipWindowsAfterAdd >= 0, "http_conn.skip_windows_after_add must not be negative")
	need(h.MinRequestsPerWindow >= 1, "http_conn.min_requests_per_window must be at least 1")

	p := c.Proc
	perNF("gomaxprocs.initial", p.Initial, 1)
	perNF("gomaxprocs.min_gain_ms_per_ue", p.MinGainMsPerUE, 0)
	need(s.IntervalMs > 0 && p.DecideIntervalMs >= s.IntervalMs && p.DecideIntervalMs%s.IntervalMs == 0,
		"gomaxprocs.decide_interval_ms must be a multiple of sampling.interval_ms")
	need(p.ConfirmRounds >= 1, "gomaxprocs.confirm_rounds must be at least 1")
	need(p.MinGainBeforeScaleOutMs >= 0, "gomaxprocs.min_gain_before_scale_out_ms_per_ue must not be negative")
	for nf, v := range p.Initial {
		need(v == float64(int(v)), "gomaxprocs.initial: %s=%v is not a whole number", nf, v)
	}
	for nf, t := range table.NFs {
		need(slices.Contains(nfNames, nf), "%s: unknown NF %q", p.TableFile, nf)
		// Otherwise the rule could never compare the running value with another one.
		need(!p.Enabled || t.Points[int(p.Initial.Get(nf))] != nil,
			"gomaxprocs.initial: %s starts with %v, which is not a column of %s", nf, p.Initial.Get(nf), p.TableFile)
	}

	i := c.Instance
	need(i.Max >= 1, "instance.max must be at least 1")
	// [LB 1221]
	perNF("instance.initial", i.Initial, 1)
	for nf, v := range i.Initial {
		need(v == float64(int(v)), "instance.initial: %s=%v is not a whole number", nf, v)
	}
	for _, nf := range nfNames {
		n := int(i.Initial.Get(nf))
		if n <= 1 {
			continue
		}
		need(nf != "NRF", "instance.initial: there can be only one NRF, not %d (with a default above 1, add NRF: 1)", n)
		need(c.LB.Enabled, "instance.initial: %s=%d needs lb.enabled: without it the requests of one UE can reach different instances", nf, n)
		need(nf != "SMF" || n <= c.LB.SMFMaxInstances, "instance.initial: SMF=%d is above lb.smf_max_instances=%d", n, c.LB.SMFMaxInstances)
		need(c.Mode == "off" || n <= i.Max, "instance.initial: %s=%d is above instance.max=%d", nf, n, i.Max)
	}
	for nf := range i.Allow {
		need(slices.Contains(nfNames, nf), "instance.allow: unknown NF %q", nf)
	}
	perNF("instance.sched_wait_threshold", i.SchedWaitThreshold, 0.01)
	need(i.CPUHeadroomMin >= 0 && i.CPUHeadroomMin < 1, "instance.cpu_headroom_min must be 0..1")
	need(len(i.BaselineMs) == 1 && i.BaselineMs[eventName] > 0, "instance.baseline_ms needs exactly one event, %s", eventName)
	need(i.ScaleOut.E2EFactor >= 1 && i.ScaleIn.E2EFactor >= 1, "instance: e2e_factor must be at least 1")
	need(i.ScaleOut.Windows >= 1, "instance.scale_out.windows must be at least 1")
	need(i.ScaleOut.MinEvents >= 1 && i.ScaleIn.MinEvents >= 1, "instance: min_events must be at least 1")
	need(i.ScaleOut.ImbalanceFactor > 0 && i.ScaleOut.ImbalanceFactor <= 1, "instance.scale_out.imbalance_factor must be in (0,1]")
	need(i.ScaleOut.PodReadyTimeoutS > 0, "instance.scale_out.pod_ready_timeout_s must be above 0")
	need(i.ScaleIn.SchedWaitFactor > 0, "instance.scale_in.sched_wait_factor must be above 0")
	need(i.ScaleIn.HoldS*1000 >= float64(s.IntervalMs), "instance.scale_in.hold_s must be at least one window")
	need(i.ScaleIn.CooldownS >= 0, "instance.scale_in.cooldown_s must not be negative")

	// [GCT 1218] Looked at only when switched on: a file without the section (an
	// older one) must still work, and then nothing in it is used.
	if g := c.GCTuner; g.Enabled {
		need(g.AllocateIntervalS >= 1, "gctuner.allocate_interval_s must be at least 1")
		need(g.MemRatio > 0 && g.MemRatio <= 1, "gctuner.mem_ratio must be in (0,1]")
		need(g.ReserveRatio >= 0 && g.ReserveRatio < g.MemRatio, "gctuner.reserve_ratio must be at least 0 and below mem_ratio")
		need(g.MinGOGC >= 1 && g.MinGOGC <= g.MaxGOGC && g.MaxGOGC <= math.MaxInt32, "gctuner: need 1 <= min_gogc <= max_gogc")
	}
	// [LB 1219] Like gctuner, looked at only when switched on.
	if l := c.LB; l.Enabled {
		need(s.IntervalMs > 0 && l.PushIntervalMs >= s.IntervalMs && l.PushIntervalMs%s.IntervalMs == 0,
			"lb.push_interval_ms must be a multiple of sampling.interval_ms")
		need(l.Pick == pickCPU || l.Pick == pickRoundRobin, "lb.pick must be %s or %s, not %q", pickCPU, pickRoundRobin, l.Pick) // [LB 1221]
		need(l.SBIPort > 0 && l.SBIPort < 65536, "lb.sbi_port is not a port")
		need(l.NGAPPort > 0 && l.NGAPPort < 65536, "lb.ngap_port is not a port")
		need(l.DownAfterFailures >= 1, "lb.down_after_failures must be at least 1")
		need(l.DrainTimeoutS >= 0, "lb.drain_timeout_s must not be negative")
		// An SMF's TEID range is index x 2^24 (plan 14.2 S5): 256 of them fill the 32 bits.
		need(l.SMFMaxInstances >= 1 && l.SMFMaxInstances <= 256, "lb.smf_max_instances must be 1..256")
	}
	need(c.Log.Dir != "", "log.dir is empty")
	return errors.Join(errs...)
}
