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
	Log      struct {
		Dir string `yaml:"dir"`
	} `yaml:"log"`
}

// loadConfig reads the config file and the table it names (relative to it).
// Unknown names are errors.
func loadConfig(path string) (*config, *policy.Table, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	c := &config{}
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
	need(c.Mode == "act" || c.Mode == "observe", "mode must be off, observe or act; the controller cannot run with %q", c.Mode)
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
	need(c.Log.Dir != "", "log.dir is empty")
	return errors.Join(errs...)
}
