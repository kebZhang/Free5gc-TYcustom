// Package policy holds the three autoscaler rules (HTTP connections, GOMAXPROCS,
// instance count) of modify_plan/Autoscaler_3cfg_1216.md, section 6, and the
// gctuner budgets of modify_plan/AS_gctuner_plan_1218.md (gctuner.go).
//
// Everything here is plain computation: no network, no clock, no goroutine. The
// caller passes in what one window measured and gets back what to do. That is
// what makes the rules testable on their own, and what would let the first two
// run inside the NF agent later on without being rewritten.
package policy

// PerNF is a value with one default and optional per-NF overrides, written in
// the config file as {default: 6, UDM: 5.5}. NF names are upper case.
type PerNF map[string]float64

// Get returns the override of nf, or the default.
func (p PerNF) Get(nf string) float64 {
	if v, ok := p[nf]; ok {
		return v
	}
	return p["default"]
}

// HTTPConfig is the http_conn section of the config file.
type HTTPConfig struct {
	Enabled              bool    `yaml:"enabled"`
	Initial              int     `yaml:"initial"`
	Max                  int     `yaml:"max"`
	LockWaitThresholdUs  float64 `yaml:"lockwait_threshold_us"`
	WindowsOver          int     `yaml:"windows_over"`
	SkipWindowsAfterAdd  int     `yaml:"skip_windows_after_add"`
	MinRequestsPerWindow int64   `yaml:"min_requests_per_window"`
}

// ProcConfig is the gomaxprocs section of the config file.
type ProcConfig struct {
	Enabled                 bool    `yaml:"enabled"`
	Initial                 PerNF   `yaml:"initial"`
	TableFile               string  `yaml:"table_file"`
	DecideIntervalMs        int     `yaml:"decide_interval_ms"`
	MinGainMsPerUE          PerNF   `yaml:"min_gain_ms_per_ue"`
	ConfirmRounds           int     `yaml:"confirm_rounds"`
	MinGainBeforeScaleOutMs float64 `yaml:"min_gain_before_scale_out_ms_per_ue"`
}

// InstanceConfig is the instance section of the config file.
type InstanceConfig struct {
	Enabled            bool               `yaml:"enabled"`
	Initial            PerNF              `yaml:"initial"` // [LB 1221] instances at the start; no rule goes below it
	Max                int                `yaml:"max"`
	Allow              map[string]bool    `yaml:"allow"`
	SchedWaitThreshold PerNF              `yaml:"sched_wait_threshold"`
	CPUHeadroomMin     float64            `yaml:"cpu_headroom_min"`
	BaselineMs         map[string]float64 `yaml:"baseline_ms"`
	ScaleOut           ScaleOutConfig     `yaml:"scale_out"`
	ScaleIn            ScaleInConfig      `yaml:"scale_in"`
}

// ScaleOutConfig is instance.scale_out.
type ScaleOutConfig struct {
	E2EFactor        float64 `yaml:"e2e_factor"`
	Windows          int     `yaml:"windows"`
	MinEvents        int64   `yaml:"min_events"`
	ImbalanceFactor  float64 `yaml:"imbalance_factor"`
	WaitPodReady     bool    `yaml:"wait_pod_ready"`
	PodReadyTimeoutS float64 `yaml:"pod_ready_timeout_s"`
}

// ScaleInConfig is instance.scale_in.
type ScaleInConfig struct {
	E2EFactor       float64 `yaml:"e2e_factor"`
	SchedWaitFactor float64 `yaml:"sched_wait_factor"`
	HoldS           float64 `yaml:"hold_s"`
	MinEvents       int64   `yaml:"min_events"`
	CooldownS       float64 `yaml:"cooldown_s"`
}
