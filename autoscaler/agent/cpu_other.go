//go:build !linux

package agent

// cpuSeconds is only implemented for Linux, where the NFs run.
func cpuSeconds() float64 { return 0 }
