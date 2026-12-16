package main

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// cpuMeter measures the idle share of the machine between two calls. /proc/stat
// shows the whole node inside a container too.
type cpuMeter struct {
	path        string
	idle, total uint64
}

// free returns the idle fraction since the last call; ok is false on the first
// call and when /proc/stat cannot be read.
func (m *cpuMeter) free() (fraction float64, ok bool) {
	f, err := os.Open(m.path)
	if err != nil {
		return 0, false
	}
	defer f.Close()
	line, err := bufio.NewReader(f).ReadString('\n')
	if err != nil {
		return 0, false
	}
	// cpu user nice system idle iowait irq softirq steal guest guest_nice
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return 0, false
	}
	var idle, total uint64
	for i, s := range fields[1:9] { // guest time is already part of user
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return 0, false
		}
		total += v
		if i == 3 || i == 4 {
			idle += v
		}
	}
	dIdle, dTotal, first := idle-m.idle, total-m.total, m.total == 0
	m.idle, m.total = idle, total
	if first || dTotal == 0 || dTotal > 1<<62 {
		return 0, false
	}
	return float64(dIdle) / float64(dTotal), true
}
