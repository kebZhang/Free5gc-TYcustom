package accesslog

import (
	"bufio"
	"os"
	"strconv"
	"sync"
	"time"

	"tycustom.local/autoscaler/agent/lb"
)

// [LB 1219] AMF_gw_log (modify_plan/LB_plan_1219.md 16.4): one line per NGAP
// message on the N2 gateway's connection, so that every line of the gateway's
// N2GW_log can be matched to the AMF's side by its sequence number, including
// the messages without NAS that AMF_log does not have.
//
//	{"nf":"AMF","dir":"UL","seq":12,"t":"..."}                 t = SCTPRead returned (Task.RecvTime)
//	{"nf":"AMF","dir":"DL","seq":7,"t":"...","frame_ns":150}   t = the write returned
//	{"nf":"AMF","type":"summary","t":"...","dropped":0}        once a second
//
// It does not use the queue of the other logs (plan 16.0): that channel is
// shared by every log and every worker, each send takes its lock and may wake
// the writer. A record here is a fixed-size struct of numbers put into a
// lock-free ring (lb.Ring) with one atomic add; its own writer drains the ring
// every 10 ms and formats the lines. A full shard drops the record and counts it.

const (
	envGWPath     = "AMF_GW_LOG_PATH"
	defaultGWPath = "/tmp/AMF_gw_log.txt"
)

type gwRec struct {
	dir     uint8 // 1 UL, 2 DL
	seq     uint64
	t       int64 // unix ns
	frameNs int64 // DL only
}

var (
	gwOnce sync.Once
	gwRing *lb.Ring[gwRec]
)

func startGWLog() {
	gwOnce.Do(func() {
		gwRing = lb.NewRing[gwRec](64, 4096)
		go gwWriterLoop()
	})
}

// LogGWUL records an uplink frame from the gateway, at the start of the
// worker's handling; t is when the reader's SCTPRead returned.
func LogGWUL(seq uint64, t time.Time) {
	if !Enabled || gwRing == nil {
		return
	}
	r := gwRec{dir: 1, seq: seq, t: t.UnixNano()}
	gwRing.Put(seq, &r)
}

// LogGWDL records a downlink frame to the gateway after its write returned;
// frameNs is the time spent building the 21-byte header (plan 16.5 L5).
func LogGWDL(seq uint64, t time.Time, frameNs int64) {
	if !Enabled || gwRing == nil {
		return
	}
	r := gwRec{dir: 2, seq: seq, t: t.UnixNano(), frameNs: frameNs}
	gwRing.Put(seq, &r)
}

func gwWriterLoop() {
	path := envOr(envGWPath, defaultGWPath)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	w := bufio.NewWriterSize(f, 1<<20)
	buf := make([]byte, 0, 256)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	lastSummary := time.Now()
	seen := false // no summary lines in a run without the gateway
	for range tick.C {
		gwRing.Drain(func(r *gwRec) {
			seen = true
			buf = append(buf[:0], `{"nf":"AMF","dir":"`...)
			if r.dir == 1 {
				buf = append(buf, "UL"...)
			} else {
				buf = append(buf, "DL"...)
			}
			buf = append(buf, `","seq":`...)
			buf = strconv.AppendUint(buf, r.seq, 10)
			buf = append(buf, `,"t":"`...)
			buf = time.Unix(0, r.t).UTC().AppendFormat(buf, time.RFC3339Nano)
			buf = append(buf, '"')
			if r.dir == 2 {
				buf = append(buf, `,"frame_ns":`...)
				buf = strconv.AppendInt(buf, r.frameNs, 10)
			}
			buf = append(buf, "}\n"...)
			_, _ = w.Write(buf)
		})
		if now := time.Now(); seen && now.Sub(lastSummary) >= time.Second {
			lastSummary = now
			buf = append(buf[:0], `{"nf":"AMF","type":"summary","t":"`...)
			buf = now.UTC().AppendFormat(buf, time.RFC3339Nano)
			buf = append(buf, `","dropped":`...)
			buf = strconv.AppendUint(buf, gwRing.Dropped(), 10)
			buf = append(buf, "}\n"...)
			_, _ = w.Write(buf)
		}
		_ = w.Flush()
	}
}
