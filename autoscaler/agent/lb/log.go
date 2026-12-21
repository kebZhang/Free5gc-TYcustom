package lb

import (
	"bufio"
	"os"
	"strconv"
	"sync"
	"time"
)

// LogEnabled is the compile-time switch of LB_log (plan 16.5 L6). false: no
// file, no goroutine, and the calls below return before doing anything.
const LogEnabled = true

// LB_log has two kinds of line, both off the UE's path:
//
//	{"nf":"UDM","type":"view","t":...,"seq":12,"enabled":true,"instances":9,"apply_ns":41000}
//	{"nf":"AMF","type":"warm","addr":"10.244.0.7:8000","start":...,"end":...,"ok":true}
//
// "view": a table arrived (t = request reached the handler, apply_ns = decode
// and install). "warm": a connection warm-up finished (plan 7.1).
const envLogPath, defaultLogPath = "LB_LOG_PATH", "/tmp/LB_log.txt"

type logRec struct {
	kind    uint8 // 1 view, 2 warm
	t, t1   time.Time
	seq     int64
	enabled bool
	n       int
	ns      int64
	addr    string
	ok      bool
}

var (
	logOnce sync.Once
	logCh   chan logRec
	logNF   = "?"
)

// SetNF names the NF in LB_log lines; agent.Start calls it.
func SetNF(nf string) {
	if nf != "" {
		logNF = nf
	}
}

func logView(t time.Time, seq int64, enabled bool, n int, d time.Duration) {
	enqueueLog(logRec{kind: 1, t: t, seq: seq, enabled: enabled, n: n, ns: int64(d)})
}

func logWarm(addr string, start, end time.Time, ok bool) {
	enqueueLog(logRec{kind: 2, t: start, t1: end, addr: addr, ok: ok})
}

// enqueueLog hands the raw values to the writer goroutine; the line is
// formatted there. Never blocks: a full queue drops the record.
func enqueueLog(r logRec) {
	if !LogEnabled {
		return
	}
	logOnce.Do(startLog)
	select {
	case logCh <- r:
	default:
	}
}

func startLog() {
	logCh = make(chan logRec, 4096)
	path := os.Getenv(envLogPath)
	if path == "" {
		path = defaultLogPath
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		f = nil
	}
	go func() {
		var w *bufio.Writer
		if f != nil {
			w = bufio.NewWriterSize(f, 64<<10)
		}
		buf := make([]byte, 0, 256)
		for r := range logCh {
			if w == nil {
				continue
			}
			buf = formatLog(buf[:0], r)
			_, _ = w.Write(buf)
			if len(logCh) == 0 {
				_ = w.Flush()
			}
		}
	}()
}

func formatLog(b []byte, r logRec) []byte {
	b = append(b, `{"nf":"`...)
	b = append(b, logNF...)
	switch r.kind {
	case 1:
		b = append(b, `","type":"view","t":"`...)
		b = r.t.UTC().AppendFormat(b, time.RFC3339Nano)
		b = append(b, `","seq":`...)
		b = strconv.AppendInt(b, r.seq, 10)
		b = append(b, `,"enabled":`...)
		b = strconv.AppendBool(b, r.enabled)
		b = append(b, `,"instances":`...)
		b = strconv.AppendInt(b, int64(r.n), 10)
		b = append(b, `,"apply_ns":`...)
		b = strconv.AppendInt(b, r.ns, 10)
	case 2:
		b = append(b, `","type":"warm","addr":"`...)
		b = append(b, r.addr...)
		b = append(b, `","start":"`...)
		b = r.t.UTC().AppendFormat(b, time.RFC3339Nano)
		b = append(b, `","end":"`...)
		b = r.t1.UTC().AppendFormat(b, time.RFC3339Nano)
		b = append(b, `","ok":`...)
		b = strconv.AppendBool(b, r.ok)
	}
	return append(b, "}\n"...)
}
