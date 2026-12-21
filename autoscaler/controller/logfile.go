package main

import (
	"bufio"
	"encoding/json"
	"log"
	"os"
	"sync/atomic"
	"time"
)

// jsonLog appends JSON lines to a file from its own goroutine. write never
// blocks and does not even encode: the deciding loop must not wait for a disk,
// so it only hands the value over, and the log's goroutine turns it into JSON
// and writes it. Lines that find the queue full are dropped and counted.
type jsonLog struct {
	lines   chan any
	flushed chan chan struct{}
	dropped atomic.Int64
}

func openJSONLog(path string) (*jsonLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	l := &jsonLog{lines: make(chan any, 1<<14), flushed: make(chan chan struct{})}
	go l.run(f)
	return l, nil
}

// write queues v. It is encoded later, in another goroutine: the caller must not
// change v, or a map or slice in it, afterwards. Every line type here is built
// fresh for the call.
func (l *jsonLog) write(v any) {
	select {
	case l.lines <- v:
	default:
		l.dropped.Add(1)
	}
}

// flush returns when everything written before the call is in the file.
func (l *jsonLog) flush() {
	done := make(chan struct{})
	l.flushed <- done
	<-done
}

func (l *jsonLog) run(f *os.File) {
	w := bufio.NewWriterSize(f, 1<<16)
	put := func(v any) {
		b, err := json.Marshal(v)
		if err != nil {
			log.Printf("%s: line lost: %v", f.Name(), err)
			return
		}
		if _, err := w.Write(append(b, '\n')); err != nil {
			log.Printf("%s: %v", f.Name(), err)
		}
	}
	tick := time.NewTicker(200 * time.Millisecond)
	for {
		select {
		case b := <-l.lines:
			put(b)
		case done := <-l.flushed:
			for len(l.lines) > 0 {
				put(<-l.lines)
			}
			w.Flush()
			close(done)
		case <-tick.C:
			w.Flush()
			if n := l.dropped.Swap(0); n > 0 {
				log.Printf("%s: %d lines dropped, the queue was full", f.Name(), n)
			}
		}
	}
}

// decision is one line of autoscaler_decisions.txt: one change of one thing.
type decision struct {
	ID int64 `json:"id"`
	// Round of the controller in which it was decided; the same number as in the
	// lines of autoscaler_samples.txt. For a change of one instance (http_conn,
	// gomaxprocs, initial) the instance line with the same round and pod is the
	// reading it was decided from. Starts again at 1 when the controller restarts.
	Round  int64  `json:"round"`
	NF     string `json:"nf"`
	Pod    string `json:"pod,omitempty"`
	Type   string `json:"type"` // http_conn gomaxprocs scale_out scale_in initial reset pod_ready alert; [GCT 1218] gctuner gctuner_off gctuner_reset; [LB 1219] scale_in_delete smf_index
	Target string `json:"target,omitempty"`
	From   int    `json:"from,omitempty"`
	To     int    `json:"to,omitempty"`
	Reason string `json:"reason,omitempty"`
	// Controller: decided, sending, answer received. Instance: command received,
	// command executed (empty for scale_*: no agent involved). One machine, one
	// clock, so they can be subtracted from each other.
	TDecide string `json:"t_decide"`
	TSend   string `json:"t_send,omitempty"`
	TRecv   string `json:"t_recv,omitempty"`
	TDone   string `json:"t_done,omitempty"`
	TReply  string `json:"t_reply,omitempty"`
	Result  string `json:"result"` // ok, observe, or the error
}

func stamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
