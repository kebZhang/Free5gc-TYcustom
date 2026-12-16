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
// blocks: the deciding loop must not wait for a disk. Lines that find the queue
// full are dropped and counted.
type jsonLog struct {
	lines   chan []byte
	flushed chan chan struct{}
	dropped atomic.Int64
}

func openJSONLog(path string) (*jsonLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	l := &jsonLog{lines: make(chan []byte, 1<<14), flushed: make(chan chan struct{})}
	go l.run(f)
	return l, nil
}

func (l *jsonLog) write(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		log.Printf("log line lost: %v", err)
		return
	}
	select {
	case l.lines <- append(b, '\n'):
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
	put := func(b []byte) {
		if _, err := w.Write(b); err != nil {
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
	ID     int64  `json:"id"`
	NF     string `json:"nf"`
	Pod    string `json:"pod,omitempty"`
	Type   string `json:"type"` // http_conn gomaxprocs scale_out scale_in initial reset pod_ready alert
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
