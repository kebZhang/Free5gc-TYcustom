// [AS 1216] Tests for the autoscaler hooks.

package http2

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newH2CServer serves h over cleartext HTTP/2 and returns its host:port. Like
// h2c.NewHandler, it hands every accepted connection straight to ServeConn.
func newH2CServer(t *testing.T, h http.HandlerFunc) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go (&Server{}).ServeConn(conn, &ServeConnOpts{Handler: h})
		}
	}()
	return ln.Addr().String()
}

func h2cTransport(counters func(string) (*atomic.Bool, *atomic.Int64, *atomic.Int64)) *Transport {
	return &Transport{
		AllowHTTP:    true,
		LockCounters: counters,
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		},
	}
}

func TestAutoscaleCounters(t *testing.T) {
	host := newH2CServer(t, func(w http.ResponseWriter, r *http.Request) { io.Copy(io.Discard, r.Body) })
	var on atomic.Bool
	var wait, reqs atomic.Int64
	var asked []string
	tr := h2cTransport(func(addr string) (*atomic.Bool, *atomic.Int64, *atomic.Int64) {
		asked = append(asked, addr)
		return &on, &wait, &reqs
	})
	defer tr.CloseIdleConnections()
	c := &http.Client{Transport: tr}
	before := InboundRequests()

	do := func() {
		res, err := c.Post("http://"+host, "text/plain", strings.NewReader("body"))
		if err != nil {
			t.Error(err)
			return
		}
		res.Body.Close()
	}
	// queue10 holds the lock of the only connection while 10 requests arrive, so
	// that every one of them has to queue.
	queue10 := func() {
		cc := tr.connPool().(*clientConnPool).conns[host][0]
		cc.reqHeaderMu <- struct{}{}
		var wg sync.WaitGroup
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func() { defer wg.Done(); do() }()
		}
		time.Sleep(100 * time.Millisecond)
		<-cc.reqHeaderMu
		wg.Wait()
	}

	// Switched off: the same connection, nothing counted.
	do()
	queue10()
	if reqs.Load() != 0 || wait.Load() != 0 {
		t.Errorf("switched off: %d requests, waited %v; want nothing counted", reqs.Load(), time.Duration(wait.Load()))
	}

	on.Store(true)
	for i := 0; i < 5; i++ {
		do()
	}
	if reqs.Load() != 5 || wait.Load() != 0 {
		t.Errorf("one at a time: %d requests, waited %v; want 5 and no wait", reqs.Load(), time.Duration(wait.Load()))
	}
	queue10()
	if n := reqs.Load(); n != 15 {
		t.Errorf("%d requests counted, want 15", n)
	}
	if w := time.Duration(wait.Load()); w < 400*time.Millisecond || w > 5*time.Second {
		t.Errorf("10 requests queued for up to 100 ms each, total wait %v", w)
	}
	if n := InboundRequests() - before; n != 26 {
		t.Errorf("server counted %d requests, want all 26, switched off or on", n)
	}
	if len(asked) != 1 || asked[0] != host {
		t.Errorf("LockCounters called with %v, want once with %s", asked, host)
	}
}

// After GoAway a running request finishes, and the next one uses a new
// connection, which the still open listener accepts.
func TestGoAwayMovesPeersToANewConnection(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	remotes := make(chan string, 3)
	host := newH2CServer(t, func(w http.ResponseWriter, r *http.Request) {
		remotes <- r.RemoteAddr
		if r.URL.Path == "/slow" {
			close(entered)
			<-release
		}
	})
	tr := h2cTransport(nil)
	defer tr.CloseIdleConnections()
	c := &http.Client{Transport: tr}
	slow := make(chan error, 1)
	go func() {
		res, err := c.Get("http://" + host + "/slow")
		if err == nil {
			res.Body.Close()
		}
		slow <- err
	}()
	<-entered
	if n := InboundActive(); n != 1 {
		t.Errorf("InboundActive = %d with one handler running", n)
	}
	GoAway()
	deadline := time.Now().Add(5 * time.Second)
	first := <-remotes
	for {
		res, err := c.Get("http://" + host + "/")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if second := <-remotes; second != first {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("still on the old connection")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	if err := <-slow; err != nil {
		t.Errorf("the request that was running failed: %v", err)
	}
	for InboundActive() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("InboundActive = %d at the end", InboundActive())
		}
		time.Sleep(time.Millisecond)
	}
}
