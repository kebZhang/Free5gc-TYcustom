package lb

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
)

func TestFrameHdrRoundTrip(t *testing.T) {
	b := make([]byte, FrameHdrLen+3)
	want := FrameHdr{Type: FrameNGAP, GnbID: 7, UEKey: UEKeyRAN(7, 42), Seq: 1 << 40}
	PutFrameHdr(b, want)
	copy(b[FrameHdrLen:], "abc")
	got, rest, ok := ParseFrameHdr(b)
	if !ok || got != want || string(rest) != "abc" {
		t.Fatalf("got %+v %q %v", got, rest, ok)
	}
	if _, _, ok := ParseFrameHdr(b[:FrameHdrLen-1]); ok {
		t.Fatal("short frame accepted")
	}
	if UEKeyRAN(1, 5) == UEKeyRAN(2, 5) || UEKeyRAN(1, 5) == UEKeyAMF(5) {
		t.Fatal("keys collide")
	}
}

func TestAMFRange(t *testing.T) {
	first, last := AMFRange(3)
	if first != 300001 || last != 399999 || AMFOf(uint64(first)) != 3 || AMFOf(uint64(last)) != 3 {
		t.Fatalf("range %d..%d", first, last)
	}
}

func TestPathForAndInject(t *testing.T) {
	p := Path{UDM: "1.1.1.1:8000", UDR: "2.2.2.2:8000", PCF: "3.3.3.3:8000", CHF: "4.4.4.4:8000"}
	if got := p.For("AUSF"); got != (Path{UDM: p.UDM, UDR: p.UDR}) {
		t.Fatalf("AUSF: %+v", got)
	}
	if got := p.For("UDR"); !got.IsZero() {
		t.Fatalf("UDR: %+v", got)
	}
	req, _ := http.NewRequestWithContext(WithPath(context.Background(), p.For("UDM")), "GET", "http://x/", nil)
	got, ns := Inject(req)
	if got.UDR != p.UDR || req.Header.Get("x-ty-udr") != p.UDR || req.Header.Get("x-ty-udm") != "" || ns < 0 {
		t.Fatalf("inject: %+v %v %d", got, req.Header, ns)
	}
	if back := FromHeader(req.Header); back != (Path{UDR: p.UDR}) {
		t.Fatalf("FromHeader: %+v", back)
	}
	plain, _ := http.NewRequest("GET", "http://x/", nil)
	if got, ns := Inject(plain); !got.IsZero() || ns != 0 || len(plain.Header) != 0 {
		t.Fatal("request without a path got headers")
	}
	if s := string(p.For("AUSF").AppendLog(nil)); s != "udm=1.1.1.1:8000,udr=2.2.2.2:8000" {
		t.Fatalf("log: %s", s)
	}
}

func TestPick(t *testing.T) {
	SetView(View{Enabled: true, Seq: 1, Instances: []Instance{
		{NF: "UDM", Addr: "a:1", Ready: true, CPU: 3},
		{NF: "UDM", Addr: "b:1", Ready: true, CPU: 1},
		{NF: "UDM", Addr: "c:1", Ready: true, CPU: 0.5, Retiring: true},
		{NF: "UDM", Addr: "d:1", Ready: false, CPU: 0},
	}})
	if !On() {
		t.Fatal("not on")
	}
	if in, ok := Pick("UDM"); !ok || in.Addr != "b:1" {
		t.Fatalf("pick %+v %v", in, ok)
	}
	MarkDown("b:1")
	if in, _ := Pick("UDM"); in.Addr != "a:1" {
		t.Fatalf("after mark down: %+v", in)
	}
	if _, ok := Pick("PCF"); ok {
		t.Fatal("picked an NF that is not in the table")
	}
	SetView(View{Enabled: true, Seq: 0, Instances: nil}) // seq 0 is always taken
	if _, ok := Pick("UDM"); ok {
		t.Fatal("old table still used")
	}
}

// [LB 1221] lb.pick round_robin: every usable instance in turn, whatever its CPU.
func TestPickRoundRobin(t *testing.T) {
	picks := func(nf string, n int) map[string]int {
		got := map[string]int{}
		for range n {
			if in, ok := Pick(nf); ok {
				got[in.Addr]++
			}
		}
		return got
	}
	v := View{Enabled: true, Pick: PickRoundRobin, Instances: []Instance{
		{NF: "UDM", Addr: "a:1", Ready: true, CPU: 9},
		{NF: "UDM", Addr: "b:1", Ready: true},
		{NF: "UDM", Addr: "c:1", Ready: true, Retiring: true},
		{NF: "UDR", Addr: "e:1", Ready: true},
		{NF: "UDM", Addr: "d:1", Ready: true, CPU: 1},
	}}
	SetView(v)
	if got := picks("UDM", 300); len(got) != 3 || got["a:1"] != 100 || got["b:1"] != 100 || got["d:1"] != 100 {
		t.Fatalf("300 picks: %v", got)
	}
	// Choices of another NF in between do not disturb the turns.
	last := ""
	for range 9 {
		in, _ := Pick("UDM")
		Pick("UDR")
		if in.Addr == last {
			t.Fatalf("%s twice in a row", last)
		}
		last = in.Addr
	}
	MarkDown("a:1")
	if got := picks("UDM", 100); got["b:1"] != 50 || got["d:1"] != 50 {
		t.Fatalf("after mark down: %v", got)
	}
	if got := picks("PCF", 3); len(got) != 0 {
		t.Fatalf("picked an NF that is not in the table: %v", got)
	}

	// An NF this process calls: only warmed-up instances take turns, all if none is.
	warmConf.Store(&warmCfg{c: &http.Client{}, callees: map[string]bool{"UDM": true}})
	defer func() { warmConf.Store(nil); warmState.Clear() }()
	mark := func(addr string, state int32) {
		s := &atomic.Int32{}
		s.Store(state)
		warmState.Store(addr, s)
	}
	for _, a := range []string{"a:1", "b:1", "c:1", "d:1"} {
		mark(a, warming)
	}
	SetView(v)
	if got := picks("UDM", 30); len(got) != 3 {
		t.Fatalf("none warm: %v", got)
	}
	mark("b:1", warmed)
	mark("d:1", warmed)
	if got := picks("UDM", 30); got["b:1"] != 15 || got["d:1"] != 15 {
		t.Fatalf("two warm: %v", got)
	}

	// Without the field, from an older controller: the lowest CPU.
	v.Pick = ""
	SetView(v)
	if got := picks("UDM", 10); got["b:1"] != 10 {
		t.Fatalf("no lb.pick: %v", got)
	}
}

func TestNRFFallbackEligibility(t *testing.T) {
	SetView(View{Enabled: true, Instances: []Instance{
		{NF: "PCF", Addr: "pcf:1", Ready: true, Retiring: true},
		{NF: "UDR", Addr: "udr:1", Down: true},
		{NF: "SMF", Addr: "smf:1", Index: 0, Ready: false},
		{NF: "SMF", Addr: "smf:2", Index: 1, Ready: true},
	}})
	for _, tt := range []struct {
		nf, addr string
		allowed  bool
	}{
		{"PCF", "pcf:1", false},
		{"UDR", "udr:1", false},
		{"UDM", "udm:1", true},
		{"SMF", "smf:1", false},
		{"SMF", "smf:2", true},
		{"SMF", "smf:3", false},
	} {
		if got := NRFFallbackAllowed(tt.nf, tt.addr); got != tt.allowed {
			t.Fatalf("%s %s: got %t, want %t", tt.nf, tt.addr, got, tt.allowed)
		}
	}
	MarkDown("smf:2")
	if NRFFallbackAllowed("SMF", "smf:2") {
		t.Fatal("NRF fallback accepted a locally failed SMF")
	}
}

func TestRing(t *testing.T) {
	r := NewRing[int](4, 8)
	var wg sync.WaitGroup
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				v := p*100 + i
				r.Put(uint64(p), &v)
			}
		}(p)
	}
	wg.Wait()
	seen := map[int]bool{}
	if n := r.Drain(func(v *int) { seen[*v] = true }); n != 32 || len(seen) != 32 {
		t.Fatalf("drained %d, %d distinct", n, len(seen))
	}
	v := 1
	for i := 0; i < 9; i++ {
		r.Put(0, &v)
	}
	if r.Dropped() != 1 {
		t.Fatalf("dropped %d", r.Dropped())
	}
	if n := r.Drain(func(*int) {}); n != 8 {
		t.Fatalf("second drain %d", n)
	}
}
