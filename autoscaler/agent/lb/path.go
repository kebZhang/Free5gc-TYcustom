// Package lb is the per-process part of the load balancer, [LB 1219]
// (modify_plan/LB_plan_1219.md). It lives inside the agent module because every
// NF already has a replace for that module; it uses the standard library only and
// must never import the agent package (the agent imports it, plan section 17 C2).
//
// What it holds:
//   - path.go:  the per-UE instance chain (Path) a request carries in x-ty-* headers;
//   - view.go:  the instance table the controller pushes, and instance selection;
//   - frame.go: the frame header between the N2 gateway and the AMFs;
//   - ring.go:  the lock-free buffer the latency logs write into;
//   - log.go:   LB_log (table receipts and connection warm-ups).
package lb

import (
	"context"
	"net/http"
	"time"
)

// Header names, in canonical form so they can be written into an http.Header
// map directly (no CanonicalMIMEHeaderKey call per request).
const (
	HdrUDM = "X-Ty-Udm"
	HdrUDR = "X-Ty-Udr"
	HdrPCF = "X-Ty-Pcf"
	HdrCHF = "X-Ty-Chf"
)

// Path is the part of a UE's instance chain that a request carries: the
// "ip:port" of the UDM, UDR, PCF and CHF instance that serve this UE. An empty
// field means "not chosen" or "not carried". No SUPI and no version: a new value
// simply replaces the old one (plan D9, E1).
type Path struct{ UDM, UDR, PCF, CHF string }

// IsZero reports whether p carries nothing.
func (p Path) IsZero() bool { return p == Path{} }

// For returns the part of p that a request to dst carries: the receiver and the
// NFs it calls itself (plan D9). AMF->AUSF {UDM, UDR}; ->UDM and ->PCF {UDR};
// AMF->SMF {PCF, UDM, UDR, CHF}; everything else (UDR, CHF, NRF, NSSF,
// notifications) nothing.
func (p Path) For(dst string) Path {
	switch dst {
	case "AUSF":
		return Path{UDM: p.UDM, UDR: p.UDR}
	case "UDM", "PCF":
		return Path{UDR: p.UDR}
	case "SMF":
		return p
	}
	return Path{}
}

// Merge overwrites the fields of p that q has. A request that does not carry a
// field leaves the stored value alone.
func (p *Path) Merge(q Path) {
	if q.UDM != "" {
		p.UDM = q.UDM
	}
	if q.UDR != "" {
		p.UDR = q.UDR
	}
	if q.PCF != "" {
		p.PCF = q.PCF
	}
	if q.CHF != "" {
		p.CHF = q.CHF
	}
}

// FromHeader reads the x-ty-* headers of an incoming request. The HTTP/2 server
// canonicalises header names, so a map lookup per header is all it costs.
// Headers are read whether or not On() is true: only an upstream with LB on
// sends them, and a freshly started instance must follow them before its first
// table arrives (plan 7.1).
func FromHeader(h http.Header) Path {
	return Path{UDM: first(h[HdrUDM]), UDR: first(h[HdrUDR]), PCF: first(h[HdrPCF]), CHF: first(h[HdrCHF])}
}

func first(v []string) string {
	if len(v) == 0 {
		return ""
	}
	return v[0]
}

// APIRoot turns "ip:port" into the apiRoot the openapi clients take.
func APIRoot(addr string) string {
	if addr == "" {
		return ""
	}
	return "http://" + addr
}

// AppendLog appends "udm=...,udr=...,pcf=...,chf=..." (only the fields that are
// set) to a log line. Addresses contain no character that needs escaping.
func (p Path) AppendLog(b []byte) []byte {
	sep := false
	add := func(k, v string) {
		if v == "" {
			return
		}
		if sep {
			b = append(b, ',')
		}
		b = append(b, k...)
		b = append(b, '=')
		b = append(b, v...)
		sep = true
	}
	add("udm", p.UDM)
	add("udr", p.UDR)
	add("pcf", p.PCF)
	add("chf", p.CHF)
	return b
}

type ctxKey struct{}

// ctxVal is what WithPath puts into a context: the path, and how long WithPath
// itself took (part of lb_inj_ns in HTTP_log, plan 16.5 L1).
type ctxVal struct {
	p    Path
	ns   int64
	fail func(addr string, transport bool) // see WithPathOnFail; nil = nobody to tell
}

// WithPath returns ctx carrying p, to be sent by the next request made with it.
// Call it inside the consumer function, AFTER GetTokenCtx: that function builds
// a new context, so a context from further up never reaches the request (plan
// 7.2, section 17 C1). An empty p returns ctx unchanged.
func WithPath(ctx context.Context, p Path) context.Context {
	if p.IsZero() {
		return ctx
	}
	t0 := time.Now()
	v := &ctxVal{p: p}
	ctx = context.WithValue(ctx, ctxKey{}, v)
	v.ns = int64(time.Since(t0))
	return ctx
}

// WithPathNs is WithPath plus extraNs, time spent choosing instances for this
// request that has not been reported yet (the AMF's picks, plan 16.5 L1). It is
// reported in lb_inj_ns of this request. extraNs > 0 marks the context even when
// p is empty (a request to the NSSF carries no header, but its pick took time).
func WithPathNs(ctx context.Context, p Path, extraNs int64) context.Context {
	return WithPathOnFail(ctx, p, extraNs, nil)
}

// WithPathOnFail is WithPathNs plus fail, called by AfterRoundTrip when this
// request fails: transport=true when no answer came (connection refused, reset,
// timeout), false when the answer was a 5xx. The AMF uses it to clear the UE's
// chain (plan E19).
func WithPathOnFail(ctx context.Context, p Path, extraNs int64, fail func(addr string, transport bool)) context.Context {
	if p.IsZero() && extraNs <= 0 && fail == nil {
		return ctx
	}
	t0 := time.Now()
	v := &ctxVal{p: p, fail: fail}
	ctx = context.WithValue(ctx, ctxKey{}, v)
	v.ns = extraNs + int64(time.Since(t0))
	return ctx
}

// AfterRoundTrip reports a failed request to the callback its context carries
// (WithPathOnFail). Every NF's RoundTrip calls it last, on both the logged and
// the unlogged path; a request without a callback costs one context lookup.
func AfterRoundTrip(req *http.Request, resp *http.Response, err error) {
	v, _ := req.Context().Value(ctxKey{}).(*ctxVal)
	if v == nil || v.fail == nil {
		return
	}
	host := ""
	if req.URL != nil {
		host = req.URL.Host
	}
	switch {
	case err != nil:
		v.fail(host, true)
	case resp != nil && resp.StatusCode >= 500:
		v.fail(host, false)
	}
}

// PathFrom returns the path ctx carries.
func PathFrom(ctx context.Context) (Path, bool) {
	if v, ok := ctx.Value(ctxKey{}).(*ctxVal); ok {
		return v.p, true
	}
	return Path{}, false
}

// Inject writes the path carried by req's context into req's headers and
// returns it with the time spent in WithPath plus Inject (lb_inj_ns). It is the
// first statement of every NF's RoundTrip, before the logging switch, so LB
// works with logging off.
//
// The headers are set on req itself, not on a clone: the openapi clients build a
// new request for every call and never reuse it, and a transport retry of the
// same request sets the same values again (plan 7.2). The values are the slices
// prebuilt for the current table, so nothing is allocated.
//
// A request without a path costs one context lookup and reports 0.
func Inject(req *http.Request) (Path, int64) {
	v, _ := req.Context().Value(ctxKey{}).(*ctxVal)
	if v == nil {
		return Path{}, 0
	}
	t0 := time.Now()
	h := req.Header
	if h == nil {
		h = http.Header{}
		req.Header = h
	}
	setHdr(h, HdrUDM, v.p.UDM)
	setHdr(h, HdrUDR, v.p.UDR)
	setHdr(h, HdrPCF, v.p.PCF)
	setHdr(h, HdrCHF, v.p.CHF)
	return v.p, v.ns + int64(time.Since(t0))
}

func setHdr(h http.Header, k, addr string) {
	if addr != "" {
		h[k] = hdrValue(addr)
	}
}

// GinKeyNs is the gin.Context key under which an NF stores the time it spent
// reading x-ty-* headers and storing the chain (lb_ns, plan 16.5 L3). The
// inbound logger reads it after c.Next(). Add to it, do not overwrite: a request
// may pass more than one LB step (UDM: middleware, then the SUCI handler).
const GinKeyNs = "lb_ns"

// Since is time.Since in nanoseconds, for the lb_* fields.
func Since(t0 time.Time) int64 { return int64(time.Since(t0)) }
