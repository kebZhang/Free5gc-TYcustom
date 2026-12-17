package agent

import (
	"sync"
	"sync/atomic"
)

// MaxConns is the size of the connection pool accesslog/httptransport.go builds
// at start-up. An unused slot never dials, so a large pool costs nothing. The
// working limit (8) is http_conn.max in the config file.
const MaxConns = 16

// Peer is one target NF, identified by the "host:port" its requests are sent to.
type Peer struct {
	active atomic.Int32  // connection slots in use
	cursor atomic.Uint64 // round-robin position

	waitNs atomic.Int64 // total time requests waited for a connection's send lock
	reqs   atomic.Int64 // requests that got the lock
}

var (
	peers        sync.Map // "host:port" -> *Peer
	defaultConns atomic.Int32
)

func init() { defaultConns.Store(1) }

// PeerFor returns the target with this "host:port", creating it on first use.
func PeerFor(hostport string) *Peer {
	if p, ok := peers.Load(hostport); ok {
		return p.(*Peer)
	}
	p := &Peer{}
	p.active.Store(defaultConns.Load())
	actual, _ := peers.LoadOrStore(hostport, p)
	return actual.(*Peer)
}

// NextSlot deals requests round-robin over the slots in use: 0, 1, ..., active-1.
func (p *Peer) NextSlot() int {
	return int((p.cursor.Add(1) - 1) % uint64(p.active.Load()))
}

// LockCounters is what the HTTP/2 transport asks for once per new connection
// (http2.Transport.LockCounters); from then on the connection adds to them
// directly, as long as on is true (see Collecting).
func LockCounters(hostport string) (on *atomic.Bool, waitNs, reqs *atomic.Int64) {
	p := PeerFor(hostport)
	return &collecting, &p.waitNs, &p.reqs
}

type peerMetrics struct {
	Conns      int32 `json:"conns"`
	ReqCount   int64 `json:"req_count"`
	WaitlockNs int64 `json:"waitlock_ns"`
}

func peerSnapshot() map[string]peerMetrics {
	m := map[string]peerMetrics{}
	peers.Range(func(k, v any) bool {
		p := v.(*Peer)
		m[k.(string)] = peerMetrics{Conns: p.active.Load(), ReqCount: p.reqs.Load(), WaitlockNs: p.waitNs.Load()}
		return true
	})
	return m
}
