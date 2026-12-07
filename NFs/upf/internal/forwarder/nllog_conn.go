package forwarder

// [NLlog 1207] nlLogConn wraps the forwarder's main netlink socket (g.conn) so
// that the PFCP_log rx line can carry send_start/send_end of every netlink call
// (see internal/pfcplog/nl.go). go-nl's Client.Do calls TakeSeq and then Writev
// -- the one sendmsg that carries a rule into the kernel -- on its Conner; the
// Mux reads the ACK through the same value, and Fd, Close, Read and Write are
// inherited from *nl.Conn unchanged. go-nl and go-gtp5gnl are not modified:
// nl.NewClient takes the nl.Conner interface.
//
// Only the PFCP main goroutine may make calls on g.client while this wrapper is
// installed: the pfcplog state it writes has no lock. The perio goroutine uses
// g.psClient (its own, unwrapped conn) and buffnetlink keeps the plain client it
// was given before the wrapper was installed.

import (
	"syscall"

	"github.com/khirono/go-nl"

	"github.com/free5gc/go-upf/internal/pfcplog"
)

type nlLogConn struct{ *nl.Conn }

func (c *nlLogConn) TakeSeq() int {
	seq := c.Conn.TakeSeq()
	pfcplog.NlSeq(seq)
	return seq
}

func (c *nlLogConn) Writev(iovs []syscall.Iovec) (int, error) {
	pfcplog.NlSendStart()
	n, err := c.Conn.Writev(iovs)
	pfcplog.NlSendEnd()
	return n, err
}
