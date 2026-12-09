package forwarder

// [NLbatch 1207] One netlink sendmsg for all the rules of a PFCP request
// (modify_plan/UPF_allruleonenetlink_plan_1207.md).
//
// Between BeginBatch and EndBatch the batchable rule methods (Create*, UpdateFAR/
// QER/BAR, UpdatePDR, and the GetFAR of UpdateFAR's applyAction) build the same
// request go-gtp5gnl would build and queue it instead of calling gtp5gnl. The
// queue is sent by flushQueued as one sendmsg: the kernel's netlink_rcv_skb
// hands the messages to gtp5g one by one in order, and sends an ACK only for a
// message with NLM_F_ACK or one that failed. So NLM_F_ACK is kept on the last
// message only: on success the reply is that one ACK; a failing message k adds
// an error ACK with k's seq; a GET adds its data reply. All of them are queued
// on the socket before the sendmsg returns, the last ACK last.
//
// Every non-batchable method calls flushQueued first, so the kernel still sees
// the rules in call order. Only the PFCP main goroutine may use this state (it
// has no lock); the perio goroutine's psClient paths never touch it.
//
// [NLdirect 1207v2] (modify_plan/UPF_mainGdirectACK_plan_1207v2.md) The batch is
// sent on main G's own genl socket g.dc, which is never registered with the go-nl
// Mux, and recvBatch reads the replies on main G itself. Because gtp5g handles
// generic netlink inside the sendmsg, the replies are already queued when it
// returns, so the Mux path (64 KiB buffer + epoll ADD, the Mux goroutine reads
// and hands the reply over a channel, main G is woken and waits for a P, epoll
// DEL) only adds latency. Non-batchable methods still use g.client via the Mux.

import (
	stderrors "errors"
	"fmt"
	"runtime"
	"syscall"
	"time" // [NLdirect 1207v2]

	"github.com/khirono/go-genl"
	"github.com/khirono/go-nl"

	"github.com/free5gc/go-gtp5gnl"
	"github.com/free5gc/go-upf/internal/pfcplog"
	"github.com/free5gc/go-upf/internal/report"
)

const (
	nlBatchEnabled = true // [NLbatch 1207] false = one netlink call per rule (old path)
	nlBatchGetFAR  = true // [NLbatch 1207] false = applyAction's GetFAR stays a synchronous call

	nlDirectAck     = true        // [NLdirect 1207v2] false = batch replies via the go-nl Mux (1207 path)
	nlDirectTimeout = time.Second // [NLdirect 1207v2] SO_RCVTIMEO of main G's own netlink socket
)

type nlBatchItem struct {
	req   *nl.Request
	op    pfcplog.NlOp
	oid   gtp5gnl.OID
	isGet bool                         // expects a data reply (GET_FAR)
	done  func(rsp *nl.Msg, err error) // optional; runs after the batch, in queue order
	err   error                        // set by the reply handler
	rsp   *nl.Msg                      // data reply of a GET
}

type nlBatch struct {
	items []nlBatchItem
}

// BeginBatch: later batchable rule calls are queued and return nil at once.
func (g *Gtp5g) BeginBatch() {
	if nlBatchEnabled {
		g.batch = &nlBatch{}
	}
}

// EndBatch sends what is queued, waits for the reply, and leaves batch mode.
// Per-rule errors are logged by flushQueued; the joined errors are returned.
func (g *Gtp5g) EndBatch() error {
	if g.batch == nil {
		return nil
	}
	err := g.flushQueued()
	g.batch = nil
	return err
}

// ruleReq builds what gtp5gnl.{Create,Update,Get}XxxOID would send, without
// NLM_F_ACK (flushQueued sets it on the last message):
// NLM_F_REQUEST|flags, genl cmd, LINK + the rule ID, the SEID when the oid has
// one, then attrs. Same attributes and order as go-gtp5gnl v1.4.6.
func (g *Gtp5g) ruleReq(cmd uint8, flags int, id nl.Attr, seidType uint16, oid gtp5gnl.OID,
	attrs []nl.Attr,
) (*nl.Request, error) {
	req := nl.NewRequest(g.client.ID, flags)
	err := req.Append(genl.Header{Cmd: cmd})
	if err != nil {
		return nil, err
	}
	err = req.Append(nl.AttrList{
		{
			Type:  gtp5gnl.LINK,
			Value: nl.AttrU32(g.link.link.Index),
		},
		id,
	})
	if err != nil {
		return nil, err
	}
	if seid, ok := oid.SEID(); ok {
		err = req.Append(&nl.Attr{
			Type:  seidType,
			Value: nl.AttrU64(seid),
		})
		if err != nil {
			return nil, err
		}
	}
	err = req.Append(nl.AttrList(attrs))
	if err != nil {
		return nil, err
	}
	return req, nil
}

// queueRule queues one rule change; the method returns its result (nil, or an
// error from building the request).
func (g *Gtp5g) queueRule(op pfcplog.NlOp, cmd uint8, flags int, id nl.Attr, seidType uint16,
	oid gtp5gnl.OID, attrs []nl.Attr,
) error {
	req, err := g.ruleReq(cmd, flags, id, seidType, oid, attrs)
	if err != nil {
		return err
	}
	g.batch.items = append(g.batch.items, nlBatchItem{req: req, op: op, oid: oid})
	return nil
}

// flushQueued sends the queue as one sendmsg and waits for its reply; batch
// mode stays on. Returns the joined per-item errors (each one is also logged,
// or passed to the item's done callback).
func (g *Gtp5g) flushQueued() error {
	if g.batch == nil || len(g.batch.items) == 0 {
		return nil
	}
	items := g.batch.items
	g.batch.items = nil

	conn := g.nlc // [NLdirect 1207v2] 1207 path: g.client's socket, replies via the Mux
	if g.dc != nil {
		conn = g.dc // main G's own socket, replies read by recvBatch
	}

	var iovs []syscall.Iovec
	for i := range items {
		r := items[i].req
		// r.Commit(g.nlc.TakeSeq()) // [NLdirect 1207v2] original
		r.Commit(conn.TakeSeq())
		if i < len(items)-1 {
			r.Header.Flags &^= syscall.NLM_F_ACK
		} else {
			r.Header.Flags |= syscall.NLM_F_ACK
		}
		if r.Header.Len%4 != 0 { // netlink_rcv_skb steps by NLMSG_ALIGN(len); attrs are aligned already
			r.AppendBytes(make([]byte, 4-r.Header.Len%4))
		}
		iovs = append(iovs, r.Iovs...)
	}
	first, last := items[0].req.Header.Seq, items[len(items)-1].req.Header.Seq

	// _, werr := g.nlc.Writev(iovs) // [NLdirect 1207v2] original
	_, werr := conn.Writev(iovs) // the one sendmsg; nlLogConn stamps send_start/send_end
	runtime.KeepAlive(items)     // the iovecs point into the requests
	if werr == nil {
		ch := make(chan struct{})
		// [NLdirect 1207v2] original (1207 path, kept as the else branch below):
		// werr = g.mux.PushHandlerFunc(g.nlc, g.batchHandler(items, first, last, ch))
		// if werr == nil {
		// 	<-ch
		// }
		// g.mux.PopHandler(g.nlc)
		h := g.batchHandler(items, first, last, ch)
		if g.dc != nil {
			werr = g.recvBatch(h, ch) // [NLdirect 1207v2]
		} else { // 1207 path
			werr = g.mux.PushHandlerFunc(g.nlc, h)
			if werr == nil {
				<-ch
			}
			g.mux.PopHandler(g.nlc)
		}
	}

	var errs []error
	for i := range items {
		if werr != nil {
			items[i].err = werr
		}
		if items[i].err != nil {
			errs = append(errs, items[i].err)
		}
	}
	err := stderrors.Join(errs...)
	if pfcplog.NlEnabled { // before the callbacks: they may make netlink calls of their own
		pfcplog.NlAckGotN(pfcplog.OpBatch, err, len(items), len(errs))
	}

	for i := range items {
		it := &items[i]
		if it.done != nil {
			it.done(it.rsp, it.err)
		} else if it.err != nil {
			g.log.Errorf("netlink batch: %s oid=%v: %+v", nlOpName(it.op), it.oid, it.err)
		}
	}
	return err
}

// batchHandler takes the replies of one batch (seq first..last) from the Mux
// goroutine, or from recvBatch on main G ([NLdirect 1207v2]): error ACKs and GET
// data replies are stored on their item; the ACK of the last item ends the
// batch. The checks mirror go-nl's Client.Handler.
func (g *Gtp5g) batchHandler(items []nlBatchItem, first, last uint32, ch chan struct{}) func(*nl.Msg) bool {
	var done bool
	return func(msg *nl.Msg) bool {
		if done {
			return false
		}
		seq := msg.Header.Seq
		if seq < first || seq > last || msg.Header.Pid == 0 {
			return false
		}
		it := &items[seq-first]
		switch {
		case msg.Header.Type == syscall.NLMSG_ERROR:
			e, _, err := nl.DecodeMsgError(msg.Body)
			if err != nil {
				e = err
			}
			if e != nil {
				it.err = e
			}
			if seq == last {
				done = true
				close(ch)
			}
		case it.isGet && int(msg.Header.Type) == g.client.ID:
			it.rsp = msg
		default:
			return false
		}
		return true
	}
}

// [NLdirect 1207v2] recvBatch reads one batch's replies from g.dc on the calling
// (PFCP main) goroutine and hands each message to h, until h has seen the ACK
// of the last message and closed ch. gtp5g handles generic netlink inside the
// sendmsg, so the replies are already queued when this runs and the first
// recvfrom returns at once. g.dc has SO_RCVTIMEO = nlDirectTimeout: a reply that
// never comes ends the batch with EAGAIN instead of blocking main G for good.
// A late reply of such a batch is read by a later batch and dropped by its
// batchHandler (seq out of range).
func (g *Gtp5g) recvBatch(h func(*nl.Msg) bool, ch chan struct{}) error {
	for {
		n, err := g.dc.Read(g.dbuf)
		if err == syscall.EINTR { // with SO_RCVTIMEO set, a signal does not restart recvfrom
			continue
		}
		if err == syscall.EAGAIN {
			return fmt.Errorf("netlink batch recv: no reply within %v: %w", nlDirectTimeout, err)
		}
		if err != nil {
			return fmt.Errorf("netlink batch recv: %w", err)
		}
		if n >= len(g.dbuf) {
			return fmt.Errorf("netlink batch recv: reply fills the %d-byte buffer", len(g.dbuf))
		}
		b := make([]byte, n) // a GET reply's Body points into b after recvBatch returns
		copy(b, g.dbuf[:n])
		for off := 0; off+syscall.NLMSG_HDRLEN <= len(b); {
			// check Len first: nl.DecodeMsg slices b[16:Len] without checking it
			hdr, _, err := nl.DecodeHeader(b[off:])
			if err != nil {
				break
			}
			l := int(hdr.Len)
			if l < syscall.NLMSG_HDRLEN || l > len(b)-off {
				break // malformed: drop the rest of this datagram
			}
			msg, _, err := nl.DecodeMsg(b[off : off+l])
			if err != nil {
				break
			}
			h(msg)
			off += (l + syscall.NLMSG_ALIGNTO - 1) &^ (syscall.NLMSG_ALIGNTO - 1) // NLMSG_ALIGN, as netlink_rcv_skb steps
		}
		select {
		case <-ch:
			return nil
		default:
		}
	}
}

// applyActionQueue queues UpdateFAR's GetFAR ahead of the UpdateFAR itself; the
// kernel runs it first, so it reads the FAR as it was before this request.
// The rest of applyAction runs once the batch is back.
func (g *Gtp5g) applyActionQueue(lSeid uint64, farid int, action report.ApplyAction) {
	oid := gtp5gnl.OID{lSeid, uint64(farid)}
	req, err := g.ruleReq(gtp5gnl.CMD_GET_FAR, 0,
		nl.Attr{Type: gtp5gnl.FAR_ID, Value: nl.AttrU32(farid)}, gtp5gnl.FAR_SEID, oid, nil)
	if err != nil {
		g.applyActionDone(lSeid, action, nil, err)
		return
	}
	g.batch.items = append(g.batch.items, nlBatchItem{
		req:   req,
		op:    pfcplog.OpGetFAR,
		oid:   oid,
		isGet: true,
		done: func(rsp *nl.Msg, err error) {
			var far *gtp5gnl.FAR
			if err == nil {
				if rsp == nil {
					err = fmt.Errorf("nil FAR of oid(%v)", oid)
				} else {
					far, err = gtp5gnl.DecodeFAR(rsp.Body[genl.SizeofHeader:])
				}
			}
			g.applyActionDone(lSeid, action, far, err)
		},
	})
}

func nlOpName(op pfcplog.NlOp) string {
	switch op {
	case pfcplog.OpCreatePDR:
		return "CreatePDR"
	case pfcplog.OpUpdatePDR:
		return "UpdatePDR"
	case pfcplog.OpCreateFAR:
		return "CreateFAR"
	case pfcplog.OpUpdateFAR:
		return "UpdateFAR"
	case pfcplog.OpCreateQER:
		return "CreateQER"
	case pfcplog.OpUpdateQER:
		return "UpdateQER"
	case pfcplog.OpCreateURR:
		return "CreateURR"
	case pfcplog.OpCreateBAR:
		return "CreateBAR"
	case pfcplog.OpUpdateBAR:
		return "UpdateBAR"
	case pfcplog.OpGetFAR:
		return "GetFAR"
	}
	return fmt.Sprintf("op%d", op)
}
