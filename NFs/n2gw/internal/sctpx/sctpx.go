// Package sctpx is the N2 gateway's own SCTP socket layer, a thin wrapper over
// golang.org/x/sys/unix ([LB 1219], modify_plan/LB_plan_1219.md 5.6 P3).
//
// Why not free5gc/sctp: its SCTPRead allocates a new 254-byte oob buffer on
// every read and cannot hand back the kernel receive time (kin, plan 16.1).
// Here every receiving goroutine reuses one msghdr, one iovec and one oob
// buffer, so a message costs no allocation.
//
// Sockets are one-to-one style (SOCK_STREAM), blocking, and every call is a raw
// system call on the calling goroutine: a reader blocked in recvmsg is woken by
// the kernel directly, without the Go netpoller (plan 5.6 P2, P7). Every socket
// gets SCTP_NODELAY (P9). The PPID of everything sent is fixed per socket with
// SCTP_DEFAULT_SEND_PARAM, so a send is a plain send(2) without control data.
//
// The Linux implementation is in sctpx_linux.go; elsewhere every call returns
// ErrUnsupported, which keeps the rest of the gateway buildable and testable on
// any OS.
package sctpx

import "errors"

// Msg describes one message returned by Recv.
type Msg struct {
	N    int    // bytes of the message written into the buffer
	PPID uint32 // as the kernel hands it over: compare with lb.PPIDNGAP / lb.PPIDGateway
	// KIn is the kernel's receive time of the message (SO_TIMESTAMPNS), unix ns;
	// 0 when the kernel attached none (plan 16.1: then kin is logged as 0).
	KIn          int64
	Notification bool // an SCTP notification, not data
	Down         bool // the notification says the association is gone
}

// Options are applied to every socket Listen accepts or Dial opens.
type Options struct {
	// PPID is the payload protocol identifier of every message sent, in the
	// byte order of the lb constants (plan section 17 C4): lb.PPIDNGAP towards
	// gNBs, lb.PPIDGateway towards AMFs.
	PPID uint32
	// Timestamps turns on SO_TIMESTAMPNS, which fills Msg.KIn.
	Timestamps bool
}

var (
	// ErrWouldBlock: TrySend found the send buffer full (EAGAIN).
	ErrWouldBlock = errors.New("sctpx: send buffer full")
	// ErrClosed: Close was called.
	ErrClosed = errors.New("sctpx: connection closed")
	// ErrTooBig: a message did not fit into the buffer given to Recv; the
	// message was read to its end and thrown away, the connection is fine.
	ErrTooBig = errors.New("sctpx: message larger than the receive buffer")
	// ErrUnsupported: not built for Linux.
	ErrUnsupported = errors.New("sctpx: SCTP sockets need linux")
)
