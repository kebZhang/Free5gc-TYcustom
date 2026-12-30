//go:build linux

package sctpx

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// From <linux/sctp.h>; x/sys/unix has no SCTP socket options.
const (
	solSCTP              = unix.IPPROTO_SCTP // SOL_SCTP == IPPROTO_SCTP == 132
	sctpNodelay          = 3                 // SCTP_NODELAY
	sctpDefaultSendParam = 10                // SCTP_DEFAULT_SEND_PARAM
	sctpEvents           = 11                // SCTP_EVENTS
	sctpCmsgSndrcv       = 1                 // SCTP_SNDRCV: cmsg type carrying struct sctp_sndrcvinfo
	sizeofSndrcvinfo     = 32                // struct sctp_sndrcvinfo
	sndrcvPPIDOffset     = 8                 // sinfo_ppid, after stream, ssn, flags (u16 each) + padding

	msgNotification = 0x8000 // MSG_NOTIFICATION in msg_flags

	snAssocChange   = 0x8001 // SCTP_ASSOC_CHANGE
	snShutdownEvent = 0x8005 // SCTP_SHUTDOWN_EVENT

	assocCommLost     = 1 // SCTP_COMM_LOST
	assocShutdownComp = 3 // SCTP_SHUTDOWN_COMP
	assocCantStart    = 4 // SCTP_CANT_STR_ASSOC
)

// sendTimeout bounds one blocking sendmsg (SO_SNDTIMEO). A blocking Send that
// runs into it just tries again unless the connection was closed meanwhile, so
// no goroutine can stay stuck on a dead association forever.
const sendTimeout = time.Second

// listenBacklog is how many associations may wait for Accept. When it is full the
// kernel refuses the next one (ABORT), and PacketRusher exits on the first refused
// gNB: with 128 about 200-300 of 1000 gNBs got in, because every gNB also opens an
// association to each AMF and Accept falls behind while they start. The kernel
// lowers it to net.core.somaxconn (4096 by default). [N2 backlog 1230]
const listenBacklog = 4096

// oobWords sizes the reused control buffer: SCM_TIMESTAMPNS (32 B) plus
// SCTP_SNDRCV (48 B) need 80 B; 256 B leaves room. Kept as uint64 so that the
// cmsghdr casts below are aligned.
const oobWords = 32

// Conn is one SCTP association.
//
// Recv must only be called by one goroutine at a time (it reuses the msghdr).
// Send and TrySend may be called from any number of goroutines at once without a
// lock: each is one send(2), SCTP delivers each as one whole message, and the
// kernel serialises them on the socket (plan 5.6 P4).
type Conn struct {
	fd   int
	peer string

	// state counts the system calls in progress on fd (in units of refOne) and
	// carries closedBit. The fd is closed by whoever drops the last reference
	// after Close, so it is never closed under a running call and its number
	// can never be reused by another socket while a call may still use it.
	state    atomic.Int64
	fdClosed atomic.Bool

	// Receive side, owned by the single reader.
	msg     unix.Msghdr
	iov     unix.Iovec
	oob     [oobWords]uint64
	discard []byte // allocated the first time a message is too big
}

const (
	closedBit int64 = 1
	refOne    int64 = 2
)

func (c *Conn) acquire() bool {
	for {
		s := c.state.Load()
		if s&closedBit != 0 {
			return false
		}
		if c.state.CompareAndSwap(s, s+refOne) {
			return true
		}
	}
}

func (c *Conn) release() {
	if c.state.Add(-refOne) == closedBit {
		c.closeFD()
	}
}

func (c *Conn) closeFD() {
	if c.fdClosed.CompareAndSwap(false, true) {
		_ = unix.Close(c.fd)
	}
}

// Close shuts the association down and wakes a goroutine blocked in Recv (it
// returns io.EOF or ErrClosed). The fd itself is closed once no call uses it.
func (c *Conn) Close() error {
	for {
		s := c.state.Load()
		if s&closedBit != 0 {
			return nil
		}
		// Hold a reference across shutdown so the fd cannot be closed under it.
		if c.state.CompareAndSwap(s, (s+refOne)|closedBit) {
			break
		}
	}
	_ = unix.Shutdown(c.fd, unix.SHUT_RDWR)
	c.release()
	return nil
}

// RemoteAddr is the peer's address as seen at accept/connect time.
func (c *Conn) RemoteAddr() string { return c.peer }

// Send sends b as one message and blocks while the send buffer is full.
func (c *Conn) Send(b []byte) error { return c.send(b, unix.MSG_NOSIGNAL) }

// TrySend sends b as one message, or returns ErrWouldBlock at once when the send
// buffer is full (MSG_DONTWAIT, plan 5.6 P8).
func (c *Conn) TrySend(b []byte) error {
	return c.send(b, unix.MSG_NOSIGNAL|unix.MSG_DONTWAIT)
}

func (c *Conn) send(b []byte, flags int) error {
	if len(b) == 0 {
		return nil
	}
	if !c.acquire() {
		return ErrClosed
	}
	defer c.release()
	for {
		// send(2) on a connected one-to-one socket; the PPID comes from
		// SCTP_DEFAULT_SEND_PARAM. An SCTP send queues the whole message or
		// nothing.
		_, _, e := unix.Syscall6(unix.SYS_SENDTO, uintptr(c.fd), uintptr(unsafe.Pointer(&b[0])),
			uintptr(len(b)), uintptr(flags), 0, 0)
		switch e {
		case 0:
			return nil
		case unix.EINTR:
			continue
		case unix.EAGAIN:
			if flags&unix.MSG_DONTWAIT != 0 {
				return ErrWouldBlock
			}
			if c.state.Load()&closedBit != 0 {
				return ErrClosed
			}
			continue // SO_SNDTIMEO expired on a blocking send: keep waiting
		default:
			return e
		}
	}
}

// Recv blocks until a message (or a notification) arrives and copies it into b.
// A message longer than b is read to its end, thrown away, and reported as
// ErrTooBig. io.EOF: the peer closed the association.
func (c *Conn) Recv(b []byte) (Msg, error) {
	if len(b) == 0 {
		return Msg{}, ErrTooBig
	}
	if !c.acquire() {
		return Msg{}, ErrClosed
	}
	defer c.release()

	var m Msg
	total := 0
	for part := 0; ; part++ {
		if total == len(b) { // the buffer is full and the message goes on
			return Msg{}, c.skipRest()
		}
		n, flags, err := c.recvmsg(b[total:])
		if err != nil {
			return Msg{}, err
		}
		if n == 0 {
			if c.state.Load()&closedBit != 0 {
				return Msg{}, ErrClosed
			}
			return Msg{}, io.EOF
		}
		if part == 0 {
			c.parseCmsgs(&m)
		}
		total += n
		if flags&msgNotification != 0 {
			m.Notification = true
		}
		if flags&unix.MSG_EOR != 0 {
			break
		}
	}
	m.N = total
	if m.Notification {
		m.Down = notificationDown(b[:total])
	}
	return m, nil
}

// recvmsg is one recvmsg(2) into p with the reused msghdr.
func (c *Conn) recvmsg(p []byte) (n int, flags int32, err error) {
	c.iov.Base = &p[0]
	c.iov.SetLen(len(p))
	c.msg.Iov = &c.iov
	c.msg.SetIovlen(1)
	c.msg.Control = (*byte)(unsafe.Pointer(&c.oob[0]))
	c.msg.SetControllen(len(c.oob) * 8)
	c.msg.Flags = 0
	for {
		r, _, e := unix.Syscall(unix.SYS_RECVMSG, uintptr(c.fd), uintptr(unsafe.Pointer(&c.msg)), 0)
		if e == unix.EINTR {
			continue
		}
		if e != 0 {
			return 0, 0, e
		}
		return int(r), c.msg.Flags, nil
	}
}

func (c *Conn) skipRest() error {
	if c.discard == nil {
		c.discard = make([]byte, 64<<10)
	}
	for {
		n, flags, err := c.recvmsg(c.discard)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.EOF
		}
		if flags&unix.MSG_EOR != 0 {
			return ErrTooBig
		}
	}
}

// parseCmsgs reads the kernel receive time and the PPID out of the control data
// of the last recvmsg, without allocating.
func (c *Conn) parseCmsgs(m *Msg) {
	oob := unsafe.Slice((*byte)(unsafe.Pointer(&c.oob[0])), len(c.oob)*8)
	end := int(c.msg.Controllen)
	if end > len(oob) {
		end = len(oob)
	}
	hdrLen := unix.CmsgLen(0)
	for off := 0; off+hdrLen <= end; {
		h := (*unix.Cmsghdr)(unsafe.Pointer(&oob[off]))
		l := int(h.Len)
		if l < hdrLen || off+l > end {
			return
		}
		data := oob[off+hdrLen : off+l]
		switch {
		case h.Level == unix.SOL_SOCKET && h.Type == unix.SCM_TIMESTAMPNS && len(data) >= 16:
			sec := int64(binary.NativeEndian.Uint64(data[0:8]))
			nsec := int64(binary.NativeEndian.Uint64(data[8:16]))
			m.KIn = sec*1e9 + nsec
		case h.Level == solSCTP && h.Type == sctpCmsgSndrcv && len(data) >= sndrcvPPIDOffset+4:
			// The kernel hands sinfo_ppid over exactly as it is on the wire, so
			// reading it in native order gives the lb constants' value.
			m.PPID = binary.NativeEndian.Uint32(data[sndrcvPPIDOffset:])
		}
		off += unix.CmsgSpace(l - hdrLen)
	}
}

// notificationDown: the notification means the association is gone.
func notificationDown(b []byte) bool {
	if len(b) < 2 {
		return false
	}
	switch binary.NativeEndian.Uint16(b[0:2]) {
	case snShutdownEvent:
		return true
	case snAssocChange:
		if len(b) < 10 {
			return false
		}
		switch binary.NativeEndian.Uint16(b[8:10]) { // sac_state
		case assocCommLost, assocShutdownComp, assocCantStart:
			return true
		}
	}
	return false
}

// ---- setup -----------------------------------------------------------------

// Listener accepts gNB associations.
type Listener struct {
	fd   int
	opts Options
}

// Listen opens a listening one-to-one SCTP socket on addr ("0.0.0.0:38412").
func Listen(addr string, o Options) (*Listener, error) {
	sa, family, err := sockaddr(addr)
	if err != nil {
		return nil, err
	}
	fd, err := unix.Socket(family, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_SCTP)
	if err != nil {
		return nil, fmt.Errorf("sctp socket: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("SO_REUSEADDR: %w", err)
	}
	// Also set here, before any association exists: SO_TIMESTAMPNS on any socket
	// turns on receive timestamping for packets arriving from now on, so the
	// first messages of an accepted association carry kin too.
	if err := setCommon(fd, o); err != nil {
		unix.Close(fd)
		return nil, err
	}
	if err := unix.Bind(fd, sa); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("bind %s: %w", addr, err)
	}
	if err := unix.Listen(fd, listenBacklog); err != nil { // [N2 backlog 1230] was 128
		unix.Close(fd)
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}
	return &Listener{fd: fd, opts: o}, nil
}

// Accept waits for the next association.
func (l *Listener) Accept() (*Conn, error) {
	for {
		nfd, sa, err := unix.Accept4(l.fd, unix.SOCK_CLOEXEC)
		switch err {
		case nil:
		case unix.EINTR, unix.ECONNABORTED:
			continue
		default:
			return nil, fmt.Errorf("accept: %w", err)
		}
		// The options are inherited from the listener on Linux; set them again
		// so that nothing depends on that.
		if err := setCommon(nfd, l.opts); err != nil {
			unix.Close(nfd)
			return nil, err
		}
		if err := setConnected(nfd, l.opts); err != nil {
			unix.Close(nfd)
			return nil, err
		}
		return &Conn{fd: nfd, peer: sockaddrString(sa)}, nil
	}
}

// Close closes the listening socket.
func (l *Listener) Close() error { return unix.Close(l.fd) }

// Dial connects to addr ("10.244.1.7:38412"), giving up after timeout.
func Dial(addr string, o Options, timeout time.Duration) (*Conn, error) {
	sa, family, err := sockaddr(addr)
	if err != nil {
		return nil, err
	}
	fd, err := unix.Socket(family, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, unix.IPPROTO_SCTP)
	if err != nil {
		return nil, fmt.Errorf("sctp socket: %w", err)
	}
	if err := setCommon(fd, o); err != nil {
		unix.Close(fd)
		return nil, err
	}
	// A blocking SCTP connect honours SO_SNDTIMEO; setConnected puts it back to
	// sendTimeout afterwards.
	tv := unix.NsecToTimeval(int64(timeout))
	if err := unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_SNDTIMEO, &tv); err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("SO_SNDTIMEO: %w", err)
	}
	for {
		err = unix.Connect(fd, sa)
		if err != unix.EINTR {
			break
		}
	}
	if err != nil {
		unix.Close(fd)
		return nil, fmt.Errorf("connect %s: %w", addr, err)
	}
	if err := setConnected(fd, o); err != nil {
		unix.Close(fd)
		return nil, err
	}
	return &Conn{fd: fd, peer: addr}, nil
}

// setCommon: options every socket gets before it carries data.
func setCommon(fd int, o Options) error {
	// P9: no Nagle-style bundling; Linux SCTP has it on by default.
	if err := unix.SetsockoptInt(fd, solSCTP, sctpNodelay, 1); err != nil {
		return fmt.Errorf("SCTP_NODELAY: %w", err)
	}
	// struct sctp_event_subscribe, first 8 fields: data_io (needed for the
	// SCTP_SNDRCV cmsg with the PPID), association, address, send_failure,
	// peer_error, shutdown, partial_delivery, adaptation_layer. The kernel takes
	// a prefix of the struct.
	ev := []byte{1, 1, 0, 0, 0, 1, 0, 0}
	if err := setsockoptBytes(fd, solSCTP, sctpEvents, ev); err != nil {
		return fmt.Errorf("SCTP_EVENTS: %w", err)
	}
	if o.Timestamps {
		if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_TIMESTAMPNS, 1); err != nil {
			return fmt.Errorf("SO_TIMESTAMPNS: %w", err)
		}
	}
	return nil
}

// setConnected: options of an established association.
func setConnected(fd int, o Options) error {
	// struct sctp_sndrcvinfo with only sinfo_ppid set: stream 0, default
	// flags. On a one-to-one socket assoc_id 0 means its association. The
	// value is copied as is, the kernel does not byte-swap it (section 17 C4).
	var info [sizeofSndrcvinfo]byte
	binary.NativeEndian.PutUint32(info[sndrcvPPIDOffset:], o.PPID)
	if err := setsockoptBytes(fd, solSCTP, sctpDefaultSendParam, info[:]); err != nil {
		return fmt.Errorf("SCTP_DEFAULT_SEND_PARAM: %w", err)
	}
	tv := unix.NsecToTimeval(int64(sendTimeout))
	if err := unix.SetsockoptTimeval(fd, unix.SOL_SOCKET, unix.SO_SNDTIMEO, &tv); err != nil {
		return fmt.Errorf("SO_SNDTIMEO: %w", err)
	}
	return nil
}

func setsockoptBytes(fd, level, opt int, b []byte) error {
	_, _, e := unix.Syscall6(unix.SYS_SETSOCKOPT, uintptr(fd), uintptr(level), uintptr(opt),
		uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), 0)
	if e != 0 {
		return e
	}
	return nil
}

func sockaddr(addr string) (unix.Sockaddr, int, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, 0, err
	}
	p, err := strconv.Atoi(port)
	if err != nil || p <= 0 || p > 65535 {
		return nil, 0, fmt.Errorf("bad port in %q", addr)
	}
	ip := net.ParseIP(host)
	if host == "" {
		ip = net.IPv4zero
	}
	if ip == nil {
		return nil, 0, fmt.Errorf("%q: need an IP address", addr)
	}
	if ip4 := ip.To4(); ip4 != nil {
		sa := &unix.SockaddrInet4{Port: p}
		copy(sa.Addr[:], ip4)
		return sa, unix.AF_INET, nil
	}
	sa := &unix.SockaddrInet6{Port: p}
	copy(sa.Addr[:], ip.To16())
	return sa, unix.AF_INET6, nil
}

func sockaddrString(sa unix.Sockaddr) string {
	switch a := sa.(type) {
	case *unix.SockaddrInet4:
		return net.JoinHostPort(net.IP(a.Addr[:]).String(), strconv.Itoa(a.Port))
	case *unix.SockaddrInet6:
		return net.JoinHostPort(net.IP(a.Addr[:]).String(), strconv.Itoa(a.Port))
	}
	return "?"
}
