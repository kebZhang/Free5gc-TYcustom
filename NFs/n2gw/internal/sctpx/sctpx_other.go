//go:build !linux

package sctpx

import "time"

// Conn is a stub outside Linux: every method fails with ErrUnsupported.
type Conn struct{}

// Listener is a stub outside Linux.
type Listener struct{}

func Listen(addr string, o Options) (*Listener, error) { return nil, ErrUnsupported }

func Dial(addr string, o Options, timeout time.Duration) (*Conn, error) {
	return nil, ErrUnsupported
}

func (l *Listener) Accept() (*Conn, error) { return nil, ErrUnsupported }
func (l *Listener) Close() error           { return ErrUnsupported }

func (c *Conn) Recv(b []byte) (Msg, error) { return Msg{}, ErrUnsupported }
func (c *Conn) Send(b []byte) error        { return ErrUnsupported }
func (c *Conn) TrySend(b []byte) error     { return ErrUnsupported }
func (c *Conn) Close() error               { return ErrUnsupported }
func (c *Conn) RemoteAddr() string         { return "" }
