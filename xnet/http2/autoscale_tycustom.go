// Copyright 2025 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// [AS 1216] Hooks for the in-process autoscaler agent (autoscaler/agent,
// modify_plan/Autoscaler_3cfg_1216.md). Unlike the timestamp instrumentation in
// instrument_client.go / instrument_server.go these do not depend on the access
// log being on: they are a handful of atomic adds per request.
//
// Client side: Transport.LockCounters, see transport.go (dialClientConn and
// writeRequest).

package http2

import (
	"sync"
	"sync/atomic"
)

var (
	inboundRequests atomic.Uint64
	inboundActive   atomic.Int64

	serverConnsMu sync.Mutex
	serverConns   = make(map[*serverConn]struct{})
)

// InboundRequests returns how many requests this process has received over
// HTTP/2 since it started. A request counts when it arrives, before its handler
// goroutine is created, so the number keeps growing when handlers are slow.
func InboundRequests() uint64 { return inboundRequests.Load() }

// InboundActive returns how many request handlers are running now.
func InboundActive() int64 { return inboundActive.Load() }

// GoAway asks the peer of every HTTP/2 connection this process serves to stop
// using it: requests already running finish, new ones go out on a new
// connection. The listener stays open.
//
// http.Server.Shutdown cannot do this here: the NFs serve h2c, whose connections
// are hijacked from the http.Server, so it neither tells them nor waits for them.
func GoAway() {
	serverConnsMu.Lock()
	defer serverConnsMu.Unlock()
	for sc := range serverConns {
		sc.startGracefulShutdown()
	}
}

func trackServerConn(sc *serverConn) {
	serverConnsMu.Lock()
	serverConns[sc] = struct{}{}
	serverConnsMu.Unlock()
}

func untrackServerConn(sc *serverConn) {
	serverConnsMu.Lock()
	delete(serverConns, sc)
	serverConnsMu.Unlock()
}
