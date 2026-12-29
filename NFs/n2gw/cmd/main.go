// Command n2gw is the N2 gateway between the gNBs and the AMF instances
// ([LB 1219], modify_plan/LB_plan_1219.md section 5; the design is in the
// package comment of internal/gw).
//
// Configuration, by environment variable:
//
//	N2GW_LISTEN    SCTP address the gNBs connect to      (default 0.0.0.0:38412)
//	N2GW_LOG_PATH  N2GW_log, plan 16.3                   (default /tmp/N2GW_log.txt)
//	LB_LOG_PATH    LB_log of the shared lb package (16.5) (default /tmp/LB_log.txt)
//	N2GW_CONNS_PER_AMF  [N2 conns 1229] associations to each AMF (plan 20):
//	               0 = one per gNB (default), N = N shared by all gNBs
//
// The AMFs are not configured: the gateway connects to every AMF row
// (ngap_addr) of the instance table that the controller pushes to the agent on
// :7070 (POST /agent/v1/lbview, plan 10.2-10.3).
//
// Deploy it only with lb.enabled (plan section 9), as Deployment free5gc-n2gw
// so that the controller finds it (plan section 12). Leave its GOMAXPROCS at all
// CPUs of the node: [N2 conns 1229] every reader goroutine (one per association,
// 3000 with 1000 gNBs and 2 AMFs) blocks in recvmsg on its own thread. Go stops a
// process at 10000 threads: with 1000 gNBs that is 8 AMFs.
package main

import (
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"tycustom.local/autoscaler/agent"
	"tycustom.local/autoscaler/agent/lb"
	"tycustom.local/n2gw/internal/gw"
	"tycustom.local/n2gw/internal/sctpx"
)

const (
	envListen     = "N2GW_LISTEN"
	defaultListen = "0.0.0.0:38412"
	envConns      = "N2GW_CONNS_PER_AMF" // [N2 conns 1229]
	dialTimeout   = 3 * time.Second
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds | log.LUTC)
	log.SetPrefix("n2gw ")

	listen := os.Getenv(envListen)
	if listen == "" {
		listen = defaultListen
	}
	conns := 0
	if s := os.Getenv(envConns); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 0 {
			log.Fatalf("%s=%q: want 0 (one association per gNB) or how many to share", envConns, s)
		}
		conns = n
	}

	// :7070: the controller samples the gateway's CPU and pushes the instance
	// table here (lb.Current()).
	agent.Start(agent.Options{NF: "N2GW"})

	g := gw.New(gw.Config{
		LogPath:     gw.LogPath(),
		ConnsPerAMF: conns,
		Dial: func(addr string) (gw.Conn, error) {
			c, err := sctpx.Dial(addr, sctpx.Options{PPID: lb.PPIDGateway, Timestamps: gw.LogEnabled}, dialTimeout)
			if err != nil {
				return nil, err
			}
			return c, nil
		},
	})

	ln, err := sctpx.Listen(listen, sctpx.Options{PPID: lb.PPIDNGAP, Timestamps: gw.LogEnabled})
	if err != nil {
		log.Fatalf("listen %s: %v", listen, err)
	}
	g.Start()
	log.Printf("listening for gNBs on %s; N2GW_log %s; associations per AMF %d (0 = one per gNB)", listen, gw.LogPath(), conns)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		s := <-sig
		log.Printf("%v: flushing N2GW_log and exiting", s)
		g.Close()
		os.Exit(0)
	}()

	err = g.Serve(func() (gw.Conn, error) {
		c, err := ln.Accept()
		if err != nil {
			return nil, err
		}
		return c, nil
	})
	g.Close()
	log.Fatalf("accept on %s: %v", listen, err)
}
