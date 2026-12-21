// Command n2gw is the N2 gateway between the gNBs and the AMF instances
// ([LB 1219], modify_plan/LB_plan_1219.md section 5; the design is in the
// package comment of internal/gw).
//
// Configuration, by environment variable:
//
//	N2GW_LISTEN    SCTP address the gNBs connect to      (default 0.0.0.0:38412)
//	N2GW_LOG_PATH  N2GW_log, plan 16.3                   (default /tmp/N2GW_log.txt)
//	LB_LOG_PATH    LB_log of the shared lb package (16.5) (default /tmp/LB_log.txt)
//
// The AMFs are not configured: the gateway connects to every AMF row
// (ngap_addr) of the instance table that the controller pushes to the agent on
// :7070 (POST /agent/v1/lbview, plan 10.2-10.3).
//
// Deploy it only with lb.enabled (plan section 9), as Deployment free5gc-n2gw
// so that the controller finds it (plan section 12). Give it GOMAXPROCS of at
// least the number of reader goroutines + 2 (P7: one per gNB, one per AMF).
package main

import (
	"log"
	"os"
	"os/signal"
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
	dialTimeout   = 3 * time.Second
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds | log.LUTC)
	log.SetPrefix("n2gw ")

	listen := os.Getenv(envListen)
	if listen == "" {
		listen = defaultListen
	}

	// :7070: the controller samples the gateway's CPU and pushes the instance
	// table here (lb.Current()).
	agent.Start(agent.Options{NF: "N2GW"})

	g := gw.New(gw.Config{
		LogPath: gw.LogPath(),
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
	log.Printf("listening for gNBs on %s; N2GW_log %s", listen, gw.LogPath())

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
