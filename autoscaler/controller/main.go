// Command controller is the central part of the autoscaler. Every 100 ms it reads
// the agents inside the NFs, decides about HTTP connections, GOMAXPROCS and the
// number of instances, and carries the decisions out.
// See modify_plan/Autoscaler_3cfg_1216.md, sections 3.1 and 5.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

func main() {
	cfgPath := flag.String("config", "/etc/autoscaler/autoscaler.yaml", "config file")
	namespace := flag.String("namespace", "free5gc", "namespace of the NFs")
	listen := flag.String("listen", "127.0.0.1:7071", "address for GET /status, POST /reset and POST /gctuner/reset, only meant for this pod")
	check := flag.Bool("check", false, "only check the config file and the table, then exit")
	flag.Parse()

	cfg, table, err := loadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if *check {
		log.Print("config ok")
		return
	}
	cfg.fitToNode(table, runtime.NumCPU()) // the NFs run on the same node
	// [GCT 1218] The node's memory, for the gctuner budgets; the NFs run on this node too.
	memTotal, err := readMemTotal("/proc/meminfo")
	if err != nil && cfg.GCTuner.Enabled {
		log.Fatalf("gctuner: %v", err)
	}
	rc, err := rest.InClusterConfig()
	if err != nil {
		log.Fatalf("kubernetes: %v", err)
	}
	api, err := kubernetes.NewForConfig(rc)
	if err != nil {
		log.Fatalf("kubernetes: %v", err)
	}
	decisions, err := openJSONLog(filepath.Join(cfg.Log.Dir, "autoscaler_decisions.txt"))
	if err != nil {
		log.Fatal(err)
	}
	samples, err := openJSONLog(filepath.Join(cfg.Log.Dir, "autoscaler_samples.txt"))
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c := newController(cfg, table, &kube{api: api, ns: *namespace}, decisions, samples)
	c.gc.memTotal = memTotal
	mux := http.NewServeMux()
	mux.HandleFunc("POST /reset", c.serveReset)
	mux.HandleFunc("GET /status", c.serveStatus)          // [LB 1221] apply_config.sh, reset_autoscaler.sh
	mux.HandleFunc("POST /gctuner/reset", c.serveGCReset) // [GCT 1218] ~/force_gctuner_gc_1218.sh
	go func() { log.Fatal(http.ListenAndServe(*listen, mux)) }()

	log.Printf("started: mode=%s, window %d ms, gctuner=%v (node memory %d MiB, NF budgets %d MiB), lb=%v, logs in %s",
		cfg.Mode, cfg.Sampling.IntervalMs, cfg.GCTuner.Enabled, memTotal>>20, cfg.GCTuner.Total(memTotal)>>20, cfg.LB.Enabled, cfg.Log.Dir)
	if cfg.LB.Enabled { // [LB 1219]
		log.Printf("lb: instance table every %d ms to every NF and the gateway; new UEs by %s; instance.initial %v; scale-in deletes a pod %gs after marking it retiring",
			cfg.LB.PushIntervalMs, cfg.LB.Pick, cfg.Instance.Initial, cfg.LB.DrainTimeoutS)
	}
	c.run(ctx)
	decisions.flush()
	samples.flush()
	log.Print("stopped")
}
