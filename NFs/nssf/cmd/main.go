package main

import (
	"context"
	"net/http"         // [ON 1120] pprof listener on :6060 only, see main()
	_ "net/http/pprof" // [ON 1120] registers /debug/pprof handlers on the default mux
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"

	"github.com/urfave/cli/v2"
	"golang.org/x/net/http2" // [AS 1216] the local fork, see agent.Start in main()

	"github.com/free5gc/nssf/internal/accesslog" // [profON 1122] for RegisterSchedStat, see main()
	"github.com/free5gc/nssf/internal/logger"
	"github.com/free5gc/nssf/pkg/factory"
	"github.com/free5gc/nssf/pkg/service"
	logger_util "github.com/free5gc/util/logger"
	"github.com/free5gc/util/version"
	"tycustom.local/autoscaler/agent" // [AS 1216]
)

var NSSF *service.NssfApp

func main() {
	// TYcustom: heap-allocation sampling.
	// [profON 1122] Back on (was [OFF 1026]): the line below is commented out,
	// so the runtime keeps its default MemProfileRate (one sample per 512 KiB
	// allocated) and /debug/pprof/allocs and heap have samples again. Runs with
	// and without it are not directly comparable: it changes the GC count. To
	// turn it off again, uncomment the line; keep it first in main, as the
	// runtime docs ask.
	// runtime.MemProfileRate = 0

	defer func() {
		if p := recover(); p != nil {
			// Print stack for panic to log. Fatalf() will let program exit.
			logger.MainLog.Fatalf("panic: %v\n%s", p, string(debug.Stack()))
		}
	}()

	// --- Lock-contention + scheduler profiling (TYcustom) ---
	// [profON 1122] Added, same three lines as amf/ausf/pcf/udm/udr, so that
	// trace_cpu_sche_block_mutex_allNF_gctrace_allocM.sh collects block, mutex
	// and schedstat from this NF. block/mutex are cumulative since process
	// start; only the PRE/AFTER difference is meaningful. To turn it off again:
	// comment out the three code lines below and the accesslog import marked
	// [profON 1122], and uncomment runtime.MemProfileRate = 0 at the top of main.
	runtime.SetMutexProfileFraction(5) // sample ~1/5 of mutex contention events
	runtime.SetBlockProfileRate(10000) // sample a blocking event ~every 10us blocked
	accesslog.RegisterSchedStat()      // must precede the ListenAndServe below

	// --- pprof on :6060 (TYcustom, noGC experiment) ---
	// [ON 1120] Turned back on (was [OFF 1026]). Serving the endpoints turns on
	// no sampling by itself; the sampling is the mutex/block rates above and
	// MemProfileRate at the top of main, all on since [profON 1122]. To turn
	// the listener off again: comment out the block below and the two imports
	// marked [ON 1120].
	//
	// Same listener as amf/ausf/pcf/udm/udr. GoRuntime_NoGC_Readme.md runs every
	// NF with GOGC=off and collects it by hand between runs through
	// GET :6060/debug/pprof/heap?gc=1 (force_gc_allNF.sh), which needs this port.
	go func() {
		if err := http.ListenAndServe("0.0.0.0:6060", nil); err != nil {
			logger.MainLog.Warnf("pprof server on :6060 exited: %v", err)
		}
	}()

	// [AS 1216] Autoscaler agent: counters and commands on :7070, kept apart from
	// the :6060 above. Off switch: agent.Enabled in autoscaler/agent/agent.go.
	agent.Start(agent.Options{
		NF:              "NSSF",
		InboundRequests: http2.InboundRequests,
		InboundActive:   http2.InboundActive,
		GoAway:          http2.GoAway,
	})

	app := cli.NewApp()
	app.Name = "nssf"
	app.Usage = "5G Network Slice Selection Function (NSSF)"
	app.Action = action
	app.Flags = []cli.Flag{
		&cli.StringFlag{
			Name:    "config",
			Aliases: []string{"c"},
			Usage:   "Load configuration from `FILE`",
		},
		&cli.StringSliceFlag{
			Name:    "log",
			Aliases: []string{"l"},
			Usage:   "Output NF log to `FILE`",
		},
	}
	if err := app.Run(os.Args); err != nil {
		logger.MainLog.Errorf("NSSF Run Error: %v\n", err)
	}
}

func action(cliCtx *cli.Context) error {
	tlsKeyLogPath, err := initLogFile(cliCtx.StringSlice("log"))
	if err != nil {
		return err
	}

	logger.MainLog.Infoln("NSSF version: ", version.GetVersion())
	cfg, err := factory.ReadConfig(cliCtx.String("config"))
	if err != nil {
		return err
	}
	factory.NssfConfig = cfg

	ctx, cancel := context.WithCancel(context.Background())
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-sigCh  // Wait for interrupt signal to gracefully shutdown
		cancel() // Notify each goroutine and wait them stopped
	}()

	nssf, err := service.NewApp(ctx, cfg, tlsKeyLogPath)
	if err != nil {
		return err
	}
	NSSF = nssf

	nssf.Start()

	return nil
}

func initLogFile(logNfPath []string) (string, error) {
	logTlsKeyPath := ""

	for _, path := range logNfPath {
		if err := logger_util.LogFileHook(logger.Log, path); err != nil {
			return "", err
		}

		if logTlsKeyPath != "" {
			continue
		}
		nfDir, _ := filepath.Split(path)
		tmpDir := filepath.Join(nfDir, "key")
		if err := os.MkdirAll(tmpDir, 0o775); err != nil {
			logger.InitLog.Errorf("Make directory %s failed: %+v", tmpDir, err)
			return "", err
		}
		_, name := filepath.Split(factory.NssfDefaultTLSKeyLogPath)
		logTlsKeyPath = filepath.Join(tmpDir, name)
	}

	return logTlsKeyPath, nil
}
