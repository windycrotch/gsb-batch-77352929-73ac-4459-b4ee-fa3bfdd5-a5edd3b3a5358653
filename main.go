package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/esrrhs/gohome/common"
	"github.com/esrrhs/gohome/loggo"
	"github.com/esrrhs/socksserver/internal/sockd"
)

var (
	version   = "0.3"
	buildDate = "unknown"
)

func main() {
	defer common.CrashLog()

	listen := flag.String("l", "", "listen addr")
	nolog := flag.Int("nolog", 0, "write log file")
	noprint := flag.Int("noprint", 0, "print stdout")
	loglevel := flag.String("loglevel", "info", "log level")
	user := flag.String("u", "", "username")
	password := flag.String("p", "", "password")
	drainTimeout := flag.Duration("drain-timeout", sockd.DefaultDrainTimeout,
		"maximum time to wait for authenticated sessions to finish after a stop signal before force-closing them")
	// -drain is a short alias kept for compatibility with earlier deployments.
	flag.DurationVar(drainTimeout, "drain", sockd.DefaultDrainTimeout, "alias of -drain-timeout")
	showVersion := flag.Bool("v", false, "show version")

	flag.Parse()

	if *showVersion {
		fmt.Printf("socksserver %s (built %s)\n", version, buildDate)
		return
	}

	if *listen == "" {
		flag.Usage()
		return
	}

	level := loggo.LEVEL_INFO
	if loggo.NameToLevel(*loglevel) >= 0 {
		level = loggo.NameToLevel(*loglevel)
	}
	loggo.Ini(loggo.Config{
		Level:     level,
		Prefix:    "socksserver",
		MaxDay:    3,
		NoLogFile: *nolog > 0,
		NoPrint:   *noprint > 0,
	})
	loggo.Info("socksserver %s starting...", version)

	tcpaddr, err := net.ResolveTCPAddr("tcp", *listen)
	if err != nil {
		loggo.Error("listen fail %s", err)
		return
	}

	tcplistenConn, err := net.ListenTCP("tcp", tcpaddr)
	if err != nil {
		loggo.Error("Error listening for tcp packets: %s", err)
		return
	}
	loggo.Info("listen ok %s (drain timeout=%s, auth=%v)", tcpaddr.String(), *drainTimeout, *user != "" || *password != "")

	srv := sockd.New(tcplistenConn, *user, *password, sockd.Config{
		DrainTimeout: *drainTimeout,
	})

	// Stop signals start the observable drain. A second signal skips the rest
	// of the budget and force-closes every connection immediately, matching
	// the operator escape hatch used by rolling-release orchestrators.
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigChan
		loggo.Info("received signal %s, beginning graceful drain", sig)
		go srv.Shutdown()

		sig2 := <-sigChan
		loggo.Warn("received second signal %s, force-closing all sessions", sig2)
		srv.CloseNow()
	}()

	// Serve blocks until the listener is closed by the shutdown path.
	if err := srv.Serve(); err != nil {
		loggo.Error("serve stopped with error: %s", err)
	}

	// Trigger (or join) the drain when Serve returned for any reason and wait
	// until the listening port and every connection resource are released.
	srv.Shutdown()
	<-srv.Done()

	loggo.Info("socksserver stopped, stats={%s}", srv.Stats())
}
