// Command acceptance-harness is the real-process, repeatable acceptance test
// for the shutdown and concurrency contract. It has three modes:
//
//	acceptance-harness server        - the worker/batch process under test
//	acceptance-harness load          - the load generator and probe
//	acceptance-harness orchestrate   - drives repeated start/stop cycles of
//	                                   child server processes and asserts every
//	                                   number the contract states
//
// Everything uses the standard library plus the lifecycle module, so it runs
// with no network access and no third-party services. Run "orchestrate" with no
// arguments for the full acceptance sequence; it exits non-zero on any failed
// assertion.
package main

import (
	"fmt"
	"os"

	"github.com/klass-lk/ginboot/acceptance/harness"
)

func main() {
	args := os.Args[1:]
	cmd := "orchestrate"
	if len(args) > 0 {
		cmd = args[0]
		args = args[1:]
	}

	var err error
	switch cmd {
	case "server":
		err = harness.RunServer(args)
	case "load":
		err = harness.RunLoad(args)
	case "orchestrate":
		err = harness.RunOrchestrate(args)
	case "-h", "--help", "help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", cmd)
		printUsage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "acceptance-harness %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Fprint(os.Stderr, `acceptance-harness — lifecycle acceptance harness

Usage:
  acceptance-harness server        [-port P] [-state-dir D] [-grace 4.5s]
  acceptance-harness load          [-url http://127.0.0.1:P] [-triggers 200]
                                   [-concurrency 200] [-batch-size 10]
  acceptance-harness orchestrate   [-workdir D] [-cycles 3]

The orchestrator spawns its own executable in the other modes, so a single
binary is enough. All reports are written as JSON under the work/state dir.
`)
}
