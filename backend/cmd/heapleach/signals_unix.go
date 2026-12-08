// SPDX-License-Identifier: MIT

//go:build !windows

package main

import (
	"os"
	"syscall"
)

// shutdownSignals are the stop signals a POSIX process waits on: Ctrl-C
// (os.Interrupt/SIGINT) and the conventional termination signal SIGTERM,
// which container orchestrators and service managers send on stop.
func shutdownSignals() []os.Signal {
	return []os.Signal{os.Interrupt, syscall.SIGTERM}
}
