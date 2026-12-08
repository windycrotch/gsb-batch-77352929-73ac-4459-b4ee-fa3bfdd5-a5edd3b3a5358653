// SPDX-License-Identifier: MIT

package main

import (
	"os"
	"syscall"
)

// shutdownSignals are the stop signals a Windows console/service delivers.
// On Windows, notifying os.Interrupt subscribes to both Ctrl-C (CTRL_C_EVENT)
// and Ctrl-Break (CTRL_BREAK_EVENT); the os/signal documentation says so
// explicitly. SIGTERM is included for tooling that posts the portable
// termination notification. The shutdown coordinator is idempotent, so a
// second stop delivery cannot block or panic.
func shutdownSignals() []os.Signal {
	return []os.Signal{os.Interrupt, syscall.SIGTERM}
}
