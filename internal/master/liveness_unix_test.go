//go:build !windows

package master

import (
	"os"
	"syscall"
	"testing"
)

// processAlive checks whether the child process still exists using signal 0.
func processAlive(t *testing.T, p *os.Process) bool {
	t.Helper()
	if p == nil {
		return false
	}
	return p.Signal(syscall.Signal(0)) == nil
}
