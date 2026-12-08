//go:build windows

package master

import (
	"os"
	"os/exec"
)

// requestGracefulStop has no portable polite-signal equivalent on Windows for
// an unrelated process. It is therefore a no-op; termination is driven by the
// graceful timeout, after which forceKill terminates the process.
func requestGracefulStop(_ *os.Process) error {
	return nil
}

// forceKill terminates the child immediately via TerminateProcess. Go's
// os.Process.Kill is the native, dependency-free way to do this on Windows
// (unlike shelling out to taskkill). The command-context cancellation and
// WaitDelay remain as additional reaping backstops.
func forceKill(_ *exec.Cmd, process *os.Process) error {
	if process == nil {
		return nil
	}
	return process.Kill()
}
