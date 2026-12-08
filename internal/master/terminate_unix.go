//go:build !windows

package master

import (
	"os"
	"os/exec"
	"syscall"
)

// requestGracefulStop asks the child to terminate politely (SIGTERM). A
// subsequent context cancellation (via cmd.Cancel/WaitDelay) hard-kills it if
// it ignores the signal.
func requestGracefulStop(process *os.Process) error {
	return process.Signal(syscall.SIGTERM)
}

// forceKill terminates the child process immediately. On Unix cancelling the
// command context already delivers SIGKILL, so this is a defensive fallback.
func forceKill(cmd *exec.Cmd, process *os.Process) error {
	if cmd != nil && cmd.ProcessState != nil {
		return nil
	}
	return process.Kill()
}
