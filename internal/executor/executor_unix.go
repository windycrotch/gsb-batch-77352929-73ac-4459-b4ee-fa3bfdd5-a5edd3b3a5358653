//go:build !windows

package executor

import (
	"os/exec"
	"syscall"
)

// execHandle is empty on POSIX: the shell runs in its own process group
// (Setpgid) and the whole group is killed on timeout or cancellation.
type execHandle struct{}

func newExecHandle(c *exec.Cmd) *execHandle { return &execHandle{} }

// configureProcessKill puts the shell in its own process group and kills the
// whole group when the context expires, so forked grandchildren (orphans
// holding the stdout pipe) die with the shell instead of stalling cmd.Wait.
func configureProcessKill(c *exec.Cmd, h *execHandle) {
	c.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	c.Cancel = func() error {
		return killProcessTree(c)
	}
}

func (h *execHandle) afterStart()            {}
func (h *execHandle) afterWait(ctxErr error) {}

// killProcessTree SIGKILLs the shell's whole process group. Besides Cancel,
// runShell calls it after Wait when the deadline fired: if the shell exited
// before the deadline (e.g. it backgrounded the real work), Go's watchCtx
// hands off without ever calling Cancel, and the orphaned group members must
// be swept explicitly or they keep running to their natural end.
func killProcessTree(c *exec.Cmd) error {
	if c.Process == nil {
		return nil
	}
	err := syscall.Kill(-c.Process.Pid, syscall.SIGKILL)
	if err == syscall.ESRCH {
		// Group already gone — nothing to kill.
		return nil
	}
	return err
}

// sweepProcessTree is the post-Wait cleanup used for both timeouts and
// cancellations.
func sweepProcessTree(c *exec.Cmd) {
	_ = killProcessTree(c)
}
