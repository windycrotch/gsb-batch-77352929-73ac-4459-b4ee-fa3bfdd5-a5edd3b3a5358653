//go:build !windows

package main

import (
	"errors"
	"os/exec"
	"syscall"
	"time"
)

// configureManagedCommand places the child in its own process group so that
// signals can be delivered to the whole tree (the direct command may be a
// wrapper such as npm/shell that spawns the real application).
func configureManagedCommand(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}

// gracefulTerminate asks the process group to exit politely with SIGTERM.
func gracefulTerminate(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pgid := cmd.Process.Pid // With Setpgid the child is the group leader.
	if err := syscall.Kill(-pgid, syscall.SIGTERM); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		// Fall back to signalling just the direct child.
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil &&
			!errors.Is(err, syscall.ESRCH) {
			return err
		}
	}
	return nil
}

// forceTerminate kills the entire process group with SIGKILL and waits briefly
// for the root to disappear.
func forceTerminate(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	pgid := pid
	if err := syscall.Kill(-pgid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
		if killErr := cmd.Process.Kill(); killErr != nil && !errors.Is(killErr, syscall.ESRCH) {
			return killErr
		}
	}
	deadline := time.Now().Add(stopForceWait)
	for time.Now().Before(deadline) {
		if !processTreeExists(pid) {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	if processTreeExists(pid) {
		return syscall.EINVAL
	}
	return nil
}

// processTreeExists reports whether a process with the given PID is alive.
func processTreeExists(pid int) bool {
	return syscall.Kill(pid, 0) == nil
}
