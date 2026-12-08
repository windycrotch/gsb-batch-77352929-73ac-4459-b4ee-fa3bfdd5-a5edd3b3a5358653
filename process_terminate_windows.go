package main

import (
	"os/exec"
	"strconv"
	"syscall"
	"time"
)

const (
	windowsCreateNewProcessGroup = 0x00000200
	windowsCreateNoWindow        = 0x08000000
	windowsCtrlBreakEvent        = 1
	windowsProcessQueryLimited   = 0x1000
)

// configureManagedCommand starts the child in a new process group (so
// CTRL_BREAK can be targeted at it) without allocating an interactive
// console window. Standard streams are pipes regardless.
func configureManagedCommand(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= windowsCreateNewProcessGroup | windowsCreateNoWindow
}

// gracefulTerminate attempts a polite shutdown by delivering CTRL_BREAK to the
// child's process group. This is best-effort on Windows: console applications
// are not required to handle it, and processes without a console cannot receive
// it. The lifecycle layer enforces the 10 second bound and escalates to
// forceTerminate.
func gracefulTerminate(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	generateConsoleCtrlEvent := kernel32.NewProc("GenerateConsoleCtrlEvent")
	ret, _, _ := generateConsoleCtrlEvent.Call(
		uintptr(windowsCtrlBreakEvent),
		uintptr(cmd.Process.Pid),
	)
	if ret == 0 {
		// No console / event delivery unsupported: the caller's timeout will
		// escalate to a forced tree kill.
		return nil
	}
	return nil
}

// forceTerminate kills the direct child and every descendant in its process
// tree. taskkill /T walks the tree; TerminateProcess on the root is a
// guaranteed fallback. Errors from the redundant root kill are ignored because
// the Go runtime releases the process handle once Wait has reaped it
// (subsequent Kill returns syscall.EINVAL/ErrProcessDone even though the
// process is already gone).
func forceTerminate(cmd *exec.Cmd) error {
	if cmd == nil || cmd.Process == nil {
		return nil
	}
	pid := cmd.Process.Pid
	// /F force, /T tree. Ignore taskkill errors (e.g. the tree already gone).
	killCmd := exec.Command("taskkill", "/F", "/T", "/PID", strconv.Itoa(pid))
	killCmd.Stdout = nil
	killCmd.Stderr = nil
	_ = killCmd.Run()
	// Authoritative root termination fallback; best effort.
	_ = cmd.Process.Kill()
	// Wait briefly for the root to actually disappear so callers can rely on
	// processTreeExists / exit channels.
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
	h, err := syscall.OpenProcess(windowsProcessQueryLimited, false, uint32(pid))
	if err != nil {
		return false
	}
	defer syscall.CloseHandle(h)
	var exitCode uint32
	if err := syscall.GetExitCodeProcess(h, &exitCode); err != nil {
		return true
	}
	// STILL_ACTIVE is 259.
	return exitCode == 259
}
