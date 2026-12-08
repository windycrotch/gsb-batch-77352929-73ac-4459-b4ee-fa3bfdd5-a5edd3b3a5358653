// SPDX-License-Identifier: MIT

//go:build !windows

package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
)

// childSysProcAttr puts the child in its own process group so the stop signal
// can be addressed to the group without touching the probe itself.
func childSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}

// sendStopSignal sends SIGTERM to the child's process group (the child pid is
// the group id after Setpgid); heapleach handles SIGTERM as a shutdown trigger.
func sendStopSignal(pid int) error {
	if err := syscall.Kill(-pid, syscall.SIGTERM); err != nil {
		return syscall.Kill(pid, syscall.SIGTERM)
	}
	return nil
}

// childResidentBytes returns the child's RSS in bytes from /proc/<pid>/statm.
func childResidentBytes(pid int) uint64 {
	body, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(body))
	if len(fields) < 2 {
		return 0
	}
	residentPages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return residentPages * uint64(os.Getpagesize())
}
