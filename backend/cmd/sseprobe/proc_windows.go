// SPDX-License-Identifier: MIT

//go:build windows

package main

import (
	"fmt"
	"syscall"
	"unsafe"
)

const (
	createNewProcessGroup          = 0x00000200
	ctrlBreakEvent                 = 1
	processQueryLimitedInformation = 0x1000
)

var (
	kernel32                     = syscall.NewLazyDLL("kernel32.dll")
	procGenerateConsoleCtrlEvent = kernel32.NewProc("GenerateConsoleCtrlEvent")
	procOpenProcess              = kernel32.NewProc("OpenProcess")
	procGetProcessMemoryInfo     = syscall.NewLazyDLL("psapi.dll").NewProc("GetProcessMemoryInfo")
)

// processMemoryCounters mirrors PROCESS_MEMORY_COUNTERS.
type processMemoryCounters struct {
	cb                         uint32
	pageFaultCount             uint32
	peakWorkingSetSize         uintptr
	workingSetSize             uintptr
	quotaPeakPagedPoolUsage    uintptr
	quotaPagedPoolUsage        uintptr
	quotaPeakNonPagedPoolUsage uintptr
	quotaNonPagedPoolUsage     uintptr
	pagefileUsage              uintptr
	peakPagefileUsage          uintptr
}

// childSysProcAttr puts the child in its own console process group so a
// Ctrl-Break can be delivered to it alone.
func childSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{CreationFlags: createNewProcessGroup}
}

// sendStopSignal delivers Ctrl-Break to the child's process group, which the
// heapleach signal handler receives as os.Interrupt (Go maps Ctrl-Break to it).
func sendStopSignal(pid int) error {
	r1, _, err := procGenerateConsoleCtrlEvent.Call(ctrlBreakEvent, uintptr(pid))
	if r1 == 0 {
		return fmt.Errorf("GenerateConsoleCtrlEvent: %w", err)
	}
	return nil
}

// childResidentBytes returns the child's working set (resident set) in bytes.
func childResidentBytes(pid int) uint64 {
	h, _, _ := procOpenProcess.Call(processQueryLimitedInformation, 0, uintptr(pid))
	if h == 0 {
		return 0
	}
	defer syscall.CloseHandle(syscall.Handle(h))
	var c processMemoryCounters
	c.cb = uint32(unsafe.Sizeof(c))
	r1, _, _ := procGetProcessMemoryInfo.Call(h, uintptr(unsafe.Pointer(&c)), uintptr(c.cb))
	if r1 == 0 {
		return 0
	}
	return uint64(c.workingSetSize)
}
