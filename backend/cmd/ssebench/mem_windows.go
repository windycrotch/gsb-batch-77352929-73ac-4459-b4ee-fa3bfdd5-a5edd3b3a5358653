// SPDX-License-Identifier: MIT

//go:build windows

package main

import (
	"runtime/debug"
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors PROCESS_MEMORY_COUNTERS (psapi.h). The full
// shape matters because GetProcessMemoryInfo requires cb to be the struct size.
type processMemoryCounters struct {
	CB                         uint32
	PageFaultCount             uint32
	PeakWorkingSetSize         uintptr
	WorkingSetSize             uintptr
	QuotaPeakPagedPoolUsage    uintptr
	QuotaPagedPoolUsage        uintptr
	QuotaPeakNonPagedPoolUsage uintptr
	QuotaNonPagedPoolUsage     uintptr
	PagefileUsage              uintptr
	PeakPagefileUsage          uintptr
}

var (
	psapiDLL                 = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemoryInfo = psapiDLL.NewProc("GetProcessMemoryInfo")
)

// residentBytes returns the process resident set (working set) in bytes, the
// Windows analogue of RSS used for the 64 MiB growth budget.
func residentBytes() uint64 {
	var c processMemoryCounters
	c.CB = uint32(unsafe.Sizeof(c))
	handle, _ := syscall.GetCurrentProcess()
	r1, _, _ := procGetProcessMemoryInfo.Call(
		uintptr(handle),
		uintptr(unsafe.Pointer(&c)),
		uintptr(c.CB),
	)
	if r1 == 0 {
		return 0
	}
	return uint64(c.WorkingSetSize)
}

func debugFreeOS() { debug.FreeOSMemory() }
