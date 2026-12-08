//go:build windows

package acceptance_test

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors the Win32 PROCESS_MEMORY_COUNTERS layout.
type processMemoryCounters struct {
	cb                       uint32
	pageFaultCount           uint32
	peakWorkingSetSize       uintptr
	workingSetSize           uintptr
	quotaPeakPagedPoolUsage  uintptr
	quotaPagedPoolUsage      uintptr
	quotaPeakNonPagedPoolUse uintptr
	quotaNonPagedPoolUsage   uintptr
	pagefileUsage            uintptr
	peakPagefileUsage        uintptr
}

// residentBytes returns the process working set (resident memory) in bytes,
// or -1 when the OS call fails. Test-only: the shipped gocent package never
// imports unsafe or platform syscalls.
func residentBytes() int64 {
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	psapi := syscall.NewLazyDLL("psapi.dll")
	getCurrentProcess := kernel32.NewProc("GetCurrentProcess")
	getMemoryInfo := psapi.NewProc("GetProcessMemoryInfo")

	var counters processMemoryCounters
	counters.cb = uint32(unsafe.Sizeof(counters))
	handle, _, _ := getCurrentProcess.Call()
	//nolint:gosec // G103: the Win32 API requires a pointer to the struct; this is a test-only RSS probe.
	ret, _, _ := getMemoryInfo.Call(
		handle,
		uintptr(unsafe.Pointer(&counters)), //nolint:gosec // G103: syscall argument, valid for the call
		uintptr(counters.cb),
	)
	if ret == 0 {
		return -1
	}
	//nolint:gosec // G115: the working set is a byte count far below 2^63.
	return int64(counters.workingSetSize)
}
