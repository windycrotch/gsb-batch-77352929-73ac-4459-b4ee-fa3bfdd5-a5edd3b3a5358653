//go:build windows

package verify

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors the Win32 PROCESS_MEMORY_COUNTERS structure.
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

var (
	psapiDLL                  = syscall.NewLazyDLL("psapi.dll")
	procGetProcessMemoryInfo  = psapiDLL.NewProc("GetProcessMemoryInfo")
	kernel32DLL               = syscall.NewLazyDLL("kernel32.dll")
	procGetCurrentProcess     = kernel32DLL.NewProc("GetCurrentProcess")
)

// processRSS returns the current resident set size (working set) in bytes for
// the calling process.
func processRSS() uint64 {
	var counters processMemoryCounters
	counters.cb = uint32(unsafe.Sizeof(counters))

	handle, _, _ := procGetCurrentProcess.Call()
	ret, _, _ := procGetProcessMemoryInfo.Call(
		handle,
		uintptr(unsafe.Pointer(&counters)),
		uintptr(counters.cb),
	)
	if ret == 0 {
		return 0
	}
	return uint64(counters.workingSetSize)
}
