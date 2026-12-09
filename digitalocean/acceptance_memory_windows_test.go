//go:build acceptance && windows

package digitalocean

import (
	"syscall"
	"unsafe"
)

// processMemoryCounters mirrors the Windows PROCESS_MEMORY_COUNTERS structure.
type processMemoryCounters struct {
	Cb                         uint32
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

var getProcessMemoryInfo = syscall.NewLazyDLL("kernel32.dll").NewProc("K32GetProcessMemoryInfo")

// processResidentBytes returns the process working set (resident bytes).
func processResidentBytes() (uint64, error) {
	process, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, err
	}
	var counters processMemoryCounters
	_, _, callErr := getProcessMemoryInfo.Call(
		uintptr(process),
		uintptr(unsafe.Pointer(&counters)),
		unsafe.Sizeof(counters),
	)
	if callErr != syscall.Errno(0) {
		return 0, callErr
	}
	return uint64(counters.WorkingSetSize), nil
}
