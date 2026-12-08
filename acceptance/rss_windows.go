//go:build windows

package acceptance

import (
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// processMemoryCounters is the subset of PROCESS_MEMORY_COUNTERS we need.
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
	kernel32DLL           = syscall.NewLazyDLL("kernel32.dll")
	psapiDLL              = syscall.NewLazyDLL("psapi.dll")
	procGetCurrentProcess = kernel32DLL.NewProc("GetCurrentProcess")
	procGetMemoryInfo     = psapiDLL.NewProc("GetProcessMemoryInfo")
)

// currentRSS returns the current working-set size (resident set) in bytes.
// Returns 0 if the API call fails.
func currentRSS() uint64 {
	var pmc processMemoryCounters
	pmc.CB = uint32(unsafe.Sizeof(pmc))
	handle, _, _ := procGetCurrentProcess.Call()
	ret, _, _ := procGetMemoryInfo.Call(handle, uintptr(unsafe.Pointer(&pmc)), uintptr(pmc.CB))
	if ret == 0 {
		return 0
	}
	return uint64(pmc.WorkingSetSize)
}

// sampleRSS polls the resident set and stores the peak in peak. It stops when
// stop is closed.
func sampleRSS(peak *atomic.Int64, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if rss := int64(currentRSS()); rss > peak.Load() {
				peak.Store(rss)
			}
		}
	}
}
