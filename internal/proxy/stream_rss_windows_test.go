//go:build windows

package proxy

import (
	"syscall"
	"unsafe"
)

// a83ProcessRSSBytes 返回当前测试进程的常驻工作集（Working Set，字节）。
// 用于验收「50 并发流式批次进程常驻内存增量 <= 64MB」。
func a83ProcessRSSBytes() int64 {
	// PROCESS_MEMORY_COUNTERS（64 位布局，cb 后置字段均为指针宽度）。
	type pmc struct {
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
	var c pmc
	c.CB = uint32(unsafe.Sizeof(c))
	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	psapi := syscall.NewLazyDLL("psapi.dll")
	getCurrentProcess := kernel32.NewProc("GetCurrentProcess")
	getMemInfo := psapi.NewProc("GetProcessMemoryInfo")
	handle, _, _ := getCurrentProcess.Call()
	r1, _, _ := getMemInfo.Call(handle, uintptr(unsafe.Pointer(&c)), uintptr(c.CB))
	if r1 == 0 {
		return 0
	}
	return int64(c.WorkingSetSize)
}
