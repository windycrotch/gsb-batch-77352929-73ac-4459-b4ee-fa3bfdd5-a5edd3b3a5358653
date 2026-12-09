//go:build windows

package proxy

import (
	"fmt"
	"syscall"
	"unsafe"
)

// diskStat 返回当前目录所在卷的可用/总容量（GB 文本片段），失败返回空串。
// Windows 无 Statfs，用 GetDiskFreeSpaceExW 等价实现。
func diskStat() string {
	var freeAvail, total uint64
	dir, err := syscall.UTF16PtrFromString(".")
	if err != nil {
		return ""
	}
	r, _, _ := syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW").Call(
		uintptr(unsafe.Pointer(dir)),
		uintptr(unsafe.Pointer(&freeAvail)),
		uintptr(unsafe.Pointer(&total)),
		0,
	)
	if r == 0 {
		return ""
	}
	return fmt.Sprintf("disk_avail=%.1fGB/%.1fGB", float64(freeAvail)/1e9, float64(total)/1e9)
}
