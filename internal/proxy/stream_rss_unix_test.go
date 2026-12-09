//go:build !windows

package proxy

import (
	"runtime"
	"syscall"
)

// a83ProcessRSSBytes 返回当前测试进程的常驻内存（RSS，字节）。
// Linux 的 rusage.Maxrss 单位为 KiB；macOS 为字节，按 GOOS 归一。
func a83ProcessRSSBytes() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return ru.Maxrss
	}
	return ru.Maxrss * 1024
}
