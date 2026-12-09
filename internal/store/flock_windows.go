//go:build windows

package store

import (
	"os"

	"golang.org/x/sys/windows"
)

// lockFile 对文件加排他锁（LockFileEx，锁整个文件范围）。
// Windows 没有 flock；LockFileEx 同样是劝告锁，语义与 Unix 侧一致：
// 只与同样调用 lockFile 的进程互斥，不影响普通读写。
func lockFile(f *os.File) error {
	var ol windows.Overlapped
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &ol)
}

// unlockFile 解除 lockFile 加的锁。
func unlockFile(f *os.File) error {
	var ol windows.Overlapped
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &ol)
}
