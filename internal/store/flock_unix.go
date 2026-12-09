//go:build !windows

package store

import (
	"os"
	"syscall"
)

// lockFile 对文件加劝告排他锁（flock），仅对同样走该路径的进程生效。
func lockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
}

// unlockFile 解除 lockFile 加的劝告锁。
func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}
