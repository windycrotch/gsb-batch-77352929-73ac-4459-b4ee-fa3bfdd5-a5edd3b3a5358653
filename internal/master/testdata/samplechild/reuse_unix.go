//go:build !windows

package main

import (
	"syscall"

	"golang.org/x/sys/unix"
)

// reuseAddrControl is the ListenConfig.Control hook enabling SO_REUSEADDR so a
// freshly restarted child can bind the same tunnel port immediately after its
// predecessor released it.
func reuseAddrControl(_, _ string, rc syscall.RawConn) error {
	return rc.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_REUSEADDR, 1)
	})
}
