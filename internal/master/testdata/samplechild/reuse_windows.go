//go:build windows

package main

import (
	"syscall"

	"golang.org/x/sys/windows"
)

// reuseAddrControl is the ListenConfig.Control hook enabling SO_REUSEADDR so a
// freshly restarted child can bind the same tunnel port immediately after its
// predecessor released it, avoiding the default Windows exclusive-address
// delay during rapid restarts.
func reuseAddrControl(_, _ string, rc syscall.RawConn) error {
	return rc.Control(func(fd uintptr) {
		// SOL_SOCKET = 0xffff, SO_REUSEADDR = 0x0004 on Windows.
		_ = windows.SetsockoptInt(windows.Handle(fd), 0xffff, 0x0004, 1)
	})
}
