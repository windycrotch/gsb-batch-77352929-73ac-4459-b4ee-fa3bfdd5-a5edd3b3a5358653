// SPDX-License-Identifier: MIT

//go:build !windows

package main

import (
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
)

// residentBytes returns the process RSS in bytes from /proc/self/statm on
// Linux; elsewhere it falls back to the runtime's reserved memory figure.
func residentBytes() uint64 {
	if body, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(body))
		if len(fields) >= 2 {
			residentPages, err := strconv.ParseUint(fields[1], 10, 64)
			if err == nil {
				return residentPages * uint64(os.Getpagesize())
			}
		}
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.Sys
}

func debugFreeOS() { debug.FreeOSMemory() }
