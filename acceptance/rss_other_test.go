//go:build !windows

package acceptance_test

import (
	"os"
	"strconv"
	"strings"
)

// residentBytes returns VmRSS from /proc/self/status on Linux, or -1 where
// unavailable (for example macOS), so the memory assertion falls back to the
// Go heap/Sys counters there.
func residentBytes() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kib, err := strconv.ParseInt(fields[1], 10, 64)
				if err == nil {
					return kib * 1024
				}
			}
		}
	}
	return -1
}
