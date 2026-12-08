//go:build !windows

package verify

import (
	"os"
	"strconv"
	"strings"
)

// processRSS returns the resident set size in bytes for the calling process
// on Linux via /proc/self/status (VmRSS). On other Unix-like platforms it
// returns 0; the memory soak harness primarily targets Windows/Linux.
func processRSS() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				kb, err := strconv.ParseUint(fields[1], 10, 64)
				if err == nil {
					return kb * 1024
				}
			}
		}
	}
	return 0
}
