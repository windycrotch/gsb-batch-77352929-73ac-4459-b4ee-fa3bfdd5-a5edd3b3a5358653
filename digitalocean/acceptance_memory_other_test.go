//go:build acceptance && !windows

package digitalocean

import (
	"os"
	"strconv"
	"strings"
)

// processResidentBytes returns the process resident size in bytes, read from
// /proc/self/statm (second field, resident pages).
func processResidentBytes() (uint64, error) {
	content, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0, err
	}
	fields := strings.Fields(string(content))
	if len(fields) < 2 {
		return 0, os.ErrInvalid
	}
	pages, err := strconv.ParseUint(fields[1], 10, 64)
	if err != nil {
		return 0, err
	}
	return pages * uint64(os.Getpagesize()), nil
}
