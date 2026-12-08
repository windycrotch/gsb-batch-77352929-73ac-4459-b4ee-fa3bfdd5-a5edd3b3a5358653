//go:build !windows

package acceptance

import (
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// currentRSS returns the resident set size in bytes. On Linux it reads
// /proc/self/statm (resident pages * page size); on other Unix-like systems
// it falls back to the Go heap in-use metric.
func currentRSS() uint64 {
	if b, err := os.ReadFile("/proc/self/statm"); err == nil {
		fields := strings.Fields(string(b))
		if len(fields) >= 2 {
			if pages, err := strconv.ParseUint(fields[1], 10, 64); err == nil {
				pageSize := uint64(os.Getpagesize())
				if pageSize == 0 {
					pageSize = 4096
				}
				return pages * pageSize
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapInuse
}

// sampleRSS polls the resident set and stores the peak in peak. It stops when
// stop is closed.
func sampleRSS(peak *atomic.Int64, interval time.Duration, stop <-chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			if rss := int64(currentRSS()); rss > peak.Load() {
				peak.Store(rss)
			}
		}
	}
}
