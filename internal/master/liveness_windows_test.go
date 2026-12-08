//go:build windows

package master

import (
	"os"
	"testing"

	"golang.org/x/sys/windows"
)

// processAlive checks whether the child process still exists by opening its
// process handle and querying the exit code. A still-running process reports
// STILL_ACTIVE (259).
func processAlive(t *testing.T, p *os.Process) bool {
	t.Helper()
	if p == nil {
		return false
	}
	const processQueryLimitedInformation = 0x1000
	h, err := windows.OpenProcess(processQueryLimitedInformation, false, uint32(p.Pid))
	if err != nil {
		return false
	}
	defer windows.CloseHandle(h)

	var code uint32
	if err := windows.GetExitCodeProcess(h, &code); err != nil {
		return false
	}
	return code == 259 // STILL_ACTIVE
}
