package hub

import "time"

// ResetForTest replaces the global hub with a fresh one and restores the
// default drain timeout. It is intended for isolated integration tests only.
func ResetForTest() {
	std.Store(NewHub())
	DrainTimeout = 2 * time.Second
}
