package ginboot

import (
	"os"
	"strings"
	"time"

	"github.com/klass-lk/ginboot/lifecycle"
)

// Shutdown configuration, read from the environment so an operator can tune
// the window without recompiling. The defaults are the values the shutdown
// contract states: five seconds of grace inside an eight-second exit budget.
const (
	// ShutdownGraceEnv names the override for the grace window in-flight work
	// gets after the stop signal. Values are Go durations ("5s"); a bare number
	// is read as milliseconds.
	ShutdownGraceEnv = "GINBOOT_SHUTDOWN_GRACE"
	// PendingDirEnv names the directory durable redelivery state is written to.
	// Unset means redelivery state is kept in memory only.
	PendingDirEnv = "GINBOOT_PENDING_DIR"
)

// shutdownGraceFromEnv resolves the configured grace, falling back to the
// lifecycle default. A malformed value is ignored rather than allowed to
// disable the grace entirely: an unparseable config must not produce a process
// that kills its work instantly.
func shutdownGraceFromEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv(ShutdownGraceEnv))
	if raw == "" {
		return lifecycle.DefaultGrace
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	if millis, err := time.ParseDuration(raw + "ms"); err == nil && millis > 0 {
		return millis
	}
	return lifecycle.DefaultGrace
}

// pendingDirFromEnv returns the configured pending directory, or empty.
func pendingDirFromEnv() string {
	return strings.TrimSpace(os.Getenv(PendingDirEnv))
}
