package log_test

import (
	"os"

	"github.com/sydnash/lotou/log"
	"testing"
	"time"
)

// TestLogManual is a long-running manual logger demo that loops forever.
// Skipped by default; set LOTOU_RUN_MANUAL=1 to run it.
func TestLog(t *testing.T) {
	if os.Getenv("LOTOU_RUN_MANUAL") == "" {
		t.Skip("manual long-running log demo; set LOTOU_RUN_MANUAL=1 to run")
	}
	log.Init("test", log.DEBUG_LEVEL, log.DEBUG_LEVEL, 10000, 1000)
	for {
		time.Sleep(time.Second)
		log.Debug("hahaha %v, %v", 2, 3)
	}
}
