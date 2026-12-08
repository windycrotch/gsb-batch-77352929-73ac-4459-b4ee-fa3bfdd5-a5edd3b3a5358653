package timer

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// TestTimerManual is a long-running manual schedule demo that blocks forever.
// Skipped by default; set LOTOU_RUN_MANUAL=1 to run it.
func TestTimer(t *testing.T) {
	if os.Getenv("LOTOU_RUN_MANUAL") == "" {
		t.Skip("manual long-running timer demo; set LOTOU_RUN_MANUAL=1 to run")
	}
	tick := time.NewTicker(time.Duration(100) * time.Millisecond)

	ts := NewTS()

	ts.Schedule(100, 10, func(dt int) {
		fmt.Println("time1")
	})
	ts.Schedule(10, 10, func(dt int) {
		fmt.Println("timet-----")
	})
	ts.Schedule(1000, 1, func(dt int) {
		fmt.Println("time2")
	})
	ts.Schedule(100, -1, func(dt int) {
		fmt.Println("time3")
	})

	go func() {
		for {
			<-tick.C
			ts.Update(10)
		}
	}()

	ch := make(chan int)
	<-ch
}
