// Command dualchannel-sim runs the local two-channel (Meta main + WhatsApp
// E2EE) bridge recovery acceptance simulation and prints the observed state
// event sequence, cache write count, message dedup results and latency
// percentiles. It exits non-zero if any acceptance threshold is violated.
//
// Reproduce:
//
//	go run ./cmd/dualchannel-sim
//	go run ./cmd/dualchannel-sim -cycles 40
//	go test ./pkg/dualchannel/... -run 'TestReconnect|TestStateLatency|TestConcurrentReconnect|TestDualChannelAcceptance' -race -count=3
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"go.mau.fi/mautrix-meta/pkg/dualchannel"
)

func main() {
	cycles := flag.Int("cycles", 20, "number of interleaved Meta/E2EE fault-recovery cycles")
	conversations := flag.Int("conversations", 3, "number of simulated conversations")
	sinkDelayMS := flag.Duration("sink-delay", 0, "artificial per-message downstream latency")
	flag.Parse()

	cfg := dualchannel.DefaultLabConfig()
	cfg.Cycles = *cycles
	cfg.Conversations = *conversations
	cfg.SinkDelay = *sinkDelayMS

	lab := dualchannel.NewLab(cfg)
	report := lab.RunAcceptance(context.Background())
	fmt.Print(report.String())

	if !report.OK() {
		fmt.Fprintln(os.Stderr, "dualchannel-sim: acceptance thresholds not met")
		os.Exit(1)
	}
	fmt.Println("dualchannel-sim: all acceptance thresholds met")
}
