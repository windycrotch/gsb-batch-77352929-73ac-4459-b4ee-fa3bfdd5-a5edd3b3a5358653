// Command refresh-acceptance runs the cluster-free refresh acceptance sample
// for pkg/forward: 200 tunnel targets with 20% persistent failures, multiple
// refresh rounds, concurrent-refresh coalescing, config-change ordering and
// cancellation cleanup. It prints the measured metrics and exits non-zero if
// any acceptance threshold is missed.
//
// Usage:
//
//	go run ./cmd/refresh-acceptance [--targets 200] [--rounds 24]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/adrianliechti/loop/pkg/refreshlab"
)

func main() {
	cfg := refreshlab.DefaultConfig()

	targets := flag.Int("targets", cfg.Targets, "number of tunnel targets")
	failureEvery := flag.Int("failure-every", cfg.FailureEvery, "every Nth target fails persistently (5 => 20%)")
	rounds := flag.Int("rounds", cfg.Rounds, "number of consecutive refresh rounds")
	p95Limit := flag.Duration("p95-limit", cfg.P95Limit, "maximum allowed single-round P95 duration")
	cleanupLimit := flag.Duration("cleanup-limit", cfg.CleanupLimit, "maximum allowed cancellation cleanup latency")
	callers := flag.Int("coalesce-callers", cfg.CoalesceCallers, "concurrent Refresh callers in the coalescing check")

	flag.Parse()

	cfg.Targets = *targets
	cfg.FailureEvery = *failureEvery
	cfg.Rounds = *rounds
	cfg.P95Limit = *p95Limit
	cfg.CleanupLimit = *cleanupLimit
	cfg.CoalesceCallers = *callers

	report := refreshlab.RunAcceptance(context.Background(), cfg)

	fmt.Print(refreshlab.FormatReport(report))

	if !report.OK {
		fmt.Fprintln(os.Stderr, "acceptance FAILED")
		os.Exit(1)
	}

	fmt.Println("acceptance PASSED")
}
