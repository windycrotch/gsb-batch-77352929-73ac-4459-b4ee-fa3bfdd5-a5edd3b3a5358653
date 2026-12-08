package agentpg

import (
	"context"
	"fmt"
	"time"

	"github.com/youssefsiam38/agentpg/driver"
)

// rescueScanLimit is the maximum number of stuck runs processed in one
// rescue round. The scan is a single set-based database call; the limit keeps
// a single round bounded even with a very large backlog.
const rescueScanLimit = 500

// RescueReport summarizes one leader rescue scan.
type RescueReport struct {
	// Scanned is the number of candidate runs the database returned.
	Scanned int
	// Rescued counts batch/streaming runs reset to the claimable pending state.
	Rescued int
	// ContinuedTools counts pending_tools runs whose missed tool continuation
	// was reconstructed and returned to pending.
	ContinuedTools int
	// FailedExhausted counts runs that reached MaxRescueAttempts and were
	// converged to the failed terminal state with a recorded reason.
	FailedExhausted int
	// Skipped counts rows that were not transitioned because a concurrent
	// cancel/worker won the race.
	Skipped int
	// Outcomes contains the per-run actions in scan order.
	Outcomes []driver.RescueOutcome
	// Duration is the wall-clock cost of the scan (including the DB call).
	Duration time.Duration
}

// TotalActioned returns the number of runs that were transitioned by the scan.
func (r RescueReport) TotalActioned() int {
	return r.Rescued + r.ContinuedTools + r.FailedExhausted
}

// rescuer monitors and rescues stuck runs.
// It runs on every client instance but the actual scan is gated by database
// leader election, so only the elected main instance initiates rescue.
type rescuer[TTx any] struct {
	client *Client[TTx]
}

func newRescuer[TTx any](c *Client[TTx]) *rescuer[TTx] {
	return &rescuer[TTx]{
		client: c,
	}
}

func (r *rescuer[TTx]) run(ctx context.Context) {
	config := r.client.normalizedRescueConfig()

	ticker := time.NewTicker(config.RescueInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.rescueStuckRuns(ctx, config)
		}
	}
}

// normalizedRescueConfig returns the rescue configuration with defaults and
// invalid (non-positive) values clamped.
func (c *Client[TTx]) normalizedRescueConfig() *RunRescueConfig {
	cfg := c.config.RunRescueConfig
	out := &RunRescueConfig{}
	if cfg != nil {
		out.RescueInterval = cfg.RescueInterval
		out.RescueTimeout = cfg.RescueTimeout
		out.MaxRescueAttempts = cfg.MaxRescueAttempts
	}
	if out.RescueInterval <= 0 {
		out.RescueInterval = DefaultRescueInterval
	}
	if out.RescueTimeout <= 0 {
		out.RescueTimeout = DefaultRescueTimeout
	}
	if out.MaxRescueAttempts <= 0 {
		out.MaxRescueAttempts = DefaultMaxRescueAttempts
	}
	return out
}

// RescueStuckRuns runs a single leader-gated rescue scan using the client's
// RunRescueConfig (defaults applied). It is safe to call directly from tests
// or an admin operation; non-leader instances perform no mutations.
func (c *Client[TTx]) RescueStuckRuns(ctx context.Context) (RescueReport, error) {
	r := c.rescuer
	if r == nil {
		r = newRescuer(c)
	}
	return r.scan(ctx, c.normalizedRescueConfig())
}

// rescueStuckRuns performs one rescue round and logs failures. It preserves
// the original entry point and signature used by the background loop and by
// tests. The detailed report/error are available from scan.
func (r *rescuer[TTx]) rescueStuckRuns(ctx context.Context, config *RunRescueConfig) {
	report, err := r.scan(ctx, config)
	if err != nil {
		r.client.log().Error("rescue scan failed", "error", err)
		return
	}
	if report.Scanned > 0 {
		// The bulk/fallback paths already log per-run outcomes; this keeps the
		// entry point's contract (no return values) while ensuring the round
		// summary is emitted exactly once.
		r.client.log().Debug("rescue round finished",
			"scanned", report.Scanned, "rescued", report.Rescued,
			"continued_tools", report.ContinuedTools,
			"failed_exhausted", report.FailedExhausted, "skipped", report.Skipped)
	}
}

// scan executes one rescue round.
func (r *rescuer[TTx]) scan(ctx context.Context, config *RunRescueConfig) (RescueReport, error) {
	start := time.Now()
	store := r.client.driver.Store()

	if config == nil {
		config = r.client.normalizedRescueConfig()
	}

	// Leader-only gate: only the elected main instance may initiate rescue.
	isLeader, err := store.IsLeader(ctx, r.client.instanceID)
	if err != nil {
		return RescueReport{Duration: time.Since(start)}, fmt.Errorf("failed to check leader status: %w", err)
	}
	if !isLeader {
		return RescueReport{Duration: time.Since(start)}, nil
	}

	// Fast path: one atomic set-based database call performs the scan, the
	// per-run counter increments and the terminal-cap convergence. This keeps
	// a 200-run round to a single round trip and makes double counting
	// impossible even under concurrent scans.
	if bulk, ok := any(store).(driver.BulkRescueStore[TTx]); ok {
		outcomes, err := bulk.RescueStuckRuns(ctx, config.RescueTimeout, config.MaxRescueAttempts, rescueScanLimit)
		if err != nil {
			return RescueReport{Duration: time.Since(start)}, fmt.Errorf("failed to run bulk rescue scan: %w", err)
		}

		report := tallyRescueOutcomes(outcomes)
		report.Duration = time.Since(start)
		r.logOutcomes(report)

		// Wake the claim loops immediately so rescued runs are reprocessed
		// within one run-poll cycle (the periodic ticker is the fallback).
		if report.Rescued+report.ContinuedTools > 0 {
			r.client.triggerRunWorkers()
		}
		return report, nil
	}

	// Fallback for Store implementations without the bulk capability.
	return r.scanFallback(ctx, config, start)
}

// scanFallback implements the rescue decision with the base Store interface.
// Each transition uses conditional SQL so a concurrent cancel still wins.
func (r *rescuer[TTx]) scanFallback(ctx context.Context, config *RunRescueConfig, start time.Time) (RescueReport, error) {
	store := r.client.driver.Store()
	log := r.client.log()

	// Fetch all stuck candidates (including runs already at the attempt cap)
	// by asking for a very high cap in the read query; the Go-side decision
	// below applies the configured limit and converges cap-exhausted runs.
	runs, err := store.GetStuckRuns(ctx, config.RescueTimeout, 1<<30, rescueScanLimit)
	if err != nil {
		return RescueReport{Duration: time.Since(start)}, fmt.Errorf("failed to get stuck runs: %w", err)
	}

	report := RescueReport{Scanned: len(runs)}
	triggered := false

	for _, run := range runs {
		outcome := driver.RescueOutcome{RunID: run.ID, RescueAttempts: run.RescueAttempts, State: run.State}

		if run.RescueAttempts >= config.MaxRescueAttempts {
			// Cap reached: converge to the failed terminal state and record
			// the reason. UpdateRunState is guarded against terminal rows, so
			// a cancel that won the race keeps 'cancelled'.
			now := time.Now()
			updates := map[string]any{
				"error_type": "rescue_exhausted",
				"error_message": fmt.Sprintf("run remained stuck after %d rescue attempt(s); maximum %d reached, automatic rescue stopped",
					run.RescueAttempts, config.MaxRescueAttempts),
				"finalized_at": now,
			}
			if err := store.UpdateRunState(ctx, run.ID, driver.RunState(RunStateFailed), updates); err != nil {
				log.Error("failed to mark exhausted run as failed", "error", err, "run_id", run.ID)
				outcome.Action = driver.RescueActionSkipped
				report.Skipped++
				report.Outcomes = append(report.Outcomes, outcome)
				continue
			}
			outcome.Action = driver.RescueActionFailedExhausted
			outcome.RescueAttempts = run.RescueAttempts
			outcome.State = driver.RunState(RunStateFailed)
			report.FailedExhausted++
			log.Warn("run exceeded max rescue attempts, marked failed",
				"run_id", run.ID, "rescue_attempts", run.RescueAttempts,
				"max_rescue_attempts", config.MaxRescueAttempts)
			report.Outcomes = append(report.Outcomes, outcome)
			continue
		}

		if err := store.RescueRun(ctx, run.ID); err != nil {
			log.Error("failed to rescue run", "error", err, "run_id", run.ID)
			outcome.Action = driver.RescueActionSkipped
			report.Skipped++
			report.Outcomes = append(report.Outcomes, outcome)
			continue
		}

		outcome.Action = driver.RescueActionRescued
		outcome.RescueAttempts = run.RescueAttempts + 1
		outcome.State = driver.RunState(RunStatePending)
		report.Rescued++
		triggered = true
		log.Info("rescuing stuck run",
			"run_id", run.ID, "state", run.State,
			"rescue_attempts", outcome.RescueAttempts,
			"claimed_by", run.ClaimedByInstanceID)
		report.Outcomes = append(report.Outcomes, outcome)
	}

	report.Duration = time.Since(start)
	if triggered {
		r.client.triggerRunWorkers()
	}
	return report, nil
}

func tallyRescueOutcomes(outcomes []driver.RescueOutcome) RescueReport {
	report := RescueReport{Outcomes: outcomes, Scanned: len(outcomes)}
	for _, o := range outcomes {
		switch o.Action {
		case driver.RescueActionRescued:
			report.Rescued++
		case driver.RescueActionContinuedTools:
			report.ContinuedTools++
		case driver.RescueActionFailedExhausted:
			report.FailedExhausted++
		case driver.RescueActionSkipped:
			report.Skipped++
		}
	}
	return report
}

func (r *rescuer[TTx]) logOutcomes(report RescueReport) {
	log := r.client.log()
	if report.Scanned == 0 {
		return
	}
	log.Info("rescue scan completed",
		"scanned", report.Scanned,
		"rescued", report.Rescued,
		"continued_tools", report.ContinuedTools,
		"failed_exhausted", report.FailedExhausted,
		"skipped", report.Skipped,
		"duration_ms", report.Duration.Milliseconds(),
	)
	for _, o := range report.Outcomes {
		switch o.Action {
		case driver.RescueActionFailedExhausted:
			log.Warn("run converged to failed after max rescue attempts",
				"run_id", o.RunID, "rescue_attempts", o.RescueAttempts)
		case driver.RescueActionRescued, driver.RescueActionContinuedTools:
			log.Info("run rescued and returned to claimable state",
				"run_id", o.RunID, "action", o.Action, "rescue_attempts", o.RescueAttempts)
		}
	}
}

// triggerRunWorkers wakes the run and streaming claim loops. Both triggers
// are coalescing channels, so calling this once per scan round is sufficient
// and never blocks.
func (c *Client[TTx]) triggerRunWorkers() {
	if c.runWorker != nil {
		c.runWorker.trigger()
	}
	if c.streamingWorker != nil {
		c.streamingWorker.trigger()
	}
}
