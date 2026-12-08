package lifecycle

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

// Process-wide shutdown budgets from the operational contract.
const (
	// GracePeriod is how long in-flight work may run after the signal before it
	// is cancelled or marked incomplete.
	GracePeriod = 5 * time.Second
	// ExitBudget is the wall-clock maximum from signal to process exit. The
	// grace takes five of the eight seconds, leaving three for draining
	// observers, closing files and the HTTP server's own shutdown.
	ExitBudget = 8 * time.Second

	// shutdownHeadroom is added to the grace when waiting for terminal state.
	// It covers goroutine scheduling and the endGrace marking itself without
	// letting the wait run all the way to the exit budget on a healthy machine.
	shutdownHeadroom = 2 * time.Second
)

// DrainHook is a step Shutdown runs after the gate has closed and while the
// grace window is counting down — for example shutting an HTTP server down so
// it stops accepting new deliveries. Hooks run concurrently with in-flight
// work, and each gets the remaining exit budget as its context. A hook error
// is recorded but never blocks the other hooks or the drain.
type DrainHook struct {
	Name string
	Run  func(ctx context.Context) error
}

// ShutdownReport is the observable terminal state of one shutdown.
type ShutdownReport struct {
	SignalAt   time.Time
	ExitedAt   time.Time
	Duration   time.Duration
	Grace      time.Duration
	Snapshot   Snapshot
	HookErrors map[string]error
	// TimedOut is true if WaitForTerminal reached its deadline with work still
	// active. With the default budgets the grace deadline closes every unit
	// first, so this flags a runtime that could not schedule, not slow work.
	TimedOut bool
}

// Logger is the small logging surface the package needs. *slog.Logger
// satisfies it, and so does the framework's own Logger adapter.
type Logger interface {
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

// slogLogger adapts the standard library logger.
type slogLogger struct{ l *slog.Logger }

func (s slogLogger) Info(msg string, args ...any)  { s.l.Info(msg, args...) }
func (s slogLogger) Warn(msg string, args ...any)  { s.l.Warn(msg, args...) }
func (s slogLogger) Error(msg string, args ...any) { s.l.Error(msg, args...) }

// DefaultLogger returns a Logger backed by slog.Default().
func DefaultLogger() Logger { return slogLogger{l: slog.Default()} }

// Shutdown performs the whole coordinated stop:
//
//  1. the gate closes — new triggers and batches are rejected and counted;
//  2. drain hooks run (HTTP server shutdown, listener removal) concurrently;
//  3. in-flight work runs on until it finishes or the 5-second grace ends;
//  4. anything still alive at the grace is cancelled and marked incomplete;
//  5. the call returns once all units are terminal, bounded by the exit budget.
//
// It is safe to call directly in a test with a nil signal channel; in a real
// process use HandleSignals.
func Shutdown(coord *Coordinator, logger Logger, hooks ...DrainHook) ShutdownReport {
	if logger == nil {
		logger = DefaultLogger()
	}
	snap0 := coord.Snapshot()
	logger.Info("lifecycle: shutdown began; refusing new work",
		"active", snap0.Active, "accepted", snap0.Accepted)

	coord.BeginShutdown()
	signalAt := coordNow(coord)
	grace := coord.Snapshot().Grace

	exitDeadline := signalAt.Add(ExitBudget)
	hookCtx, hookCancel := context.WithDeadline(context.Background(), exitDeadline)
	defer hookCancel()

	hookErrs := runHooks(hookCtx, logger, hooks)

	// Wait out the grace and the terminal marking it performs. The wait is
	// bounded by grace plus scheduling headroom, and never by more than the
	// 8-second exit budget. With default budgets that is seven seconds, leaving
	// one second for the caller's own exit work.
	waitBudget := grace + shutdownHeadroom
	if waitBudget > ExitBudget {
		waitBudget = ExitBudget
	}
	drained := coord.WaitForTerminal(waitBudget)

	snap := coord.Snapshot()
	report := ShutdownReport{
		SignalAt:   signalAt,
		ExitedAt:   coordNow(coord),
		Grace:      snap.Grace,
		Snapshot:   snap,
		HookErrors: hookErrs,
		TimedOut:   !drained,
	}
	report.Duration = report.ExitedAt.Sub(signalAt)

	logger.Info("lifecycle: shutdown complete",
		"duration_ms", report.Duration.Milliseconds(),
		"rejected", snap.Rejected,
		"outcomes", snap.ByOutcome,
		"timed_out", report.TimedOut)
	if report.TimedOut {
		logger.Error("lifecycle: exit budget elapsed with work still active",
			"active", snap.Active)
	}
	return report
}

// coordNow reads the coordinator's clock indirectly through a snapshot, so a
// test-supplied clock is used consistently.
func coordNow(c *Coordinator) time.Time {
	return c.now()
}

func runHooks(ctx context.Context, logger Logger, hooks []DrainHook) map[string]error {
	if len(hooks) == 0 {
		return nil
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	errs := make(map[string]error)
	for _, h := range hooks {
		wg.Add(1)
		go func(h DrainHook) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					mu.Lock()
					errs[h.Name] = &PanicError{Recovered: r}
					mu.Unlock()
				}
			}()
			if err := h.Run(ctx); err != nil {
				logger.Warn("lifecycle: drain hook failed", "hook", h.Name, "error", err.Error())
				mu.Lock()
				errs[h.Name] = err
				mu.Unlock()
			}
		}(h)
	}
	wg.Wait()
	if len(errs) == 0 {
		return nil
	}
	return errs
}

// HandleSignals installs the process signal handler and blocks until SIGINT or
// SIGTERM arrives, then runs Shutdown and returns its report. A second signal
// terminates the process immediately: an operator who asks twice wants out
// now, and the first signal's grace must not become a cage.
func HandleSignals(coord *Coordinator, logger Logger, hooks ...DrainHook) ShutdownReport {
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	if logger == nil {
		logger = DefaultLogger()
	}
	logger.Info("lifecycle: received signal", "signal", sig.String())

	go func() {
		second := <-sigCh
		logger.Error("lifecycle: second signal received; exiting immediately", "signal", second.String())
		os.Exit(130)
	}()

	return Shutdown(coord, logger, hooks...)
}

// ErrRejected is a convenience for callers that want to branch on a gate
// refusal without importing the coordinator error directly.
func ErrRejected() error { return ErrShuttingDown }

// IsShuttingDown reports whether err wraps ErrShuttingDown.
func IsShuttingDown(err error) bool {
	return errors.Is(err, ErrShuttingDown)
}
