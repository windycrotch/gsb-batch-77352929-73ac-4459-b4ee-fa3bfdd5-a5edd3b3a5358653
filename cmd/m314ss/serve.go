package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	subtitles "github.com/m314dev/m314ss"
	"github.com/m314dev/subapi"
)

// shutdownBudget is the ceiling for converging in-flight batch requests after
// a stop signal. It matches subtitles.DefaultShutdownGrace and the acceptance
// contract (in-flight work must settle within 5s).
const shutdownBudget = 5 * time.Second

// serveBatch runs the concurrent batch verification HTTP service on addr
// until ctx is canceled (tests drive this) or the process receives SIGINT /
// SIGTERM (the production `-serve` path).
//
// The shutdown ordering is deliberate:
//
//  1. Service.Shutdown flips the accepting flag (new POSTs get 503) and
//     cancels the service root context, which cancels every in-flight batch
//     context; downloads and audio verification abort through their
//     contexts and the worker pools drain. Shutdown waits for the tracked
//     HTTP handlers to converge, bounded by shutdownBudget.
//  2. http.Server.Shutdown closes the listener and waits for the remaining
//     connections. The batch handlers have already converged by step 1.
//  3. http.Server.Close force-releases anything still alive past the budget.
//
// No background download outlives this function: every download runs inside
// a batch context derived from the canceled root.
func serveBatch(ctx context.Context, addr string, sources []subapi.Source, logger *log.Logger) error {
	svc := subtitles.NewService(sources, subtitles.Config{Logger: logger})
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           svc.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	return runBatchServer(ctx, httpSrv, svc, logger)
}

// runBatchServer starts httpSrv and blocks until ctx is canceled or a
// termination signal arrives, then performs the ordered drain described
// above. It is split from serveBatch so tests can exercise the exact
// production choreography over a real TCP listener.
func runBatchServer(ctx context.Context, httpSrv *http.Server, svc *subtitles.Service, logger *log.Logger) error {
	errCh := make(chan error, 1)
	go func() {
		if logger != nil {
			logger.Printf("listening on %s", httpSrv.Addr)
		}
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		if logger != nil {
			logger.Printf("stop requested (%v); refusing new requests and draining in-flight batches within %s",
				ctx.Err(), shutdownBudget)
		}
	case sig := <-sigCh:
		if logger != nil {
			logger.Printf("received %s; refusing new requests and draining in-flight batches within %s",
				sig, shutdownBudget)
		}
	}

	shCtx, cancel := context.WithTimeout(context.Background(), shutdownBudget)
	defer cancel()

	if err := svc.Shutdown(shCtx); err != nil {
		if logger != nil {
			logger.Printf("batch service did not converge within %s: %v", shutdownBudget, err)
		}
	}
	if err := httpSrv.Shutdown(shCtx); err != nil &&
		!errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		if logger != nil {
			logger.Printf("http server shutdown: %v", err)
		}
	}
	// Last resort: release listeners and connections if the budget expired.
	_ = httpSrv.Close()
	if logger != nil {
		logger.Printf("batch service stopped")
	}
	return nil
}
