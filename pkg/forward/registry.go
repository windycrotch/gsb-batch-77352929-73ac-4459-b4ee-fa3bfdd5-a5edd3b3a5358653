package forward

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adrianliechti/loop/pkg/system"
)

// refreshInterval is how often the desired tunnel set is recomputed. Informers
// keep the underlying caches current; this only bounds how long a change takes
// to become a tunnel.
const refreshInterval = 10 * time.Second

// defaultConcurrency bounds how many tunnels are established or torn down at
// once within a refresh. The old loop started every forward in its own
// goroutine anyway; bounding the batch keeps alias/port churn and API dial
// fan-out predictable while still turning a few hundred targets in well under
// a second with a fast fake (and a few seconds against a real cluster).
const defaultConcurrency = 16

// ListFunc recomputes the desired tunnel set from the current cluster state.
type ListFunc func(ctx context.Context) ([]*Tunnel, error)

// HookFunc is notified after a tunnel is established or removed; the default
// wiring uses it for structured logging.
type HookFunc func(address string, hosts []string, ports []int)

// ErrClosed is returned by Refresh once the Registry has been closed.
var ErrClosed = errors.New("forward registry is closed")

// Report describes the outcome of one reconciliation round. Per-target failures
// never make the round fail as a whole: Failed counts addresses that could not
// be established and will be retried on the next Refresh, while Succeeded is
// the number of tunnels active and advertised after the round.
type Report struct {
	Round    int64
	Duration time.Duration

	Total     int
	Reused    int // previous tunnels still equivalent and running
	Started   int // new tunnels established this round
	Removed   int // addresses present before but absent from desired
	Changed   int // addresses whose descriptor changed and were rebuilt
	Succeeded int // tunnels active after the round (Reused + Started)
	Failed    int // desired addresses whose establishment failed

	// Failures maps loopback address to the last establishment error.
	Failures map[string]string
}

// AddressStatus is a point-in-time snapshot of one reconciled address.
type AddressStatus struct {
	Address  string
	Hosts    []string
	Active   bool
	Attempts int
	Failures int
	LastErr  string
}

// Registry owns the running tunnels and the /etc/hosts section describing them.
type Registry struct {
	name  string
	hosts *system.HostsSection

	logger *slog.Logger

	addFunc    HookFunc
	deleteFunc HookFunc

	interval    time.Duration
	concurrency int

	mu       sync.Mutex
	tunnels  []*Tunnel
	status   map[string]*AddressStatus
	closed   bool
	inflight *refreshCall

	round atomic.Int64

	closeOnce sync.Once
	closeErr  error
}

// RegistryOption configures a Registry created with NewRegistryWithOptions.
type RegistryOption func(*Registry)

// WithLogger sets the logger used for round summaries and teardown errors.
func WithLogger(logger *slog.Logger) RegistryOption {
	return func(r *Registry) {
		if logger != nil {
			r.logger = logger
		}
	}
}

// WithHooks sets the establish/remove notifications.
func WithHooks(addFunc, deleteFunc HookFunc) RegistryOption {
	return func(r *Registry) {
		r.addFunc = addFunc
		r.deleteFunc = deleteFunc
	}
}

// WithRefreshInterval overrides the periodic Run interval (tests and the
// acceptance harness use short intervals; production keeps 10s).
func WithRefreshInterval(interval time.Duration) RegistryOption {
	return func(r *Registry) {
		if interval > 0 {
			r.interval = interval
		}
	}
}

// WithStartConcurrency bounds parallel tunnel establishment/teardown.
func WithStartConcurrency(concurrency int) RegistryOption {
	return func(r *Registry) {
		if concurrency > 0 {
			r.concurrency = concurrency
		}
	}
}

// WithHostsPath backs the hosts section with an explicit file instead of the
// platform hosts file (tests and the cluster-free acceptance sample).
func WithHostsPath(path string) RegistryOption {
	return func(r *Registry) {
		if section, err := system.NewHostsSectionWithPath(r.name, path); err == nil {
			r.hosts = section
		}
	}
}

// NewRegistry keeps the historical constructor signature used by catapult and
// gateway.
func NewRegistry(section string, logger *slog.Logger, addFunc, deleteFunc HookFunc) (*Registry, error) {
	return NewRegistryWithOptions(section, WithLogger(logger), WithHooks(addFunc, deleteFunc))
}

// NewRegistryWithOptions creates a Registry with functional options.
func NewRegistryWithOptions(section string, opts ...RegistryOption) (*Registry, error) {
	hosts, err := system.NewHostsSection(section)

	if err != nil {
		return nil, err
	}

	r := &Registry{
		name:  section,
		hosts: hosts,

		logger: nil,

		interval:    refreshInterval,
		concurrency: defaultConcurrency,

		status: make(map[string]*AddressStatus),
	}

	for _, opt := range opts {
		opt(r)
	}

	return r, nil
}

// Reset drops the hosts section, discarding entries a previous run may have
// left behind. Callers do this before starting so a crashed session's stale
// entries are cleaned up even if this one never gets as far as Run.
func (r *Registry) Reset() {
	r.hosts.Clear()
	_ = r.hosts.Flush()
}

// Run reconciles against list on a timer until ctx is cancelled, then closes
// the registry: every tunnel is stopped and every hosts entry and alias is
// released. Per-tunnel failures are reported in the round Report and logged;
// they never terminate the loop, so a single broken target cannot take the
// whole refresh down and failed targets are retried on the next tick.
func (r *Registry) Run(ctx context.Context, list ListFunc) error {
	defer func() {
		_ = r.Close()
	}()

	r.Reset()

	interval := r.interval

	for {
		report, err := r.Refresh(ctx, list)

		switch {
		case errors.Is(err, ErrClosed):
			return nil
		case err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) && ctx.Err() != nil:
			return nil
		case err != nil:
			r.logError("refresh round failed", "round", r.round.Load(), "error", err)
		case report != nil && report.Failed > 0:
			r.logWarn("refresh round completed with failed tunnels; they will be retried",
				"round", report.Round,
				"total", report.Total,
				"succeeded", report.Succeeded,
				"failed", report.Failed,
				"duration", report.Duration,
			)
		default:
			r.logInfo("refresh round completed",
				"round", report.Round,
				"total", report.Total,
				"reused", report.Reused,
				"started", report.Started,
				"changed", report.Changed,
				"removed", report.Removed,
				"duration", report.Duration,
			)
		}

		if ctx.Err() != nil {
			return nil
		}

		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return nil
		}
	}
}

type refreshCall struct {
	done   chan struct{}
	report *Report
	err    error
}

// Refresh runs one reconciliation round. Concurrent calls while a round is in
// progress coalesce onto that single round: all callers receive the same
// Report and the desired addresses are established exactly once, so a burst of
// concurrent refresh requests cannot double-acquire aliases or ports.
func (r *Registry) Refresh(ctx context.Context, list ListFunc) (*Report, error) {
	r.mu.Lock()

	if r.closed {
		r.mu.Unlock()
		return nil, ErrClosed
	}

	if call := r.inflight; call != nil {
		r.mu.Unlock()

		select {
		case <-call.done:
			return call.report, call.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	call := &refreshCall{done: make(chan struct{})}
	r.inflight = call
	r.mu.Unlock()

	report, err := r.reconcile(ctx, list)

	r.mu.Lock()
	r.inflight = nil
	call.report = report
	call.err = err
	close(call.done)
	r.mu.Unlock()

	return report, err
}

// Status returns a sorted snapshot of per-address reconciliation state.
func (r *Registry) Status() []AddressStatus {
	r.mu.Lock()
	defer r.mu.Unlock()

	result := make([]AddressStatus, 0, len(r.status))

	for _, s := range r.status {
		cp := *s
		cp.Hosts = slices.Clone(s.Hosts)
		result = append(result, cp)
	}

	sort.Slice(result, func(i, j int) bool {
		return result[i].Address < result[j].Address
	})

	return result
}

// Close tears down every active tunnel (cancelling forwards, waiting for
// listeners to close and releasing aliases) and clears the hosts section. It
// is safe to call concurrently and repeatedly: the first call performs the
// cleanup, later calls return the first call's result without touching
// resources again, so shutdown paths cannot error on a second cleanup or leave
// residue.
func (r *Registry) Close() error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.closed = true
		call := r.inflight
		r.mu.Unlock()

		// Wait for a reconciliation already in flight to publish its tunnel
		// set before we snapshot and tear it down; otherwise its freshly
		// established tunnels could survive this Close.
		if call != nil {
			<-call.done
		}

		r.mu.Lock()
		tunnels := slices.Clone(r.tunnels)
		r.tunnels = nil
		r.status = make(map[string]*AddressStatus)
		r.mu.Unlock()

		stopErrs := make([]error, len(tunnels))

		runParallel(len(tunnels), r.concurrency, func(i int) {
			if err := tunnels[i].Stop(); err != nil {
				stopErrs[i] = fmt.Errorf("stop tunnel %s: %w", tunnels[i].Address(), err)
			}
		})

		for _, err := range stopErrs {
			if err != nil {
				r.logError("tunnel cleanup failed", "error", err)
				r.closeErr = errors.Join(r.closeErr, err)
			}
		}

		// Finally remove the section from the hosts file. Every tunnel alias
		// has been released above and the in-memory section is dropped.
		r.hosts.Clear()

		if err := r.hosts.Flush(); err != nil {
			r.logError("clear hosts section failed", "error", err)
			r.closeErr = errors.Join(r.closeErr, fmt.Errorf("flush hosts section: %w", err))
		}
	})

	return r.closeErr
}

// reconcile is the single reconciliation pass. Its ordering is the core of the
// change guarantees:
//
//  1. Build the desired set, indexed by loopback address.
//  2. Tear down every previous tunnel that is gone or whose descriptor
//     changed, waiting for each old forward to exit and its alias to be
//     released. This whole phase is a barrier before any replacement starts,
//     so an address never has two tunnels (or two aliases owners) at once and
//     no old alias outlives the new tunnel's readiness.
//  3. Establish the new/changed/retry tunnels concurrently. A failure in one
//     task is recorded per address and never aborts the batch.
//  4. Publish successes to the hosts section and hooks; failed addresses are
//     explicitly removed from the section (so they are never advertised) and
//     recorded for the next round's retry.
//  5. Flush the hosts file once.
func (r *Registry) reconcile(ctx context.Context, list ListFunc) (*Report, error) {
	report := &Report{
		Round:    r.round.Add(1),
		Failures: make(map[string]string),
	}

	startedAt := time.Now()
	defer func() {
		report.Duration = time.Since(startedAt)
	}()

	desired, err := list(ctx)

	if err != nil {
		return report, fmt.Errorf("list desired tunnels: %w", err)
	}

	report.Total = len(desired)

	desiredByAddr := make(map[string]*Tunnel, len(desired))

	for _, t := range desired {
		if t == nil {
			continue
		}

		if _, exists := desiredByAddr[t.address]; exists {
			// Two desired tunnels mapping to one alias is a configuration
			// defect (or a digest collision). Keep the first deterministically
			// and flag it; the alias keyspace otherwise cannot represent both.
			r.logWarn("duplicate loopback alias in desired state; keeping the first tunnel",
				"address", t.address,
				"hosts", t.Hosts(),
			)
			continue
		}

		desiredByAddr[t.address] = t
	}

	r.mu.Lock()
	previous := make(map[string]*Tunnel, len(r.tunnels))

	for _, t := range r.tunnels {
		previous[t.address] = t
	}
	r.mu.Unlock()

	// Phase 1 — classify and tear down.
	type teardown struct {
		addr string
		t    *Tunnel
	}

	var teardowns []teardown
	kept := make(map[string]*Tunnel)

	for addr, old := range previous {
		want, ok := desiredByAddr[addr]

		switch {
		case ok && old.equivalent(want):
			kept[addr] = old
			report.Reused++

		case ok:
			report.Changed++
			teardowns = append(teardowns, teardown{addr: addr, t: old})

		default:
			report.Removed++
			teardowns = append(teardowns, teardown{addr: addr, t: old})
		}
	}

	teardownErrs := make([]error, len(teardowns))

	runParallel(len(teardowns), r.concurrency, func(i int) {
		td := teardowns[i]

		if err := td.t.Stop(); err != nil {
			teardownErrs[i] = err
		}
	})

	for i, td := range teardowns {
		// Drop the advertisement before the (already completed) teardown; the
		// single flush at the end persists the removal.
		r.hosts.Remove(td.addr)

		if teardownErrs[i] != nil {
			r.logError("old tunnel teardown failed", "address", td.addr, "error", teardownErrs[i])
			report.Failures[td.addr] = fmt.Sprintf("teardown: %v", teardownErrs[i])
		}

		if r.deleteFunc != nil {
			r.deleteFunc(td.addr, td.t.Hosts(), slices.Collect(maps.Keys(td.t.ports)))
		}
	}

	// Phase 2 — establish every address that is not already an equivalent,
	// running tunnel. This includes first attempts, descriptor changes and
	// retries of previously failed addresses (failed tunnels are never kept
	// in r.tunnels, so they are retried here every round).
	jobs := make([]*Tunnel, 0, len(desired)-len(kept))

	for _, t := range desired {
		if t == nil {
			continue
		}

		if prev, ok := previous[t.address]; ok && prev.equivalent(t) {
			continue
		}

		jobs = append(jobs, t)
	}

	startErrs := make([]error, len(jobs))

	runParallel(len(jobs), r.concurrency, func(i int) {
		if err := jobs[i].Start(ctx); err != nil {
			startErrs[i] = err
		}
	})

	// Phase 3 — commit results. Hosts mutations happen on this goroutine only;
	// the parallel phase never touches the section.
	active := make([]*Tunnel, 0, len(kept)+len(jobs))

	for addr, t := range kept {
		active = append(active, t)
		r.touchStatus(addr, t.Hosts(), true)
	}

	for i, t := range jobs {
		addr := t.Address()

		if err := startErrs[i]; err != nil {
			report.Failed++
			report.Failures[addr] = err.Error()

			// Defensive removal: a failed establishment must never leave a
			// hosts entry claiming the hostname is reachable. For a changed
			// address the old entry was already removed in phase 1.
			r.hosts.Remove(addr)
			r.recordStatus(addr, t.Hosts(), false, err)

			r.logWarn("tunnel establishment failed; only this address is affected and it will be retried next refresh",
				"address", addr,
				"hosts", t.Hosts(),
				"error", err,
			)

			continue
		}

		report.Started++

		r.hosts.Add(addr, t.Hosts()...)

		if r.addFunc != nil {
			r.addFunc(addr, t.Hosts(), slices.Collect(maps.Keys(t.ports)))
		}

		r.recordStatus(addr, t.Hosts(), true, nil)
		active = append(active, t)
	}

	report.Succeeded = len(active)

	sort.Slice(active, func(i, j int) bool {
		return active[i].Address() < active[j].Address()
	})

	r.mu.Lock()
	r.tunnels = active
	r.mu.Unlock()

	// Cancellation wins over publishing a partial hosts rewrite: Run's deferred
	// Close clears the section and releases everything.
	if ctx.Err() != nil {
		return report, ctx.Err()
	}

	if err := r.hosts.Flush(); err != nil {
		return report, fmt.Errorf("flush hosts section: %w", err)
	}

	return report, nil
}

// touchStatus refreshes the observed state of a tunnel that was reused
// unchanged; it does not count another establishment attempt.
func (r *Registry) touchStatus(addr string, hosts []string, active bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.status[addr]

	if s == nil {
		s = &AddressStatus{Address: addr}
		r.status[addr] = s
	}

	s.Hosts = slices.Clone(hosts)
	s.Active = active
}

// recordStatus upserts the per-address status, accumulating attempt and failure
// counters across rounds so retry behaviour is observable.
func (r *Registry) recordStatus(addr string, hosts []string, active bool, startErr error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := r.status[addr]

	if s == nil {
		s = &AddressStatus{Address: addr}
		r.status[addr] = s
	}

	s.Hosts = slices.Clone(hosts)
	s.Active = active
	s.Attempts++

	if startErr != nil {
		s.Failures++
		s.LastErr = startErr.Error()
	} else {
		s.LastErr = ""
	}
}

// runParallel invokes fn(i) for every index with at most limit concurrent
// goroutines and waits for all of them. Each task handles its own errors; the
// batch is never cancelled because one task failed.
func runParallel(n, limit int, fn func(i int)) {
	if n == 0 {
		return
	}

	if limit <= 0 || limit > n {
		limit = n
	}

	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup

	for i := 0; i < n; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			sem <- struct{}{}
			defer func() { <-sem }()

			fn(i)
		}(i)
	}

	wg.Wait()
}

func (r *Registry) logInfo(msg string, args ...any) {
	if r.logger != nil {
		r.logger.Info(msg, args...)
	}
}

func (r *Registry) logWarn(msg string, args ...any) {
	if r.logger != nil {
		r.logger.Warn(msg, args...)
	}
}

func (r *Registry) logError(msg string, args ...any) {
	if r.logger != nil {
		r.logger.Error(msg, args...)
	}
}
