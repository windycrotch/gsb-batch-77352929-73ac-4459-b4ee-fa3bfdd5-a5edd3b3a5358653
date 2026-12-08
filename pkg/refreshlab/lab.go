// Package refreshlab is a local, cluster-free acceptance harness for the
// forward registry. It provides a scripted set of tunnel targets, an
// in-memory PortForwarder fake with configurable persistent/flaky failures,
// and a counting loopback-alias backend, then runs the exact refresh
// semantics the product uses and collects the acceptance metrics:
//
//   - successful-target effect ratio across rounds,
//   - per-failed-target retry attempts,
//   - alias/forward residue and double-occupation violations,
//   - single-round P95 duration at 200 targets / 20% persistent failures,
//   - cleanup latency after cancellation and idempotent Close.
//
// Nothing here touches a real cluster, the real hosts file or OS aliases: the
// hosts section is pointed at a temporary file and both side effects are
// fakes with observable state.
package refreshlab

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/adrianliechti/loop/pkg/forward"
)

// ErrInjectedForward is returned by the fake forwarder for scripted failures.
var ErrInjectedForward = errors.New("injected port-forward failure")

// Event kinds recorded on the shared trace.
const (
	EventAliasAdd     = "alias-add"
	EventAliasRemove  = "alias-remove"
	EventForwardStart = "forward-start"
	EventForwardExit  = "forward-exit"
)

// Trace is a globally ordered log of alias and forward lifecycle events. Every
// event gets a monotonic sequence number under one mutex, so per-address
// subsequences reconstruct the exact stop-old → release-alias → add-alias →
// start-new ordering the registry guarantees.
type Trace struct {
	mu     sync.Mutex
	seq    uint64
	events []Event
}

// Event is one lifecycle occurrence.
type Event struct {
	Seq     uint64
	Kind    string
	Address string
	Attempt int
}

func (t *Trace) record(kind, address string, attempt int) Event {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.seq++
	e := Event{Seq: t.seq, Kind: kind, Address: address, Attempt: attempt}
	t.events = append(t.events, e)
	return e
}

// EventsFor returns a copy of the trace events for one address in order.
func (t *Trace) EventsFor(address string) []Event {
	t.mu.Lock()
	defer t.mu.Unlock()

	var result []Event

	for _, e := range t.events {
		if e.Address == address {
			result = append(result, e)
		}
	}

	return result
}

// All returns a copy of the whole trace.
func (t *Trace) All() []Event {
	t.mu.Lock()
	defer t.mu.Unlock()

	return slicesClone(t.events)
}

func slicesClone[S ~[]E, E any](s S) S {
	return append(S(nil), s...)
}

// FakeAliases is an in-memory AliasBackend that tracks held aliases and flags
// double-acquire and release-without-acquire violations.
type FakeAliases struct {
	trace *Trace

	mu sync.Mutex

	held map[string]bool

	AddCalls     int
	UnaliasCalls int

	// DoubleAdds lists addresses that were Alias'd while already held.
	DoubleAdds []string
	// MissingRemoves lists addresses Unalias'd without a matching held alias.
	MissingRemoves []string
}

// NewFakeAliases creates a counting alias backend sharing trace.
func NewFakeAliases(trace *Trace) *FakeAliases {
	return &FakeAliases{
		trace: trace,
		held:  make(map[string]bool),
	}
}

func (a *FakeAliases) Alias(_ context.Context, address string) error {
	a.trace.record(EventAliasAdd, address, 0)

	a.mu.Lock()
	defer a.mu.Unlock()

	a.AddCalls++

	if a.held[address] {
		a.DoubleAdds = append(a.DoubleAdds, address)
	}

	a.held[address] = true
	return nil
}

func (a *FakeAliases) Unalias(_ context.Context, address string) error {
	a.trace.record(EventAliasRemove, address, 0)

	a.mu.Lock()
	defer a.mu.Unlock()

	a.UnaliasCalls++

	if !a.held[address] {
		a.MissingRemoves = append(a.MissingRemoves, address)
	}

	delete(a.held, address)
	return nil
}

// HeldCount returns the number of currently held aliases.
func (a *FakeAliases) HeldCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.held)
}

// IsHeld reports whether address currently has an alias.
func (a *FakeAliases) IsHeld(address string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.held[address]
}

// Held returns the sorted list of held addresses.
func (a *FakeAliases) Held() []string {
	a.mu.Lock()
	defer a.mu.Unlock()

	result := make([]string, 0, len(a.held))

	for addr := range a.held {
		result = append(result, addr)
	}

	sort.Strings(result)
	return result
}

// FakeForwarder is a PortForwarder fake whose success/failure is scripted per
// target. Successful forwards signal readiness and then block until their
// context is cancelled, exactly like a real port-forward; failing ones return
// the injected error immediately (before signalling ready).
type FakeForwarder struct {
	trace *Trace

	mu sync.Mutex

	targets map[string]*Target // keyed by loopback alias

	attempts map[string]int
	active   map[string]int // concurrent live forwards per address

	// LastPorts/LastPod record the most recent establishment arguments.
	LastPorts map[string]map[int]int
	LastPod   map[string]string

	// Overlaps lists addresses with more than one live forward at once.
	Overlaps []string
}

// NewFakeForwarder creates a forwarder fake.
func NewFakeForwarder(trace *Trace) *FakeForwarder {
	return &FakeForwarder{
		trace:     trace,
		targets:   make(map[string]*Target),
		attempts:  make(map[string]int),
		active:    make(map[string]int),
		LastPorts: make(map[string]map[int]int),
		LastPod:   make(map[string]string),
	}
}

// SetTargets registers the scripted targets by alias.
func (f *FakeForwarder) SetTargets(targets []*Target) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.targets = make(map[string]*Target, len(targets))

	for _, t := range targets {
		f.targets[t.Alias] = t
	}
}

// Attempts returns the number of PodPortForward calls made for address.
func (f *FakeForwarder) Attempts(address string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts[address]
}

// ActiveCount returns the total number of live (not yet cancelled) forwards.
func (f *FakeForwarder) ActiveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	total := 0

	for _, n := range f.active {
		total += n
	}

	return total
}

// ActiveFor returns the live forward count for one address.
func (f *FakeForwarder) ActiveFor(address string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.active[address]
}

// TotalAttempts returns the sum of establishment attempts across addresses.
func (f *FakeForwarder) TotalAttempts() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	total := 0

	for _, n := range f.attempts {
		total += n
	}

	return total
}

func (f *FakeForwarder) PodPortForward(ctx context.Context, _ string, pod, address string, ports map[int]int, ready chan struct{}) error {
	f.mu.Lock()

	f.attempts[address]++
	attempt := f.attempts[address]

	target := f.targets[address]

	if f.active[address] > 0 {
		f.Overlaps = append(f.Overlaps, address)
	}

	f.active[address]++
	f.LastPod[address] = pod
	f.LastPorts[address] = mapsClone(ports)

	f.mu.Unlock()

	f.trace.record(EventForwardStart, address, attempt)

	if target != nil && target.shouldFail(attempt) {
		f.mu.Lock()
		f.active[address]--
		f.mu.Unlock()

		f.trace.record(EventForwardExit, address, attempt)

		return fmt.Errorf("%w: target %s attempt %d (pod %s)", ErrInjectedForward, target.ID, attempt, pod)
	}

	// Ready means the local listeners are up; the real client-go forwarder
	// closes this channel at the same point.
	if ready != nil {
		close(ready)
	}

	// Stay "forwarding" until the tunnel is stopped/cancelled.
	<-ctx.Done()

	f.mu.Lock()
	f.active[address]--
	f.mu.Unlock()

	f.trace.record(EventForwardExit, address, attempt)

	return ctx.Err()
}

func mapsClone(m map[int]int) map[int]int {
	result := make(map[int]int, len(m))

	for k, v := range m {
		result[k] = v
	}

	return result
}

// Target is one scripted cluster destination: a hostname mapped to a stable
// loopback alias, a workload pod and a port mapping, with a failure policy.
type Target struct {
	ID          string
	Host        string
	ClusterAddr string
	Alias       string

	Namespace string
	Pod       string

	Ports map[int]int

	// PersistentFailure makes every attempt fail (the 20% tail in the
	// scale scenario).
	PersistentFailure bool

	// RecoverAfter makes attempts with 1-based attempt number < RecoverAfter
	// fail and later ones succeed (used by the retry-recovery sample).
	RecoverAfter int
}

// shouldFail implements the scripted failure policy for the given 1-based
// attempt number.
func (t *Target) shouldFail(attempt int) bool {
	if t.PersistentFailure {
		return true
	}

	if t.RecoverAfter > 0 && attempt < t.RecoverAfter {
		return true
	}

	return false
}

// IsFailureTarget reports whether the target is expected to fail in the
// steady-state scale scenario (persistent failure).
func (t *Target) IsFailureTarget() bool {
	return t.PersistentFailure
}

// BuildTargets creates n deterministic targets. failureEvery controls the
// persistent-failure fraction: targets whose zero-based index is a multiple
// of failureEvery (and index > 0 when... see caller) fail persistently. With
// n=200 and failureEvery=5 this yields exactly 40 failing targets (indices
// 4,9,...,199 when offset by failureEvery-1; implemented as
// (i+1)%failureEvery==0 so indices 4,9,...,199).
func BuildTargets(n, failureEvery int) []*Target {
	targets := make([]*Target, 0, n)

	for i := 0; i < n; i++ {
		id := fmt.Sprintf("target-%03d", i)

		// Distinct synthetic cluster address per target; MapAddress gives a
		// deterministic, collision-checked 127/8 alias exactly like production.
		clusterAddr := fmt.Sprintf("10.%d.%d.%d", i/65536, (i/256)%256, i%256)
		alias := forward.MapAddress(1, clusterAddr)

		persistent := failureEvery > 0 && (i+1)%failureEvery == 0

		targets = append(targets, &Target{
			ID:                id,
			Host:              fmt.Sprintf("%s.example.test", id),
			ClusterAddr:       clusterAddr,
			Alias:             alias,
			Namespace:         "apps",
			Pod:               fmt.Sprintf("%s-pod", id),
			Ports:             map[int]int{8080: 80, 9090: 9090},
			PersistentFailure: persistent,
		})
	}

	return targets
}

// Lab wires one scenario: a temporary hosts file, shared trace, fakes and a
// Registry whose desired-state list is the lab's target set.
type Lab struct {
	Dir       string
	HostsPath string
	Section   string

	Trace     *Trace
	Aliases   *FakeAliases
	Forwarder *FakeForwarder
	Registry  *forward.Registry

	targets []*Target
	logger  *slog.Logger
}

// LabOption customizes NewLab.
type LabOption func(*labConfig)

type labConfig struct {
	logger      *slog.Logger
	concurrency int
}

// WithLabLogger sets the registry logger (default: discard).
func WithLabLogger(logger *slog.Logger) LabOption {
	return func(c *labConfig) {
		c.logger = logger
	}
}

// WithLabConcurrency sets the registry reconcile concurrency.
func WithLabConcurrency(n int) LabOption {
	return func(c *labConfig) {
		c.concurrency = n
	}
}

// NewLab creates a Lab for the given targets in a fresh temporary directory.
// The caller must call Lab.Close (or the registry Close) to release it; the
// temp directory is removed by Close.
func NewLab(targets []*Target, opts ...LabOption) (*Lab, error) {
	cfg := labConfig{
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		concurrency: 32,
	}

	for _, opt := range opts {
		opt(&cfg)
	}

	dir, err := os.MkdirTemp("", "refreshlab-*")

	if err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}

	hostsPath := filepath.Join(dir, "hosts")

	if err := os.WriteFile(hostsPath, []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("seed hosts file: %w", err)
	}

	trace := &Trace{}
	aliases := NewFakeAliases(trace)
	forwarder := NewFakeForwarder(trace)
	forwarder.SetTargets(targets)

	section := "Loop Refresh Acceptance"

	registry, err := forward.NewRegistryWithOptions(section,
		forward.WithHostsPath(hostsPath),
		forward.WithLogger(cfg.logger),
		forward.WithStartConcurrency(cfg.concurrency),
	)

	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}

	return &Lab{
		Dir:       dir,
		HostsPath: hostsPath,
		Section:   section,

		Trace:     trace,
		Aliases:   aliases,
		Forwarder: forwarder,
		Registry:  registry,

		targets: targets,
		logger:  cfg.logger,
	}, nil
}

// List is the ListFunc passed to Registry.Refresh/Run. Builds fresh Tunnel
// descriptors each call, exactly as the gateway/catapult listTunnels do.
func (l *Lab) List(ctx context.Context) ([]*forward.Tunnel, error) {
	tunnels := make([]*forward.Tunnel, 0, len(l.targets))

	for _, t := range l.targets {
		tunnel := forward.NewTunnel(
			l.Forwarder,
			t.Namespace,
			t.Pod,
			t.Alias,
			mapsClone(t.Ports),
			[]string{t.Host},
			forward.WithAliasBackend(l.Aliases),
			forward.WithStartTimeout(2*time.Second),
			forward.WithStopTimeout(time.Second),
			forward.WithTunnelLogger(l.logger),
		)

		tunnels = append(tunnels, tunnel)
	}

	return tunnels, nil
}

// Round runs one refresh and returns its report.
func (l *Lab) Round(ctx context.Context) (*forward.Report, error) {
	return l.Registry.Refresh(ctx, l.List)
}

// Close closes the registry and removes the temporary directory. It is safe to
// call repeatedly.
func (l *Lab) Close() error {
	err := l.Registry.Close()
	_ = os.RemoveAll(l.Dir)
	return err
}

// HostsSectionLines parses the lab's hosts file and returns the lines belonging
// to the managed section (raw "address host" lines) plus the number of
// hostname entries.
func (l *Lab) HostsSectionLines() []string {
	data, err := os.ReadFile(l.HostsPath)

	if err != nil {
		return nil
	}

	text := string(data)

	startMarker := "# Start Section " + l.Section
	endMarker := "# End Section " + l.Section

	start := strings.Index(text, startMarker)
	end := strings.LastIndex(text, endMarker)

	if start < 0 || end < 0 || end <= start {
		return nil
	}

	body := text[start+len(startMarker) : end]

	var lines []string

	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)

		if line == "" {
			continue
		}

		lines = append(lines, line)
	}

	return lines
}

// HostsHostnames returns the hostnames currently advertised in the section.
func (l *Lab) HostsHostnames() map[string]bool {
	result := make(map[string]bool)

	for _, line := range l.HostsSectionLines() {
		fields := strings.Fields(line)

		if len(fields) >= 2 {
			result[fields[1]] = true
		}
	}

	return result
}

// WaitFor polls until pred holds or the timeout elapses.
func WaitFor(timeout, interval time.Duration, pred func() bool) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if pred() {
			return true
		}

		time.Sleep(interval)
	}

	return pred()
}

// Check is one acceptance assertion with measured detail.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
	Value  string `json:"value,omitempty"`
	Limit  string `json:"limit,omitempty"`
}

// RoundStat records one round's metrics.
type RoundStat struct {
	Round     int           `json:"round"`
	Duration  time.Duration `json:"duration"`
	Total     int           `json:"total"`
	Succeeded int           `json:"succeeded"`
	Failed    int           `json:"failed"`
	Started   int           `json:"started"`
	Reused    int           `json:"reused"`
	AliasHeld int           `json:"aliasHeld"`
	HostLines int           `json:"hostLines"`
}

// Report is the full acceptance result.
type Report struct {
	Config Config `json:"config"`

	OK     bool        `json:"ok"`
	Checks []Check     `json:"checks"`
	Rounds []RoundStat `json:"rounds"`

	ScaleTargets          int           `json:"scaleTargets"`
	PersistentFailures    int           `json:"persistentFailures"`
	ObservedRounds        int           `json:"observedRounds"`
	FinalSuccessRatio     float64       `json:"finalSuccessRatio"`
	AvgSuccessRatio       float64       `json:"avgSuccessRatio"`
	FailureAttemptsMin    int           `json:"failureAttemptsMin"`
	FailureAttemptsMax    int           `json:"failureAttemptsMax"`
	FailureAttemptsTotal  int           `json:"failureAttemptsTotal"`
	AliasResidue          int           `json:"aliasResidue"`
	DoubleAliasViolations int           `json:"doubleAliasViolations"`
	ForwardOverlaps       int           `json:"forwardOverlaps"`
	P95Refresh            time.Duration `json:"p95Refresh"`
	MaxRefresh            time.Duration `json:"maxRefresh"`
	CleanupLatency        time.Duration `json:"cleanupLatency"`
	CoalesceCallers       int           `json:"coalesceCallers"`
	CoalesceAttemptsMax   int           `json:"coalesceAttemptsMax"`

	ChangeOrderingOK bool `json:"changeOrderingOK"`
}

// Config tunes the acceptance scenario. DefaultConfig matches the task's
// reproducible sample: 200 targets, 20% persistent failures.
type Config struct {
	Targets         int
	FailureEvery    int // every Nth target fails persistently (5 => 20%)
	Rounds          int
	P95Limit        time.Duration
	CleanupLimit    time.Duration
	CoalesceCallers int
}

// DefaultConfig returns the specification's scenario.
func DefaultConfig() Config {
	return Config{
		Targets:         200,
		FailureEvery:    5,
		Rounds:          24,
		P95Limit:        2 * time.Second,
		CleanupLimit:    time.Second,
		CoalesceCallers: 16,
	}
}

// RunAcceptance executes every acceptance phase against fakes and returns the
// measured report. It never fails the process; callers (test or CLI) decide on
// Report.OK.
func RunAcceptance(ctx context.Context, cfg Config) *Report {
	if cfg.Targets <= 0 {
		cfg = DefaultConfig()
	}

	rep := &Report{Config: cfg}

	scaleTargets := BuildTargets(cfg.Targets, cfg.FailureEvery)

	failureTargets := make([]*Target, 0)
	successTargets := make([]*Target, 0)

	for _, t := range scaleTargets {
		if t.PersistentFailure {
			failureTargets = append(failureTargets, t)
		} else {
			successTargets = append(successTargets, t)
		}
	}

	rep.ScaleTargets = len(scaleTargets)
	rep.PersistentFailures = len(failureTargets)

	// Phase A — continuous multi-round refresh with partial success, retries
	// and residue accounting.
	lab, err := NewLab(scaleTargets)

	if err != nil {
		rep.Checks = append(rep.Checks, Check{Name: "setup-scale-lab", OK: false, Detail: err.Error()})
		rep.OK = false
		return rep
	}

	var ratioSum float64

	for round := 1; round <= cfg.Rounds; round++ {
		report, err := lab.Round(ctx)

		if err != nil {
			rep.Checks = append(rep.Checks, Check{Name: fmt.Sprintf("round-%d", round), OK: false, Detail: err.Error()})
			break
		}

		stat := RoundStat{
			Round:     round,
			Duration:  report.Duration,
			Total:     report.Total,
			Succeeded: report.Succeeded,
			Failed:    report.Failed,
			Started:   report.Started,
			Reused:    report.Reused,
			AliasHeld: lab.Aliases.HeldCount(),
			HostLines: len(lab.HostsSectionLines()),
		}

		rep.Rounds = append(rep.Rounds, stat)

		if len(successTargets) > 0 {
			ratioSum += float64(report.Succeeded) / float64(len(successTargets))
		}
	}

	rep.ObservedRounds = len(rep.Rounds)

	if len(rep.Rounds) > 0 {
		last := rep.Rounds[len(rep.Rounds)-1]

		rep.FinalSuccessRatio = float64(last.Succeeded) / float64(len(successTargets))
		rep.AvgSuccessRatio = ratioSum / float64(len(rep.Rounds))

		durations := make([]time.Duration, len(rep.Rounds))

		for i, s := range rep.Rounds {
			durations[i] = s.Duration
		}

		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })

		idx := int(float64(len(durations))*0.95+0.999999) - 1

		if idx < 0 {
			idx = 0
		}

		if idx >= len(durations) {
			idx = len(durations) - 1
		}

		rep.P95Refresh = durations[idx]
		rep.MaxRefresh = durations[len(durations)-1]
	}

	// Retry accounting: each persistent failure must have been attempted once
	// per round, and never more (one establishment per refresh per address).
	minAttempts, maxAttempts := -1, 0
	totalAttempts := 0

	for _, t := range failureTargets {
		attempts := lab.Forwarder.Attempts(t.Alias)
		totalAttempts += attempts

		if minAttempts < 0 || attempts < minAttempts {
			minAttempts = attempts
		}

		if attempts > maxAttempts {
			maxAttempts = attempts
		}

		// A failed alias must never be held or advertised.
		if lab.Aliases.IsHeld(t.Alias) {
			rep.AliasResidue++
		}

		if hosts := lab.HostsHostnames(); hosts[t.Host] {
			rep.AliasResidue++
		}
	}

	rep.FailureAttemptsMin = minAttempts
	rep.FailureAttemptsMax = maxAttempts
	rep.FailureAttemptsTotal = totalAttempts
	rep.DoubleAliasViolations = len(lab.Aliases.DoubleAdds)
	rep.ForwardOverlaps = len(lab.Forwarder.Overlaps)
	rep.AliasResidue += len(lab.Aliases.Held()) - len(successTargets)

	// Close the scale lab explicitly and time the cleanup; Close must be
	// idempotent. Measure the hosts file immediately after the registry close
	// (before the temp directory is removed).
	cleanupStart := time.Now()
	closeErr := lab.Registry.Close()
	rep.CleanupLatency = time.Since(cleanupStart)

	aliasesAfterClose := lab.Aliases.HeldCount()
	hostLinesAfterClose := len(lab.HostsSectionLines())
	activeForwardsAfterClose := lab.Forwarder.ActiveCount()

	secondCloseErr := lab.Registry.Close()

	_ = lab.Close() // remove the temporary hosts directory

	rep.Checks = append(rep.Checks,
		Check{
			Name: "partial-success-every-round",
			OK:   rep.ObservedRounds == cfg.Rounds && rep.FinalSuccessRatio == 1 && rep.AvgSuccessRatio == 1,
			Detail: fmt.Sprintf("final success %.0f%% (%d/%d healthy targets active), avg %.1f%% across %d rounds",
				rep.FinalSuccessRatio*100, len(successTargets), len(successTargets), rep.AvgSuccessRatio*100, rep.ObservedRounds),
		},
		Check{
			Name: "failures-retried-on-every-round",
			OK:   minAttempts == cfg.Rounds && maxAttempts == cfg.Rounds && totalAttempts == len(failureTargets)*cfg.Rounds,
			Detail: fmt.Sprintf("%d persistent failures; attempts per target min=%d max=%d total=%d (want %d rounds each)",
				len(failureTargets), minAttempts, maxAttempts, totalAttempts, cfg.Rounds),
		},
		Check{
			Name: "no-alias-or-hosts-residue",
			OK:   rep.AliasResidue == 0 && rep.DoubleAliasViolations == 0 && rep.ForwardOverlaps == 0,
			Detail: fmt.Sprintf("alias residue=%d (held=%d, healthy=%d), double-add violations=%d, forward overlaps=%d, missing-removes=%d",
				rep.AliasResidue, lab.Aliases.HeldCount(), len(successTargets), rep.DoubleAliasViolations, rep.ForwardOverlaps, len(lab.Aliases.MissingRemoves)),
		},
		Check{
			Name:   "p95-refresh-under-limit",
			OK:     rep.P95Refresh <= cfg.P95Limit,
			Value:  rep.P95Refresh.String(),
			Limit:  cfg.P95Limit.String(),
			Detail: fmt.Sprintf("P95=%s max=%s over %d rounds", rep.P95Refresh, rep.MaxRefresh, rep.ObservedRounds),
		},
		Check{
			Name:  "close-idempotent-and-fast",
			OK:    closeErr == nil && secondCloseErr == nil && rep.CleanupLatency <= cfg.CleanupLimit && aliasesAfterClose == 0 && hostLinesAfterClose == 0 && activeForwardsAfterClose == 0,
			Value: rep.CleanupLatency.String(),
			Limit: cfg.CleanupLimit.String(),
			Detail: fmt.Sprintf("first close err=%v second close err=%v cleanup=%s aliases held=%d section lines=%d active forwards=%d",
				closeErr, secondCloseErr, rep.CleanupLatency, aliasesAfterClose, hostLinesAfterClose, activeForwardsAfterClose),
		},
	)

	// Phase B — concurrent refresh requests for the same cycle coalesce into a
	// single actual establishment per address.
	coalesceOK := runCoalescePhase(ctx, cfg, rep)
	rep.Checks = append(rep.Checks, coalesceOK)

	// Phase C — config change (pod + port mapping + host) orders stop/release
	// before re-establish and never shares an alias.
	changeCheck, orderingOK := runChangePhase(ctx)
	rep.ChangeOrderingOK = orderingOK
	rep.Checks = append(rep.Checks, changeCheck)

	// Phase D — cancellation of a Run-driven 200-target refresh cleans
	// everything within the limit.
	cancelCheck := runCancelPhase(ctx, cfg, rep)
	rep.Checks = append(rep.Checks, cancelCheck)

	rep.OK = true

	for _, c := range rep.Checks {
		if !c.OK {
			rep.OK = false
		}
	}

	return rep
}

// runCoalescePhase fires CoalesceCallers concurrent Refresh calls at a fresh
// small lab and verifies each address is established exactly once.
func runCoalescePhase(ctx context.Context, cfg Config, rep *Report) Check {
	const n = 12

	targets := BuildTargets(n, 6) // indices 5,11 fail persistently => 2 failures

	lab, err := NewLab(targets)

	if err != nil {
		return Check{Name: "concurrent-refresh-coalescing", OK: false, Detail: err.Error()}
	}

	defer lab.Close()

	start := make(chan struct{})
	var wg sync.WaitGroup

	errs := make([]error, cfg.CoalesceCallers)

	for caller := 0; caller < cfg.CoalesceCallers; caller++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			<-start

			_, err := lab.Round(ctx)
			errs[i] = err
		}(caller)
	}

	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			return Check{Name: "concurrent-refresh-coalescing", OK: false, Detail: fmt.Sprintf("caller %d: %v", i, err)}
		}
	}

	maxAttempts := 0

	for _, t := range targets {
		if a := lab.Forwarder.Attempts(t.Alias); a > maxAttempts {
			maxAttempts = a
		}
	}

	rep.CoalesceCallers = cfg.CoalesceCallers
	rep.CoalesceAttemptsMax = maxAttempts

	// Every address must have been attempted exactly once despite the burst;
	// the 16 callers shared one reconciliation.
	attemptsOK := true
	var bad []string

	for _, t := range targets {
		if a := lab.Forwarder.Attempts(t.Alias); a != 1 {
			attemptsOK = false
			bad = append(bad, fmt.Sprintf("%s=%d", t.ID, a))
		}
	}

	ok := attemptsOK &&
		len(lab.Aliases.DoubleAdds) == 0 &&
		len(lab.Forwarder.Overlaps) == 0 &&
		lab.Aliases.HeldCount() == n-2 &&
		len(lab.HostsSectionLines()) == n-2

	return Check{
		Name: "concurrent-refresh-coalescing",
		OK:   ok,
		Detail: fmt.Sprintf("%d concurrent Refresh calls coalesced; max attempts per address=%d (want 1); "+
			"held aliases=%d (want %d); double-adds=%d overlaps=%d; unexpected attempts: %v",
			cfg.CoalesceCallers, maxAttempts, lab.Aliases.HeldCount(), n-2,
			len(lab.Aliases.DoubleAdds), len(lab.Forwarder.Overlaps), bad),
	}
}

// runChangePhase verifies the stop-old → release-alias → start-new ordering
// when a target's pod and port mapping change.
func runChangePhase(ctx context.Context) (Check, bool) {
	targets := BuildTargets(6, 0) // all healthy; failureEvery=0 disables failures

	lab, err := NewLab(targets)

	if err != nil {
		return Check{Name: "config-change-rebuild-order", OK: false, Detail: err.Error()}, false
	}

	defer lab.Close()

	if _, err := lab.Round(ctx); err != nil {
		return Check{Name: "config-change-rebuild-order", OK: false, Detail: fmt.Sprintf("round 1: %v", err)}, false
	}

	changed := targets[0]

	// Change workload identity and port mapping (and add a hostname).
	changed.Pod = changed.ID + "-pod-v2"
	changed.Ports = map[int]int{9090: 8080, 7070: 7070}
	changed.Host = "changed.example.test"

	if _, err := lab.Round(ctx); err != nil {
		return Check{Name: "config-change-rebuild-order", OK: false, Detail: fmt.Sprintf("round 2: %v", err)}, false
	}

	events := lab.Trace.EventsFor(changed.Alias)

	orderingOK := hasSubsequence(events,
		EventForwardExit, EventAliasRemove, EventAliasAdd, EventForwardStart)

	// The new configuration must have reached the fake forwarder.
	lastPorts := lab.Forwarder.LastPorts[changed.Alias]
	portsOK := len(lastPorts) == 2 && lastPorts[9090] == 8080 && lastPorts[7070] == 7070
	podOK := lab.Forwarder.LastPod[changed.Alias] == changed.Pod

	hosts := lab.HostsHostnames()
	hostsOK := hosts["changed.example.test"] && !hosts["target-000.example.test"]

	noViolations := len(lab.Aliases.DoubleAdds) == 0 &&
		len(lab.Forwarder.Overlaps) == 0 &&
		lab.Aliases.IsHeld(changed.Alias) &&
		lab.Forwarder.ActiveFor(changed.Alias) == 1 &&
		lab.Aliases.HeldCount() == 6 &&
		len(lab.HostsSectionLines()) == 6

	ok := orderingOK && portsOK && podOK && hostsOK && noViolations

	detail := fmt.Sprintf("ordering subsequence=%v; new ports=%v pod=%q; hosts updated=%v; violations(doubleAdd=%d overlap=%d) held=%d activeForChanged=%d",
		orderingOK, lastPorts, lab.Forwarder.LastPod[changed.Alias], hostsOK,
		len(lab.Aliases.DoubleAdds), len(lab.Forwarder.Overlaps),
		lab.Aliases.HeldCount(), lab.Forwarder.ActiveFor(changed.Alias))

	return Check{Name: "config-change-rebuild-order", OK: ok, Detail: detail}, orderingOK
}

// runCancelPhase drives the full 200-target lab through Run, cancels it once
// the healthy tunnels are up and measures how long full cleanup takes.
func runCancelPhase(ctx context.Context, cfg Config, rep *Report) Check {
	targets := BuildTargets(cfg.Targets, cfg.FailureEvery)

	healthy := 0

	for _, t := range targets {
		if !t.PersistentFailure {
			healthy++
		}
	}

	lab, err := NewLab(targets, WithLabConcurrency(32))

	if err != nil {
		return Check{Name: "cancel-cleanup-within-limit", OK: false, Detail: err.Error()}
	}

	runCtx, cancel := context.WithCancel(ctx)
	runDone := make(chan error, 1)

	go func() {
		runDone <- lab.Registry.Run(runCtx, lab.List)
	}()

	ready := WaitFor(5*time.Second, 2*time.Millisecond, func() bool {
		return lab.Aliases.HeldCount() == healthy
	})

	if !ready {
		cancel()
		<-runDone
		_ = lab.Close()

		return Check{Name: "cancel-cleanup-within-limit", OK: false,
			Detail: fmt.Sprintf("timed out waiting for %d aliases, held=%d", healthy, lab.Aliases.HeldCount())}
	}

	cleanupStart := time.Now()
	cancel()

	runErr := <-runDone
	cleanupLatency := time.Since(cleanupStart)

	rep.CleanupLatency = cleanupLatency

	// Run's deferred Close already ran; a second explicit Close must be a
	// no-op success and residue must stay zero.
	secondErr := lab.Registry.Close()

	aliasesLeft := lab.Aliases.HeldCount()
	hostLines := len(lab.HostsSectionLines())
	forwardsLeft := lab.Forwarder.ActiveCount()

	_ = lab.Close() // remove temp dir

	ok := runErr == nil &&
		secondErr == nil &&
		cleanupLatency <= cfg.CleanupLimit &&
		aliasesLeft == 0 &&
		hostLines == 0 &&
		forwardsLeft == 0

	return Check{
		Name:  "cancel-cleanup-within-limit",
		OK:    ok,
		Value: cleanupLatency.String(),
		Limit: cfg.CleanupLimit.String(),
		Detail: fmt.Sprintf("cancel→cleanup=%s (limit %s); Run err=%v; repeated Close err=%v; aliases left=%d; hosts lines left=%d; active forwards left=%d",
			cleanupLatency, cfg.CleanupLimit, runErr, secondErr, aliasesLeft, hostLines, forwardsLeft),
	}
}

// hasSubsequence reports whether the event kinds of events contain want as an
// ordered (not necessarily contiguous) subsequence.
func hasSubsequence(events []Event, want ...string) bool {
	i := 0

	for _, e := range events {
		if i < len(want) && e.Kind == want[i] {
			i++
		}
	}

	return i == len(want)
}

// FormatReport renders the acceptance report as human-readable text for the CLI.
func FormatReport(r *Report) string {
	var b strings.Builder

	fmt.Fprintf(&b, "Refresh acceptance sample\n")
	fmt.Fprintf(&b, "=========================\n")
	fmt.Fprintf(&b, "targets=%d persistent failures=%d (%.0f%%) rounds=%d coalesce callers=%d\n\n",
		r.ScaleTargets, r.PersistentFailures,
		float64(r.PersistentFailures)/float64(r.ScaleTargets)*100,
		r.ObservedRounds, r.CoalesceCallers)

	fmt.Fprintf(&b, "Round metrics (duration / succeeded / failed / held aliases / hosts lines):\n")

	for _, s := range r.Rounds {
		fmt.Fprintf(&b, "  round %2d: %10s  ok=%3d fail=%3d started=%3d reused=%3d aliases=%3d hosts=%3d\n",
			s.Round, s.Duration.Round(time.Microsecond), s.Succeeded, s.Failed, s.Started, s.Reused, s.AliasHeld, s.HostLines)
	}

	fmt.Fprintf(&b, "\nSummary\n")
	fmt.Fprintf(&b, "  final success effect ratio      : %.1f%% (%d healthy targets)\n", r.FinalSuccessRatio*100, r.ScaleTargets-r.PersistentFailures)
	fmt.Fprintf(&b, "  average success ratio           : %.1f%%\n", r.AvgSuccessRatio*100)
	fmt.Fprintf(&b, "  failure retry attempts/target   : min=%d max=%d total=%d over %d rounds\n",
		r.FailureAttemptsMin, r.FailureAttemptsMax, r.FailureAttemptsTotal, r.ObservedRounds)
	fmt.Fprintf(&b, "  alias residue                   : %d\n", r.AliasResidue)
	fmt.Fprintf(&b, "  double-alias violations         : %d\n", r.DoubleAliasViolations)
	fmt.Fprintf(&b, "  forward overlap violations      : %d\n", r.ForwardOverlaps)
	fmt.Fprintf(&b, "  refresh P95 / max               : %s / %s (limit %s)\n", r.P95Refresh, r.MaxRefresh, r.Config.P95Limit)
	fmt.Fprintf(&b, "  cancel cleanup latency          : %s (limit %s)\n", r.CleanupLatency, r.Config.CleanupLimit)
	fmt.Fprintf(&b, "  coalescing max attempts/address : %d across %d concurrent callers\n", r.CoalesceAttemptsMax, r.CoalesceCallers)
	fmt.Fprintf(&b, "  config-change ordering         : %v\n", r.ChangeOrderingOK)

	fmt.Fprintf(&b, "\nChecks\n")

	for _, c := range r.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}

		fmt.Fprintf(&b, "  [%s] %s\n", mark, c.Name)
		fmt.Fprintf(&b, "         %s\n", c.Detail)

		if c.Value != "" || c.Limit != "" {
			fmt.Fprintf(&b, "         measured=%s limit=%s\n", c.Value, c.Limit)
		}
	}

	fmt.Fprintf(&b, "\nOVERALL: %s\n", map[bool]string{true: "PASS", false: "FAIL"}[r.OK])

	return b.String()
}
