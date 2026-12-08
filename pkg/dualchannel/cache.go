package dualchannel

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// CacheDecision is the result of evaluating whether a disconnect may persist
// a reusable reconnection cache.
type CacheDecision int

const (
	// CacheSave means the cache is consistent with message progress and the
	// rate limiter allows a write.
	CacheSave CacheDecision = iota
	// CacheSkippedProgress means the cache must be abandoned because the
	// initial table is not fully handled and/or tables remain unhandled.
	// Any previously stored cache is invalidated so the next connect runs a
	// full reconnect instead of skipping initialization.
	CacheSkippedProgress
	// CacheSkippedTerminal means the channel is in a terminal failure state;
	// persisting reusable state would let the next connect skip init.
	CacheSkippedTerminal
	// CacheRateLimited means the progress gate passed but a write happened
	// within the rate-limit window; no new write is produced.
	CacheRateLimited
	// CacheWriteFailed means the persistence store rejected the write; the
	// rate quota reservation was rolled back so a later disconnect can retry.
	CacheWriteFailed
	// CacheDumpFailed means the channel state could not be dumped (or was
	// empty); the quota reservation was rolled back.
	CacheDumpFailed
	// CacheDisabled means caching is turned off by configuration.
	CacheDisabled
)

// String returns a stable label for reports and logs.
func (d CacheDecision) String() string {
	switch d {
	case CacheSave:
		return "save"
	case CacheSkippedProgress:
		return "skip-progress"
	case CacheSkippedTerminal:
		return "skip-terminal"
	case CacheRateLimited:
		return "rate-limited"
	case CacheWriteFailed:
		return "write-failed"
	case CacheDumpFailed:
		return "dump-failed"
	default:
		return "disabled"
	}
}

// CacheStore is the persistence seam for reconnection state. The production
// adapter wraps pkg/connector's MetaDB PutReconnectionState /
// DeleteReconnectionState; the acceptance harness uses an in-memory fake.
type CacheStore interface {
	PutReconnectionState(ctx context.Context, accountID string, state []byte) error
	DeleteReconnectionState(ctx context.Context, accountID string) error
}

// MemoryCacheStore is a concurrency-safe in-memory CacheStore for tests and
// the local simulator. It counts actual writes and deletes.
type MemoryCacheStore struct {
	mu       sync.Mutex
	states   map[string][]byte
	putCount atomic.Int64
	delCount atomic.Int64
	// failPut, when non-nil, is invoked on every Put and may return an error.
	failPut func(accountID string) error
}

// NewMemoryCacheStore creates an empty in-memory store.
func NewMemoryCacheStore() *MemoryCacheStore {
	return &MemoryCacheStore{states: make(map[string][]byte)}
}

// PutReconnectionState implements CacheStore.
func (s *MemoryCacheStore) PutReconnectionState(_ context.Context, accountID string, state []byte) error {
	if s.failPut != nil {
		if err := s.failPut(accountID); err != nil {
			return err
		}
	}
	s.mu.Lock()
	cp := make([]byte, len(state))
	copy(cp, state)
	s.states[accountID] = cp
	s.mu.Unlock()
	s.putCount.Add(1)
	return nil
}

// DeleteReconnectionState implements CacheStore.
func (s *MemoryCacheStore) DeleteReconnectionState(_ context.Context, accountID string) error {
	s.mu.Lock()
	delete(s.states, accountID)
	s.mu.Unlock()
	s.delCount.Add(1)
	return nil
}

// Get returns a copy of the stored state and whether it exists.
func (s *MemoryCacheStore) Get(accountID string) ([]byte, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.states[accountID]
	if !ok {
		return nil, false
	}
	cp := make([]byte, len(st))
	copy(cp, st)
	return cp, true
}

// PutCount returns the number of successful Put calls.
func (s *MemoryCacheStore) PutCount() int64 { return s.putCount.Load() }

// DeleteCount returns the number of Delete calls.
func (s *MemoryCacheStore) DeleteCount() int64 { return s.delCount.Load() }

// Clock is the time seam used by the rate limiter. The production wiring
// uses RealClock; deterministic tests use ManualClock.
type Clock interface {
	Now() time.Time
}

// RealClock returns time.Now.
type RealClock struct{}

// Now implements Clock.
func (RealClock) Now() time.Time { return time.Now() }

// ManualClock is a controllable clock for deterministic rate-limit tests.
type ManualClock struct {
	mu sync.Mutex
	t  time.Time
}

// NewManualClock creates a manual clock anchored at t.
func NewManualClock(t time.Time) *ManualClock { return &ManualClock{t: t} }

// Now implements Clock.
func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// Advance moves the clock forward by d.
func (c *ManualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// Set sets the clock time.
func (c *ManualClock) Set(t time.Time) {
	c.mu.Lock()
	c.t = t
	c.mu.Unlock()
}

// CacheConfig configures the cache coordinator.
type CacheConfig struct {
	// Enabled turns caching on/off (mirrors config.CacheConnectionState).
	Enabled bool
	// MinWriteInterval is the minimum gap between two actual cache writes for
	// the same account. The acceptance requirement is one minute.
	MinWriteInterval time.Duration
	// AccountID is the account whose cache is coordinated.
	AccountID string
}

// DefaultCacheConfig returns the production-aligned configuration.
func DefaultCacheConfig(accountID string) CacheConfig {
	return CacheConfig{Enabled: true, MinWriteInterval: time.Minute, AccountID: accountID}
}

// Progress is the message-processing progress at disconnect time. The cache
// may only be saved when the initial message table has been fully handled and
// no table is still queued.
type Progress struct {
	// InitialTableHandled reports whether the initial message table finished
	// processing (including all its events being queued/handled).
	InitialTableHandled bool
	// UnhandledTables is the number of parsed tables still awaiting handling.
	UnhandledTables int
	// TerminalFailure reports that the channel is in a terminal failure state
	// (retries exhausted / permanent credential or protocol error).
	TerminalFailure bool
}

// Complete reports whether progress satisfies the save precondition.
func (p Progress) Complete() bool {
	return p.InitialTableHandled && p.UnhandledTables == 0 && !p.TerminalFailure
}

// CacheCoordinator owns the cache-save decision for one account: the progress
// gate, the per-minute write rate limit, and cache invalidation when the
// precondition fails. All methods are safe for concurrent use.
type CacheCoordinator struct {
	cfg   CacheConfig
	clock Clock
	store CacheStore

	mu            sync.Mutex
	lastWriteAt   time.Time
	haveLastWrite bool
	writes        atomic.Int64
	invalidations atomic.Int64
	decisions     []CacheDecision
}

// NewCacheCoordinator creates a coordinator. If clock is nil RealClock is used;
// if store is nil an in-memory store is created.
func NewCacheCoordinator(cfg CacheConfig, clock Clock, store CacheStore) *CacheCoordinator {
	if clock == nil {
		clock = RealClock{}
	}
	if store == nil {
		store = NewMemoryCacheStore()
	}
	if cfg.MinWriteInterval <= 0 {
		cfg.MinWriteInterval = time.Minute
	}
	return &CacheCoordinator{cfg: cfg, clock: clock, store: store}
}

// Store exposes the backing store (used by the simulator/tests to inspect).
func (c *CacheCoordinator) Store() CacheStore { return c.store }

// WriteCount returns the number of actual persisted writes.
func (c *CacheCoordinator) WriteCount() int64 { return c.writes.Load() }

// InvalidationCount returns the number of times a stale cache was deleted.
func (c *CacheCoordinator) InvalidationCount() int64 { return c.invalidations.Load() }

// Decisions returns a copy of every decision made (for sequence assertions).
func (c *CacheCoordinator) Decisions() []CacheDecision {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]CacheDecision, len(c.decisions))
	copy(out, c.decisions)
	return out
}

// LastWriteAt returns the time of the last accepted write (zero if none).
func (c *CacheCoordinator) LastWriteAt() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.haveLastWrite {
		return time.Time{}
	}
	return c.lastWriteAt
}

// Invalidate deletes any cached state for the account. It is used by a full
// reconnect (which must clear the old cache before building a fresh
// connection) and when a disconnect is rejected by the progress gate.
func (c *CacheCoordinator) Invalidate(ctx context.Context) error {
	if !c.cfg.Enabled {
		return nil
	}
	if err := c.store.DeleteReconnectionState(ctx, c.cfg.AccountID); err != nil {
		return err
	}
	c.invalidations.Add(1)
	return nil
}

// SaveOnDisconnect evaluates the disconnect-time cache decision and, when
// allowed, persists state. The state bytes are supplied by the caller (the
// channel dumps its reusable connection state). A nil/empty state yields
// CacheSkippedProgress-style no write (nothing to persist).
//
// The rate-limit timestamp is reserved only when a write is actually
// performed, so a rejected/rate-limited or failed call cannot consume the
// quota. This fixes the bypass where a pre-dumped state bypassed the limiter.
func (c *CacheCoordinator) SaveOnDisconnect(ctx context.Context, p Progress, state []byte) CacheDecision {
	if !c.cfg.Enabled {
		c.record(CacheDisabled)
		return CacheDisabled
	}
	if p.TerminalFailure {
		// Failure terminal state must never persist reusable state; drop any
		// stale cache so the next attempt does not skip initialization.
		_ = c.Invalidate(ctx)
		c.record(CacheSkippedTerminal)
		return CacheSkippedTerminal
	}
	if !p.InitialTableHandled || p.UnhandledTables > 0 {
		// Progress is inconsistent with the cache: abandon the cache. The next
		// connect must run the full initial-table path.
		_ = c.Invalidate(ctx)
		c.record(CacheSkippedProgress)
		return CacheSkippedProgress
	}
	if len(state) == 0 {
		// No dump available: nothing to save; do not touch the rate quota.
		c.record(CacheSkippedProgress)
		return CacheSkippedProgress
	}

	now := c.clock.Now()
	c.mu.Lock()
	rateLimited := c.haveLastWrite && now.Sub(c.lastWriteAt) < c.cfg.MinWriteInterval
	if rateLimited {
		c.mu.Unlock()
		c.record(CacheRateLimited)
		return CacheRateLimited
	}
	// Reserve the quota optimistically under the lock; if the persistence
	// call fails we roll the reservation back so a later disconnect can retry.
	c.lastWriteAt = now
	c.haveLastWrite = true
	c.mu.Unlock()

	if err := c.store.PutReconnectionState(ctx, c.cfg.AccountID, state); err != nil {
		c.mu.Lock()
		c.haveLastWrite = false
		c.lastWriteAt = time.Time{}
		c.mu.Unlock()
		c.record(CacheWriteFailed)
		return CacheWriteFailed
	}
	c.writes.Add(1)
	c.record(CacheSave)
	return CacheSave
}

// SaveDumped applies the rate limit first and only invokes dump when a write
// slot is available. It is used by the table-drain save path, which obtains a
// fresh connection-state dump from the live channel. A dump or persistence
// failure rolls the quota reservation back so a later disconnect can retry.
func (c *CacheCoordinator) SaveDumped(ctx context.Context, dump func() ([]byte, error)) CacheDecision {
	if !c.cfg.Enabled {
		c.record(CacheDisabled)
		return CacheDisabled
	}
	now := c.clock.Now()
	c.mu.Lock()
	rateLimited := c.haveLastWrite && now.Sub(c.lastWriteAt) < c.cfg.MinWriteInterval
	if rateLimited {
		c.mu.Unlock()
		c.record(CacheRateLimited)
		return CacheRateLimited
	}
	c.lastWriteAt = now
	c.haveLastWrite = true
	c.mu.Unlock()

	state, err := dump()
	if err != nil || len(state) == 0 {
		c.rollbackReservation()
		c.record(CacheDumpFailed)
		return CacheDumpFailed
	}
	if err := c.store.PutReconnectionState(ctx, c.cfg.AccountID, state); err != nil {
		c.rollbackReservation()
		c.record(CacheWriteFailed)
		return CacheWriteFailed
	}
	c.writes.Add(1)
	c.record(CacheSave)
	return CacheSave
}

func (c *CacheCoordinator) rollbackReservation() {
	c.mu.Lock()
	c.haveLastWrite = false
	c.lastWriteAt = time.Time{}
	c.mu.Unlock()
}

// AllowWrite is the pure rate-limit check used by the table-drain save path
// (saveConnectionState with a freshly dumped state). It reports whether a
// write may proceed at time now and, if so, reserves the slot.
func (c *CacheCoordinator) AllowWrite(now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.haveLastWrite && now.Sub(c.lastWriteAt) < c.cfg.MinWriteInterval {
		return false
	}
	c.lastWriteAt = now
	c.haveLastWrite = true
	return true
}

// SaveState persists an already-dumped connection state subject only to the
// write rate limit. It is used by the table-drain path, which only calls it
// after the parsed-table queue has drained (and therefore progress is
// consistent). Unlike SaveOnDisconnect it does not re-evaluate the progress
// gate.
func (c *CacheCoordinator) SaveState(ctx context.Context, state []byte) CacheDecision {
	if !c.cfg.Enabled {
		c.record(CacheDisabled)
		return CacheDisabled
	}
	if len(state) == 0 {
		c.record(CacheSkippedProgress)
		return CacheSkippedProgress
	}
	now := c.clock.Now()
	c.mu.Lock()
	rateLimited := c.haveLastWrite && now.Sub(c.lastWriteAt) < c.cfg.MinWriteInterval
	if rateLimited {
		c.mu.Unlock()
		c.record(CacheRateLimited)
		return CacheRateLimited
	}
	c.lastWriteAt = now
	c.haveLastWrite = true
	c.mu.Unlock()

	if err := c.store.PutReconnectionState(ctx, c.cfg.AccountID, state); err != nil {
		c.mu.Lock()
		c.haveLastWrite = false
		c.lastWriteAt = time.Time{}
		c.mu.Unlock()
		c.record(CacheWriteFailed)
		return CacheWriteFailed
	}
	c.writes.Add(1)
	c.record(CacheSave)
	return CacheSave
}

func (c *CacheCoordinator) record(d CacheDecision) {
	c.mu.Lock()
	c.decisions = append(c.decisions, d)
	c.mu.Unlock()
}
