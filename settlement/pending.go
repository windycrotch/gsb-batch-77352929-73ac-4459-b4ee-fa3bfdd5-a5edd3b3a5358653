package settlement

import (
	"sort"
	"sync"
	"time"
)

// PendingEntry is one callback waiting for its order to become visible.
type PendingEntry struct {
	Key      string
	OrderID  uint64
	Callback Callback
	// Seq is the monotonic insertion order; eviction is FIFO by Seq even
	// when wall-clock FirstAt values tie (Windows clock resolution, bursts).
	Seq       uint64
	FirstAt   time.Time
	LastTryAt time.Time
	ExpiresAt time.Time
	Attempts  int
}

// PendingRegistry is the bounded wait-and-attach buffer.
//
// Invariants enforced under its mutex:
//   - len(entries) <= MaxEntries at all times;
//   - every entry has a hard ExpiresAt (FirstAt + TTL);
//   - inserting a new key while full evicts the oldest entry first, so a
//     flood of unmatchable callbacks can never grow memory without bound.
type PendingRegistry struct {
	mu       sync.Mutex
	max      int
	ttl      time.Duration
	now      func() time.Time
	seq      uint64
	entries  map[string]*PendingEntry
	orderIdx map[uint64]string // orderID -> key (one pending notification per order)

	evictions   int64
	expirations int64
}

// PendingConfig configures the registry bounds.
type PendingConfig struct {
	MaxEntries int
	TTL        time.Duration
	Now        func() time.Time
}

// NewPendingRegistry creates a registry with the given bounds. Non-positive
// values fall back to safe defaults (max=4096, ttl=5m).
func NewPendingRegistry(cfg PendingConfig) *PendingRegistry {
	max := cfg.MaxEntries
	if max <= 0 {
		max = 4096
	}
	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &PendingRegistry{
		max:      max,
		ttl:      ttl,
		now:      now,
		entries:  make(map[string]*PendingEntry),
		orderIdx: make(map[uint64]string),
	}
}

// Len returns the current number of tracked pending entries.
func (r *PendingRegistry) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.entries)
}

// Max returns the configured cap.
func (r *PendingRegistry) Max() int { return r.max }

// Add inserts (or refreshes the retry metadata of) a pending callback.
// It returns the entry and the keys evicted to stay under the cap. An existing
// key keeps its original hard expiry (the wait window is not extended by
// repeated not-found responses).
func (r *PendingRegistry) Add(cb Callback) (*PendingEntry, []string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.now()
	if existing, ok := r.entries[cb.Key]; ok {
		existing.Attempts++
		existing.LastTryAt = now
		return existing, nil
	}
	// One pending slot per order: if a different key already waits for the
	// same order, keep the first one (same order convergence target).
	if key, ok := r.orderIdx[cb.OrderID]; ok && key != cb.Key {
		if e, ok := r.entries[key]; ok {
			e.Attempts++
			e.LastTryAt = now
			return e, nil
		}
	}

	var evicted []string
	for len(r.entries) >= r.max {
		oldest := r.oldestLocked()
		if oldest == nil {
			break
		}
		r.removeLocked(oldest.Key)
		evicted = append(evicted, oldest.Key)
		r.evictions++
	}

	r.seq++
	entry := &PendingEntry{
		Key:       cb.Key,
		OrderID:   cb.OrderID,
		Callback:  cb,
		Seq:       r.seq,
		FirstAt:   now,
		LastTryAt: now,
		ExpiresAt: now.Add(r.ttl),
	}
	r.entries[cb.Key] = entry
	r.orderIdx[cb.OrderID] = cb.Key
	return entry, evicted
}

// Remove drops an entry (after a successful attach/delivery).
func (r *PendingRegistry) Remove(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.removeLocked(key)
}

// Expire removes all entries whose hard TTL has elapsed and returns them.
func (r *PendingRegistry) Expire() []*PendingEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	var expired []*PendingEntry
	for key, e := range r.entries {
		if !now.Before(e.ExpiresAt) {
			expired = append(expired, e)
			r.removeLocked(key)
			r.expirations++
		}
	}
	return expired
}

// Snapshot returns a copy of all pending entries ordered by FirstAt.
func (r *PendingRegistry) Snapshot() []*PendingEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*PendingEntry, 0, len(r.entries))
	for _, e := range r.entries {
		cp := *e
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].FirstAt.Before(out[j].FirstAt) })
	return out
}

// Counters returns eviction/expiration totals.
func (r *PendingRegistry) Counters() (evictions, expirations int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evictions, r.expirations
}

func (r *PendingRegistry) oldestLocked() *PendingEntry {
	var oldest *PendingEntry
	for _, e := range r.entries {
		if oldest == nil || e.Seq < oldest.Seq {
			oldest = e
		}
	}
	return oldest
}

func (r *PendingRegistry) removeLocked(key string) bool {
	e, ok := r.entries[key]
	if !ok {
		return false
	}
	delete(r.entries, key)
	if r.orderIdx[e.OrderID] == key {
		delete(r.orderIdx, e.OrderID)
	}
	return true
}
