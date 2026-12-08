package settlement

import (
	"sync"
	"time"
)

// slot is the per-key coordination state for in-process idempotency.
type slot struct {
	done chan struct{}

	committed bool
	ack       Ack
	err       error
}

// DedupLedger guarantees that for each Callback.Key at most one caller performs
// the effective accounting. Concurrent deliveries of the same key are
// coalesced onto the winning caller's result: losers wait for the winner and
// then receive the same Ack. A failed winner releases the key so a subsequent
// delivery can retry.
//
// The ledger itself never performs I/O; it is the fast concurrency boundary
// that keeps the callback interface off the storage lock path.
type DedupLedger struct {
	mu    sync.Mutex
	slots map[string]*slot

	// counters (guarded by mu via atomic-ish access through methods)
	effective  int64
	duplicates int64
	conflicts  int64
}

// NewDedupLedger creates an empty ledger.
func NewDedupLedger() *DedupLedger {
	return &DedupLedger{slots: make(map[string]*slot)}
}

// AcquireResult describes the caller's role after Acquire.
type AcquireResult struct {
	// Slot is the coordination slot. Callers must call Commit or Abort exactly
	// once when Acquired is true.
	Slot *slot
	// Acquired is true for the single winning caller that must perform the
	// effective write.
	Acquired bool
	// Ack is the settled result for an already-committed key.
	Ack Ack
}

// Acquire reserves the key for the winning caller or returns the settled /
// in-flight slot for duplicate callers.
func (l *DedupLedger) Acquire(key string) AcquireResult {
	l.mu.Lock()
	defer l.mu.Unlock()

	if s, ok := l.slots[key]; ok {
		if s.committed {
			l.duplicates++
			return AcquireResult{Slot: s, Ack: s.ack}
		}
		// Another caller is currently performing the effective write.
		return AcquireResult{Slot: s}
	}

	s := &slot{done: make(chan struct{})}
	l.slots[key] = s
	return AcquireResult{Slot: s, Acquired: true}
}

// Wait blocks until an in-flight slot settles and returns its Ack/error.
func (s *slot) Wait() (Ack, error) {
	<-s.done
	return s.ack, s.err
}

// Committed reports whether the slot already holds a final result.
func (s *slot) Committed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// Commit publishes the winning result and wakes all coalesced waiters.
func (l *DedupLedger) Commit(key string, ack Ack, conflict bool) {
	l.mu.Lock()
	s := l.slots[key]
	if s != nil && !s.committed {
		s.committed = true
		s.ack = ack
		close(s.done)
		l.effective++
		if conflict {
			l.conflicts++
		}
	}
	l.mu.Unlock()
}

// Abort releases a failed acquisition so the key can be retried by a later
// delivery. Waiters (if any) receive the error.
func (l *DedupLedger) Abort(key string, err error) {
	l.mu.Lock()
	s := l.slots[key]
	if s != nil && !s.committed {
		s.err = err
		s.committed = true // settle waiters with the error
		close(s.done)
		delete(l.slots, key)
	}
	l.mu.Unlock()
}

// Snapshot returns a point-in-time copy of ledger counters.
func (l *DedupLedger) Snapshot() LedgerCounters {
	l.mu.Lock()
	defer l.mu.Unlock()
	return LedgerCounters{
		Keys:       int64(len(l.slots)),
		Effective:  l.effective,
		Duplicates: l.duplicates,
		Conflicts:  l.conflicts,
	}
}

// LedgerCounters are the ledger's observability counters.
type LedgerCounters struct {
	Keys       int64
	Effective  int64
	Duplicates int64
	Conflicts  int64
}

// now is indirection so tests can pin time if ever needed.
var nowFunc = time.Now
