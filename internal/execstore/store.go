// Package execstore keeps an in-memory ring buffer of asynchronous action
// execution records, queryable via the /api/executions endpoint.
//
// Each request_id appears at most once in the buffer: Add is idempotent for a
// previously accepted request and reports the existing record instead of
// creating a second one. A record moves from "running" to exactly one terminal
// status (succeeded or failed); Complete only applies to a still-running
// record, so late completions or shutdown sweeps can never overwrite an
// already-finalized execution.
package execstore

import (
	"sync"
	"time"
)

// Record statuses.
const (
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
)

// DefaultCapacity is the number of records kept in memory. It is deliberately
// generous so that a burst of accepted requests (hundreds) can never evict a
// running record before it reaches a terminal state.
const DefaultCapacity = 4096

// Record describes one asynchronous execution.
type Record struct {
	RequestID  string    `json:"request_id"`
	Config     string    `json:"config"`
	Rule       string    `json:"rule"`
	Status     string    `json:"status"` // running | succeeded | failed
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at,omitempty"` // zero while running
	Duration   string    `json:"duration,omitempty"`
	// ExitCode of the command/script; -1 for failures without an exit code
	// (webhook errors, timeouts, panics, shutdown drain).
	ExitCode int    `json:"exit_code"`
	Error    string `json:"error,omitempty"`
}

// Store is a mutex-guarded ring buffer of execution records.
// The zero value is not usable; create one with NewStore.
type Store struct {
	mu       sync.Mutex
	records  []Record
	capacity int
	next     int  // next write position
	wrapped  bool // true once the buffer has wrapped at least once
	// index maps request_id -> slot for O(1) duplicate lookups and completion
	// updates
	index map[string]int
	// persist is the optional on-disk backing (nil = memory only)
	persist *persistState
}

// NewStore creates a Store holding at most capacity records.
// Non-positive capacities fall back to DefaultCapacity.
func NewStore(capacity int) *Store {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Store{
		records:  make([]Record, capacity),
		capacity: capacity,
		index:    make(map[string]int, capacity),
	}
}

// Capacity returns the maximum number of records the store keeps.
func (s *Store) Capacity() int {
	return s.capacity
}

// Add inserts a new record (status running) and returns (record, true).
// If a record with the same request_id is already present, Add does not
// create a second one: it returns the existing record and false. This makes
// acceptance idempotent even when two identical requests race.
// When the buffer is full the oldest record is evicted.
func (s *Store) Add(r Record) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if r.RequestID != "" {
		if slot, ok := s.index[r.RequestID]; ok {
			return s.records[slot], false
		}
	}

	slot := s.next
	// Evict the record currently occupying this slot
	if old := s.records[slot]; old.RequestID != "" {
		delete(s.index, old.RequestID)
	}

	s.records[slot] = r
	if r.RequestID != "" {
		s.index[r.RequestID] = slot
	}
	s.next = (s.next + 1) % s.capacity
	if s.next == 0 {
		s.wrapped = true
	}
	s.markDirty()
	return r, true
}

// Lookup returns a copy of the record for requestID, if present.
func (s *Store) Lookup(requestID string) (Record, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	slot, ok := s.index[requestID]
	if !ok {
		return Record{}, false
	}
	return s.records[slot], true
}

// Complete finalizes the record identified by requestID, but only while it is
// still running. A record that already reached a terminal state is left
// untouched (first terminal transition wins), which keeps late writes from
// producing a second, contradictory outcome. When the record has already
// been evicted from the ring buffer the call is a silent no-op.
func (s *Store) Complete(requestID string, status string, exitCode int, errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	slot, ok := s.index[requestID]
	if !ok {
		return
	}
	r := &s.records[slot]
	if r.RequestID != requestID || r.Status != StatusRunning {
		return
	}
	finalize(r, status, exitCode, errMsg)
	s.markDirty()
}

// FailRunning marks every still-running record as failed with the given error
// and returns how many records were updated. Used by graceful shutdown to
// guarantee that no record outlives the drain window in a "running" state.
func (s *Store) FailRunning(exitCode int, errMsg string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for i := range s.records {
		r := &s.records[i]
		if r.RequestID != "" && r.Status == StatusRunning {
			finalize(r, StatusFailed, exitCode, errMsg)
			n++
		}
	}
	if n > 0 {
		s.markDirty()
	}
	return n
}

// RunningCount returns the number of records currently in the running state.
func (s *Store) RunningCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for i := range s.records {
		if s.records[i].RequestID != "" && s.records[i].Status == StatusRunning {
			n++
		}
	}
	return n
}

// Count returns the number of occupied slots in the ring buffer.
func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wrapped {
		return s.capacity
	}
	return s.next
}

// finalize applies a terminal status to a record. The caller must hold the
// store lock and have verified the record is still running.
func finalize(r *Record, status string, exitCode int, errMsg string) {
	r.Status = status
	r.FinishedAt = time.Now()
	r.Duration = r.FinishedAt.Sub(r.StartedAt).Round(time.Millisecond).String()
	r.ExitCode = exitCode
	r.Error = errMsg
}

// List returns up to limit records, newest first. A non-positive limit means
// "all records currently held"; limits larger than the capacity are clamped.
func (s *Store) List(limit int) []Record {
	s.mu.Lock()
	defer s.mu.Unlock()

	count := s.capacity
	if !s.wrapped {
		count = s.next
	}
	if limit <= 0 || limit > count {
		limit = count
	}

	out := make([]Record, 0, limit)
	// Walk backwards from the most recently written slot
	for i := 0; i < limit; i++ {
		slot := (s.next - 1 - i + s.capacity*2) % s.capacity
		if s.records[slot].RequestID == "" {
			break
		}
		out = append(out, s.records[slot])
	}
	return out
}
