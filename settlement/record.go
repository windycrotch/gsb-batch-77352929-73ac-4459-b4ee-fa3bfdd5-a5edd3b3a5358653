package settlement

import (
	"context"
	"sync"
	"time"
)

// Record is the single effective local transaction record for a callback key.
// In the payment service it maps onto models.Transaction (one row per payment).
type Record struct {
	Key          string
	OrderID      uint64
	PaymentID    string
	UserID       uint64
	CustomerID   string
	TotalPrice   int64
	SettledPrice int64
	Currency     string
	Status       Status
	RawStatus    string
	EventType    string
	CreatedAt    time.Time
}

// RecordStore is the durable(ish) accounting sink for effective callbacks.
// Implementations must provide insert-if-absent semantics so that even a
// retried winning path cannot create two effective records for one Key.
type RecordStore interface {
	// PutEffective inserts rec when Key is absent. It returns created=true
	// for the call that owned the insert and created=false when a record with
	// the same Key already existed.
	PutEffective(ctx context.Context, rec *Record) (created bool, err error)
	// Get returns the record for key, or a ErrRecordNotFound-wrapping error.
	Get(ctx context.Context, key string) (*Record, error)
	// Count returns the number of distinct effective records.
	Count(ctx context.Context) (int, error)
}

// ErrRecordNotFound is returned by RecordStore.Get for unknown keys.
var ErrRecordNotFound = errRecordNotFound{}

type errRecordNotFound struct{}

func (errRecordNotFound) Error() string { return "settlement: record not found" }

// MemoryRecordStore is the concurrency-safe in-memory RecordStore used by the
// local sample and tests. Its footprint is O(distinct callback keys).
type MemoryRecordStore struct {
	mu      sync.RWMutex
	records map[string]*Record
}

// NewMemoryRecordStore creates an empty in-memory record store.
func NewMemoryRecordStore() *MemoryRecordStore {
	return &MemoryRecordStore{records: make(map[string]*Record)}
}

// PutEffective implements RecordStore.
func (s *MemoryRecordStore) PutEffective(_ context.Context, rec *Record) (bool, error) {
	if rec == nil || rec.Key == "" {
		return false, ErrInvalidCallback
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.records[rec.Key]; ok {
		// Keep the first effective record immutable; report the existing one.
		*rec = *existing
		return false, nil
	}
	cp := *rec
	if cp.CreatedAt.IsZero() {
		cp.CreatedAt = time.Now().UTC()
	}
	s.records[rec.Key] = &cp
	return true, nil
}

// Get implements RecordStore.
func (s *MemoryRecordStore) Get(_ context.Context, key string) (*Record, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.records[key]
	if !ok {
		return nil, ErrRecordNotFound
	}
	cp := *rec
	return &cp, nil
}

// Count implements RecordStore.
func (s *MemoryRecordStore) Count(_ context.Context) (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.records), nil
}

// Keys returns the distinct record keys (test/inspection helper).
func (s *MemoryRecordStore) Keys() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.records))
	for k := range s.records {
		out = append(out, k)
	}
	return out
}
