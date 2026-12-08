package settlement

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics holds the convergence counters for one Ingress instance. All methods
// are safe for concurrent use.
type Metrics struct {
	received       atomic.Int64
	effective      atomic.Int64
	duplicates     atomic.Int64
	conflicts      atomic.Int64
	recordWrites   atomic.Int64
	outboxEnqueued atomic.Int64
	delivered      atomic.Int64
	deliveryCalls  atomic.Int64
	retries        atomic.Int64
	parked         atomic.Int64
	pendingEvict   atomic.Int64
	pendingExpire  atomic.Int64
	deadLettered   atomic.Int64
}

// MetricsSnapshot is an immutable point-in-time view of Metrics.
type MetricsSnapshot struct {
	Received       int64
	Effective      int64
	Duplicates     int64
	Conflicts      int64
	RecordWrites   int64
	OutboxEnqueued int64
	Delivered      int64
	DeliveryCalls  int64
	Retries        int64
	Parked         int64
	PendingEvicted int64
	PendingExpired int64
	DeadLettered   int64
}

func (m *Metrics) snapshot() MetricsSnapshot {
	return MetricsSnapshot{
		Received:       m.received.Load(),
		Effective:      m.effective.Load(),
		Duplicates:     m.duplicates.Load(),
		Conflicts:      m.conflicts.Load(),
		RecordWrites:   m.recordWrites.Load(),
		OutboxEnqueued: m.outboxEnqueued.Load(),
		Delivered:      m.delivered.Load(),
		DeliveryCalls:  m.deliveryCalls.Load(),
		Retries:        m.retries.Load(),
		Parked:         m.parked.Load(),
		PendingEvicted: m.pendingEvict.Load(),
		PendingExpired: m.pendingExpire.Load(),
		DeadLettered:   m.deadLettered.Load(),
	}
}

// Histogram is a mutex-protected sample of durations with percentile queries.
// It is used for the callback latency budget measurement.
type Histogram struct {
	mu     sync.Mutex
	values []time.Duration
}

// NewHistogram creates an empty histogram.
func NewHistogram() *Histogram { return &Histogram{} }

// Observe appends a sample.
func (h *Histogram) Observe(d time.Duration) {
	h.mu.Lock()
	h.values = append(h.values, d)
	h.mu.Unlock()
}

// Len returns the sample count.
func (h *Histogram) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.values)
}

// Percentile returns the p-th percentile (0..100) using nearest-rank over a
// sorted copy of the samples.
func (h *Histogram) Percentile(p float64) time.Duration {
	h.mu.Lock()
	values := make([]time.Duration, len(h.values))
	copy(values, h.values)
	h.mu.Unlock()
	return PercentileDuration(values, p)
}

// Sorted returns a sorted copy of the samples.
func (h *Histogram) Sorted() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]time.Duration, len(h.values))
	copy(out, h.values)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// PercentileDuration computes the nearest-rank percentile of an arbitrary
// duration slice (the input is copied and sorted, not mutated).
func PercentileDuration(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(values))
	copy(sorted, values)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if p <= 0 {
		return sorted[0]
	}
	if p >= 100 {
		return sorted[len(sorted)-1]
	}
	// Nearest-rank percentile (ceil), the conservative textbook convention:
	// rank = ceil(p/100 * N), clamped to [1, N]. For the 200-sample budget
	// burst p95/p99 land on exact ranks 190/198.
	rank := int(math.Ceil(float64(len(sorted)) * p / 100.0))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

// BudgetVerdict is the measured latency/memory budget result for one burst.
type BudgetVerdict struct {
	N           int
	Duplicates  int
	P50         time.Duration
	P95         time.Duration
	P99         time.Duration
	Max         time.Duration
	P95Limit    time.Duration
	P99Limit    time.Duration
	HeapDeltaMB float64
	HeapLimitMB float64
	LatencyPass bool
	MemoryPass  bool
	Pass        bool
	ReportLine  string
}

// FormatReport renders a single machine/grep-friendly evidence line.
func (v BudgetVerdict) FormatReport() string {
	return fmt.Sprintf(
		"CALLBACK_BUDGET n=%d duplicates=%d p50=%s p95=%s(limit=%s pass=%v) p99=%s(limit=%s pass=%v) max=%s heap_delta=%.2fMB(limit=%.0fMB pass=%v) overall=%v",
		v.N, v.Duplicates, v.P50, v.P95, v.P95Limit, v.LatencyPass,
		v.P99, v.P99Limit, v.LatencyPass, v.Max, v.HeapDeltaMB, v.HeapLimitMB, v.MemoryPass, v.Pass)
}
