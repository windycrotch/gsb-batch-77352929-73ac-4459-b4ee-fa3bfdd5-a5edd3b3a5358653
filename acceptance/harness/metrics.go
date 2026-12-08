package harness

import (
	"sort"
	"time"
)

// Percentile returns the p-th percentile (0 < p <= 100) using the nearest-rank
// method on a copy of the samples. The copy matters: callers keep their raw
// data and may ask for several percentiles without the first call reordering
// the second's input.
func Percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), samples...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	if p <= 0 {
		p = 1
	}
	rank := int(float64(len(cp))*p/100.0 + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(cp) {
		rank = len(cp)
	}
	return cp[rank-1]
}

// ServerMetrics is written as JSON on every shutdown and served at /metrics.
type ServerMetrics struct {
	// AdmissionLatencies measure request-entry to supervised-work start, which
	// is the "trigger to start of execution" budget. They exclude the work
	// itself so a slow worker cannot inflate the scheduling number.
	AdmissionLatencies []time.Duration `json:"-"`
	AdmissionSamples   int             `json:"admissionSamples"`
	AdmissionP50       time.Duration   `json:"admissionP50"`
	AdmissionP95       time.Duration   `json:"admissionP95"`
	AdmissionP99       time.Duration   `json:"admissionP99"`

	// TerminalOffsets are signal-to-terminal latencies of every unit open when
	// the last shutdown began. Their P99 is the shutdown terminal P99.
	TerminalOffsets []time.Duration `json:"-"`
	// TerminalByOutcome counts terminal lifecycle events observed per outcome,
	// independently of the latency slice. It proves the observer saw the
	// grace-deadline units even if their offsets are excluded.
	TerminalByOutcome map[string]int64 `json:"terminalByOutcome"`
	TerminalP99       time.Duration    `json:"terminalP99"`

	// HeapSamples are HeapAlloc readings paired with time-since-start. The
	// first samples establish the baseline the drain is compared against.
	HeapBytesBaseline uint64       `json:"heapBytesBaseline"`
	HeapBytesPeak     uint64       `json:"heapBytesPeak"`
	HeapGrowthDrain   uint64       `json:"heapGrowthDrain"`
	HeapSamples       []HeapSample `json:"heapSamples"`

	OverlapRuns     int64            `json:"overlapRuns"`
	OverlapSkipped  int64            `json:"overlapSkipped"`
	MaxConcurrent   map[string]int64 `json:"maxConcurrent"`
	Shutdown        *ShutdownMetrics `json:"shutdown,omitempty"`
	AcceptedBatches int64            `json:"acceptedBatches"`
	RejectedBatches int64            `json:"rejectedBatches"`
}

// HeapSample is one memory reading.
type HeapSample struct {
	At      time.Duration `json:"at"`
	Bytes   uint64        `json:"bytes"`
	InDrain bool          `json:"inDrain"`
}

// ShutdownMetrics captures one coordinated shutdown.
type ShutdownMetrics struct {
	SignalAt      time.Time        `json:"signalAt"`
	ExitAt        time.Time        `json:"exitAt"`
	TotalDuration time.Duration    `json:"totalDuration"`
	Rejected      int64            `json:"rejected"`
	ByOutcome     map[string]int64 `json:"byOutcome"`
	TimedOut      bool             `json:"timedOut"`
}

// Finalize computes the derived percentile fields before the metrics are
// serialized.
func (m *ServerMetrics) Finalize() {
	m.AdmissionSamples = len(m.AdmissionLatencies)
	m.AdmissionP50 = Percentile(m.AdmissionLatencies, 50)
	m.AdmissionP95 = Percentile(m.AdmissionLatencies, 95)
	m.AdmissionP99 = Percentile(m.AdmissionLatencies, 99)
	m.TerminalP99 = Percentile(m.TerminalOffsets, 99)
}
