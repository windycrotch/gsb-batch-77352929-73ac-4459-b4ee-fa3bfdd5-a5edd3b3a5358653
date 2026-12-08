// Package fakesub provides a local, deterministic fake subtitle source for
// acceptance tests and repeatable demos of the batch verification service.
//
// It implements github.com/m314dev/subapi.Source in-process (no network, no
// real subtitle site, no video file). The fake speech data is a regular
// grid of onset times; GridSpeech builds the matching SRT from the same
// grid, so the real audio matcher (subtitles.Speech.Match) accepts it.
//
// Every simulated download is instrumented: callers can observe the peak
// number of concurrent downloads, total fetch count, per-candidate fetch
// counts and whether any download is still in flight. Fetch honors
// context cancellation, so a batch cancelled on first hit or on shutdown
// releases every simulated download promptly.
package fakesub

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/m314dev/subapi"
)

// Spec is one candidate a fake source returns.
type Spec struct {
	// ID is the source-local candidate id. Candidates with the same ID are
	// the same candidate for dedup purposes. Empty IDs get a generated one.
	ID string

	// Release is the release name shown in responses and logs.
	Release string

	// Correct makes Fetch return the SRT that matches the grid speech built
	// by GridSpeech. Exactly one candidate per scenario is usually Correct.
	Correct bool

	// FileShift places the correct SRT's cues FileShift seconds away from
	// the speech onsets (positive = the file is late). The matcher reports
	// the opposite offset.
	FileShift float64

	// CueCount overrides the default grid size for a Correct candidate.
	CueCount int

	// Spacing is the seconds between grid cues for a Correct candidate.
	Spacing float64

	// Wrong makes Fetch return a deterministic SRT on a different rhythm,
	// which the matcher rejects. Ignored when SRT is set.
	Wrong bool

	// SRT is an explicit subtitle payload returned by Fetch. When set it
	// overrides both Correct and Wrong generation.
	SRT []byte

	// Delay simulates network/download latency inside Fetch.
	Delay time.Duration

	// AlwaysFail makes every Fetch call return an error (a dead source).
	AlwaysFail bool

	// FailFirst makes the first FailFirst Fetch calls for this candidate
	// return an error, then succeeds (a flaky candidate).
	FailFirst int
}

// Source is a scripted subapi.Source.
type Source struct {
	name string

	findDelay time.Duration

	mu     sync.Mutex
	def    []Spec
	byLang map[string][]Spec

	findCalls  atomic.Int64
	fetchCalls atomic.Int64
	inFlight   atomic.Int64
	maxFlight  atomic.Int64

	dlMu     sync.Mutex
	dlByID   map[string]*atomic.Int64
	attempts map[string]*atomic.Int64
}

// New creates a fake source named name returning specs for every query.
func New(name string, specs ...Spec) *Source {
	s := &Source{
		name:     name,
		def:      append([]Spec(nil), specs...),
		byLang:   make(map[string][]Spec),
		dlByID:   make(map[string]*atomic.Int64),
		attempts: make(map[string]*atomic.Int64),
	}
	for i := range s.def {
		if s.def[i].ID == "" {
			s.def[i].ID = fmt.Sprintf("%s-%02d", name, i)
		}
		if s.def[i].Release == "" {
			s.def[i].Release = s.def[i].ID
		}
	}
	return s
}

// WithLang scripts different candidates for queries with the given Lang.
// It returns s for chaining.
func (s *Source) WithLang(lang string, specs ...Spec) *Source {
	cp := append([]Spec(nil), specs...)
	for i := range cp {
		if cp[i].ID == "" {
			cp[i].ID = fmt.Sprintf("%s/%s-%02d", s.name, lang, i)
		}
		if cp[i].Release == "" {
			cp[i].Release = cp[i].ID
		}
	}
	s.mu.Lock()
	s.byLang[lang] = cp
	s.mu.Unlock()
	return s
}

// SetFindDelay adds latency to Find calls.
func (s *Source) SetFindDelay(d time.Duration) *Source {
	s.findDelay = d
	return s
}

// Name implements subapi.Source.
func (s *Source) Name() string { return s.name }

// Find implements subapi.Source. It returns one subapi.Candidate per spec;
// the Candidate.Fetch closure is where the scripted behavior lives.
func (s *Source) Find(ctx context.Context, q subapi.Query) ([]subapi.Candidate, error) {
	s.findCalls.Add(1)
	if s.findDelay > 0 {
		select {
		case <-time.After(s.findDelay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	s.mu.Lock()
	specs := s.def
	if langSpecs, ok := s.byLang[q.Lang]; ok {
		specs = langSpecs
	} else if langSpecs, ok := s.byLang[normalizeLang(q.Lang)]; ok {
		specs = langSpecs
	}
	specs = append([]Spec(nil), specs...)
	s.mu.Unlock()

	out := make([]subapi.Candidate, 0, len(specs))
	for i := range specs {
		sp := specs[i]
		out = append(out, subapi.Candidate{
			Source:  s.name,
			Release: sp.Release,
			ID:      sp.ID,
			Fetch: func(ctx context.Context) ([]byte, error) {
				return s.fetch(ctx, sp)
			},
		})
	}
	return out, nil
}

func (s *Source) fetch(ctx context.Context, sp Spec) ([]byte, error) {
	s.fetchCalls.Add(1)
	cur := s.inFlight.Add(1)
	for {
		peak := s.maxFlight.Load()
		if cur <= peak || s.maxFlight.CompareAndSwap(peak, cur) {
			break
		}
	}
	defer s.inFlight.Add(-1)

	s.dlMu.Lock()
	counter := s.dlByID[sp.ID]
	if counter == nil {
		counter = &atomic.Int64{}
		s.dlByID[sp.ID] = counter
	}
	s.dlMu.Unlock()
	counter.Add(1)

	if sp.AlwaysFail {
		return nil, fmt.Errorf("%s: candidate %s: simulated source failure", s.name, sp.Release)
	}
	if sp.FailFirst > 0 {
		s.dlMu.Lock()
		att := s.attempts[sp.ID]
		if att == nil {
			att = &atomic.Int64{}
			s.attempts[sp.ID] = att
		}
		s.dlMu.Unlock()
		if n := att.Add(1); n <= int64(sp.FailFirst) {
			return nil, fmt.Errorf("%s: candidate %s: injected failure #%d", s.name, sp.Release, n)
		}
	}

	if sp.Delay > 0 {
		t := time.NewTimer(sp.Delay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	switch {
	case sp.SRT != nil:
		return append([]byte(nil), sp.SRT...), nil
	case sp.Correct:
		n := sp.CueCount
		if n <= 0 {
			n = 80
		}
		spacing := sp.Spacing
		if spacing <= 0 {
			spacing = 4
		}
		_, data := GridSpeech(n, spacing, 2.0, sp.FileShift)
		return data, nil
	case sp.Wrong:
		n := sp.CueCount
		if n <= 0 {
			n = 80
		}
		return WrongSRT(n, int64(^uint(0)>>1)&0x5eed+int64(len(sp.ID))), nil
	default:
		// A plain spec with no payload behaves like a small valid but
		// non-matching subtitle.
		return WrongSRT(40, 0xc0ffee+int64(len(sp.ID))), nil
	}
}

// FindCalls returns how many Find calls were made.
func (s *Source) FindCalls() int64 { return s.findCalls.Load() }

// FetchCalls returns how many Candidate.Fetch calls were made.
func (s *Source) FetchCalls() int64 { return s.fetchCalls.Load() }

// InFlight returns the number of downloads currently inside Fetch.
func (s *Source) InFlight() int64 { return s.inFlight.Load() }

// MaxInFlight returns the peak concurrent Fetch invocations observed.
func (s *Source) MaxInFlight() int64 { return s.maxFlight.Load() }

// DownloadsFor returns the number of Fetch calls for the given candidate ID.
func (s *Source) DownloadsFor(id string) int64 {
	s.dlMu.Lock()
	defer s.dlMu.Unlock()
	if c := s.dlByID[id]; c != nil {
		return c.Load()
	}
	return 0
}

// ResetCounters zeroes all observability counters. Scripted specs stay.
func (s *Source) ResetCounters() {
	s.findCalls.Store(0)
	s.fetchCalls.Store(0)
	s.inFlight.Store(0)
	s.maxFlight.Store(0)
	s.dlMu.Lock()
	s.dlByID = make(map[string]*atomic.Int64)
	s.attempts = make(map[string]*atomic.Int64)
	s.dlMu.Unlock()
}

// WaitDrained polls until no Fetch is in flight or the timeout elapses. It
// reports whether the source drained.
func (s *Source) WaitDrained(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if s.inFlight.Load() == 0 {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return s.inFlight.Load() == 0
}

func normalizeLang(l string) string {
	out := make([]byte, 0, len(l))
	for i := 0; i < len(l); i++ {
		c := l[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		out = append(out, c)
	}
	return string(out)
}
