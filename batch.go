package subtitles

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/m314dev/subapi"
)

// Batch tuning defaults. The acceptance budget (20 candidates, concurrency
// 4, P95 <= 800ms on local fakes) is met with these.
const (
	DefaultConcurrency     = 4
	DefaultCoalesceWindow  = 2 * time.Second
	DefaultFailureLimit    = 3
	DefaultShutdownGrace   = 5 * time.Second
	DefaultMaxConcurrency  = 64
	maxBatchErrorsRecorded = 64
)

// Batch outcome statuses.
const (
	StatusMatched   = "matched"
	StatusNoMatch   = "no_match"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// Config tunes a batch Service.
type Config struct {
	// Concurrency is the default per-request worker cap. Request.Concurrency
	// overrides it, clamped to MaxConcurrency.
	Concurrency int

	// CoalesceWindow is how long a finished identical request is replayed and
	// how long in-flight identical requests share one run. 0 means the
	// DefaultCoalesceWindow (2s); a negative value disables coalescing.
	CoalesceWindow time.Duration

	// FailureLimit is the number of consecutive failures one source may
	// have within a request before its remaining candidates are skipped.
	FailureLimit int

	// ShutdownGrace is the budget Shutdown allows for in-flight handlers to
	// converge. The process-level signal path uses the same 5s target.
	ShutdownGrace time.Duration

	// MaxConcurrency clamps request-supplied concurrency.
	MaxConcurrency int

	// BatchTimeout, when positive, bounds one batch run. 0 = no deadline
	// beyond cancellation from first-hit or Shutdown.
	BatchTimeout time.Duration

	Logger *log.Logger

	// Now is the clock used by the coalescer window. Tests inject a fake
	// clock; nil means time.Now.
	Now func() time.Time
}

func (c Config) withDefaults() Config {
	if c.Concurrency <= 0 {
		c.Concurrency = DefaultConcurrency
	}
	if c.CoalesceWindow == 0 {
		c.CoalesceWindow = DefaultCoalesceWindow
	}
	if c.FailureLimit <= 0 {
		c.FailureLimit = DefaultFailureLimit
	}
	if c.ShutdownGrace <= 0 {
		c.ShutdownGrace = DefaultShutdownGrace
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = DefaultMaxConcurrency
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	return c
}

// BatchStats is the observable diagnostics for one batch run.
type BatchStats struct {
	Languages   []string      `json:"languages"`
	Concurrency int           `json:"concurrency"`
	Discovered  int           `json:"candidates_discovered"`
	Planned     int           `json:"candidates_planned"`
	Downloads   int64         `json:"downloads"`
	DownloadsOK int64         `json:"downloads_ok"`
	Verified    int64         `json:"verified"`
	Rejected    int64         `json:"rejected"`
	Matched     int64         `json:"matched"`
	Cancelled   int64         `json:"cancelled"`
	Skipped     int64         `json:"skipped_breaker"`
	ElapsedMS   int64         `json:"elapsed_ms"`
	Sources     []SourceStat  `json:"sources"`
	Errors      []SourceError `json:"errors,omitempty"`
}

// SourceStat is the per-source accounting for one batch.
type SourceStat struct {
	Name                string `json:"name"`
	FindCalls           int64  `json:"find_calls"`
	FindErrors          int64  `json:"find_errors"`
	Candidates          int64  `json:"candidates"`
	Downloads           int64  `json:"downloads"`
	DownloadErrors      int64  `json:"download_errors"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	Tripped             bool   `json:"tripped"`
	SkippedCandidates   int64  `json:"skipped_candidates"`
}

// SourceError is one isolated source/candidate failure.
type SourceError struct {
	Source    string `json:"source"`
	Stage     string `json:"stage"` // find | download | verify
	Candidate string `json:"candidate,omitempty"`
	Error     string `json:"error"`
}

// BatchOutcome is the result of one batch run, independent of HTTP.
type BatchOutcome struct {
	Status     string
	HTTPStatus int
	Message    string
	Winner     *Result
	SpeechOK   bool
	Stats      BatchStats
}

// Service is the concurrent, coalescing, shutdown-aware batch verifier.
type Service struct {
	sources   []subapi.Source
	cfg       Config
	logger    *log.Logger
	coalescer *Coalescer

	root       context.Context
	cancelRoot context.CancelFunc

	wg           sync.WaitGroup // in-flight HTTP handlers
	accepting    atomic.Bool
	shutdownOnce sync.Once
	pro          *subapi.SubDL
}

// NewService builds a Service over sources.
func NewService(sources []subapi.Source, cfg Config) *Service {
	cfg = cfg.withDefaults()
	root, cancel := context.WithCancel(context.Background())
	s := &Service{
		sources:    sources,
		cfg:        cfg,
		logger:     cfg.Logger,
		coalescer:  NewCoalescer(cfg.CoalesceWindow, cfg.Now),
		root:       root,
		cancelRoot: cancel,
	}
	s.accepting.Store(true)
	for _, src := range sources {
		if sd, ok := src.(*subapi.SubDL); ok {
			s.pro = sd
			break
		}
	}
	return s
}

// Config returns the resolved configuration (mainly for tests/inspection).
func (s *Service) Config() Config { return s.cfg }

// Accepting reports whether the service is still taking new requests.
func (s *Service) Accepting() bool { return s.accepting.Load() }

// Shutdown stops new requests, cancels every in-flight batch and waits for
// the HTTP handlers tracked by the service to converge. It is idempotent.
// The passed context bounds the wait (the signal path uses the 5s budget).
func (s *Service) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		s.accepting.Store(false)
		s.cancelRoot()
		s.logf("batch service shutting down; cancelling in-flight work")
	})
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) logf(format string, args ...any) {
	if s.logger != nil {
		s.logger.Printf(format, args...)
	}
}

// Handler returns the HTTP mux for the batch endpoint and the legacy AI
// routes. The package-level Handler function is a thin wrapper around it.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /subtitle", s.handleSubtitle)
	mux.HandleFunc("GET /health", s.handleHealth)
	if s.pro != nil {
		mountAI(mux, s.pro)
	}
	return mux
}

func (s *Service) handleHealth(w http.ResponseWriter, r *http.Request) {
	names := make([]string, len(s.sources))
	for i, src := range s.sources {
		names[i] = src.Name()
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"ok":            true,
		"accepting":     s.accepting.Load(),
		"shutting_down": !s.accepting.Load(),
		"sources":       names,
		"ai":            s.pro != nil,
		"concurrency":   s.cfg.Concurrency,
		"coalesce_ms":   s.cfg.CoalesceWindow.Milliseconds(),
		"failure_limit": s.cfg.FailureLimit,
	})
}

func (s *Service) handleSubtitle(w http.ResponseWriter, r *http.Request) {
	// Track every handler from entry so Shutdown's WaitGroup also covers a
	// request that is still decoding its body when the stop signal arrives.
	s.wg.Add(1)
	defer s.wg.Done()

	if !s.accepting.Load() {
		httpError(w, http.StatusServiceUnavailable, "service is shutting down")
		return
	}
	var req Request
	if !decode(w, r, &req) {
		return
	}
	langs := NormalizeLangs(req)
	if len(langs) == 0 {
		httpError(w, http.StatusBadRequest, "lang is required")
		return
	}

	key := coalesceKey(req, langs)

	out, joined := s.coalescer.Do(s.root, key, func(runCtx context.Context) *BatchOutcome {
		return s.Run(runCtx, req)
	})
	s.writeOutcome(w, out, joined)
}

// Run executes one batch directly (no HTTP, no coalescing). It is the core
// engine entry point used by the handler's coalesced leader and by tests.
func (s *Service) Run(ctx context.Context, req Request) *BatchOutcome {
	langs := NormalizeLangs(req)
	if len(langs) == 0 {
		return &BatchOutcome{Status: StatusFailed, HTTPStatus: http.StatusBadRequest, Message: "lang is required"}
	}
	if s.cfg.BatchTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.BatchTimeout)
		defer cancel()
	}
	return s.runBatch(ctx, req, langs)
}

func (s *Service) writeOutcome(w http.ResponseWriter, out *BatchOutcome, coalesced bool) {
	w.Header().Set("Content-Type", "application/json")
	if out == nil {
		httpError(w, http.StatusInternalServerError, "empty batch outcome")
		return
	}
	if out.Status == StatusMatched && out.Winner != nil {
		resp := winnerResponse(out.Winner, out.SpeechOK, coalesced, out.Stats)
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(resp)
		return
	}
	code := out.HTTPStatus
	if code == 0 {
		code = http.StatusBadGateway
	}
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(struct {
		OK        bool        `json:"ok"`
		Status    string      `json:"status"`
		Error     string      `json:"error"`
		Coalesced bool        `json:"coalesced"`
		Batch     *BatchStats `json:"batch,omitempty"`
	}{OK: false, Status: out.Status, Error: out.Message, Coalesced: coalesced, Batch: &out.Stats})
}

func winnerResponse(res *Result, verified, coalesced bool, stats BatchStats) Response {
	lang := res.Lang
	if lang == "" {
		lang = "?"
	}
	resp := Response{
		SRT:        toUTF8(res.Data, lang),
		Source:     res.Source,
		Release:    res.Release,
		Offset:     res.Sync.Offset,
		Scale:      cmpOr(res.Sync.Scale, 1),
		HitRate:    res.Sync.HitRate,
		Baseline:   res.Sync.Baseline,
		Sigma:      res.Sync.Sigma(),
		Verified:   verified,
		Lang:       lang,
		Translated: res.Translated,
		FromLang:   res.FromLang,
		OK:         true,
		Status:     StatusMatched,
		Coalesced:  coalesced,
		Batch:      &stats,
	}
	resp.Results = []Response{resp}
	return resp
}

// NormalizeLangs returns the trimmed, de-duplicated (case-insensitive)
// language list the batch should fan out across.
func NormalizeLangs(req Request) []string {
	raw := req.Langs
	if len(raw) == 0 && req.Lang != "" {
		raw = []string{req.Lang}
	}
	seen := make(map[string]bool, len(raw))
	out := make([]string, 0, len(raw))
	for _, l := range raw {
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}
		key := strings.ToLower(l)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, l)
	}
	return out
}

func (s *Service) effectiveConcurrency(req Request) int {
	c := req.Concurrency
	if c <= 0 {
		c = s.cfg.Concurrency
	}
	if c > s.cfg.MaxConcurrency {
		c = s.cfg.MaxConcurrency
	}
	if c < 1 {
		c = 1
	}
	return c
}

// resolvePerSourceCap returns how many candidates one source may contribute
// per language query. 0 means unlimited.
func resolvePerSourceCap(req Request) int {
	if req.MaxPerSource > 0 {
		return req.MaxPerSource
	}
	if req.MaxTries > 0 {
		return req.MaxTries
	}
	// Explicit batch knobs mean the caller opted into fan-out. A bare
	// legacy single-lang request keeps the historical 3-candidate default
	// that protects metered download quotas.
	if len(req.Langs) > 0 || req.MaxCandidates > 0 || req.MaxPerLang > 0 || req.Concurrency > 0 {
		return 0
	}
	return 3
}

// coalesceKey is the canonical identity of a request for the 2s duplicate
// window. Languages are sorted because the set, not the order, is what the
// caller asked for; everything else is carried verbatim.
func coalesceKey(req Request, langs []string) string {
	lk := append([]string(nil), langs...)
	sort.Strings(lk)
	key := struct {
		TMDBID        int          `json:"tmdb_id"`
		IMDBID        string       `json:"imdb_id"`
		Title         string       `json:"title"`
		Year          int          `json:"year"`
		Season        int          `json:"season"`
		Episode       int          `json:"episode"`
		Langs         []string     `json:"langs"`
		Onsets        []float64    `json:"onsets"`
		Windows       [][2]float64 `json:"windows"`
		MaxTries      int          `json:"max_tries"`
		MaxCandidates int          `json:"max_candidates"`
		MaxPerSource  int          `json:"max_per_source"`
		MaxPerLang    int          `json:"max_per_lang"`
		Concurrency   int          `json:"concurrency"`
		Translate     bool         `json:"translate"`
		Tone          string       `json:"tone"`
	}{
		TMDBID: req.TMDBID, IMDBID: req.IMDBID, Title: req.Title, Year: req.Year,
		Season: req.Season, Episode: req.Episode, Langs: lk,
		Onsets: req.Onsets, Windows: req.Windows,
		MaxTries: req.MaxTries, MaxCandidates: req.MaxCandidates,
		MaxPerSource: req.MaxPerSource, MaxPerLang: req.MaxPerLang,
		Concurrency: req.Concurrency, Translate: req.Translate, Tone: req.Tone,
	}
	b, _ := json.Marshal(key)
	return string(b)
}

// candidateKey identifies a physical candidate across language searches so
// the same candidate is downloaded at most once per batch.
func candidateKey(src subapi.Source, c subapi.Candidate) string {
	name := src.Name()
	if c.ID != "" {
		return name + "\x00id\x00" + c.ID
	}
	return name + "\x00rel\x00" + c.Release + "\x00" + c.Source
}

func candSourceName(t *task) string {
	if t.cand.Source != "" {
		return t.cand.Source
	}
	return t.src.Name()
}

// cmpOr is a tiny local replacement for cmp.Or so batch.go does not need the
// cmp import spread across files (service.go used it before).
func cmpOr[T comparable](v, fallback T) T {
	var zero T
	if v != zero {
		return v
	}
	return fallback
}

// sourceGate implements the per-request "3 consecutive failures and skip"
// breaker for one source.
type sourceGate struct {
	limit   int
	mu      sync.Mutex
	fails   int
	tripped bool
}

func newSourceGate(limit int) *sourceGate {
	if limit <= 0 {
		limit = DefaultFailureLimit
	}
	return &sourceGate{limit: limit}
}

// recordFailure increments the consecutive streak and reports whether the
// gate just tripped.
func (g *sourceGate) recordFailure() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.fails++
	if g.fails >= g.limit {
		g.tripped = true
	}
	return g.tripped
}

func (g *sourceGate) recordSuccess() {
	g.mu.Lock()
	g.fails = 0
	g.mu.Unlock()
}

func (g *sourceGate) isTripped() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.tripped
}

func (g *sourceGate) consecutive() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fails
}

type sourceCounters struct {
	gate           *sourceGate
	findCalls      atomic.Int64
	findErrors     atomic.Int64
	candidates     atomic.Int64
	downloads      atomic.Int64
	downloadErrors atomic.Int64
	skipped        atomic.Int64
}

type task struct {
	lang string
	src  subapi.Source
	sc   *sourceCounters
	cand subapi.Candidate
	key  string
}

type winner struct {
	task   *task
	result Result
}

type batch struct {
	s      *Service
	req    Request
	langs  []string
	conc   int
	speech *Speech

	stats *BatchStats

	tasks []*task

	counterMu sync.Mutex
	counters  map[string]*sourceCounters

	errMu sync.Mutex
	errs  []SourceError

	winMu  sync.Mutex
	win    *winner
	cancel context.CancelFunc
}

func (s *Service) runBatch(ctx context.Context, req Request, langs []string) *BatchOutcome {
	start := time.Now()
	conc := s.effectiveConcurrency(req)

	b := &batch{
		s:        s,
		req:      req,
		langs:    langs,
		conc:     conc,
		stats:    &BatchStats{Languages: append([]string(nil), langs...), Concurrency: conc},
		counters: make(map[string]*sourceCounters, len(s.sources)),
	}
	if len(req.Onsets) > 0 {
		b.speech = &Speech{Onsets: req.Onsets, Windows: req.Windows}
	}
	for _, src := range s.sources {
		b.counters[src.Name()] = &sourceCounters{gate: newSourceGate(s.cfg.FailureLimit)}
	}

	b.discover(ctx)
	b.verify(ctx)

	stats := *b.stats
	stats.ElapsedMS = time.Since(start).Milliseconds()
	stats.Sources = b.snapshotSources()
	if len(b.errs) > 0 {
		errs := b.errs
		if len(errs) > maxBatchErrorsRecorded {
			errs = append(append([]SourceError(nil), errs[:maxBatchErrorsRecorded]...),
				SourceError{Error: fmt.Sprintf("…%d more errors omitted", len(b.errs)-maxBatchErrorsRecorded)})
		}
		stats.Errors = errs
	}

	out := &BatchOutcome{Stats: stats, SpeechOK: b.speech != nil}

	if b.win != nil {
		out.Status = StatusMatched
		out.HTTPStatus = http.StatusOK
		w := b.win.result
		out.Winner = &w
		return out
	}

	// Opt-in translation fallback only makes sense after the parallel pool
	// found nothing; it reuses the proven serial Client path (including its
	// own search and audio re-check of the translation).
	if req.Translate && s.pro != nil && ctx.Err() == nil {
		if res, err := b.translateFallback(ctx); err == nil {
			out.Status = StatusMatched
			out.HTTPStatus = http.StatusOK
			out.Winner = &res
			out.SpeechOK = true
			return out
		} else {
			b.addError(SourceError{Source: s.pro.Name(), Stage: "translate", Error: err.Error()})
			out.Stats.Errors = b.errs
		}
	}

	if ctx.Err() != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			out.Status = StatusCancelled
			out.HTTPStatus = http.StatusServiceUnavailable
			out.Message = "batch cancelled (service shutting down or request aborted)"
		} else {
			out.Status = StatusFailed
			out.HTTPStatus = http.StatusGatewayTimeout
			out.Message = "batch deadline exceeded: " + ctx.Err().Error()
		}
		return out
	}

	switch {
	case b.stats.DownloadsOK > 0 || b.stats.Discovered == 0:
		// Candidates existed and were checked (or no source had anything):
		// a normal no-match outcome, never a 502.
		out.Status = StatusNoMatch
		out.HTTPStatus = http.StatusNotFound
		out.Message = ErrNoMatch.Error()
	default:
		out.Status = StatusFailed
		out.HTTPStatus = http.StatusBadGateway
		out.Message = fmt.Sprintf("all subtitle sources failed before any candidate could be verified (%d error(s))", len(b.errs))
	}
	return out
}

func (b *batch) counter(name string) *sourceCounters {
	b.counterMu.Lock()
	defer b.counterMu.Unlock()
	sc := b.counters[name]
	if sc == nil {
		sc = &sourceCounters{gate: newSourceGate(b.s.cfg.FailureLimit)}
		b.counters[name] = sc
	}
	return sc
}

func (b *batch) addError(e SourceError) {
	b.errMu.Lock()
	b.errs = append(b.errs, e)
	b.errMu.Unlock()
}

func (b *batch) snapshotSources() []SourceStat {
	b.counterMu.Lock()
	names := make([]string, 0, len(b.s.sources))
	seen := make(map[string]bool)
	for _, src := range b.s.sources {
		if !seen[src.Name()] {
			seen[src.Name()] = true
			names = append(names, src.Name())
		}
	}
	// Counters may also exist for sources not in the slice (defensive).
	for name := range b.counters {
		if !seen[name] {
			names = append(names, name)
		}
	}
	b.counterMu.Unlock()

	stats := make([]SourceStat, 0, len(names))
	for _, name := range names {
		sc := b.counter(name)
		stats = append(stats, SourceStat{
			Name:                name,
			FindCalls:           sc.findCalls.Load(),
			FindErrors:          sc.findErrors.Load(),
			Candidates:          sc.candidates.Load(),
			Downloads:           sc.downloads.Load(),
			DownloadErrors:      sc.downloadErrors.Load(),
			ConsecutiveFailures: sc.gate.consecutive(),
			Tripped:             sc.gate.isTripped(),
			SkippedCandidates:   sc.skipped.Load(),
		})
	}
	return stats
}

// discover runs Find for every language x source pair with bounded
// concurrency, applies per-source caps, then builds the deterministic
// deduped/capped task plan in language/source order.
func (b *batch) discover(ctx context.Context) {
	type pair struct {
		lang string
		src  subapi.Source
		sc   *sourceCounters
	}
	pairs := make([]pair, 0, len(b.langs)*len(b.s.sources))
	for _, lang := range b.langs {
		for _, src := range b.s.sources {
			pairs = append(pairs, pair{lang: lang, src: src, sc: b.counter(src.Name())})
		}
	}

	perSourceCap := resolvePerSourceCap(b.req)
	perLangCap := b.req.MaxPerLang
	globalCap := b.req.MaxCandidates

	type found struct {
		cand subapi.Candidate
		lang string
	}
	results := make([][]found, len(pairs))

	sem := make(chan struct{}, b.conc)
	var wg sync.WaitGroup
	for i, p := range pairs {
		wg.Add(1)
		go func(i int, p pair) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			if p.sc.gate.isTripped() {
				p.sc.skipped.Add(1)
				return
			}
			p.sc.findCalls.Add(1)
			cands, err := p.src.Find(ctx, subapi.Query{
				TMDBID: b.req.TMDBID, IMDBID: b.req.IMDBID, Title: b.req.Title,
				Year: b.req.Year, Season: b.req.Season, Episode: b.req.Episode,
				Lang: p.lang,
			})
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				p.sc.findErrors.Add(1)
				if p.sc.gate.recordFailure() {
					b.s.logf("source %s tripped after %d consecutive failures; skipping it for this request",
						p.src.Name(), b.s.cfg.FailureLimit)
				}
				b.addError(SourceError{Source: p.src.Name(), Stage: "find", Error: err.Error()})
				return
			}
			p.sc.gate.recordSuccess()
			p.sc.candidates.Add(int64(len(cands)))

			taken := 0
			got := make([]found, 0, len(cands))
			for _, c := range cands {
				if perSourceCap > 0 && taken >= perSourceCap {
					break
				}
				taken++
				got = append(got, found{cand: c, lang: p.lang})
			}
			results[i] = got
		}(i, p)
	}
	wg.Wait()

	// Deterministic plan build: first occurrence of a candidate key wins,
	// which is also what guarantees one download per candidate.
	seen := make(map[string]struct{})
	perLangCount := make(map[string]int)
	planned := 0
	for i, p := range pairs {
		for _, d := range results[i] {
			key := candidateKey(p.src, d.cand)
			if _, dup := seen[key]; dup {
				continue
			}
			seen[key] = struct{}{}
			if perLangCap > 0 && perLangCount[d.lang] >= perLangCap {
				continue
			}
			if globalCap > 0 && planned >= globalCap {
				continue
			}
			perLangCount[d.lang]++
			planned++
			b.tasks = append(b.tasks, &task{
				lang: d.lang, src: p.src, sc: p.sc, cand: d.cand, key: key,
			})
		}
	}
	b.stats.Discovered = int(sumCounters(b.counters, func(sc *sourceCounters) int64 { return sc.candidates.Load() }))
	b.stats.Planned = planned
}

func sumCounters(m map[string]*sourceCounters, f func(*sourceCounters) int64) int64 {
	var n int64
	for _, sc := range m {
		n += f(sc)
	}
	return n
}

// verify runs the fixed worker pool over the plan. A winning candidate
// cancels the batch context so every in-flight download aborts and every
// queued task is skipped; the pool is drained before Run returns.
func (b *batch) verify(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	b.cancel = cancel
	defer cancel()

	ch := make(chan *task, len(b.tasks))
	for _, t := range b.tasks {
		ch <- t
	}
	close(ch)

	var wg sync.WaitGroup
	for w := 0; w < b.conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range ch {
				if ctx.Err() != nil {
					atomic.AddInt64(&b.stats.Cancelled, 1)
					continue
				}
				b.runTask(ctx, t)
			}
		}()
	}
	wg.Wait()
}

func (b *batch) runTask(ctx context.Context, t *task) {
	if t.sc.gate.isTripped() {
		atomic.AddInt64(&b.stats.Skipped, 1)
		t.sc.skipped.Add(1)
		return
	}

	data, err := t.cand.Fetch(ctx)
	atomic.AddInt64(&b.stats.Downloads, 1)
	t.sc.downloads.Add(1)
	if err != nil {
		// Cancellation caused by first-hit or shutdown is our own shutdown,
		// not a source failure: never trip the breaker over it.
		if ctx.Err() != nil {
			atomic.AddInt64(&b.stats.Cancelled, 1)
			return
		}
		t.sc.downloadErrors.Add(1)
		if t.sc.gate.recordFailure() {
			b.s.logf("source %s tripped after %d consecutive failures; remaining candidates skipped",
				t.src.Name(), b.s.cfg.FailureLimit)
		}
		b.addError(SourceError{
			Source: t.src.Name(), Stage: "download", Candidate: t.cand.Release, Error: err.Error(),
		})
		return
	}
	t.sc.gate.recordSuccess()
	atomic.AddInt64(&b.stats.DownloadsOK, 1)

	if b.speech == nil {
		b.tryWin(t, Result{
			Data: data, Source: candSourceName(t), Release: t.cand.Release,
			ID: t.cand.ID, Lang: t.lang,
		})
		return
	}

	atomic.AddInt64(&b.stats.Verified, 1)
	m, fixed, err := b.speech.Match(data)
	if err != nil {
		if ctx.Err() != nil {
			atomic.AddInt64(&b.stats.Cancelled, 1)
			return
		}
		t.sc.downloadErrors.Add(1)
		t.sc.gate.recordFailure()
		b.addError(SourceError{
			Source: t.src.Name(), Stage: "verify", Candidate: t.cand.Release, Error: err.Error(),
		})
		return
	}
	if !m.Matched() {
		atomic.AddInt64(&b.stats.Rejected, 1)
		b.s.logf("%s: %s: rejected (sigma %.1f)", t.src.Name(), t.cand.Release, m.Sigma())
		return
	}

	res := Result{
		Data: fixed, Source: candSourceName(t), Release: t.cand.Release,
		Sync: m, ID: t.cand.ID, Lang: t.lang,
	}
	b.s.logf("%s: %s: ok (sigma %.1f, %.0f%% hit), %s",
		t.src.Name(), t.cand.Release, m.Sigma(), 100*m.HitRate, m.Correction())
	if b.tryWin(t, res) {
		b.cancel() // release all other in-flight/queued work
	}
}

func (b *batch) tryWin(t *task, res Result) bool {
	b.winMu.Lock()
	defer b.winMu.Unlock()
	if b.win != nil {
		return false
	}
	b.win = &winner{task: t, result: res}
	atomic.AddInt64(&b.stats.Matched, 1)
	return true
}

func (b *batch) translateFallback(ctx context.Context) (Result, error) {
	c := &Client{
		Sources:           b.s.sources,
		MaxTriesPerSource: b.req.MaxTries,
		Speech:            b.speech,
		TranslateWith:     b.s.pro,
		Tone:              b.req.Tone,
	}
	if b.s.logger != nil {
		c.Log = func(msg string) { b.s.logger.Println(msg) }
	}
	return c.Fetch(ctx, subapi.Query{
		TMDBID: b.req.TMDBID, IMDBID: b.req.IMDBID, Title: b.req.Title, Year: b.req.Year,
		Season: b.req.Season, Episode: b.req.Episode, Lang: b.langs[0],
	})
}
