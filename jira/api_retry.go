package jira

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// Resilience tuning for Jira list APIs.
//
// These are variables (rather than constants) so tests can shorten the
// backoff schedule without having to wait for the production delays.
var (
	// Starting delay for the exponential rate-limit backoff.
	rateLimitRetryBaseDelay = 100 * time.Millisecond
	// Upper bound for a single backoff sleep, including any Retry-After
	// value advertised by the server. Keeping this small preserves the query
	// latency budget even if the server asks for a very long pause.
	rateLimitRetryMaxDelay = 500 * time.Millisecond
	// Hard cap on HTTP 429 retries for a single SQL query. The budget is
	// shared by every paginated request made while answering that query.
	maxRateLimitRetriesPerQuery = 5
	// Number of pagination restarts allowed for a query when the server
	// reports that a nextPageToken has expired. Restarting is safe because
	// issues are de-duplicated by id for the lifetime of the query.
	maxPageTokenRestartsPerQuery = 1

	// sleepFn is injectable for tests.
	sleepFn = sleepWithContext
)

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// apiCallError carries the HTTP status of a failed Jira API call so pagination
// can distinguish rate limiting from ordinary failures.
type apiCallError struct {
	StatusCode int
	RetryAfter time.Duration
	Endpoint   string
	Message    string
	Err        error
}

func (e *apiCallError) Error() string {
	msg := e.Message
	if msg == "" && e.Err != nil {
		msg = e.Err.Error()
	}
	if msg != "" {
		return fmt.Sprintf("jira API request failed (status %d, %s): %s", e.StatusCode, e.Endpoint, msg)
	}
	return fmt.Sprintf("jira API request failed (status %d, %s)", e.StatusCode, e.Endpoint)
}

func (e *apiCallError) Unwrap() error { return e.Err }

func (e *apiCallError) isRateLimited() bool {
	return e != nil && e.StatusCode == http.StatusTooManyRequests
}

// isExpiredPageToken reports whether the failure is Jira rejecting a stale
// nextPageToken rather than a genuine query error.
func (e *apiCallError) isExpiredPageToken() bool {
	if e == nil {
		return false
	}
	switch e.StatusCode {
	case http.StatusBadRequest, http.StatusGone, http.StatusNotFound:
	default:
		return false
	}
	msg := strings.ToLower(e.Message)
	if msg == "" && e.Err != nil {
		msg = strings.ToLower(e.Err.Error())
	}
	return strings.Contains(msg, "token") || strings.Contains(msg, "pagination")
}

func newAPICallError(resp *http.Response, endpoint string, err error, message string) *apiCallError {
	e := &apiCallError{Endpoint: endpoint, Err: err, Message: message}
	if resp != nil {
		e.StatusCode = resp.StatusCode
		e.RetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
	}
	return e
}

// newResponseError builds an apiCallError from a failed go-jira call. It
// captures the server's JSON error message (needed to recognise expired
// nextPageToken responses) and any Retry-After hint. Only call this for failed
// requests: it consumes the response body.
func newResponseError(resp *http.Response, endpoint string, err error) *apiCallError {
	var message string
	if resp != nil && resp.StatusCode != 0 && resp.Body != nil {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
		// go-jira does not close the body on a non-2xx response; close it here
		// so the underlying connection can be reused.
		_ = resp.Body.Close()
		if readErr == nil && len(body) > 0 {
			message = decodeJiraErrorMessage(body)
		}
	}
	return newAPICallError(resp, endpoint, err, message)
}

// decodeJiraErrorMessage extracts a human-readable message from a Jira error
// body, falling back to the raw body when it is not the usual JSON shape.
func decodeJiraErrorMessage(body []byte) string {
	var payload struct {
		ErrorMessages []string          `json:"errorMessages"`
		Errors        map[string]string `json:"errors"`
	}
	if err := json.Unmarshal(body, &payload); err == nil {
		if len(payload.ErrorMessages) > 0 {
			return strings.Join(payload.ErrorMessages, "; ")
		}
		if len(payload.Errors) > 0 {
			parts := make([]string, 0, len(payload.Errors))
			for k, v := range payload.Errors {
				parts = append(parts, k+": "+v)
			}
			sort.Strings(parts)
			return strings.Join(parts, "; ")
		}
	}
	text := strings.TrimSpace(string(body))
	if len(text) > 200 {
		text = text[:200]
	}
	return text
}

// parseRetryAfter accepts both the delay-seconds and HTTP-date forms.
func parseRetryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if d := time.Until(when); d > 0 {
			return d
		}
	}
	return 0
}

// retryDelay computes the exponential backoff for the given retry attempt
// (zero-based), honouring (and capping) a server Retry-After hint.
func retryDelay(attempt int, retryAfter time.Duration) time.Duration {
	delay := rateLimitRetryBaseDelay
	for i := 0; i < attempt; i++ {
		if delay >= rateLimitRetryMaxDelay {
			delay = rateLimitRetryMaxDelay
			break
		}
		delay *= 2
	}
	if retryAfter > delay {
		delay = retryAfter
	}
	if delay > rateLimitRetryMaxDelay {
		delay = rateLimitRetryMaxDelay
	}
	return delay
}

// apiQueryState holds per-query bookkeeping shared by every paginated request
// made while answering one SQL query. It is safe for concurrent access because
// parent/child list hydrates for a table can run in parallel.
type apiQueryState struct {
	// qc is the QueryContext this state belongs to. Holding a strong
	// reference keeps the context alive, which in turn guarantees that its
	// address cannot be reused by a later query while this entry is cached.
	// That makes pointer-based cache keys safe.
	qc *plugin.QueryContext
	// lastUsedNanos is updated on every lookup and on every page request so
	// idle entries can be reclaimed without ever dropping the state of a
	// query that is still paginating.
	lastUsedNanos atomic.Int64

	mu                sync.Mutex
	rateLimitRetries  int
	pageTokenRestarts int
	seenIssues        map[string]struct{}
	seenProjects      map[string]struct{}

	// mappings are resolved once per query; mappingsOnce blocks concurrent
	// callers so the field search endpoint is not hit twice by sibling list
	// calls.
	mappingsOnce sync.Once
	mappings     map[string]string
	mappingsErr  error
}

func newAPIQueryState(qc *plugin.QueryContext) *apiQueryState {
	state := &apiQueryState{
		qc:           qc,
		seenIssues:   make(map[string]struct{}),
		seenProjects: make(map[string]struct{}),
	}
	state.touch()
	return state
}

// touch marks the state as recently active. Safe to call from any goroutine.
func (s *apiQueryState) touch() {
	s.lastUsedNanos.Store(time.Now().UnixNano())
}

// apiQueryStateCacheKey is scoped to the QueryContext pointer. The SDK shares
// that pointer (through shallow copies) across every child list invocation of
// one query, and each SQL query gets a fresh pointer.
func apiQueryStateCacheKey(d *plugin.QueryData) string {
	if d == nil || d.QueryContext == nil {
		return "jira_api_query_state"
	}
	return fmt.Sprintf("jira_api_query_state_%p", d.QueryContext)
}

// apiQueryStateTTL bounds how long unused state is retained.
const apiQueryStateTTL = 15 * time.Minute

// queryStateRegistry is an in-process, pointer-keyed registry of states.
// It holds a strong reference to each QueryContext (via the state), which
// guarantees the pointer cannot be recycled while the entry is present.
//
// A process-local registry (rather than ConnectionCache/ristretto) is used
// deliberately: ristretto is a best-effort cache and may drop a freshly-set
// value under contention, which would silently break the per-query retry
// budget and de-duplication guarantees.
var queryStateRegistry = struct {
	sync.Mutex
	entries map[string]*apiQueryState
}{entries: make(map[string]*apiQueryState)}

func getAPIQueryState(ctx context.Context, d *plugin.QueryData) *apiQueryState {
	var qc *plugin.QueryContext
	if d != nil {
		qc = d.QueryContext
	}
	key := apiQueryStateCacheKey(d)

	queryStateRegistry.Lock()
	defer queryStateRegistry.Unlock()

	now := time.Now().UnixNano()
	for k, entry := range queryStateRegistry.entries {
		if now-entry.lastUsedNanos.Load() > int64(apiQueryStateTTL) {
			delete(queryStateRegistry.entries, k)
		}
	}

	if state, ok := queryStateRegistry.entries[key]; ok && state.qc == qc {
		state.touch()
		return state
	}

	state := newAPIQueryState(qc)
	queryStateRegistry.entries[key] = state
	return state
}

// consumeRateLimitRetry claims one retry from the per-query budget.
func (s *apiQueryState) consumeRateLimitRetry() (used int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rateLimitRetries >= maxRateLimitRetriesPerQuery {
		return s.rateLimitRetries, false
	}
	s.rateLimitRetries++
	return s.rateLimitRetries, true
}

func (s *apiQueryState) rateLimitRetryCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rateLimitRetries
}

// consumePageTokenRestart claims one pagination restart for the query.
func (s *apiQueryState) consumePageTokenRestart() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pageTokenRestarts >= maxPageTokenRestartsPerQuery {
		return false
	}
	s.pageTokenRestarts++
	return true
}

// claimIssue returns true the first time an issue id is seen in this query.
func (s *apiQueryState) claimIssue(id string) bool {
	if id == "" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.seenIssues[id]; exists {
		return false
	}
	s.seenIssues[id] = struct{}{}
	return true
}

// claimProject returns true the first time a project id is seen in this query.
func (s *apiQueryState) claimProject(id string) bool {
	if id == "" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.seenProjects[id]; exists {
		return false
	}
	s.seenProjects[id] = struct{}{}
	return true
}

// withRateLimitRetry invokes fn, retrying HTTP 429 responses with exponential
// backoff. Retries draw from the per-query budget; once it is exhausted a
// descriptive error is returned. The exhausted error deliberately does not
// mention the numeric status so the SDK's own retry predicate treats it as
// terminal (the SDK retry budget must not stack on top of ours).
func (s *apiQueryState) withRateLimitRetry(ctx context.Context, fn func() error) error {
	for attempt := 0; ; attempt++ {
		// Keep this query's state alive for as long as it is still issuing
		// requests, even if a page takes a long time to arrive.
		s.touch()

		err := fn()
		if err == nil {
			return nil
		}
		var apiErr *apiCallError
		if !errors.As(err, &apiErr) || !apiErr.isRateLimited() {
			return err
		}

		used, ok := s.consumeRateLimitRetry()
		if !ok {
			return fmt.Errorf("jira API rate limit retries exhausted after %d retries (endpoint %s); aborting query", used, apiErr.Endpoint)
		}

		delay := retryDelay(attempt, apiErr.RetryAfter)
		plugin.Logger(ctx).Warn("jira.api.withRateLimitRetry",
			"rate_limited", apiErr.Endpoint,
			"retry", used,
			"max_retries", maxRateLimitRetriesPerQuery,
			"delay", delay.String())
		if err := sleepFn(ctx, delay); err != nil {
			return err
		}
	}
}

// rowsRemaining is a defensive wrapper around QueryData.RowsRemaining. Bare
// QueryData values constructed outside the SDK have no query status, which
// makes the SDK method panic; treat that as "no limit" instead.
func rowsRemaining(ctx context.Context, d *plugin.QueryData) (remaining int64) {
	if d == nil {
		return math.MaxInt32
	}
	defer func() {
		if r := recover(); r != nil {
			remaining = math.MaxInt32
		}
	}()
	return d.RowsRemaining(ctx)
}

// queryCancelled reports whether the query should stop fetching more pages.
func queryCancelled(ctx context.Context, d *plugin.QueryData) bool {
	if ctx.Err() != nil {
		return true
	}
	return rowsRemaining(ctx, d) <= 0
}
