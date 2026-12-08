package linear

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// This file implements the resilient, cancellable and budget-bounded pagination
// chain used by every Linear list table:
//
//   - RetryTransport is an http.RoundTripper that retries upstream HTTP 429
//     responses per page (one GraphQL request == one page). It drains and closes
//     every rate-limited response body, rewinds the request body before each
//     retry and bounds both the number of retries (default 3 per page) and the
//     cumulative backoff wait (default 2s).
//   - Paginate / PaginateConnection drive a cursor walk with all per-query state
//     (cursor, row count, termination) kept in local variables. The context and
//     the row budget are checked BEFORE every page request, so cancellation or a
//     satisfied row limit can never trigger another upstream request. A terminal
//     page error is returned to the caller as an error instead of producing a
//     silently truncated result.

// ---------------------------------------------------------------------------
// Termination outcomes
// ---------------------------------------------------------------------------

// Termination describes how a Paginate run ended. The four values are
// observable and mutually distinguishable: normal completion, manual/context
// cancellation, row-budget truncation and terminal failure (e.g. retry
// exhaustion).
type Termination string

const (
	// TermCompleted means the upstream reported no further page.
	TermCompleted Termination = "completed"
	// TermCancelled means the query context was canceled (manual cancel or
	// deadline) before the walk finished.
	TermCancelled Termination = "cancelled"
	// TermRowLimit means the caller's row budget (or the Steampipe query
	// limit) was satisfied; no further page was requested.
	TermRowLimit Termination = "row_limit"
	// TermFailed means a page fetch or node emit failed terminally (for
	// example the 429 retry budget was exhausted). The returned error is
	// non-nil and the result must not be treated as a complete query.
	TermFailed Termination = "failed"
)

// Result is the observable outcome of a single Paginate run. Each concurrent
// query gets its own Result because the walk state is local to the call.
type Result struct {
	// Termination is the distinguished end state.
	Termination Termination
	// Rows is the number of nodes delivered to the emit callback, in order.
	Rows int
	// Pages is the number of pages successfully decoded.
	Pages int
	// Cursor is the cursor of the last successfully decoded page's next page
	// (empty when the walk completed or stopped before advancing).
	Cursor string
}

// ErrRowLimit is returned by an EmitNode callback to signal that the row budget
// has been reached after the current node was delivered. Paginate converts it
// into Result{Termination: TermRowLimit} with a nil error.
var ErrRowLimit = errors.New("linear pagination: row limit reached")

// ---------------------------------------------------------------------------
// Generic cursor pager
// ---------------------------------------------------------------------------

// Page is one decoded page of nodes together with cursor pagination info.
type Page[T any] struct {
	Nodes   []T
	HasNext bool
	Cursor  string
}

// ConnectionPage is the shape adapters use to map a GraphQL connection
// (nodes + pageInfo) onto the generic pager.
type ConnectionPage[T any] struct {
	Nodes     []T
	HasNext   bool
	EndCursor string
}

// FetchPage retrieves one page. A cursor of "" denotes the first page.
type FetchPage[T any] func(ctx context.Context, cursor string) (Page[T], error)

// EmitNode delivers one node in stable order. Returning ErrRowLimit stops the
// walk with TermRowLimit after the node has been delivered.
type EmitNode[T any] func(ctx context.Context, node T) error

// PagerConfig configures a Paginate run.
type PagerConfig struct {
	// MaxRows caps the number of delivered nodes. Zero means unlimited.
	MaxRows int
	// InitialCursor is the cursor for the first page (usually "").
	InitialCursor string
}

// Paginate walks cursor-based pages until the upstream signals the end, the
// context is canceled, the row budget is reached or a fetch fails. All cursor
// and counters are local to this invocation, so concurrent calls against the
// same client never share pagination state.
func Paginate[T any](ctx context.Context, cfg PagerConfig, fetch FetchPage[T], emit EmitNode[T]) (Result, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	res := Result{Termination: TermCompleted, Cursor: cfg.InitialCursor}
	cursor := cfg.InitialCursor
	rows := 0
	pages := 0

	for {
		// Pre-request gate: never issue the next page after cancellation or
		// once the row budget is satisfied. This is the guarantee that a
		// cancel/limit observed between pages prevents another request.
		if err := ctx.Err(); err != nil {
			res.Termination = TermCancelled
			res.Rows = rows
			res.Pages = pages
			res.Cursor = cursor
			return res, err
		}
		if cfg.MaxRows > 0 && rows >= cfg.MaxRows {
			res.Termination = TermRowLimit
			res.Rows = rows
			res.Pages = pages
			res.Cursor = cursor
			return res, nil
		}

		page, err := fetch(ctx, cursor)
		if err != nil {
			// If the context went away while the request was in flight or
			// while waiting on retry backoff, report cancellation rather
			// than an upstream failure.
			if ctxErr := ctx.Err(); ctxErr != nil {
				res.Termination = TermCancelled
				res.Rows = rows
				res.Pages = pages
				res.Cursor = cursor
				return res, ctxErr
			}
			res.Termination = TermFailed
			res.Rows = rows
			res.Pages = pages
			res.Cursor = cursor
			return res, err
		}
		pages++

		for _, node := range page.Nodes {
			// Check cancellation before delivering each node so a large page
			// does not keep streaming after a manual cancel.
			if err := ctx.Err(); err != nil {
				res.Termination = TermCancelled
				res.Rows = rows
				res.Pages = pages
				res.Cursor = cursor
				return res, err
			}

			if emit != nil {
				if err := emit(ctx, node); err != nil {
					// The node was delivered before the emitter signaled stop.
					rows++
					if errors.Is(err, ErrRowLimit) {
						res.Termination = TermRowLimit
						res.Rows = rows
						res.Pages = pages
						res.Cursor = cursor
						return res, nil
					}
					if ctxErr := ctx.Err(); ctxErr != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
						res.Termination = TermCancelled
						res.Rows = rows
						res.Pages = pages
						res.Cursor = cursor
						if ctxErr != nil {
							return res, ctxErr
						}
						return res, err
					}
					res.Termination = TermFailed
					res.Rows = rows
					res.Pages = pages
					res.Cursor = cursor
					return res, err
				}
			}

			rows++
			if cfg.MaxRows > 0 && rows >= cfg.MaxRows {
				res.Termination = TermRowLimit
				res.Rows = rows
				res.Pages = pages
				res.Cursor = cursor
				return res, nil
			}
		}

		if !page.HasNext {
			res.Termination = TermCompleted
			res.Rows = rows
			res.Pages = pages
			res.Cursor = page.Cursor
			return res, nil
		}

		if page.Cursor == "" {
			res.Termination = TermFailed
			res.Rows = rows
			res.Pages = pages
			return res, fmt.Errorf("linear pagination: page %d reported hasNextPage=true but did not provide an end cursor", pages)
		}
		cursor = page.Cursor
	}
}

// PaginateConnection adapts a GraphQL-connection-style fetcher to Paginate.
func PaginateConnection[T any](
	ctx context.Context,
	cfg PagerConfig,
	fetch func(ctx context.Context, cursor string) (ConnectionPage[T], error),
	emit EmitNode[T],
) (Result, error) {
	return Paginate(ctx, cfg, func(ctx context.Context, cursor string) (Page[T], error) {
		page, err := fetch(ctx, cursor)
		if err != nil {
			return Page[T]{}, err
		}
		return Page[T]{Nodes: page.Nodes, HasNext: page.HasNext, Cursor: page.EndCursor}, nil
	}, emit)
}

// listEmitter returns the EmitNode used by Steampipe list hydrates: it streams
// the node into QueryData and stops with ErrRowLimit as soon as
// RowsRemaining reports zero. RowsRemaining returns zero both for a satisfied
// LIMIT and for a canceled context, matching the SDK's own contract.
func listEmitter[T any](d *plugin.QueryData) EmitNode[T] {
	return func(ctx context.Context, node T) error {
		d.StreamListItem(ctx, node)
		if d.RowsRemaining(ctx) == 0 {
			return ErrRowLimit
		}
		return nil
	}
}

// errMissingPageInfo builds a consistent error when a GraphQL connection
// response does not carry the expected pageInfo.
func errMissingPageInfo(entrypoint string) error {
	return fmt.Errorf("%s: malformed pagination response: connection pageInfo is missing", entrypoint)
}

// finishList converts a Paginate result into the hydrate return values. A
// terminal failure is returned to the SDK (and thus to the SQL caller) as a
// real error; completed/row-limit/canceled stops are clean hydrate returns.
func finishList(ctx context.Context, entrypoint string, res Result, err error) (interface{}, error) {
	logger := plugin.Logger(ctx)
	if err != nil {
		logger.Error(entrypoint, "pagination_failed",
			"error", err,
			"termination", string(res.Termination),
			"rows", res.Rows,
			"pages", res.Pages)
		return nil, err
	}
	logger.Debug(entrypoint, "pagination_finished",
		"termination", string(res.Termination),
		"rows", res.Rows,
		"pages", res.Pages)
	return nil, nil
}

// resilientListRetryConfig opts List hydrates out of the SDK's whole-hydrate
// retry wrapper. The bounded per-page 429 retries live in RetryTransport, and
// restarting the whole list hydrate would restart the cursor walk and could
// re-emit rows already streamed. The SDK already suppresses its own list
// retries after the first row is streamed; this makes the first-page case
// equally bounded and keeps the per-page budget as the single retry authority.
var resilientListRetryConfig = &plugin.RetryConfig{
	ShouldRetryErrorFunc: func(context.Context, *plugin.QueryData, *plugin.HydrateData, error) bool {
		return false
	},
}

// ---------------------------------------------------------------------------
// Rate-limit aware HTTP transport
// ---------------------------------------------------------------------------

const (
	// DefaultMaxPageRetries is the maximum number of retries for one page
	// (the initial request is not counted as a retry).
	DefaultMaxPageRetries = 3
	// DefaultRetryBudget caps the cumulative backoff sleep for one page.
	DefaultRetryBudget = 2 * time.Second
	// DefaultRetryBaseDelay is the first exponential backoff delay.
	DefaultRetryBaseDelay = 100 * time.Millisecond
	// DefaultRetryMaxDelay caps a single backoff delay.
	DefaultRetryMaxDelay = 400 * time.Millisecond

	// maxRateLimitBodyBytes bounds how much of a 429 body is retained for
	// the diagnostic error message.
	maxRateLimitBodyBytes = 1 << 20
)

// RateLimitError is the terminal error returned by RetryTransport when an
// upstream keeps answering HTTP 429 after the per-page retry budget is spent.
// It carries the observable retry accounting so callers and tests can
// distinguish exhaustion from cancellation and row truncation.
type RateLimitError struct {
	// URL is the requested endpoint.
	URL string
	// StatusCode is always http.StatusTooManyRequests (429).
	StatusCode int
	// Attempts is the total number of HTTP requests made for the page
	// (initial attempt + retries).
	Attempts int
	// Retries is the number of retry requests actually attempted.
	Retries int
	// Waited is the cumulative backoff time spent (planned sleeps).
	Waited time.Duration
	// RetryAfter is the last Retry-After hint, if any.
	RetryAfter time.Duration
	// Body is the (truncated) last 429 response body.
	Body string
}

func (e *RateLimitError) Error() string {
	body := strings.TrimSpace(e.Body)
	if len(body) > 512 {
		body = body[:512] + "..."
	}
	return fmt.Sprintf(
		"linear upstream rate limit: HTTP %d persisted after %d retries (%d attempts, %s total backoff); last response: %s",
		e.StatusCode, e.Retries, e.Attempts, e.Waited, body,
	)
}

// RetryStats holds concurrency-safe retry counters shared by all queries that
// use one transport/client. Counters are per-HTTP-request accounting; each
// query's cursor and retry state remain local to its Paginate call.
type RetryStats struct {
	Requests    atomic.Int64
	RateLimited atomic.Int64
	Retries     atomic.Int64
	Exhausted   atomic.Int64
}

// RetryConfig configures RetryTransport. Build one with DefaultRetryConfig and
// override fields; the zero value is normalized to the documented defaults.
type RetryConfig struct {
	// MaxRetries is the maximum number of retries after the initial attempt
	// for a single page request. Default 3.
	MaxRetries int
	// Budget is the maximum cumulative backoff sleep for one page. Default 2s.
	Budget time.Duration
	// BaseDelay is the delay before retry 1; delays grow exponentially and
	// are capped by MaxDelay.
	BaseDelay time.Duration
	// MaxDelay caps a single backoff delay before budget clamping.
	MaxDelay time.Duration
	// Sleeper, if set, replaces the real timer wait (used by deterministic
	// tests). It must honor ctx cancellation.
	Sleeper func(ctx context.Context, d time.Duration) error
	// OnRetry is invoked immediately before each backoff wait; attempt is the
	// 1-based retry number and wait is the clamped delay that will be slept.
	OnRetry func(attempt int, wait time.Duration)
	// Stats receives counters; may be nil.
	Stats *RetryStats
}

// DefaultRetryConfig returns the production retry policy: at most 3 retries,
// exponential delays 100ms/200ms/400ms (700ms total, within the 2s budget).
func DefaultRetryConfig() RetryConfig {
	return RetryConfig{
		MaxRetries: DefaultMaxPageRetries,
		Budget:     DefaultRetryBudget,
		BaseDelay:  DefaultRetryBaseDelay,
		MaxDelay:   DefaultRetryMaxDelay,
	}
}

func (c RetryConfig) withDefaults() RetryConfig {
	if c.MaxRetries == 0 {
		c.MaxRetries = DefaultMaxPageRetries
	}
	if c.Budget <= 0 {
		c.Budget = DefaultRetryBudget
	}
	if c.BaseDelay <= 0 {
		c.BaseDelay = DefaultRetryBaseDelay
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = DefaultRetryMaxDelay
	}
	if c.MaxDelay < c.BaseDelay {
		c.MaxDelay = c.BaseDelay
	}
	return c
}

// backoffDelay returns the unclamped exponential delay before the given
// 1-based retry number.
func (c RetryConfig) backoffDelay(retryNumber int) time.Duration {
	if retryNumber < 1 {
		retryNumber = 1
	}
	d := c.BaseDelay * time.Duration(1<<(retryNumber-1))
	if d <= 0 || d > c.MaxDelay {
		d = c.MaxDelay
	}
	return d
}

// RetryTransport retries 429 responses with bounded backoff. It is safe for
// concurrent use by many pagination queries: every RoundTrip keeps its own
// attempt counter and local wait accounting.
type RetryTransport struct {
	// Base is the transport actually performing requests; nil uses
	// http.DefaultTransport.
	Base http.RoundTripper
	// Config is the retry policy.
	Config RetryConfig
}

// RoundTrip implements http.RoundTripper.
func (t *RetryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cfg := t.Config.withDefaults()
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	stats := cfg.Stats
	ctx := req.Context()

	var waited time.Duration
	var lastRetryAfter time.Duration
	var lastBody string

	for attempt := 0; ; attempt++ {
		// Rewind the request body so a retried POST carries the full GraphQL
		// payload instead of an already-consumed reader.
		if attempt > 0 {
			if err := rewindRequestBody(req); err != nil {
				return nil, fmt.Errorf("retry transport: cannot rewind request body for retry: %w", err)
			}
		}

		if stats != nil {
			stats.Requests.Add(1)
		}
		resp, err := base.RoundTrip(req)
		if err != nil {
			// Network error or context cancellation/deadline: do not retry
			// unless the upstream signaled 429 (which is handled below).
			return nil, err
		}

		if resp.StatusCode != http.StatusTooManyRequests {
			// Success or any non-429 status: hand the response to the caller,
			// which owns closing the body (genqlient defers Close).
			return resp, nil
		}

		// Upstream rate limited: fully drain and close the body so the
		// connection can be reused/released and no body leaks.
		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxRateLimitBodyBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			lastBody = fmt.Sprintf("<unreadable 429 body: %v>", readErr)
		} else {
			lastBody = string(bodyBytes)
		}
		lastRetryAfter = parseRetryAfter(resp.Header.Get("Retry-After"))
		if stats != nil {
			stats.RateLimited.Add(1)
		}

		// attempt is the number of requests already made (0 = initial). After
		// MaxRetries retry attempts the budget is exhausted: fail the whole
		// page with a typed, explicit error.
		if attempt >= cfg.MaxRetries {
			if stats != nil {
				stats.Exhausted.Add(1)
			}
			return nil, &RateLimitError{
				URL:        req.URL.String(),
				StatusCode: http.StatusTooManyRequests,
				Attempts:   attempt + 1,
				Retries:    attempt,
				Waited:     waited,
				RetryAfter: lastRetryAfter,
				Body:       lastBody,
			}
		}

		// Compute the next wait: exponential backoff, optionally informed by
		// Retry-After, then hard-clamped to the remaining total budget.
		delay := cfg.backoffDelay(attempt + 1)
		if lastRetryAfter > 0 && lastRetryAfter < delay {
			delay = lastRetryAfter
		}
		if remaining := cfg.Budget - waited; delay > remaining {
			delay = remaining
		}
		if delay < 0 {
			delay = 0
		}

		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if cfg.OnRetry != nil {
			cfg.OnRetry(attempt+1, delay)
		}
		if stats != nil {
			stats.Retries.Add(1)
		}

		if err := sleepWithContext(ctx, cfg.Sleeper, delay); err != nil {
			// Canceled/deadline during backoff: stop immediately and do not
			// issue another request.
			return nil, err
		}
		waited += delay
	}
}

// rewindRequestBody resets a consumed request body for a retry. genqlient
// builds POST bodies from *bytes.Reader, for which net/http populates GetBody.
func rewindRequestBody(req *http.Request) error {
	if req.Body == nil || req.Body == http.NoBody {
		return nil
	}
	if req.GetBody != nil {
		rc, err := req.GetBody()
		if err != nil {
			return err
		}
		req.Body = rc
		return nil
	}
	if seeker, ok := req.Body.(io.Seeker); ok {
		_, err := seeker.Seek(0, io.SeekStart)
		return err
	}
	return errors.New("request body is not rewindable")
}

// sleepWithContext waits for d or until ctx is done. An injected Sleeper
// (tests) receives every delay including zero; the default wait uses a timer
// owned by the calling goroutine, so no extra goroutine is created.
func sleepWithContext(ctx context.Context, custom func(context.Context, time.Duration) error, d time.Duration) error {
	if custom != nil {
		return custom(ctx, d)
	}
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// parseRetryAfter parses a Retry-After header value (delta-seconds or HTTP
// date). It returns 0 when absent or unparseable.
func parseRetryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		d := time.Until(t)
		if d > 0 {
			return d
		}
	}
	return 0
}

// ---------------------------------------------------------------------------
// Client construction
// ---------------------------------------------------------------------------

// graphQLEndpoint is the production Linear GraphQL endpoint. Tests construct
// clients directly against httptest servers via newLinearClientConfigured.
var graphQLEndpoint = "https://api.linear.app/graphql"

// newLinearClient builds the shared, memoized linearClient with the resilient
// retry transport installed around the authenticating transport.
func newLinearClient(endpoint, token string, pageSize int64, stats *RetryStats) *linearClient {
	return newLinearClientConfigured(endpoint, token, pageSize, RetryConfig{Stats: stats}, nil)
}

// newLinearClientConfigured builds a linearClient with an explicit retry policy
// and an optional innermost RoundTripper (used by tests to inject per-query
// routing headers or latency recording).
func newLinearClientConfigured(
	endpoint, token string,
	pageSize int64,
	cfg RetryConfig,
	underlying http.RoundTripper,
) *linearClient {
	cfg = cfg.withDefaults()
	if cfg.Stats == nil {
		cfg.Stats = &RetryStats{}
	}
	if underlying == nil {
		underlying = http.DefaultTransport
	}

	retryTransport := &RetryTransport{
		Base: &authedTransport{
			key:     token,
			wrapped: underlying,
		},
		Config: cfg,
	}
	httpClient := &http.Client{Transport: retryTransport}

	return &linearClient{
		client:     graphql.NewClient(endpoint, httpClient),
		pageSize:   pageSize,
		retryStats: cfg.Stats,
	}
}
