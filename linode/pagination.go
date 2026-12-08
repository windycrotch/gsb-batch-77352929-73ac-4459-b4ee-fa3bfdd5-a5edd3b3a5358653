package linode

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/linode/linodego"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// The Linode API paginates every list endpoint. The plugin used to hand a
// zero-value linodego.ListOptions to the SDK list helpers, which relies on
// linodego's own pagination loop: it aggregates every page into memory before
// returning, has no visibility of Steampipe's row limit or of the query
// context, and its built-in retry loop (1000 retries, 3s floor) turns a burst
// of 429 responses into multi-minute stalls. This file implements pagination
// explicitly so a list call:
//
//   - walks pages until the API reports there is no next page,
//   - stops requesting pages as soon as the query is cancelled or its row
//     limit has been satisfied,
//   - draws every request from a rate budget shared by all queries on the
//     same connection, and
//   - retries 429/5xx responses with bounded backoff, failing loudly once the
//     retry budget is spent instead of returning a truncated result.

const (
	// page size requested for every paginated list call
	defaultPageSize = 100
	// maximum retries for a single list call, counted across all pages, so a
	// query issues at most "pages + defaultMaxRetries" requests
	defaultMaxRetries = 3
	// per-connection request budget: tokens per second and maximum burst
	defaultRequestsPerSecond = 25.0
	defaultBurstSize         = 12.0
	// cap on a single backoff/sleep between attempts
	maxRetryWait = time.Second
	// guard against an API that never stops advertising more pages
	maxListPages = 10000
)

// paginatedResponse mirrors the envelope returned by Linode list endpoints.
type paginatedResponse[T any] struct {
	Page    int `json:"page"`
	Pages   int `json:"pages"`
	Results int `json:"results"`
	Data    []T `json:"data"`
}

// listPageRequest describes a single paginated Linode list endpoint.
type listPageRequest struct {
	Path     string
	Filter   string
	PageSize int
}

// apiBudget is a token bucket shared by every query running against the same
// connection. Sharing it is what keeps N concurrent queries from multiplying
// the request rate and tripping the API's limiter.
type apiBudget struct {
	mu     sync.Mutex
	tokens float64
	burst  float64
	rate   float64 // tokens per second
	last   time.Time
}

func newAPIBudget(rate, burst float64) *apiBudget {
	return &apiBudget{
		tokens: burst,
		burst:  burst,
		rate:   rate,
		last:   time.Now(),
	}
}

// acquire blocks until a request token is available or the context is done.
func (b *apiBudget) acquire(ctx context.Context) error {
	for {
		b.mu.Lock()
		now := time.Now()
		if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
			b.tokens += elapsed * b.rate
			if b.tokens > b.burst {
				b.tokens = b.burst
			}
			b.last = now
		}
		if b.tokens >= 1 {
			b.tokens--
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration((1 - b.tokens) / b.rate * float64(time.Second))
		b.mu.Unlock()

		if err := sleepContext(ctx, wait); err != nil {
			return err
		}
	}
}

var (
	apiBudgetsMu sync.Mutex
	apiBudgets   = make(map[string]*apiBudget)
)

// connectionBudget returns the request budget shared by all queries on the
// connection that owns d. Per-query retry counters are deliberately NOT kept
// here: a new list call always starts with a fresh retry budget, so a cancelled
// query leaves no backoff state behind for the next run.
func connectionBudget(d *plugin.QueryData) *apiBudget {
	name := "default"
	if d != nil && d.Connection != nil && d.Connection.Name != "" {
		name = d.Connection.Name
	}

	apiBudgetsMu.Lock()
	defer apiBudgetsMu.Unlock()

	budget := apiBudgets[name]
	if budget == nil {
		budget = newAPIBudget(defaultRequestsPerSecond, defaultBurstSize)
		apiBudgets[name] = budget
	}
	return budget
}

// streamListPages fetches every page of req.Path and hands each item to
// stream. It returns nil when the listing is complete, when the query is
// cancelled or has reached its row limit, and an error when requests fail
// after the retry budget is exhausted.
func streamListPages[T any](
	ctx context.Context,
	d *plugin.QueryData,
	conn linodego.Client,
	req listPageRequest,
	stream func(T),
) error {
	budget := connectionBudget(d)

	pageSize := req.PageSize
	if pageSize <= 0 {
		pageSize = defaultPageSize
	}

	page := 1
	// Retries are counted for the whole list call, not per page. This keeps a
	// single query's request count within pages + defaultMaxRetries.
	retriesRemaining := defaultMaxRetries

	for page <= maxListPages {
		if queryDone(ctx, d) {
			return nil
		}

		var (
			response   *paginatedResponse[T]
			status     int
			retryAfter time.Duration
			requestErr error
		)

		for attempt := 0; ; attempt++ {
			if attempt > 0 {
				if err := sleepContext(ctx, retryDelay(attempt, retryAfter)); err != nil {
					// context cancelled during backoff - stop without error
					return nil
				}
				if queryDone(ctx, d) {
					return nil
				}
			}

			if err := budget.acquire(ctx); err != nil {
				// only happens when the context is done
				return nil
			}

			// Re-check right before issuing: cancellation may have arrived while
			// we were waiting for a request token.
			if queryDone(ctx, d) {
				return nil
			}

			response, status, retryAfter, requestErr = fetchListPage[T](ctx, conn, req, page, pageSize)
			if requestErr == nil {
				break
			}

			// A cancelled query must not surface as an API failure and must
			// not issue any further requests.
			if ctx.Err() != nil || plugin.IsCancelled(ctx) {
				return nil
			}

			if retriesRemaining <= 0 || !isRetryableStatus(status, requestErr) {
				return fmt.Errorf(
					"linode: listing %s failed after %d retries (page %d, HTTP status %d): %w",
					req.Path, defaultMaxRetries, page, status, requestErr,
				)
			}
			retriesRemaining--
		}

		if len(response.Data) == 0 {
			return nil
		}

		for _, item := range response.Data {
			if queryDone(ctx, d) {
				return nil
			}
			stream(item)
		}

		// Advance using the page we requested, not the page the API echoes back:
		// a stale echo must not make the loop re-request the same page forever.
		lastPage := response.Pages
		if lastPage <= 0 {
			// The API did not report a page count: infer from the payload.
			if len(response.Data) < pageSize {
				return nil
			}
			lastPage = page + 1
		}
		if page >= lastPage {
			return nil
		}
		// An echoed page can still tell us we arrived at the end.
		if response.Page > 0 && response.Page >= lastPage {
			return nil
		}
		page++
	}

	return fmt.Errorf("linode: listing %s exceeded the maximum of %d pages", req.Path, maxListPages)
}

// queryDone reports whether the SDK has asked us to stop: the query was
// cancelled (Ctrl+C, client gone) or its requested row limit has been met.
func queryDone(ctx context.Context, d *plugin.QueryData) bool {
	if ctx.Err() != nil || plugin.IsCancelled(ctx) {
		return true
	}
	return d.RowsRemaining(ctx) <= 0
}

// fetchListPage performs a single page request and decodes the envelope.
func fetchListPage[T any](
	ctx context.Context,
	conn linodego.Client,
	req listPageRequest,
	page, pageSize int,
) (*paginatedResponse[T], int, time.Duration, error) {
	response := &paginatedResponse[T]{}

	request := conn.R(ctx).
		SetResult(response).
		SetQueryParam("page", strconv.Itoa(page)).
		SetQueryParam("page_size", strconv.Itoa(pageSize))
	if req.Filter != "" {
		request.SetHeader("X-Filter", req.Filter)
	}

	res, err := request.Get(req.Path)
	if err != nil {
		return nil, 0, 0, err
	}

	status := res.StatusCode()
	if status < http.StatusOK || status >= http.StatusMultipleChoices {
		return nil, status, retryAfterFromHeader(res.Header()), statusError(status, res.Body())
	}

	// Tolerate APIs that report pagination in headers rather than the body.
	if response.Pages <= 0 {
		if pages, err := strconv.Atoi(res.Header().Get("X-Pages")); err == nil && pages > 0 {
			response.Pages = pages
		}
	}
	if response.Page <= 0 {
		if p, err := strconv.Atoi(res.Header().Get("X-Page")); err == nil && p > 0 {
			response.Page = p
		}
	}

	return response, status, 0, nil
}

func statusError(status int, body []byte) error {
	message := strings.TrimSpace(string(body))
	if len(message) > 256 {
		message = message[:256]
	}
	if message == "" {
		message = http.StatusText(status)
	}
	return fmt.Errorf("[%d] %s", status, message)
}

// isRetryableStatus reports whether a failed request is worth retrying. The
// status is 0 for transport-level failures.
func isRetryableStatus(status int, err error) bool {
	if err == nil {
		return false
	}
	switch status {
	case 0, http.StatusRequestTimeout, http.StatusTooManyRequests,
		http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	// non-HTTP transport errors are transient
	return status < http.StatusBadRequest
}

func retryAfterFromHeader(header http.Header) time.Duration {
	raw := strings.TrimSpace(header.Get("Retry-After"))
	if raw == "" {
		return 0
	}
	seconds, err := strconv.Atoi(raw)
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// retryDelay returns the backoff before the given retry attempt (1-based):
// exponential growth from 100ms, extended by a Retry-After hint, capped so a
// single wait cannot blow the query's latency budget.
func retryDelay(attempt int, retryAfter time.Duration) time.Duration {
	delay := 100 * time.Millisecond << (attempt - 1)
	if delay > maxRetryWait {
		delay = maxRetryWait
	}
	if retryAfter > delay {
		delay = retryAfter
	}
	if delay > maxRetryWait {
		delay = maxRetryWait
	}
	// small positive jitter so concurrent queries do not retry in lockstep, but
	// never sleep less than the delay we chose
	return time.Duration(float64(delay) * (0.9 + 0.2*rand.Float64()))
}

// sleepContext sleeps for d, returning early if the context is cancelled.
func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
