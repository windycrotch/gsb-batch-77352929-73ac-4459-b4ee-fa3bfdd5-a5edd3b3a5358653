package slack

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/slack-go/slack"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

// Tunables for rate-limit handling. They are package variables so tests can
// shrink them; production keeps the values below.
var (
	// defaultRetryAfter is used when Slack rate-limits us but provides no
	// (or an unparseable) Retry-After value.
	defaultRetryAfter = 200 * time.Millisecond
	// maxRetryAfter caps how long a single rate-limit wait can block, so a
	// misbehaving server can never stall a query indefinitely.
	maxRetryAfter = 30 * time.Second
	// maxRateLimitRetries bounds how many consecutive rate-limit responses we
	// absorb for a single API call before surfacing the error.
	maxRateLimitRetries = 30
)

// rowStreamer is the subset of *plugin.QueryData used by paginate. Using an
// interface keeps the pagination loop unit-testable without standing up the
// full plugin/grpc machinery.
type rowStreamer interface {
	RowsRemaining(ctx context.Context) int64
}

// streamFunc is the shape of plugin.QueryData.StreamListItem (a function
// field on QueryData, not a method).
type streamFunc func(ctx context.Context, items ...interface{})

// loggerFromContext returns the SDK logger when one is attached to the
// context and a no-op logger otherwise, so helpers stay safe to call from
// tests.
func loggerFromContext(ctx context.Context) hclog.Logger {
	if l, ok := ctx.Value(context_key.Logger).(hclog.Logger); ok && l != nil {
		return l
	}
	return hclog.NewNullLogger()
}

// isRateLimitError reports whether err is a slack-go RateLimitedError.
func isRateLimitError(err error) bool {
	var rateLimited *slack.RateLimitedError
	return errors.As(err, &rateLimited)
}

// retryDelay translates a rate-limit error into a bounded wait duration.
func retryDelay(err error) time.Duration {
	var rateLimited *slack.RateLimitedError
	if errors.As(err, &rateLimited) && rateLimited.RetryAfter > 0 {
		if rateLimited.RetryAfter > maxRetryAfter {
			return maxRetryAfter
		}
		return rateLimited.RetryAfter
	}
	return defaultRetryAfter
}

// waitForRetry blocks for delay (plus a small jitter to avoid thundering
// herds) but returns immediately when ctx is cancelled. It returns false when
// the context ended before the wait elapsed, in which case callers must stop
// and must not issue any further external requests.
func waitForRetry(ctx context.Context, delay time.Duration) bool {
	// Cap jitter at 10% of the delay and 100ms.
	jitter := time.Duration(0)
	if d := delay / 10; d > 0 {
		if d > 100*time.Millisecond {
			d = 100 * time.Millisecond
		}
		jitter = time.Duration(rand.Int63n(int64(d)))
	}
	timer := time.NewTimer(delay + jitter)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// callWithRetry invokes fn, transparently retrying Slack rate-limit responses
// after the requested backoff.
//
// Guarantees:
//   - Rate limiting never fails the call: we wait and retry the same request.
//   - If ctx is cancelled, whether before a call or while backing off, no new
//     external request is issued and ctx.Err() is returned.
//   - Any other error is returned to the caller unchanged.
func callWithRetry(ctx context.Context, name string, fn func(context.Context) error) error {
	var rateLimitCount int
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if !isRateLimitError(err) {
			return err
		}
		rateLimitCount++
		if rateLimitCount > maxRateLimitRetries {
			loggerFromContext(ctx).Error(name, "rate_limit_retry_exhausted", err, "attempts", rateLimitCount)
			return err
		}
		delay := retryDelay(err)
		loggerFromContext(ctx).Warn(name, "rate_limited", err, "retry_after", delay, "attempt", rateLimitCount)
		if !waitForRetry(ctx, delay) {
			return ctx.Err()
		}
	}
}

// paginate drives a cursor/numbered-page style Slack listing until the data is
// exhausted, the row limit is reached or the context is cancelled.
//
// fetchPage performs one external request for the current page state and
// returns the items plus whether more pages exist. It is wrapped with
// rate-limit retry, so a transient 429 simply pauses and retries the same
// page. streamItem sends each item to the plugin row stream; when the streamer
// reports that no rows remain (limit hit or cancellation), pagination stops
// before the next external request is made.
func paginate[Item any](
	ctx context.Context,
	name string,
	streamer rowStreamer,
	streamItem streamFunc,
	fetchPage func(context.Context) (items []Item, hasMore bool, err error),
) error {
	for {
		// Do not start another external request once the query is done.
		if ctx.Err() != nil || streamer.RowsRemaining(ctx) == 0 {
			return nil
		}

		var (
			items   []Item
			hasMore bool
		)
		err := callWithRetry(ctx, name, func(callCtx context.Context) error {
			var fetchErr error
			items, hasMore, fetchErr = fetchPage(callCtx)
			return fetchErr
		})
		if err != nil {
			if ctx.Err() != nil {
				// Cancellation surfaced through the HTTP client: stop quietly.
				return nil
			}
			return err
		}

		for _, item := range items {
			// Re-check between rows: the limit may be reached or the query
			// cancelled mid-page.
			if ctx.Err() != nil || streamer.RowsRemaining(ctx) == 0 {
				return nil
			}
			streamItem(ctx, item)
		}

		if !hasMore {
			return nil
		}
	}
}
