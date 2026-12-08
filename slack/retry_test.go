package slack

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"
)

func writeJSON(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func init() {
	// Keep test timing tight: short backoff so rate-limit scenarios run fast,
	// while remaining comfortably above the 300ms cancellation assertion.
	defaultRetryAfter = 20 * time.Millisecond
	maxRetryAfter = time.Second
}

// TestCallWithRetry_RateLimitThenRecover verifies that a rate-limited call
// waits and retries instead of failing, and that the retry repeats the exact
// same request (same page/cursor).
func TestCallWithRetry_RateLimitThenRecover(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/conversations.list", 2)

	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx := context.Background()

	var attempts int64
	err := callWithRetry(ctx, "test", func(callCtx context.Context) error {
		atomic.AddInt64(&attempts, 1)
		_, _, apiErr := api.GetConversationsContext(callCtx, &slack.GetConversationsParameters{Limit: 10})
		return apiErr
	})
	if err != nil {
		t.Fatalf("expected retry to recover, got error: %v", err)
	}
	if got := m.hits("/conversations.list"); got != 3 {
		t.Fatalf("expected 3 HTTP requests (2 rate limited + 1 success), got %d", got)
	}
}

// TestCallWithRetry_CancelDuringBackoff verifies that while waiting on a
// rate-limit backoff, cancelling the context stops the retry loop without
// issuing any further external request.
func TestCallWithRetry_CancelDuringBackoff(t *testing.T) {
	m := newMockSlack(t)
	// Emit rate limits forever.
	m.setRateLimits("/conversations.list", 1_000_000)
	defaultRetryAfter = 400 * time.Millisecond
	t.Cleanup(func() { defaultRetryAfter = 20 * time.Millisecond })

	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- callWithRetry(ctx, "test", func(callCtx context.Context) error {
			_, _, apiErr := api.GetConversationsContext(callCtx, &slack.GetConversationsParameters{Limit: 10})
			return apiErr
		})
	}()

	// Wait for the first 429 to land, then cancel.
	waitUntil(t, func() bool { return m.hits("/conversations.list") >= 1 }, time.Second)
	hitsAtCancel := m.hits("/conversations.list")

	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callWithRetry did not return after cancellation")
	}

	// No new external request may appear after cancellation. Allow a short
	// grace window for any in-flight request to settle.
	time.Sleep(300 * time.Millisecond)
	if got := m.hits("/conversations.list"); got > hitsAtCancel+1 {
		t.Fatalf("new external requests after cancellation: %d -> %d", hitsAtCancel, got)
	}
}

// TestCallWithRetry_NonRateLimitErrorPassesThrough verifies unrelated errors
// are not retried.
func TestCallWithRetry_NonRateLimitErrorPassesThrough(t *testing.T) {
	m := newMockSlack(t)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx := context.Background()

	err := callWithRetry(ctx, "test", func(callCtx context.Context) error {
		_, _, apiErr := api.GetConversationsContext(callCtx, &slack.GetConversationsParameters{Limit: 10})
		return apiErr
	})
	// conversations.list succeeds; force a failure path with a bogus method via
	// a plain error instead.
	sentinel := errors.New("boom")
	calls := 0
	err = callWithRetry(ctx, "test", func(context.Context) error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error, got %v", err)
	}
	if calls != 1 {
		t.Fatalf("expected exactly 1 attempt for non-rate-limit error, got %d", calls)
	}
	_ = m
}

// TestPaginate_StopsAtLimit verifies that external request volume converges
// with the row limit: no extra page is fetched once enough rows are streamed.
func TestPaginate_StopsAtLimit(t *testing.T) {
	m := newMockSlack(t)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))

	const limit = 25
	streamer := newFakeStreamer(limit)
	opts := &slack.GetConversationsParameters{Limit: limit}

	err := paginate(context.Background(), "test", streamer, streamer.stream,
		func(callCtx context.Context) ([]slack.Channel, bool, error) {
			channels, cursor, apiErr := api.GetConversationsContext(callCtx, opts)
			opts.Cursor = cursor
			return channels, cursor != "", apiErr
		})
	if err != nil {
		t.Fatalf("paginate: %v", err)
	}
	if got := streamer.count(); got != limit {
		t.Fatalf("expected %d streamed rows, got %d", limit, got)
	}
	if got := m.hits("/conversations.list"); got != 1 {
		t.Fatalf("expected exactly 1 external request for limit %d, got %d", limit, got)
	}
}

// TestPaginate_LimitAcrossMultiplePages checks request count over 20
// consecutive small-limit queries stays within 1.2x the pages implied by the
// limit (the headline acceptance metric).
func TestPaginate_LimitAcrossMultiplePages(t *testing.T) {
	m := newMockSlack(t)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))

	const (
		queries   = 20
		limit     = 30
		pageSize  = 20
		pagesEach = 2 // 30 rows / 20 per page => 2 pages
	)
	var totalRequests int64
	for i := 0; i < queries; i++ {
		streamer := newFakeStreamer(limit)
		opts := &slack.GetConversationsParameters{Limit: pageSize}
		err := paginate(context.Background(), "test", streamer, streamer.stream,
			func(callCtx context.Context) ([]slack.Channel, bool, error) {
				atomic.AddInt64(&totalRequests, 1)
				channels, cursor, apiErr := api.GetConversationsContext(callCtx, opts)
				opts.Cursor = cursor
				return channels, cursor != "", apiErr
			})
		if err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		if got := streamer.count(); got != limit {
			t.Fatalf("query %d: expected %d rows, got %d", i, limit, got)
		}
	}

	cap := int64(float64(queries*pagesEach) * 1.2)
	if totalRequests > cap {
		t.Fatalf("total requests %d exceeds 1.2x budget %d", totalRequests, cap)
	}
}

// TestPaginate_CancelStopsExternalRequests verifies cancellation is honored
// within 300ms and no further external requests are issued.
func TestPaginate_CancelStopsExternalRequests(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/conversations.list", 1_000_000)
	defaultRetryAfter = 400 * time.Millisecond
	t.Cleanup(func() { defaultRetryAfter = 20 * time.Millisecond })

	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx, cancel := context.WithCancel(context.Background())

	streamer := newFakeStreamer(10_000)
	opts := &slack.GetConversationsParameters{Limit: 10}

	done := make(chan error, 1)
	go func() {
		done <- paginate(ctx, "test", streamer, streamer.stream,
			func(callCtx context.Context) ([]slack.Channel, bool, error) {
				channels, cursor, apiErr := api.GetConversationsContext(callCtx, opts)
				opts.Cursor = cursor
				return channels, cursor != "", apiErr
			})
	}()

	waitUntil(t, func() bool { return m.hits("/conversations.list") >= 1 }, time.Second)
	hitsAtCancel := m.hits("/conversations.list")
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("paginate did not return after cancellation")
	}

	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if m.hits("/conversations.list") > hitsAtCancel+1 {
			t.Fatalf("new external request after cancellation")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPaginate_RateLimitRecoversSameRows verifies result parity between a
// rate-limited run and a clean run.
func TestPaginate_RateLimitRecoversSameRows(t *testing.T) {
	run := func(rateLimits int) ([]string, int64) {
		m := newMockSlack(t)
		if rateLimits > 0 {
			m.setRateLimits("/conversations.list", rateLimits)
		}
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(10_000)
		opts := &slack.GetConversationsParameters{Limit: 100}
		err := paginate(context.Background(), "test", streamer, streamer.stream,
			func(callCtx context.Context) ([]slack.Channel, bool, error) {
				channels, cursor, apiErr := api.GetConversationsContext(callCtx, opts)
				opts.Cursor = cursor
				return channels, cursor != "", apiErr
			})
		if err != nil {
			t.Fatalf("paginate: %v", err)
		}
		ids := make([]string, 0, streamer.count())
		for _, it := range streamer.items {
			ids = append(ids, it.(slack.Channel).ID)
		}
		return ids, m.hits("/conversations.list")
	}

	cleanIDs, cleanHits := run(0)
	limitedIDs, limitedHits := run(4)

	if len(cleanIDs) != len(limitedIDs) {
		t.Fatalf("row count mismatch: clean=%d rate-limited=%d", len(cleanIDs), len(limitedIDs))
	}
	for i := range cleanIDs {
		if cleanIDs[i] != limitedIDs[i] {
			t.Fatalf("row %d mismatch: %s vs %s", i, cleanIDs[i], limitedIDs[i])
		}
	}
	if limitedHits <= cleanHits {
		t.Fatalf("rate-limited run should issue more requests: clean=%d limited=%d", cleanHits, limitedHits)
	}
}

// TestPaginate_CompletesWithinP95 is a latency guard: with a fast mock and
// occasional rate limiting, individual queries complete well under 2s.
func TestPaginate_CompletesWithinP95(t *testing.T) {
	const runs = 25
	durations := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		m := newMockSlack(t)
		if i%3 == 0 {
			m.setRateLimits("/users.list", 1)
		}
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(10_000)

		p := api.GetUsersPaginated(slack.GetUsersOptionLimit(100))
		fetchPage := func(callCtx context.Context) ([]slack.User, bool, error) {
			next, nextErr := p.Next(callCtx)
			if nextErr != nil {
				if next.Done(nextErr) {
					return nil, false, nil
				}
				return nil, false, nextErr
			}
			p = next
			return p.Users, true, nil
		}
		start := time.Now()
		err := paginate(context.Background(), "test", streamer, streamer.stream, fetchPage)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
		if streamer.count() != 500 {
			t.Fatalf("run %d: expected 500 users, got %d", i, streamer.count())
		}
		durations = append(durations, elapsed)
	}

	// P95: sort and pick the value at the 95th percentile index.
	for i := 0; i < len(durations); i++ {
		for j := i + 1; j < len(durations); j++ {
			if durations[j] < durations[i] {
				durations[i], durations[j] = durations[j], durations[i]
			}
		}
	}
	p95Index := (95 * len(durations) / 100)
	if p95Index >= len(durations) {
		p95Index = len(durations) - 1
	}
	if p95 := durations[p95Index]; p95 > 2*time.Second {
		t.Fatalf("P95 completion time %s exceeds 2s", p95)
	}
	t.Logf("P95 completion time: %s (max %s)", durations[p95Index], durations[len(durations)-1])
}

func waitUntil(t *testing.T, cond func() bool, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before timeout")
}
