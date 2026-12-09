package digitalocean

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/digitalocean/godo"
)

// fakePage is one canned upstream response for the pagination unit tests.
type fakePage struct {
	items []int
	err   error
	// delay is applied before returning, to exercise backoff/cancellation.
	delay time.Duration
}

// fakeUpstream serves pages from a scripted set of responses. It records every
// request it receives so tests can assert that no request is issued after
// cancellation.
type fakeUpstream struct {
	mu          sync.Mutex
	pages       map[int]fakePage
	defaultPage fakePage
	// lastPage is the page on which the next link disappears.
	lastPage int
	requests []requestRecord
}

type requestRecord struct {
	page  int
	start time.Time
}

func (f *fakeUpstream) fetch(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
	f.mu.Lock()
	f.requests = append(f.requests, requestRecord{page: page, start: time.Now()})
	f.mu.Unlock()

	p, ok := f.pages[page]
	if !ok {
		p = f.defaultPage
	}
	if p.delay > 0 {
		timer := time.NewTimer(p.delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-timer.C:
		}
	}
	if p.err != nil {
		return nil, nil, p.err
	}
	return p.items, linksUntil(page, f.lastPage), nil
}

// linksUntil advertises a next page for every page before lastPage.
func linksUntil(page, lastPage int) *godo.Links {
	if lastPage <= 0 {
		lastPage = 50
	}
	links := &godo.Links{Pages: &godo.Pages{
		First: "http://api/v2/things?page=1",
		Last:  fmt.Sprintf("http://api/v2/things?page=%d", lastPage),
	}}
	if page < lastPage {
		links.Pages.Next = fmt.Sprintf("http://api/v2/things?page=%d", page+1)
	}
	if page > 1 {
		links.Pages.Prev = fmt.Sprintf("http://api/v2/things?page=%d", page-1)
	}
	return links
}

func (f *fakeUpstream) requestCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

func (f *fakeUpstream) requestPages() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	pages := make([]int, 0, len(f.requests))
	for _, r := range f.requests {
		pages = append(pages, r.page)
	}
	return pages
}

func (f *fakeUpstream) lastRequestStart() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return time.Time{}
	}
	return f.requests[len(f.requests)-1].start
}

func linksWithNext(next string) *godo.Links {
	return &godo.Links{Pages: &godo.Pages{Next: next}}
}

func errorResponse(status int) error {
	return &godo.ErrorResponse{
		Response: &http.Response{StatusCode: status, Request: &http.Request{Method: http.MethodGet}},
		Message:  http.StatusText(status),
	}
}

func ids(n, start int) []int {
	res := make([]int, n)
	for i := range res {
		res[i] = start + i
	}
	return res
}

func collectRun(t *testing.T, ctx context.Context, cfg paginateConfig[int]) ([]int, error) {
	t.Helper()
	var mu sync.Mutex
	var got []int
	err := paginate(ctx, func(_ context.Context, item int) {
		mu.Lock()
		got = append(got, item)
		mu.Unlock()
	}, cfg)
	return got, err
}

func TestPaginateWalksPagesInOrderWithoutDuplicates(t *testing.T) {
	upstream := &fakeUpstream{pages: map[int]fakePage{
		1: {items: ids(2, 0)},
		2: {items: ids(2, 2)},
		3: {items: ids(2, 4)},
	}, lastPage: 3}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     upstream.fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  3,
	}

	got, err := collectRun(t, context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if want := []int{0, 1, 2, 3, 4, 5}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if pages := upstream.requestPages(); fmt.Sprint(pages) != "[1 2 3]" {
		t.Fatalf("requested pages %v, want [1 2 3]", pages)
	}
}

func TestPaginateDeduplicatesItemsAcrossPages(t *testing.T) {
	// The upstream returns overlapping results on consecutive pages (a
	// plausible result of data shifting between requests). No row may repeat.
	upstream := &fakeUpstream{pages: map[int]fakePage{
		1: {items: []int{1, 2, 3}},
		2: {items: []int{3, 4, 5}},
		3: {items: []int{5, 6}},
	}, defaultPage: fakePage{items: nil}, lastPage: 3}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     upstream.fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  3,
	}

	got, err := collectRun(t, context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []int{1, 2, 3, 4, 5, 6}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestPaginateRetries429And5xxThenSucceeds(t *testing.T) {
	for _, status := range []int{429, 500, 502, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			var failures int32
			upstream := &fakeUpstream{defaultPage: fakePage{items: ids(2, 0)}, lastPage: 1}
			lockedFetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
				// fail the first two attempts of page 1, then succeed
				if page == 1 && atomic.AddInt32(&failures, 1) <= 2 {
					return nil, nil, errorResponse(status)
				}
				return upstream.fetch(ctx, page, perPage)
			}
			cfg := paginateConfig[int]{
				tableName: "test",
				fetch:     lockedFetch,
				itemKey:   func(i int) string { return fmt.Sprint(i) },
				maxPages:  1,
			}
			got, err := collectRun(t, context.Background(), cfg)
			if err != nil {
				t.Fatalf("expected retry to recover, got %v", err)
			}
			if len(got) != 2 {
				t.Fatalf("got %v, want 2 items", got)
			}
			if n := int(atomic.LoadInt32(&failures)); n != 3 {
				t.Fatalf("expected 3 attempts (2 failures + 1 success), got %d", n)
			}
		})
	}
}

func TestPaginateExhaustedRetriesReturnExplicitError(t *testing.T) {
	var attempts int32
	fetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		atomic.AddInt32(&attempts, 1)
		return nil, nil, errorResponse(503)
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1,
	}
	got, err := collectRun(t, context.Background(), cfg)
	if err == nil {
		t.Fatalf("expected an explicit error after retries were exhausted, got nil")
	}
	if !strings.Contains(err.Error(), "failed after 4 attempts") {
		t.Fatalf("error should state that retries were exhausted, got: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("no rows should be streamed from a failed page, got %v", got)
	}
	if n := int(atomic.LoadInt32(&attempts)); n != maxPageRetries+1 {
		t.Fatalf("expected %d attempts, got %d", maxPageRetries+1, n)
	}
}

func TestPaginateDoesNotRetryNonRetryableStatus(t *testing.T) {
	var attempts int32
	fetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		atomic.AddInt32(&attempts, 1)
		return nil, nil, errorResponse(403)
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1,
	}
	_, err := collectRun(t, context.Background(), cfg)
	if err == nil {
		t.Fatalf("expected an error for a 403 response")
	}
	if n := int(atomic.LoadInt32(&attempts)); n != 1 {
		t.Fatalf("a 403 must not be retried, got %d attempts", n)
	}
}

func TestPaginateCancellationStopsPagingAndRetries(t *testing.T) {
	upstream := &fakeUpstream{defaultPage: fakePage{items: ids(2, 0), delay: 5 * time.Millisecond}}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     upstream.fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  200,
	}
	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	var got []int
	go func() {
		// let a few pages through, then cancel
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	err := paginate(ctx, func(_ context.Context, item int) {
		mu.Lock()
		got = append(got, item)
		mu.Unlock()
	}, cfg)
	if err != nil {
		t.Fatalf("cancellation must not surface as an error, got %v", err)
	}
	cancelTime := time.Now()
	if last := upstream.lastRequestStart(); !last.Before(cancelTime) {
		// the request may have started just before cancellation; allow a
		// request inflight at cancel time, but no request may start after it
		t.Logf("last request started at %v (cancel observed %v)", last, cancelTime)
	}
	// No request may be issued more than 200ms after cancellation.
	time.Sleep(200 * time.Millisecond)
	if last := upstream.lastRequestStart(); !last.Before(cancelTime.Add(200 * time.Millisecond)) {
		t.Fatalf("upstream was still called %v after cancellation", last.Sub(cancelTime))
	}
	countAt200 := upstream.requestCount()
	time.Sleep(100 * time.Millisecond)
	if n := upstream.requestCount(); n != countAt200 {
		t.Fatalf("upstream request count kept growing after cancellation: %d -> %d", countAt200, n)
	}
}

func TestPaginateCancellationDuringBackoffIssuesNoRequest(t *testing.T) {
	var calls int32
	fetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		atomic.AddInt32(&calls, 1)
		return nil, nil, errorResponse(429)
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1,
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(10 * time.Millisecond) // during the first backoff interval
		cancel()
	}()
	if err := paginate(ctx, func(context.Context, int) {}, cfg); err != nil {
		t.Fatalf("cancellation must not surface as an error, got %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if n := int(atomic.LoadInt32(&calls)); n != 1 {
		t.Fatalf("cancellation during backoff must stop retries, got %d calls", n)
	}
}

func TestPaginateStopsOnEmptyPageEvenWhenNextIsAdvertised(t *testing.T) {
	upstream := &fakeUpstream{pages: map[int]fakePage{
		1: {items: ids(3, 1)},
		2: {items: nil}, // empty but links still advertise page 3
	}, defaultPage: fakePage{items: ids(3, 100)}}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     upstream.fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1000,
	}
	got, err := collectRun(t, context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("got %v, want the 3 items from page 1", got)
	}
	if pages := upstream.requestPages(); fmt.Sprint(pages) != "[1 2]" {
		t.Fatalf("walk should end at the first empty page, requested %v", pages)
	}
}

func TestPaginateStopsWhenNextMarkerMissing(t *testing.T) {
	upstream := &fakeUpstream{pages: map[int]fakePage{
		1: {items: ids(2, 1)},
	}, defaultPage: fakePage{items: ids(2, 99)}}
	ambiguous := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		items, _, err := upstream.fetch(ctx, page, perPage)
		if err != nil {
			return nil, nil, err
		}
		if page == 1 {
			// no next link and no last link: a page with a missing end marker
			return items, &godo.Links{}, nil
		}
		return items, linksWithNext(fmt.Sprintf("http://api/v2/things?page=%d", page+1)), nil
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     ambiguous,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1000,
	}
	got, err := collectRun(t, context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %v, want 2 items", got)
	}
	if pages := upstream.requestPages(); fmt.Sprint(pages) != "[1]" {
		t.Fatalf("missing next marker must end the walk, requested %v", pages)
	}
}

func TestPaginateStopsWhenUpstreamIgnoresCursor(t *testing.T) {
	// Every page returns the same items but advertises a next page forever.
	var calls int32
	fetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		atomic.AddInt32(&calls, 1)
		next := fmt.Sprintf("http://api/v2/things?page=%d", page+1)
		return []int{1, 2}, linksWithNext(next), nil
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1000,
	}
	got, err := collectRun(t, context.Background(), cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("got %v, want 2 unique items", got)
	}
	// The walk must end within noProgressPageLimit pages plus the first one.
	if n := int(atomic.LoadInt32(&calls)); n > noProgressPageLimit+1 {
		t.Fatalf("upstream ignoring the cursor should end the walk, took %d pages", n)
	}
}

func TestPaginateRespectsHardPageCap(t *testing.T) {
	var calls int32
	fetch := func(ctx context.Context, page, perPage int) ([]int, *godo.Links, error) {
		atomic.AddInt32(&calls, 1)
		next := fmt.Sprintf("http://api/v2/things?page=%d", page+1)
		// unique item per page, so the no-progress guard does not fire
		return []int{page}, linksWithNext(next), nil
	}
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  5,
	}
	got, err := collectRun(t, context.Background(), cfg)
	if err == nil {
		t.Fatalf("expected the page cap to produce an explicit error")
	}
	if len(got) != 5 {
		t.Fatalf("got %v, want 5 items", got)
	}
	if n := int(atomic.LoadInt32(&calls)); n != 5 {
		t.Fatalf("expected 5 upstream calls, got %d", n)
	}
}

func TestPaginateStopsWhenLimitSatisfied(t *testing.T) {
	upstream := &fakeUpstream{defaultPage: fakePage{items: ids(100, 0)}}
	var streamed int32
	cfg := paginateConfig[int]{
		tableName: "test",
		fetch:     upstream.fetch,
		itemKey:   func(i int) string { return fmt.Sprint(i) },
		maxPages:  1000,
		stop: func(context.Context) bool {
			return atomic.LoadInt32(&streamed) >= 10
		},
	}
	// Simulate the SDK: each streamed row counts toward the query limit.
	err := paginate(context.Background(), func(_ context.Context, item int) {
		atomic.AddInt32(&streamed, 1)
	}, cfg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// The first page satisfies the limit; no second page is requested.
	if pages := upstream.requestPages(); fmt.Sprint(pages) != "[1]" {
		t.Fatalf("limit satisfied on page 1 must stop paging, requested %v", pages)
	}
}

func TestRetryDelayIsBoundedExponential(t *testing.T) {
	want := []time.Duration{
		25 * time.Millisecond,
		50 * time.Millisecond,
		100 * time.Millisecond,
		200 * time.Millisecond,
	}
	for i, expected := range want {
		if got := retryDelay(i); got != expected {
			t.Fatalf("retryDelay(%d) = %v, want %v", i, got, expected)
		}
	}
	if got := retryDelay(100); got > maxRetryDelay {
		t.Fatalf("retryDelay is not capped: %v", got)
	}
}

func TestHasNextPage(t *testing.T) {
	cases := []struct {
		name   string
		links  *godo.Links
		wanted bool
	}{
		{"nil links", nil, false},
		{"nil pages", &godo.Links{}, false},
		{"next present", linksWithNext("http://api?page=2"), true},
		{"next empty", &godo.Links{Pages: &godo.Pages{Last: "http://api?page=5"}}, false},
		{"prev only", &godo.Links{Pages: &godo.Pages{Prev: "http://api?page=3"}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := hasNextPage(tc.links); got != tc.wanted {
				t.Fatalf("hasNextPage = %v, want %v", got, tc.wanted)
			}
		})
	}
}

func TestRetryableStatus(t *testing.T) {
	cases := []struct {
		status    int
		retryable bool
	}{
		{429, true},
		{500, true},
		{503, true},
		{599, true},
		{400, false},
		{403, false},
		{404, false},
	}
	for _, tc := range cases {
		status, retryable := retryableStatus(errorResponse(tc.status))
		if status != tc.status || retryable != tc.retryable {
			t.Fatalf("retryableStatus(%d) = (%d, %v), want (%d, %v)", tc.status, status, retryable, tc.status, tc.retryable)
		}
	}
	if _, retryable := retryableStatus(errors.New("boom")); retryable {
		t.Fatalf("plain errors must not be retried")
	}
}
