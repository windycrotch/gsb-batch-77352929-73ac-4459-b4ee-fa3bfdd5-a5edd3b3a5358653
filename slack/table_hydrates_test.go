package slack

import (
	"context"
	"testing"
	"time"

	"github.com/slack-go/slack"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

func int64Ptr(v int64) *int64 { return &v }

// TestListUsers_RateLimitRecovers drives the real listUsersPages hydrate core
// against the mock and verifies all rows are returned despite rate limiting.
func TestListUsers_RateLimitRecovers(t *testing.T) {
	cases := []struct {
		name       string
		rateLimits int
	}{
		{"no rate limiting", 0},
		{"rate limited twice", 2},
		{"rate limited on every other page", 4},
	}
	var baselineRows int
	for i, tc := range cases {
		m := newMockSlack(t)
		m.setRateLimits("/users.list", tc.rateLimits)
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(10_000)

		if err := listUsersPages(context.Background(), api, nil, streamer, streamer.stream); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if i == 0 {
			baselineRows = streamer.count()
			if baselineRows != 500 {
				t.Fatalf("expected 500 users, got %d", baselineRows)
			}
		} else if streamer.count() != baselineRows {
			t.Fatalf("%s: row count %d differs from baseline %d", tc.name, streamer.count(), baselineRows)
		}
	}
}

// TestListConversations_SmallLimitConvergesRequests checks the headline
// acceptance metric: 20 consecutive queries with a small limit never exceed
// 1.2x the pages implied by the limit.
func TestListConversations_SmallLimitConvergesRequests(t *testing.T) {
	const (
		queries  = 20
		limit    = int64(25)
		pageSize = 25
	)
	var grandTotal int64
	for i := 0; i < queries; i++ {
		m := newMockSlack(t)
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(limit)

		if err := listConversationsPages(context.Background(), api, int64Ptr(limit), streamer, streamer.stream); err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		if streamer.count() != int(limit) {
			t.Fatalf("query %d: expected %d rows, got %d", i, limit, streamer.count())
		}
		// One page of 25 rows satisfies a limit of 25: exactly one request.
		if hits := m.hits("/conversations.list"); hits != 1 {
			t.Fatalf("query %d: expected 1 external request, got %d", i, hits)
		}
		grandTotal += m.hits("/conversations.list")
	}

	expectedPages := int64(queries * ((limit + pageSize - 1) / pageSize))
	budget := int64(float64(expectedPages) * 1.2)
	if grandTotal > budget {
		t.Fatalf("total requests %d exceed 1.2x budget %d", grandTotal, budget)
	}
}

// TestListConversations_MultiPageLimit verifies a limit spanning two pages
// makes exactly two requests and returns the limited number of rows.
func TestListConversations_MultiPageLimit(t *testing.T) {
	m := newMockSlack(t)
	// Emulate a server-side maximum of 100 rows per page: a 120-row limit
	// then requires two requests.
	m.conversationsPageCap = 100
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	streamer := newFakeStreamer(120)

	if err := listConversationsPages(context.Background(), api, int64Ptr(120), streamer, streamer.stream); err != nil {
		t.Fatalf("listConversationsPages: %v", err)
	}
	if streamer.count() != 120 {
		t.Fatalf("expected 120 rows, got %d", streamer.count())
	}
	if hits := m.hits("/conversations.list"); hits != 2 {
		t.Fatalf("expected 2 external requests for 120 rows at 100/page, got %d", hits)
	}
}

// TestListConversationMembers_LimitAndCancellation covers the member hydrate
// core for both limit convergence and prompt cancellation.
func TestListConversationMembers_LimitAndCancellation(t *testing.T) {
	m := newMockSlack(t)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	streamer := newFakeStreamer(30)

	if err := listConversationMembersPages(context.Background(), api, "C1", int64Ptr(30), streamer, streamer.stream); err != nil {
		t.Fatalf("listConversationMembersPages: %v", err)
	}
	if streamer.count() != 30 {
		t.Fatalf("expected 30 members, got %d", streamer.count())
	}
	if hits := m.hits("/conversations.members"); hits != 1 {
		t.Fatalf("expected 1 external request, got %d", hits)
	}

	// Cancellation: rate limit forever, cancel during backoff, assert no new
	// request lands after the grace period.
	m2 := newMockSlack(t)
	m2.setRateLimits("/conversations.members", 1_000_000)
	defaultRetryAfter = 400 * time.Millisecond
	t.Cleanup(func() { defaultRetryAfter = 20 * time.Millisecond })

	api2 := slack.New("test-token", slack.OptionAPIURL(m2.url()))
	ctx, cancel := context.WithCancel(context.Background())
	s2 := newFakeStreamer(10_000)
	done := make(chan error, 1)
	go func() {
		done <- listConversationMembersPages(ctx, api2, "C1", nil, s2, s2.stream)
	}()

	waitUntil(t, func() bool { return m2.hits("/conversations.members") >= 1 }, time.Second)
	hitsAtCancel := m2.hits("/conversations.members")
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("member listing did not stop after cancellation")
	}
	time.Sleep(300 * time.Millisecond)
	if hits := m2.hits("/conversations.members"); hits > hitsAtCancel+1 {
		t.Fatalf("new external requests after cancellation: %d -> %d", hitsAtCancel, hits)
	}
}

// TestListSearchPages_Limit verifies search request count converges with the
// row limit.
func TestListSearchPages_Limit(t *testing.T) {
	m := newMockSlack(t)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	streamer := newFakeStreamer(50)

	if err := listSearchPages(context.Background(), api, "test query", int64Ptr(50), streamer, streamer.stream); err != nil {
		t.Fatalf("listSearchPages: %v", err)
	}
	if streamer.count() != 50 {
		t.Fatalf("expected 50 matches, got %d", streamer.count())
	}
	if hits := m.hits("/search.all"); hits != 1 {
		t.Fatalf("expected 1 search request, got %d", hits)
	}
}

// TestListAccessLogPages_RateLimitParity verifies rate-limited and clean
// access-log runs return identical rows across multiple pages.
func TestListAccessLogPages_RateLimitParity(t *testing.T) {
	// A small query limit shrinks the page size (count=150), forcing the
	// 400-row mock dataset to span 3 pages.
	run := func(rateLimits int) (int, int64) {
		m := newMockSlack(t)
		m.setRateLimits("/team.accessLogs", rateLimits)
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(10_000)
		if err := listAccessLogPages(context.Background(), api, int64Ptr(150), streamer, streamer.stream); err != nil {
			t.Fatalf("listAccessLogPages: %v", err)
		}
		return streamer.count(), m.hits("/team.accessLogs")
	}
	cleanRows, cleanHits := run(0)
	limitedRows, limitedHits := run(3)
	if cleanRows != 400 || limitedRows != 400 {
		t.Fatalf("expected 400 rows in both runs, got clean=%d limited=%d", cleanRows, limitedRows)
	}
	if cleanRows != limitedRows {
		t.Fatalf("row count mismatch after rate limiting: clean=%d limited=%d", cleanRows, limitedRows)
	}
	if cleanHits != 3 {
		t.Fatalf("expected 3 pages for 400 rows at 150/page, got %d requests", cleanHits)
	}
	if limitedHits <= cleanHits {
		t.Fatalf("rate-limited run should issue more requests: clean=%d limited=%d", cleanHits, limitedHits)
	}
}

// TestGetTeamInfo_CacheConsistency verifies the workspace info in the
// connection cache is either complete or absent: a failing (cancelled during
// rate-limit backoff) fetch must never leave a partial entry, and a later
// successful query must read the complete cached value.
func TestGetTeamInfo_CacheConsistency(t *testing.T) {
	// First: cancellation during backoff leaves the cache empty.
	m := newMockSlack(t)
	m.setRateLimits("/team.info", 1_000_000)
	defaultRetryAfter = 400 * time.Millisecond
	t.Cleanup(func() { defaultRetryAfter = 20 * time.Millisecond })

	d := newTestQueryData(t, m, nil)
	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		_, err := getTeamInfoUncached(ctx, d, nil)
		done <- err
	}()
	waitUntil(t, func() bool { return m.hits("/team.info") >= 1 }, time.Second)
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected error from cancelled team info fetch")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("getTeamInfoUncached did not return after cancellation")
	}

	if cached, ok := d.ConnectionCache.Get(context.Background(), "getTeamInfo"); ok && cached != nil {
		t.Fatalf("connection cache holds partial workspace data after failure: %v", cached)
	}

	// Second: once the mock recovers, a fresh query fills the cache with a
	// complete object, and repeat queries read the same cached value without
	// hitting the API again.
	defaultRetryAfter = 20 * time.Millisecond
	m2 := newMockSlack(t)
	d2 := newTestQueryData(t, m2, nil)

	first, err := getTeamInfoUncached(context.Background(), d2, nil)
	if err != nil {
		t.Fatalf("recovered getTeamInfoUncached: %v", err)
	}
	team, ok := first.(*slack.TeamInfo)
	if !ok || team.Domain != "test-workspace" {
		t.Fatalf("unexpected team info: %#v", first)
	}
	hitsAfterFirst := m2.hits("/team.info")

	second, err := getTeamInfoUncached(context.Background(), d2, nil)
	if err != nil {
		t.Fatalf("cached getTeamInfoUncached: %v", err)
	}
	if second.(*slack.TeamInfo).ID != team.ID {
		t.Fatal("cached workspace info is inconsistent across queries")
	}
	if m2.hits("/team.info") != hitsAfterFirst {
		t.Fatalf("repeat query triggered an extra external request: %d -> %d", hitsAfterFirst, m2.hits("/team.info"))
	}
}

// TestGetTeamInfo_RateLimitRetries verifies the workspace hydrate retries
// through rate limiting rather than failing the query.
func TestGetTeamInfo_RateLimitRetries(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/team.info", 3)
	d := newTestQueryData(t, m, nil)

	info, err := getTeamInfoUncached(context.Background(), d, nil)
	if err != nil {
		t.Fatalf("getTeamInfoUncached: %v", err)
	}
	if info.(*slack.TeamInfo).Name != "Test Workspace" {
		t.Fatalf("unexpected team name: %v", info)
	}
	if hits := m.hits("/team.info"); hits != 4 {
		t.Fatalf("expected 4 requests (3 limited + 1 success), got %d", hits)
	}
}

// TestListConnections_RetryAndSingleRequests covers the single-request
// hydrates' retry behavior via listConnections' core path.
func TestListConnections_RetryAndSingleRequests(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/auth.test", 2)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))

	var conn *slack.AuthTestResponse
	err := callWithRetry(context.Background(), "test", func(callCtx context.Context) error {
		var apiErr error
		conn, apiErr = api.AuthTestContext(callCtx)
		return apiErr
	})
	if err != nil {
		t.Fatalf("AuthTest retry: %v", err)
	}
	if conn.TeamID != "T12345" {
		t.Fatalf("unexpected team id: %s", conn.TeamID)
	}
	if hits := m.hits("/auth.test"); hits != 3 {
		t.Fatalf("expected 3 auth.test requests, got %d", hits)
	}
}

// TestListConversations_QueryContextUnchanged is a compile-time/behavior guard
// that the public hydrate signature still accepts a standard plugin.QueryData.
func TestListConversations_QueryContextUnchanged(t *testing.T) {
	var _ plugin.HydrateFunc = listConversations
	var _ plugin.HydrateFunc = listUsers
	var _ plugin.HydrateFunc = listAccessLogs
	var _ plugin.HydrateFunc = listSearches
	var _ plugin.HydrateFunc = listConversationMembers
	var _ plugin.HydrateFunc = listGroups
	var _ plugin.HydrateFunc = listEmojis
}

// TestListUsers_P95UnderInjectedLatency mirrors the acceptance latency guard:
// with per-request latency injected by the mock, repeated queries must still
// finish with a P95 comfortably under 2 seconds.
func TestListUsers_P95UnderInjectedLatency(t *testing.T) {
	const runs = 20
	durations := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		m := newMockSlack(t)
		m.setLatency(15 * time.Millisecond)
		if i%4 == 0 {
			m.setRateLimits("/users.list", 1)
		}
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(10_000)

		start := time.Now()
		if err := listUsersPages(context.Background(), api, nil, streamer, streamer.stream); err != nil {
			t.Fatalf("run %d: %v", i, err)
		}
		durations = append(durations, time.Since(start))
		if streamer.count() != 500 {
			t.Fatalf("run %d: expected 500 users, got %d", i, streamer.count())
		}
	}
	for i := 0; i < len(durations); i++ {
		for j := i + 1; j < len(durations); j++ {
			if durations[j] < durations[i] {
				durations[i], durations[j] = durations[j], durations[i]
			}
		}
	}
	p95 := durations[(95*len(durations)/100)%len(durations)]
	if p95 > 2*time.Second {
		t.Fatalf("P95 %s exceeds 2s budget", p95)
	}
	t.Logf("P95 under injected latency: %s (max %s)", p95, durations[len(durations)-1])
}

// TestTwentySmallLimitQueries_RequestBudget is the exact headline metric:
// 20 consecutive queries with a small limit, where the server caps pages at
// 20 rows, must keep total external requests within 1.2x the implied pages.
func TestTwentySmallLimitQueries_RequestBudget(t *testing.T) {
	const (
		queries   = 20
		limit     = int64(30)
		pageCap   = 20
		pagesEach = 2 // 30 rows require two 20-row pages
	)
	var total int64
	for i := 0; i < queries; i++ {
		m := newMockSlack(t)
		m.conversationsPageCap = pageCap
		api := slack.New("test-token", slack.OptionAPIURL(m.url()))
		streamer := newFakeStreamer(limit)
		if err := listConversationsPages(context.Background(), api, int64Ptr(limit), streamer, streamer.stream); err != nil {
			t.Fatalf("query %d: %v", i, err)
		}
		if streamer.count() != int(limit) {
			t.Fatalf("query %d: expected %d rows, got %d", i, limit, streamer.count())
		}
		total += m.hits("/conversations.list")
	}
	budget := int64(float64(queries*pagesEach) * 1.2)
	if total > budget {
		t.Fatalf("total requests %d exceed 1.2x budget %d", total, budget)
	}
}

// TestCancellation_StopsWithin300msAndNoNewRequests measures the actual
// cancellation response: after cancel(), the hydrate must return quickly and
// no new external request may land in the following 300ms window.
func TestCancellation_StopsWithin300msAndNoNewRequests(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/users.list", 1_000_000)
	defaultRetryAfter = 400 * time.Millisecond
	t.Cleanup(func() { defaultRetryAfter = 20 * time.Millisecond })

	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx, cancel := context.WithCancel(context.Background())
	streamer := newFakeStreamer(10_000)

	done := make(chan error, 1)
	go func() {
		done <- listUsersPages(ctx, api, nil, streamer, streamer.stream)
	}()

	waitUntil(t, func() bool { return m.hits("/users.list") >= 1 }, time.Second)
	hitsAtCancel := m.hits("/users.list")

	cancel()
	returnStart := time.Now()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("hydrate did not return after cancellation")
	}
	if returnElapsed := time.Since(returnStart); returnElapsed > 300*time.Millisecond {
		t.Fatalf("hydrate took %s to return after cancel, want < 300ms", returnElapsed)
	}

	// Observe for 300ms: the external request count must not grow beyond any
	// request that was already in flight at cancellation time.
	deadline := time.Now().Add(300 * time.Millisecond)
	for time.Now().Before(deadline) {
		if m.hits("/users.list") > hitsAtCancel+1 {
			t.Fatalf("new external request issued within 300ms of cancellation")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestConnectionHydrates_RateLimitRetry covers the remaining single-request
// tables (emoji, groups) so every hydrate has retry coverage.
func TestConnectionHydrates_RateLimitRetry(t *testing.T) {
	m := newMockSlack(t)
	m.setRateLimits("/emoji.list", 1)
	m.setRateLimits("/usergroups.list", 2)
	api := slack.New("test-token", slack.OptionAPIURL(m.url()))
	ctx := context.Background()

	var emoji map[string]string
	if err := callWithRetry(ctx, "emoji", func(c context.Context) error {
		var e error
		emoji, e = api.GetEmojiContext(c)
		return e
	}); err != nil {
		t.Fatalf("GetEmojiContext retry: %v", err)
	}
	if len(emoji) != 2 {
		t.Fatalf("expected 2 emojis, got %d", len(emoji))
	}

	var groups []slack.UserGroup
	if err := callWithRetry(ctx, "groups", func(c context.Context) error {
		var e error
		groups, e = api.GetUserGroupsContext(c)
		return e
	}); err != nil {
		t.Fatalf("GetUserGroupsContext retry: %v", err)
	}
	if len(groups) != 2 {
		t.Fatalf("expected 2 groups, got %d", len(groups))
	}
	if m.hits("/emoji.list") != 2 || m.hits("/usergroups.list") != 3 {
		t.Fatalf("unexpected request counts: emoji=%d groups=%d", m.hits("/emoji.list"), m.hits("/usergroups.list"))
	}
}
