package hypothesis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	hyp "github.com/judell/hypothesis-go"
)

// mockUpstream is a reproducible local stand-in for the Hypothesis API.
// It serves m.pages pages of m.pageSize deterministic rows with m.latency
// per-page delay, and supports error injection via the user param:
// trigger-auth (401), trigger-ratelimit (429), trigger-error (500),
// trigger-flaky (two 500s, then success).
type mockUpstream struct {
	token    string
	pages    int
	pageSize int
	latency  time.Duration

	mu             sync.Mutex
	requestTimes   []time.Time
	flakyRemaining int
}

func newMockUpstream() *mockUpstream {
	return &mockUpstream{
		token:    "test-token",
		pages:    20,
		pageSize: 50,
		latency:  20 * time.Millisecond,
	}
}

func (m *mockUpstream) server() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/search", m.handleSearch)
	mux.HandleFunc("/api/profile", m.handleProfile)
	return httptest.NewServer(mux)
}

func (m *mockUpstream) requests() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.requestTimes...)
}

func (m *mockUpstream) record() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requestTimes = append(m.requestTimes, time.Now())
}

func (m *mockUpstream) handleSearch(w http.ResponseWriter, r *http.Request) {
	m.record()
	q := r.URL.Query()

	switch q.Get("user") {
	case "trigger-auth":
		http.Error(w, "invalid access token", http.StatusUnauthorized)
		return
	case "trigger-ratelimit":
		http.Error(w, "rate limit exceeded", http.StatusTooManyRequests)
		return
	case "trigger-error":
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	case "trigger-flaky":
		m.mu.Lock()
		remaining := m.flakyRemaining
		if remaining > 0 {
			m.flakyRemaining--
		}
		m.mu.Unlock()
		if remaining > 0 {
			http.Error(w, "transient error", http.StatusInternalServerError)
			return
		}
	}

	if auth := r.Header.Get("Authorization"); auth != "" && m.token != "" && auth != "Bearer "+m.token {
		http.Error(w, "invalid access token", http.StatusUnauthorized)
		return
	}

	time.Sleep(m.latency)

	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit <= 0 {
		limit = m.pageSize
	}
	start := 0
	if after := q.Get("search_after"); after != "" {
		if n, err := strconv.Atoi(strings.TrimPrefix(after, "ann-")); err == nil {
			start = n + 1
		}
	}

	total := m.pages * m.pageSize
	end := start + limit
	if end > total {
		end = total
	}
	rows := make([]hyp.Row, 0, limit)
	for i := start; i < end; i++ {
		rows = append(rows, mockRow(i))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(hyp.SearchResult{Total: total, Rows: rows})
}

func (m *mockUpstream) handleProfile(w http.ResponseWriter, r *http.Request) {
	m.record()
	if m.token == "" || r.Header.Get("Authorization") != "Bearer "+m.token {
		http.Error(w, "invalid access token", http.StatusUnauthorized)
		return
	}
	time.Sleep(m.latency)
	w.Header().Set("Content-Type", "application/json")
	var p hyp.Profile
	p.Userid = "acct:tester@hypothes.is"
	p.Authority = "hypothes.is"
	p.UserInfo.DisplayName = "Mock Tester"
	_ = json.NewEncoder(w).Encode(p)
}

func mockRow(i int) hyp.Row {
	var row hyp.Row
	row.ID = fmt.Sprintf("ann-%06d", i)
	row.Created = "2026-01-01T00:00:00.000000+00:00"
	row.Updated = row.Created
	row.User = "acct:tester@hypothes.is"
	row.Group = "__world__"
	row.URI = fmt.Sprintf("https://example.com/doc-%d", i/10)
	row.Text = fmt.Sprintf("annotation text %d", i)
	row.Tags = []string{"mock"}
	row.Document.Title = []string{fmt.Sprintf("Document %d", i/10)}
	return row
}

// newTestClient builds a client with test-friendly defaults (small pages,
// no retries, isolated breaker).
func newTestClient(baseURL, token string) *apiClient {
	c := newAPIClient(baseURL, token, newCircuitBreaker(3, time.Minute))
	c.pageSize = 50
	c.maxRetries = 0
	return c
}

func collectRows(t *testing.T, c *apiClient, params hyp.SearchParams) ([]hyp.Row, error) {
	t.Helper()
	var rows []hyp.Row
	err := c.search(context.Background(), params, func(row hyp.Row) bool {
		rows = append(rows, row)
		return true
	})
	return rows, err
}

func requireAPIError(t *testing.T, err error, kind ErrorKind) *APIError {
	t.Helper()
	var apiErr *APIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("expected *APIError, got %T: %v", err, err)
	}
	if apiErr.Kind != kind {
		t.Fatalf("expected error kind %q, got %q (%v)", kind, apiErr.Kind, err)
	}
	return apiErr
}

func TestResolveTokenPrecedence(t *testing.T) {
	configToken := "config-token"
	envToken := "env-token"
	t.Setenv(envToken, envToken)

	if got := resolveToken(hypothesisConfig{Token: &configToken}); got != configToken {
		t.Errorf("config token should win over env, got %q", got)
	}
	if got := resolveToken(hypothesisConfig{}); got != envToken {
		t.Errorf("env token should be the fallback, got %q", got)
	}
	empty := ""
	if got := resolveToken(hypothesisConfig{Token: &empty}); got != envToken {
		t.Errorf("empty config token should fall back to env, got %q", got)
	}
	t.Setenv(envToken, "")
	if got := resolveToken(hypothesisConfig{}); got != "" {
		t.Errorf("expected empty token, got %q", got)
	}
}

func TestResolveBaseURLPrecedence(t *testing.T) {
	configURL := "http://config:1"
	envURL := "http://env:2"
	t.Setenv(envBaseURL, envURL)

	if got := resolveBaseURL(hypothesisConfig{BaseURL: &configURL}); got != configURL {
		t.Errorf("config base_url should win over env, got %q", got)
	}
	if got := resolveBaseURL(hypothesisConfig{}); got != envURL {
		t.Errorf("env base url should be the fallback, got %q", got)
	}
	t.Setenv(envBaseURL, "")
	if got := resolveBaseURL(hypothesisConfig{}); got != defaultBaseURL {
		t.Errorf("expected default base url, got %q", got)
	}
}

func TestProfileMissingTokenIsExplicitError(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	c := newTestClient(srv.URL, "")
	_, err := c.profile(context.Background())
	apiErr := requireAPIError(t, err, ErrKindConfig)
	if !strings.Contains(apiErr.Error(), "token") {
		t.Errorf("error should mention the missing token, got %q", apiErr.Error())
	}
	if n := len(mock.requests()); n != 0 {
		t.Errorf("no upstream request should be made without a token, got %d", n)
	}
}

func TestProfileAuthFailureThenRecovery(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	breaker := newCircuitBreaker(3, time.Minute)

	bad := newAPIClient(srv.URL, "wrong-token", breaker)
	if _, err := bad.profile(context.Background()); err != nil {
		requireAPIError(t, err, ErrKindAuth)
	} else {
		t.Fatal("expected auth error for bad token")
	}

	// The process (and breaker) must survive: a subsequent query with valid
	// credentials succeeds.
	good := newAPIClient(srv.URL, mock.token, breaker)
	profile, err := good.profile(context.Background())
	if err != nil {
		t.Fatalf("subsequent query should succeed, got %v", err)
	}
	if profile.UserInfo.DisplayName != "Mock Tester" {
		t.Errorf("unexpected profile: %+v", profile)
	}
}

func TestSearchAnonymousAllowed(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	rows, err := collectRows(t, newTestClient(srv.URL, ""), hyp.SearchParams{})
	if err != nil {
		t.Fatalf("anonymous search should work, got %v", err)
	}
	if len(rows) != 1000 {
		t.Errorf("expected 1000 rows, got %d", len(rows))
	}
}

func TestErrorClassification(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	cases := []struct {
		name   string
		params hyp.SearchParams
		kind   ErrorKind
	}{
		{"auth", hyp.SearchParams{User: "trigger-auth"}, ErrKindAuth},
		{"rate_limit", hyp.SearchParams{User: "trigger-ratelimit"}, ErrKindRateLimit},
		{"server", hyp.SearchParams{User: "trigger-error"}, ErrKindServer},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := collectRows(t, newTestClient(srv.URL, mock.token), tc.params)
			requireAPIError(t, err, tc.kind)
		})
	}

	t.Run("network", func(t *testing.T) {
		dead := newMockUpstream().server()
		dead.Close() // nothing listening -> connection refused
		_, err := collectRows(t, newTestClient(dead.URL, ""), hyp.SearchParams{})
		requireAPIError(t, err, ErrKindNetwork)
	})
}

func TestTransientFailureRetried(t *testing.T) {
	mock := newMockUpstream()
	mock.latency = 0
	mock.flakyRemaining = 2
	srv := mock.server()
	defer srv.Close()

	c := newTestClient(srv.URL, mock.token)
	c.maxRetries = 2
	c.pageSize = 200 // single page would do; keep default page count small
	rows, err := collectRows(t, c, hyp.SearchParams{User: "trigger-flaky"})
	if err != nil {
		t.Fatalf("transient failures should be retried, got %v", err)
	}
	if len(rows) != 1000 {
		t.Errorf("expected 1000 rows after retry, got %d", len(rows))
	}
}

func TestCircuitBreakerFastFail(t *testing.T) {
	mock := newMockUpstream()
	mock.latency = 0
	srv := mock.server()
	defer srv.Close()

	breaker := newCircuitBreaker(3, time.Hour)
	params := hyp.SearchParams{User: "trigger-error"}

	for i := 0; i < 3; i++ {
		c := newAPIClient(srv.URL, mock.token, breaker)
		c.maxRetries = 0
		if _, err := collectRows(t, c, params); err != nil {
			requireAPIError(t, err, ErrKindServer)
		} else {
			t.Fatalf("query %d should have failed", i+1)
		}
	}
	before := len(mock.requests())

	c := newAPIClient(srv.URL, mock.token, breaker)
	c.maxRetries = 0
	if _, err := collectRows(t, c, params); err != nil {
		requireAPIError(t, err, ErrKindCircuitOpen)
	} else {
		t.Fatal("expected fast failure once the breaker is open")
	}
	if got := len(mock.requests()); got != before {
		t.Errorf("open breaker must not hit the upstream: %d requests before, %d after", before, got)
	}
}

func TestCircuitBreakerHalfOpenRecovery(t *testing.T) {
	mock := newMockUpstream()
	mock.latency = 0
	srv := mock.server()
	defer srv.Close()

	breaker := newCircuitBreaker(1, 50*time.Millisecond)
	fail := newAPIClient(srv.URL, mock.token, breaker)
	fail.maxRetries = 0
	if _, err := collectRows(t, fail, hyp.SearchParams{User: "trigger-error"}); err != nil {
		requireAPIError(t, err, ErrKindServer)
	}

	// Immediately after, the breaker is open.
	if _, err := collectRows(t, fail, hyp.SearchParams{}); err != nil {
		requireAPIError(t, err, ErrKindCircuitOpen)
	}

	// After the cooldown a trial goes through and closes the breaker.
	time.Sleep(60 * time.Millisecond)
	if _, err := collectRows(t, fail, hyp.SearchParams{}); err != nil {
		t.Fatalf("breaker should have recovered, got %v", err)
	}
}

func TestSearchPaginationDeterministic(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	first, err := collectRows(t, newTestClient(srv.URL, mock.token), hyp.SearchParams{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := collectRows(t, newTestClient(srv.URL, mock.token), hyp.SearchParams{})
	if err != nil {
		t.Fatal(err)
	}

	if len(first) != 1000 || len(second) != 1000 {
		t.Fatalf("expected 1000 rows per run, got %d and %d", len(first), len(second))
	}
	for i := range first {
		if first[i].ID != second[i].ID {
			t.Fatalf("row %d differs between runs: %q vs %q", i, first[i].ID, second[i].ID)
		}
		want := fmt.Sprintf("ann-%06d", i)
		if first[i].ID != want {
			t.Fatalf("row %d: expected stable ascending id %q, got %q", i, want, first[i].ID)
		}
	}
}

func TestSearchPaginationPerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping performance test in short mode")
	}
	mock := newMockUpstream() // 20 pages x 50 rows, 20ms per page
	srv := mock.server()
	defer srv.Close()

	const runs = 10
	durations := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		start := time.Now()
		rows, err := collectRows(t, newTestClient(srv.URL, mock.token), hyp.SearchParams{})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1000 {
			t.Fatalf("expected 1000 rows, got %d", len(rows))
		}
		durations = append(durations, time.Since(start))
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(runs)*0.95)-1]
	t.Logf("full fetch durations: min=%s p95=%s max=%s", durations[0], p95, durations[runs-1])
	if p95 > 2*time.Second {
		t.Errorf("P95 of full 20-page fetch = %s, want <= 2s", p95)
	}
}

func TestSearchCancellationStopsRequests(t *testing.T) {
	mock := newMockUpstream()
	srv := mock.server()
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	c := newTestClient(srv.URL, mock.token)

	done := make(chan error, 1)
	go func() {
		done <- c.search(ctx, hyp.SearchParams{}, func(hyp.Row) bool { return true })
	}()

	// Let a couple of pages through, then cancel.
	time.Sleep(50 * time.Millisecond)
	cancelTime := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("expected nil or context.Canceled, got %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("search did not stop promptly after cancellation")
	}

	// No new upstream requests within 200ms of cancellation (or ever after).
	time.Sleep(300 * time.Millisecond)
	for _, ts := range mock.requests() {
		if ts.After(cancelTime.Add(200 * time.Millisecond)) {
			t.Errorf("request issued at %s, more than 200ms after cancellation at %s", ts, cancelTime)
		}
	}
}

func TestSearchRowLimitStopsPaging(t *testing.T) {
	mock := newMockUpstream()
	mock.latency = 0
	srv := mock.server()
	defer srv.Close()

	rows, err := collectRows(t, newTestClient(srv.URL, mock.token), hyp.SearchParams{Limit: "120"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 120 {
		t.Errorf("expected exactly 120 rows, got %d", len(rows))
	}
	if n := len(mock.requests()); n != 3 {
		t.Errorf("expected 3 page requests for 120 rows at 50/page, got %d", n)
	}
}

func TestStreamStopStopsPaging(t *testing.T) {
	mock := newMockUpstream()
	mock.latency = 0
	srv := mock.server()
	defer srv.Close()

	count := 0
	err := newTestClient(srv.URL, mock.token).search(context.Background(), hyp.SearchParams{}, func(hyp.Row) bool {
		count++
		return count < 10 // stop after 10 rows
	})
	if err != nil {
		t.Fatal(err)
	}
	if count != 10 {
		t.Errorf("expected 10 streamed rows, got %d", count)
	}
	if n := len(mock.requests()); n != 1 {
		t.Errorf("expected 1 page request before stopping, got %d", n)
	}
}
