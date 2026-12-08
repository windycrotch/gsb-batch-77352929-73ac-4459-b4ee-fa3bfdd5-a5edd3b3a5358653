package slack

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack"

	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// mockSlack is an in-process stand-in for the Slack HTTP API. Each endpoint
// can be configured per path to inject rate limits, latency and paging. It
// counts every HTTP request it receives so tests can assert on external
// request volume.
type mockSlack struct {
	server *httptest.Server

	mu          sync.Mutex
	requestHits map[string]*int64
	// rateLimitOnce maps a path to the number of consecutive 429 responses to
	// emit before serving normal responses.
	rateLimitOnce map[string]int
	// latency is added to every response.
	latency time.Duration
	// conversationsPageCap, when > 0, caps the page size honoured by
	// conversations.list regardless of the requested limit, emulating a
	// server-side maximum so multi-page behavior can be exercised.
	conversationsPageCap int
}

func newMockSlack(t *testing.T) *mockSlack {
	t.Helper()
	m := &mockSlack{
		requestHits:   map[string]*int64{},
		rateLimitOnce: map[string]int{},
	}
	for _, p := range []string{
		"/users.list",
		"/conversations.list",
		"/conversations.members",
		"/search.all",
		"/team.accessLogs",
		"/team.info",
		"/auth.test",
		"/emoji.list",
		"/usergroups.list",
	} {
		var counter int64
		m.requestHits[p] = &counter
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockSlack) url() string { return m.server.URL + "/" }

func (m *mockSlack) hits(path string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return atomic.LoadInt64(m.requestHits[path])
}

func (m *mockSlack) totalHits() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	var total int64
	for _, c := range m.requestHits {
		total += atomic.LoadInt64(c)
	}
	return total
}

func (m *mockSlack) setRateLimits(path string, count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rateLimitOnce[path] = count
}

func (m *mockSlack) setLatency(d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.latency = d
}

func (m *mockSlack) handle(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	latency := m.latency
	m.mu.Unlock()
	if latency > 0 {
		select {
		case <-time.After(latency):
		case <-r.Context().Done():
			return
		}
	}

	m.mu.Lock()
	if counter, ok := m.requestHits[r.URL.Path]; ok {
		atomic.AddInt64(counter, 1)
	}
	if remaining, ok := m.rateLimitOnce[r.URL.Path]; ok && remaining > 0 {
		m.rateLimitOnce[r.URL.Path] = remaining - 1
		m.mu.Unlock()
		// Retry-After of 0 makes slack-go surface a RateLimitedError with a
		// zero delay, exercising callWithRetry's defaultRetryAfter fallback
		// (20ms in tests) instead of blocking for real seconds.
		w.Header().Set("Retry-After", "0")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	m.mu.Unlock()

	// slack-go sends parameters as an x-www-form-urlencoded POST body rather
	// than URL query parameters, so parse the body before reading fields.
	_ = r.ParseForm()

	w.Header().Set("Content-Type", "application/json")
	switch r.URL.Path {
	case "/users.list":
		m.serveUsers(w, r)
	case "/conversations.list":
		m.serveConversations(w, r)
	case "/conversations.members":
		m.serveConversationMembers(w, r)
	case "/search.all":
		m.serveSearch(w, r)
	case "/team.accessLogs":
		m.serveAccessLogs(w, r)
	case "/team.info":
		m.serveTeamInfo(w)
	case "/auth.test":
		m.serveAuthTest(w)
	case "/emoji.list":
		m.serveEmoji(w)
	case "/usergroups.list":
		m.serveUserGroups(w)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// pageSize returns the effective page size requested by the plugin. It reads
// both the URL query string and the parsed POST form body.
func pageSize(r *http.Request, fallback int) int {
	for _, key := range []string{"limit", "count"} {
		if s := r.FormValue(key); s != "" {
			var n int
			if _, err := fmt.Sscanf(s, "%d", &n); err == nil && n > 0 {
				return n
			}
		}
	}
	return fallback
}

func (m *mockSlack) serveUsers(w http.ResponseWriter, r *http.Request) {
	const total = 500
	limit := pageSize(r, 200)
	cursor := r.FormValue("cursor")
	start := 0
	if cursor != "" {
		fmt.Sscanf(cursor, "%d", &start)
	}
	end := start + limit
	if end > total {
		end = total
	}
	users := make([]slack.User, 0, end-start)
	for i := start; i < end; i++ {
		users = append(users, slack.User{ID: fmt.Sprintf("U%04d", i), Name: fmt.Sprintf("user-%d", i)})
	}
	nextCursor := ""
	if end < total {
		nextCursor = fmt.Sprintf("%d", end)
	}
	writeJSON(w, map[string]interface{}{
		"ok":      true,
		"members": users,
		"response_metadata": map[string]string{
			"next_cursor": nextCursor,
		},
	})
}

func (m *mockSlack) serveConversations(w http.ResponseWriter, r *http.Request) {
	const total = 300
	limit := pageSize(r, 1000)
	m.mu.Lock()
	if cap := m.conversationsPageCap; cap > 0 && limit > cap {
		limit = cap
	}
	m.mu.Unlock()
	cursor := r.FormValue("cursor")
	start := 0
	if cursor != "" {
		fmt.Sscanf(cursor, "%d", &start)
	}
	end := start + limit
	if end > total {
		end = total
	}
	channels := make([]slack.Channel, 0, end-start)
	for i := start; i < end; i++ {
		ch := slack.Channel{}
		ch.GroupConversation.Conversation.ID = fmt.Sprintf("C%04d", i)
		ch.GroupConversation.Name = fmt.Sprintf("chan-%d", i)
		channels = append(channels, ch)
	}
	nextCursor := ""
	if end < total {
		nextCursor = fmt.Sprintf("%d", end)
	}
	writeJSON(w, map[string]interface{}{
		"ok":       true,
		"channels": channels,
		"response_metadata": map[string]string{
			"next_cursor": nextCursor,
		},
	})
}

func (m *mockSlack) serveConversationMembers(w http.ResponseWriter, r *http.Request) {
	const total = 250
	limit := pageSize(r, 100)
	cursor := r.FormValue("cursor")
	start := 0
	if cursor != "" {
		fmt.Sscanf(cursor, "%d", &start)
	}
	end := start + limit
	if end > total {
		end = total
	}
	members := make([]string, 0, end-start)
	for i := start; i < end; i++ {
		members = append(members, fmt.Sprintf("M%04d", i))
	}
	nextCursor := ""
	if end < total {
		nextCursor = fmt.Sprintf("%d", end)
	}
	writeJSON(w, map[string]interface{}{
		"ok":      true,
		"members": members,
		"response_metadata": map[string]string{
			"next_cursor": nextCursor,
		},
	})
}

func (m *mockSlack) serveSearch(w http.ResponseWriter, r *http.Request) {
	const total = 350
	limit := pageSize(r, 1000)
	page := 1
	if s := r.FormValue("page"); s != "" {
		fmt.Sscanf(s, "%d", &page)
	}
	pages := (total + limit - 1) / limit
	start := (page - 1) * limit
	end := start + limit
	if end > total {
		end = total
	}
	matches := make([]slack.SearchMessage, 0, maxInt(0, end-start))
	for i := start; i < end; i++ {
		matches = append(matches, slack.SearchMessage{User: fmt.Sprintf("U%04d", i), Text: fmt.Sprintf("msg-%d", i)})
	}
	writeJSON(w, map[string]interface{}{
		"ok": true,
		"messages": map[string]interface{}{
			"matches": matches,
			"paging": map[string]int{
				"count": limit, "total": total, "page": page, "pages": pages,
			},
		},
	})
}

func (m *mockSlack) serveAccessLogs(w http.ResponseWriter, r *http.Request) {
	const total = 400
	limit := pageSize(r, 1000)
	page := 1
	if s := r.FormValue("page"); s != "" {
		fmt.Sscanf(s, "%d", &page)
	}
	if page < 1 {
		page = 1
	}
	pages := (total + limit - 1) / limit
	start := (page - 1) * limit
	end := start + limit
	if end > total {
		end = total
	}
	logins := make([]slack.Login, 0, maxInt(0, end-start))
	for i := start; i < end; i++ {
		logins = append(logins, slack.Login{UserID: fmt.Sprintf("U%04d", i), IP: fmt.Sprintf("10.0.0.%d", i%255)})
	}
	writeJSON(w, map[string]interface{}{
		"ok":     true,
		"logins": logins,
		"paging": map[string]int{
			"count": limit, "total": total, "page": page, "pages": pages,
		},
	})
}

func (m *mockSlack) serveTeamInfo(w http.ResponseWriter) {
	writeJSON(w, map[string]interface{}{
		"ok": true,
		"team": map[string]interface{}{
			"id":     "T12345",
			"name":   "Test Workspace",
			"domain": "test-workspace",
		},
	})
}

func (m *mockSlack) serveAuthTest(w http.ResponseWriter) {
	writeJSON(w, map[string]interface{}{
		"ok":      true,
		"url":     "https://test-workspace.slack.com/",
		"team":    "Test Workspace",
		"user":    "bot",
		"team_id": "T12345",
		"user_id": "U12345",
	})
}

func (m *mockSlack) serveEmoji(w http.ResponseWriter) {
	writeJSON(w, map[string]interface{}{
		"ok": true,
		"emoji": map[string]string{
			"thumbsup": "https://example.com/thumbsup.png",
			"tada":     "https://example.com/tada.png",
		},
	})
}

func (m *mockSlack) serveUserGroups(w http.ResponseWriter) {
	writeJSON(w, map[string]interface{}{
		"ok": true,
		"usergroups": []slack.UserGroup{
			{ID: "G0001", Name: "group-1"},
			{ID: "G0002", Name: "group-2"},
		},
	})
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// ---- test query-data harness ----

// fakeStreamer implements rowStreamer and records streamed items. It models
// the SDK's RowsRemaining semantics directly: a limit and a streamed counter,
// plus context cancellation.
type fakeStreamer struct {
	limit    int64
	streamed int64
	items    []interface{}
	mu       sync.Mutex
}

func newFakeStreamer(limit int64) *fakeStreamer {
	return &fakeStreamer{limit: limit}
}

func (f *fakeStreamer) RowsRemaining(ctx context.Context) int64 {
	if plugin.IsCancelled(ctx) {
		return 0
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	remaining := f.limit - f.streamed
	if remaining < 0 {
		return 0
	}
	return remaining
}

func (f *fakeStreamer) stream(ctx context.Context, items ...interface{}) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, it := range items {
		if f.limit > 0 && f.streamed >= f.limit {
			return
		}
		f.streamed++
		f.items = append(f.items, it)
	}
}

func (f *fakeStreamer) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.items)
}

// newTestQueryData builds a plugin.QueryData wired to the mock server. Because
// queryStatus is an unexported SDK type, list hydrates are exercised through
// fakeStreamer + paginate directly; QueryData itself is used for the
// connection-cache (workspace info) tests.
func newTestQueryData(t *testing.T, m *mockSlack, limit *int64) *plugin.QueryData {
	t.Helper()
	t.Setenv("SLACK_TOKEN", "test-token")
	t.Setenv("SLACK_API_URL", m.url())

	cache, err := connection.NewConnectionCache("test-connection", 100000)
	if err != nil {
		t.Fatalf("NewConnectionCache: %v", err)
	}
	return &plugin.QueryData{
		Connection:      &plugin.Connection{Name: "test-connection"},
		ConnectionCache: cache,
		QueryContext:    &plugin.QueryContext{Limit: limit},
		StreamListItem:  func(context.Context, ...interface{}) {},
	}
}
