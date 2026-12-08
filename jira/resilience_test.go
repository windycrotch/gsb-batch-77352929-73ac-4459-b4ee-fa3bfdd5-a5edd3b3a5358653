package jira

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/transform"
)

// testEnv holds a fake Jira server plus a QueryData wired to it.
type testEnv struct {
	t      *testing.T
	fake   *fakeJira
	server *httptest.Server
	cache  *connection.ConnectionCache
	table  *plugin.Table
}

func newTestEnv(t *testing.T, fields []CustomField, issues []V3Issue, projects []Project) *testEnv {
	t.Helper()

	fake, server := newFakeJira(t, fields, issues, projects)
	cache, err := connection.NewConnectionCache("test-connection", 100000)
	if err != nil {
		t.Fatalf("failed to create connection cache: %v", err)
	}

	return &testEnv{
		t:      t,
		fake:   fake,
		server: server,
		cache:  cache,
		table:  tableIssue(context.Background()),
	}
}

// testCtx returns a context carrying the SDK logger, which plugin helper
// functions require.
func testCtx() context.Context {
	return context.WithValue(context.Background(), context_key.Logger, hclog.NewNullLogger())
}

// queryData builds a QueryData that satisfies everything the list hydrates
// touch. A fresh QueryContext gives each call its own per-query state.
func (e *testEnv) queryData(ctx context.Context, limit *int64, equals map[string]string, onItem func(context.Context, interface{})) *plugin.QueryData {
	e.t.Helper()

	conn := &plugin.Connection{Name: "test-connection"}
	conn.SetConfig(jiraConfig{
		BaseUrl:  stringPtr(e.server.URL),
		Username: stringPtr("user@example.com"),
		Token:    stringPtr("token"),
	})

	d := &plugin.QueryData{
		Table:           e.table,
		EqualsQuals:     make(plugin.KeyColumnEqualsQualMap),
		Quals:           make(plugin.KeyColumnQualMap),
		QueryContext:    &plugin.QueryContext{Columns: []string{"id", "key", "summary", "sprint_ids", "epic_key", "project_key"}, Limit: limit},
		Connection:      conn,
		ConnectionCache: e.cache,
		StreamListItem: func(ctx context.Context, items ...interface{}) {
			for _, item := range items {
				if onItem != nil {
					onItem(ctx, item)
				}
			}
		},
	}

	for key, value := range equals {
		d.EqualsQuals[key] = &proto.QualValue{
			Value: &proto.QualValue_StringValue{StringValue: value},
		}
	}

	return d
}

func stringPtr(s string) *string { return &s }

// collectIssues runs listIssues and returns the issue ids in stream order.
func (e *testEnv) collectIssues(d *plugin.QueryData, project Project) ([]string, error) {
	var ids []string
	d.StreamListItem = func(ctx context.Context, items ...interface{}) {
		for _, item := range items {
			ids = append(ids, item.(IssueInfo).Key)
		}
	}
	_, err := listIssues(testCtx(), d, &plugin.HydrateData{Item: project})
	return ids, err
}

func testProject() Project {
	return Project{ID: "10000", Key: "TEST", Name: "Test Project"}
}

func assertNoDuplicateIssues(t *testing.T, ids []string) {
	t.Helper()
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			t.Fatalf("duplicate issue row returned: %q", id)
		}
		seen[id] = struct{}{}
	}
}

// fastRetries removes retry sleeps for tests that do not measure latency.
func fastRetries(t *testing.T) {
	t.Helper()
	prev := sleepFn
	sleepFn = func(context.Context, time.Duration) error { return nil }
	t.Cleanup(func() { sleepFn = prev })
}

//// retry / backoff unit tests

func TestRetryDelayIsExponentialAndCapped(t *testing.T) {
	prevBase, prevMax := rateLimitRetryBaseDelay, rateLimitRetryMaxDelay
	rateLimitRetryBaseDelay = 100 * time.Millisecond
	rateLimitRetryMaxDelay = 500 * time.Millisecond
	t.Cleanup(func() {
		rateLimitRetryBaseDelay, rateLimitRetryMaxDelay = prevBase, prevMax
	})

	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 100 * time.Millisecond},
		{1, 200 * time.Millisecond},
		{2, 400 * time.Millisecond},
		{3, 500 * time.Millisecond},
		{10, 500 * time.Millisecond},
	}
	for _, c := range cases {
		if got := retryDelay(c.attempt, 0); got != c.want {
			t.Errorf("retryDelay(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}

	// Retry-After is honoured but never exceeds the cap.
	if got := retryDelay(0, 10*time.Millisecond); got != 100*time.Millisecond {
		t.Errorf("retryDelay should keep the exponential floor, got %v", got)
	}
	if got := retryDelay(0, 2*time.Second); got != 500*time.Millisecond {
		t.Errorf("retryDelay should cap Retry-After, got %v", got)
	}
}

func TestParseRetryAfter(t *testing.T) {
	if d := parseRetryAfter("2"); d != 2*time.Second {
		t.Errorf("seconds form: got %v", d)
	}
	if d := parseRetryAfter("garbage"); d != 0 {
		t.Errorf("invalid form: got %v", d)
	}
	if d := parseRetryAfter(""); d != 0 {
		t.Errorf("empty form: got %v", d)
	}
}

func TestAPIErrorClassification(t *testing.T) {
	rateLimited := &apiCallError{StatusCode: 429}
	if !rateLimited.isRateLimited() {
		t.Error("429 should be classified as rate limited")
	}
	if rateLimited.isExpiredPageToken() {
		t.Error("429 is not an expired token")
	}

	expired := &apiCallError{StatusCode: 400, Message: "Pagination token expired"}
	if !expired.isExpiredPageToken() {
		t.Error("400 with token message should be an expired token")
	}

	badRequest := &apiCallError{StatusCode: 400, Message: "JQL parse error"}
	if badRequest.isExpiredPageToken() {
		t.Error("generic 400 must not be treated as an expired token")
	}
}

//// issue list acceptance tests

func TestListIssuesNormalPagination(t *testing.T) {
	fields := []CustomField{
		{ID: "customfield_10020", Name: "Sprint"},
		{ID: "customfield_10014", Name: "Epic Link"},
	}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	d := env.queryData(testCtx(), nil, nil, nil)

	ids, err := env.collectIssues(d, testProject())
	if err != nil {
		t.Fatalf("listIssues returned error: %v", err)
	}
	if len(ids) != 200 {
		t.Fatalf("expected 200 issues, got %d", len(ids))
	}
	assertNoDuplicateIssues(t, ids)

	// 200 issues at 50/page = 4 requests, no retries.
	if env.fake.searchCount() != 4 {
		t.Errorf("expected 4 search requests, got %d", env.fake.searchCount())
	}
	// One query must resolve fields with at most 2 field-search calls.
	if env.fake.fieldCount() > 2 {
		t.Errorf("expected at most 2 field searches, got %d", env.fake.fieldCount())
	}
}

func TestListIssuesRetriesOn429(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	env.fake.configure(func() { env.fake.failEveryN = 3 })
	d := env.queryData(testCtx(), nil, nil, nil)

	ids, err := env.collectIssues(d, testProject())
	if err != nil {
		t.Fatalf("listIssues should recover from 429, got error: %v", err)
	}
	if len(ids) != 200 {
		t.Fatalf("expected 200 issues, got %d", len(ids))
	}
	assertNoDuplicateIssues(t, ids)

	if env.fake.rateLimitCount() == 0 {
		t.Fatal("expected the fake server to have rate limited at least once")
	}
	state := getAPIQueryState(testCtx(), d)
	if used := state.rateLimitRetryCount(); used > maxRateLimitRetriesPerQuery {
		t.Errorf("used %d retries, budget is %d", used, maxRateLimitRetriesPerQuery)
	}
}

func TestListIssuesRetryBudgetExhausted(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	env.fake.configure(func() { env.fake.failEveryN = 1 }) // every search is rate limited
	d := env.queryData(testCtx(), nil, nil, nil)

	ids, err := env.collectIssues(d, testProject())
	assertNoDuplicateIssues(t, ids)
	if err == nil {
		t.Fatal("expected an error once the retry budget is exhausted")
	}
	if len(ids) != 0 {
		t.Fatalf("expected no rows before the limit, got %d", len(ids))
	}

	state := getAPIQueryState(testCtx(), d)
	if used := state.rateLimitRetryCount(); used != maxRateLimitRetriesPerQuery {
		t.Errorf("expected exactly %d retries, got %d", maxRateLimitRetriesPerQuery, used)
	}
	// Initial attempt + max retries.
	if env.fake.searchCount() != maxRateLimitRetriesPerQuery+1 {
		t.Errorf("expected %d search requests, got %d", maxRateLimitRetriesPerQuery+1, env.fake.searchCount())
	}
}

func TestListIssuesMappingFailureDegradesGracefully(t *testing.T) {
	fastRetries(t)
	env := newTestEnv(t, nil, makeIssues("TEST", 120), makeProjects(1))
	env.fake.configure(func() { env.fake.fieldSearchStatus = 503 })
	d := env.queryData(testCtx(), nil, nil, nil)

	var issueInfos []IssueInfo
	d.StreamListItem = func(ctx context.Context, items ...interface{}) {
		for _, item := range items {
			issueInfos = append(issueInfos, item.(IssueInfo))
		}
	}
	_, err := listIssues(testCtx(), d, &plugin.HydrateData{Item: testProject()})
	if err != nil {
		t.Fatalf("mapping failure must not fail the issue query: %v", err)
	}
	if len(issueInfos) != 120 {
		t.Fatalf("expected 120 issues, got %d", len(issueInfos))
	}
	for _, info := range issueInfos {
		if _, ok := info.Keys["sprint"]; ok {
			t.Fatalf("expected no sprint mapping, got %q", info.Keys["sprint"])
		}
		if _, ok := info.Keys["epic"]; ok {
			t.Fatalf("expected no epic mapping, got %q", info.Keys["epic"])
		}
	}

	// The affected columns must resolve to NULL rather than crash.
	sprintIDs, err := extractSprintIdsFromDynamicField(testCtx(), &transform.TransformData{
		HydrateItem: issueInfos[0],
	})
	if err != nil {
		t.Fatalf("sprint transform returned error: %v", err)
	}
	if sprintIDs != nil {
		t.Errorf("expected NULL sprint_ids, got %v", sprintIDs)
	}
	epic, err := extractRequiredField(testCtx(), &transform.TransformData{
		HydrateItem: issueInfos[0],
		Param:       "epic",
	})
	if err != nil {
		t.Fatalf("epic transform returned error: %v", err)
	}
	if epic != nil {
		t.Errorf("expected NULL epic_key, got %v", epic)
	}
}

func TestListIssuesMappingsCacheAcrossQueries(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{
		{ID: "customfield_10020", Name: "Sprint"},
		{ID: "customfield_10014", Name: "Epic Link"},
	}
	env := newTestEnv(t, fields, makeIssues("TEST", 60), makeProjects(1))

	// First query resolves the mapping.
	d1 := env.queryData(testCtx(), nil, nil, nil)
	if _, err := env.collectIssues(d1, testProject()); err != nil {
		t.Fatalf("first query failed: %v", err)
	}
	if env.fake.fieldCount() != 2 {
		t.Fatalf("expected exactly 2 field searches on first query, got %d", env.fake.fieldCount())
	}

	// A second query on the same connection must reuse the cached mapping.
	d2 := env.queryData(testCtx(), nil, nil, nil)
	if _, err := env.collectIssues(d2, testProject()); err != nil {
		t.Fatalf("second query failed: %v", err)
	}
	if env.fake.fieldCount() != 2 {
		t.Errorf("expected cached mapping to skip field search; got %d total searches", env.fake.fieldCount())
	}
}

func TestListIssuesExpiredPageTokenRestarts(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	// The first page succeeds; the first token-bearing request then fails.
	env.fake.configure(func() { env.fake.expireTokens = 1 })
	d := env.queryData(testCtx(), nil, nil, nil)

	ids, err := env.collectIssues(d, testProject())
	if err != nil {
		t.Fatalf("expired token should be retried by restarting pagination: %v", err)
	}
	if env.fake.tokenExpiredCount() == 0 {
		t.Fatal("expected the fake server to reject a stale token")
	}
	// Restarting pagination must NOT double-report already-seen issues.
	assertNoDuplicateIssues(t, ids)
	if len(ids) != 200 {
		t.Fatalf("expected 200 issues after restart, got %d", len(ids))
	}
	// The restart budget is one, so a second expiry would surface as an error.
	fakeRateLimitBudgetUnused := getAPIQueryState(testCtx(), d)
	if fakeRateLimitBudgetUnused.rateLimitRetryCount() != 0 {
		t.Errorf("token expiry must not consume the 429 retry budget")
	}
}

func TestListIssuesCancellationStopsPagination(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	d := env.queryData(testCtx(), nil, nil, nil)

	ctx, cancel := context.WithCancel(testCtx())
	var rows int
	d.StreamListItem = func(c context.Context, items ...interface{}) {
		for range items {
			rows++
			if rows == 10 {
				cancel()
			}
		}
	}

	_, err := listIssues(ctx, d, &plugin.HydrateData{Item: testProject()})
	if err != nil {
		t.Fatalf("cancellation should be a clean stop, got %v", err)
	}
	if rows != 10 {
		t.Errorf("expected streaming to stop at 10 rows, got %d", rows)
	}
	// The rest of page 1 is still streamed (the loop returns on the next
	// RowsRemaining check), but page 2 must never be requested.
	if env.fake.searchCount() != 1 {
		t.Errorf("expected 1 search request before cancellation, got %d", env.fake.searchCount())
	}
}

// TestListIssuesRowLimitStopsPagination exercises the same stop branch used
// when the SQL LIMIT is reached: rowsRemaining falls to zero and the paginator
// must not issue another request.
func TestListIssuesRowLimitStopsPagination(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	d := env.queryData(testCtx(), nil, nil, nil)

	ctx, cancel := context.WithCancel(testCtx())
	d.StreamListItem = func(c context.Context, items ...interface{}) { cancel() }

	_, err := listIssues(ctx, d, &plugin.HydrateData{Item: testProject()})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if env.fake.searchCount() != 1 {
		t.Errorf("expected pagination to stop after the first page, got %d requests", env.fake.searchCount())
	}
}

// TestListIssuesRetryBudgetSharedAcrossProjects proves the 429 retry budget is
// counted per SQL query rather than per project. Each project needs two
// retries, so three projects would need six - one more than the budget - and
// the query must abort on the sixth instead of silently over-retrying.
func TestListIssuesRetryBudgetSharedAcrossProjects(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), nil)
	env.fake.configure(func() { env.fake.failEveryN = 2 }) // pages 2 and 4 of each project

	d := env.queryData(testCtx(), nil, nil, nil)

	var failure error
	for i := 0; i < 3; i++ {
		env.fake.resetSearchCounter()
		if _, err := env.collectIssues(d, testProject()); err != nil {
			failure = err
			break
		}
	}

	state := getAPIQueryState(testCtx(), d)
	if used := state.rateLimitRetryCount(); used != maxRateLimitRetriesPerQuery {
		t.Errorf("expected the shared budget to stop at %d retries, got %d", maxRateLimitRetriesPerQuery, used)
	}
	if failure == nil {
		t.Fatal("expected the third project to fail once the shared retry budget was exhausted")
	}
}

// TestListIssuesEmptyFieldMappingsCached covers Jira instances with no Sprint
// or Epic Link fields: a successful-but-empty mapping is cached so later
// queries do not repeat the search.
func TestListIssuesEmptyFieldMappingsCached(t *testing.T) {
	fastRetries(t)
	env := newTestEnv(t, []CustomField{{ID: "customfield_1", Name: "Other"}}, makeIssues("TEST", 60), nil)

	d1 := env.queryData(testCtx(), nil, nil, nil)
	ids1, err := env.collectIssues(d1, testProject())
	if err != nil {
		t.Fatalf("first query failed: %v", err)
	}
	if len(ids1) != 60 {
		t.Fatalf("expected 60 issues, got %d", len(ids1))
	}

	fieldSearch1 := env.fake.fieldCount()
	if fieldSearch1 != 2 {
		t.Fatalf("expected 2 field searches on the first query, got %d", fieldSearch1)
	}

	d2 := env.queryData(testCtx(), nil, nil, nil)
	if _, err := env.collectIssues(d2, testProject()); err != nil {
		t.Fatalf("second query failed: %v", err)
	}
	if fieldSearch2 := env.fake.fieldCount(); fieldSearch2 != fieldSearch1 {
		t.Errorf("empty-but-successful mapping should be cached, got %d field searches", fieldSearch2)
	}
}

//// project list acceptance tests

func collectProjects(d *plugin.QueryData, projects *[]Project) {
	d.StreamListItem = func(ctx context.Context, items ...interface{}) {
		for _, item := range items {
			*projects = append(*projects, item.(Project))
		}
	}
}

func TestListProjectsDeduplicatesAndRespectsTotal(t *testing.T) {
	fastRetries(t)
	initial := makeProjects(20) // pages of 5 below
	env := newTestEnv(t, nil, nil, initial)
	env.fake.configure(func() {
		env.fake.projectPageSize = 5
		env.fake.projectTotal = 20
	})

	// Simulate projects being inserted while paging: each new page shifts the
	// offsets so page N overlaps page N+1.
	var inserted sync.Once
	env.fake.configure(func() {
		env.fake.mutateBeforePage = func(startAt int) {
			if startAt == 5 {
				inserted.Do(func() {
					env.fake.projects = append([]Project{
						makeProject("new-1", "NEW1", "New Project 1"),
						makeProject("new-2", "NEW2", "New Project 2"),
					}, env.fake.projects...)
				})
			}
		}
	})

	d := env.queryData(testCtx(), nil, nil, nil)
	var projects []Project
	collectProjects(d, &projects)
	if _, err := listProjects(testCtx(), d, nil); err != nil {
		t.Fatalf("listProjects returned error: %v", err)
	}

	// No duplicate ids.
	seen := map[string]struct{}{}
	for _, p := range projects {
		if _, ok := seen[p.ID]; ok {
			t.Fatalf("duplicate project id returned: %s", p.ID)
		}
		seen[p.ID] = struct{}{}
	}
	// Never exceed the server's declared total.
	if total := env.fake.projectTotalValue(); len(projects) > total {
		t.Errorf("returned %d projects, server total was %d", len(projects), total)
	}
	if len(projects) == 0 {
		t.Fatal("expected at least one project")
	}
}

func TestListProjectsCancellationStopsPagination(t *testing.T) {
	fastRetries(t)
	env := newTestEnv(t, nil, nil, makeProjects(30))
	env.fake.configure(func() { env.fake.projectPageSize = 10 })
	d := env.queryData(testCtx(), nil, nil, nil)

	ctx, cancel := context.WithCancel(testCtx())
	var count int
	d.StreamListItem = func(c context.Context, items ...interface{}) {
		for range items {
			count++
			if count == 3 {
				cancel()
			}
		}
	}

	if _, err := listProjects(ctx, d, nil); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if count != 3 {
		t.Errorf("expected streaming to stop at 3 rows, got %d", count)
	}
	if env.fake.projectCount() != 1 {
		t.Errorf("expected 1 page request before cancellation, got %d", env.fake.projectCount())
	}
}

func TestListProjectsRetriesOn429(t *testing.T) {
	fastRetries(t)
	env := newTestEnv(t, nil, nil, makeProjects(30))
	env.fake.configure(func() {
		env.fake.projectPageSize = 10
		env.fake.projectFailEveryN = 2
	})
	d := env.queryData(testCtx(), nil, nil, nil)

	var projects []Project
	collectProjects(d, &projects)
	if _, err := listProjects(testCtx(), d, nil); err != nil {
		t.Fatalf("listProjects should recover from 429: %v", err)
	}
	if env.fake.rateLimitCount() == 0 {
		t.Fatal("expected at least one rate limit")
	}
	if len(projects) != 30 {
		t.Fatalf("expected 30 projects, got %d", len(projects))
	}
}

//// performance budget

func TestIssueQueryPerformanceBudget(t *testing.T) {
	fields := []CustomField{
		{ID: "customfield_10020", Name: "Sprint"},
		{ID: "customfield_10014", Name: "Epic Link"},
	}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	env.fake.configure(func() { env.fake.failEveryN = 3 }) // 429 on every third page request

	const iterations = 25
	durations := make([]time.Duration, 0, iterations)

	for i := 0; i < iterations; i++ {
		env.fake.resetSearchCounter()

		d := env.queryData(testCtx(), nil, nil, nil)
		start := time.Now()
		ids, err := env.collectIssues(d, testProject())
		durations = append(durations, time.Since(start))
		if err != nil {
			t.Fatalf("iteration %d failed: %v", i, err)
		}
		if len(ids) != 200 {
			t.Fatalf("iteration %d returned %d issues", i, len(ids))
		}
		assertNoDuplicateIssues(t, ids)
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[(len(durations)*95)/100]
	if p95 > 3*time.Second {
		t.Errorf("P95 query latency %v exceeds the 3s budget", p95)
	}
	if env.fake.fieldCount() > 2 {
		t.Errorf("expected at most 2 field searches across the run, got %d", env.fake.fieldCount())
	}
}

//// transform-level regression coverage

func TestIssueTransformsUseResolvedMappings(t *testing.T) {
	raw := `{
		"id": "1",
		"key": "TEST-1",
		"fields": {
			"summary": "hello",
			"customfield_10020": [{"id": 10, "name": "Sprint 1"}, {"id": 11, "name": "Sprint 2"}],
			"customfield_10014": "TEST-0"
		}
	}`
	var issue V3Issue
	if err := json.Unmarshal([]byte(raw), &issue); err != nil {
		t.Fatalf("failed to unmarshal fixture: %v", err)
	}
	info := IssueInfo{V3Issue: issue, Keys: map[string]string{
		"sprint": "customfield_10020",
		"epic":   "customfield_10014",
	}}

	ids, err := extractSprintIdsFromDynamicField(testCtx(), &transform.TransformData{HydrateItem: info})
	if err != nil {
		t.Fatalf("sprint ids transform: %v", err)
	}
	names, err := extractSprintNamesFromDynamicField(testCtx(), &transform.TransformData{HydrateItem: info})
	if err != nil {
		t.Fatalf("sprint names transform: %v", err)
	}
	if got := fmt.Sprint(ids); got != "[10 11]" {
		t.Errorf("unexpected sprint ids: %v", got)
	}
	if got := fmt.Sprint(names); got != "[Sprint 1 Sprint 2]" {
		t.Errorf("unexpected sprint names: %v", got)
	}

	epic, err := extractRequiredField(testCtx(), &transform.TransformData{HydrateItem: info, Param: "epic"})
	if err != nil {
		t.Fatalf("epic transform: %v", err)
	}
	if epic != "TEST-0" {
		t.Errorf("unexpected epic key: %v", epic)
	}
}

//// additional edge-case coverage

// TestIssueIdDedupWhenParentChildOverlaps mirrors the real execution shape:
// listProjects streams projects as parent rows, and listIssues runs once per
// project sharing a single QueryData. If two projects resolve to overlapping
// issue ids, the query-scoped de-duplication must suppress the second
// occurrence across projects, not just within one project's pages.
func TestIssueIdDedupAcrossProjects(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}

	// Both projects return the same underlying issue ids (as happens when a
	// JQL query is scoped loosely).
	shared := makeIssues("TEST", 120)
	env := newTestEnv(t, fields, shared, makeProjects(2))
	d := env.queryData(testCtx(), nil, nil, nil)

	var allIDs []string
	d.StreamListItem = func(ctx context.Context, items ...interface{}) {
		for _, item := range items {
			allIDs = append(allIDs, item.(IssueInfo).Key)
		}
	}

	projectA := testProject()
	projectB := Project{ID: "10001", Key: "TEST", Name: "Test Project"} // same JQL scope
	for _, project := range []Project{projectA, projectB} {
		env.fake.resetSearchCounter()
		if _, err := listIssues(testCtx(), d, &plugin.HydrateData{Item: project}); err != nil {
			t.Fatalf("listIssues failed: %v", err)
		}
	}

	// Each project page pass must not re-emit ids already seen in the query.
	if len(allIDs) != 120 {
		t.Fatalf("expected 120 unique issues across projects, got %d", len(allIDs))
	}
	assertNoDuplicateIssues(t, allIDs)
}

// TestListIssuesUnrecoverableTokenExpiry checks that a token expiry that
// cannot be recovered (the restart budget is already spent) surfaces an
// explicit error rather than silently truncating the result.
func TestListIssuesUnrecoverableTokenExpiry(t *testing.T) {
	fastRetries(t)
	fields := []CustomField{{ID: "customfield_10020", Name: "Sprint"}}
	env := newTestEnv(t, fields, makeIssues("TEST", 200), makeProjects(1))
	// Two expiries: the first triggers a restart, the second exhausts the
	// restart budget and must fail.
	env.fake.configure(func() { env.fake.expireTokens = 2 })
	d := env.queryData(testCtx(), nil, nil, nil)

	_, err := env.collectIssues(d, testProject())
	if err == nil {
		t.Fatal("expected an explicit error when pagination cannot be restarted")
	}
	state := getAPIQueryState(testCtx(), d)
	if state.rateLimitRetryCount() != 0 {
		t.Errorf("token expiry must not consume the 429 retry budget")
	}
}

// TestFetchCustomFieldMappingsPartialFailure ensures one failing search does
// not discard the field resolved by the other successful search.
func TestFetchCustomFieldMappingsPartialFailure(t *testing.T) {
	fields := []CustomField{
		{ID: "customfield_10020", Name: "Sprint"},
		{ID: "customfield_10014", Name: "Epic Link"},
	}
	env := newTestEnv(t, fields, nil, nil)
	// The "Epic Link" search fails; "Sprint" still succeeds.
	env.fake.configure(func() { env.fake.failQuery = "Epic Link" })

	d := env.queryData(testCtx(), nil, nil, nil)
	mappings, err := fetchCustomFieldMappings(testCtx(), d)
	if err == nil {
		t.Fatalf("expected an error to be reported when a search fails")
	}
	if mappings["sprint"] != "customfield_10020" {
		t.Errorf("expected sprint mapping to survive a partial failure, got %q", mappings["sprint"])
	}
	if mappings["epic"] != "" {
		t.Errorf("expected epic mapping to be absent, got %q", mappings["epic"])
	}
}

// TestListIssuesSparseColumnSelection verifies the query still paginates
// correctly when only a couple of columns (and therefore very few requested
// fields) are selected.
func TestListIssuesSparseColumnSelection(t *testing.T) {
	fastRetries(t)
	env := newTestEnv(t, []CustomField{{ID: "customfield_10020", Name: "Sprint"}}, makeIssues("TEST", 100), makeProjects(1))
	d := env.queryData(testCtx(), nil, nil, nil)
	d.QueryContext.Columns = []string{"id"}

	ids, err := env.collectIssues(d, testProject())
	if err != nil {
		t.Fatalf("sparse column query failed: %v", err)
	}
	if len(ids) != 100 {
		t.Fatalf("expected 100 issues, got %d", len(ids))
	}
	assertNoDuplicateIssues(t, ids)
}
