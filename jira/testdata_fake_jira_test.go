package jira

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeJira simulates the subset of the Jira Cloud REST API used by the issue
// and project list hydrates. It lets tests inject rate limiting, expired
// nextPageTokens, pagination drift and field-search failures while counting
// every request it receives.
type fakeJira struct {
	mu sync.Mutex

	// fields returned by /rest/api/3/field/search
	fields []CustomField
	// when set, every field search responds with this status code
	fieldSearchStatus int
	// failQuery makes field searches whose query contains this substring
	// fail, while other field searches still succeed.
	failQuery string

	// issues is the ordered set of issues returned by search/jql
	issues []V3Issue
	// pageSize is the page size the fake enforces, regardless of maxResults
	pageSize int
	// failEveryN returns HTTP 429 for every Nth search request (1-based).
	failEveryN int

	// projects is the ordered set of projects returned by project/search
	projects []Project
	// projectPageSize is the page size for project/search
	projectPageSize int
	// projectFailEveryN returns HTTP 429 for every Nth project request.
	projectFailEveryN int
	// projectTotal overrides the reported total (defaults to len(projects))
	projectTotal int
	// mutateBeforePage, when non-nil, is applied before serving each page and
	// receives the requested startAt. Used to simulate projects being added
	// mid-pagination.
	mutateBeforePage func(startAt int)

	// expireTokens is the number of nextPageToken-bearing requests that fail
	// with 400 "pagination token expired", starting from the first one.
	expireTokens int
	// tokensExpired counts such failures.
	tokensExpired int

	searchRequests  int
	projectRequests int
	fieldSearches   int
	rateLimitHits   int
}

func newFakeJira(t *testing.T, fields []CustomField, issues []V3Issue, projects []Project) (*fakeJira, *httptest.Server) {
	t.Helper()
	f := &fakeJira{
		fields:            fields,
		issues:            issues,
		projects:          projects,
		pageSize:          50,
		projectPageSize:   1000,
		fieldSearchStatus: http.StatusOK,
	}
	server := httptest.NewServer(http.HandlerFunc(f.handle))
	t.Cleanup(server.Close)
	return f, server
}

func (f *fakeJira) handle(w http.ResponseWriter, r *http.Request) {
	switch {
	case strings.HasPrefix(r.URL.Path, "/rest/api/3/field/search"):
		f.handleFieldSearch(w, r)
	case strings.HasPrefix(r.URL.Path, "/rest/api/3/search/jql"):
		f.handleIssueSearch(w, r)
	case strings.HasPrefix(r.URL.Path, "/rest/api/3/project/search"):
		f.handleProjectSearch(w, r)
	default:
		http.NotFound(w, r)
	}
}

func writeJSON(w http.ResponseWriter, status int, body interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func (f *fakeJira) handleFieldSearch(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("query")

	f.mu.Lock()
	defer f.mu.Unlock()

	f.fieldSearches++

	// failQuery lets a test fail exactly one of the two field searches
	// (e.g. "Epic Link" while "Sprint" still succeeds).
	if f.failQuery != "" && strings.Contains(query, f.failQuery) {
		writeJSON(w, http.StatusServiceUnavailable, map[string]interface{}{
			"errorMessages": []string{"field search unavailable"},
		})
		return
	}

	if f.fieldSearchStatus != http.StatusOK {
		writeJSON(w, f.fieldSearchStatus, map[string]interface{}{
			"errorMessages": []string{"field search unavailable"},
		})
		return
	}

	var matches []CustomField
	for _, field := range f.fields {
		if query == "" || strings.Contains(field.Name, query) {
			matches = append(matches, field)
		}
	}

	writeJSON(w, http.StatusOK, CustomFieldSearchResponse{
		MaxResults: 50,
		Total:      len(matches),
		IsLast:     true,
		Values:     matches,
	})
}

func (f *fakeJira) handleIssueSearch(w http.ResponseWriter, r *http.Request) {
	var body map[string]interface{}
	if r.Body != nil {
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	f.searchRequests++

	if f.failEveryN > 0 && f.searchRequests%f.failEveryN == 0 {
		f.rateLimitHits++
		writeJSON(w, http.StatusTooManyRequests, map[string]interface{}{
			"errorMessages": []string{"rate limited"},
		})
		return
	}

	nextToken, _ := body["nextPageToken"].(string)
	startAt := 0
	if nextToken != "" {
		if f.expireTokens > 0 {
			f.expireTokens--
			f.tokensExpired++
			writeJSON(w, http.StatusBadRequest, map[string]interface{}{
				"errorMessages": []string{"pagination token expired"},
			})
			return
		}
		var err error
		startAt, err = strconv.Atoi(nextToken)
		if err != nil {
			startAt = 0
		}
	}

	pageSize := f.pageSize
	end := startAt + pageSize
	if end > len(f.issues) {
		end = len(f.issues)
	}
	if startAt > len(f.issues) {
		startAt = len(f.issues)
	}

	result := searchResult{
		Issues: f.issues[startAt:end],
		IsLast: end >= len(f.issues),
	}
	if !result.IsLast {
		result.NextPageToken = strconv.Itoa(end)
	}

	writeJSON(w, http.StatusOK, result)
}

func (f *fakeJira) handleProjectSearch(w http.ResponseWriter, r *http.Request) {
	startAt, _ := strconv.Atoi(r.URL.Query().Get("startAt"))

	f.mu.Lock()
	defer f.mu.Unlock()

	f.projectRequests++

	if f.projectFailEveryN > 0 && f.projectRequests%f.projectFailEveryN == 0 {
		f.rateLimitHits++
		writeJSON(w, http.StatusTooManyRequests, map[string]interface{}{
			"errorMessages": []string{"rate limited"},
		})
		return
	}

	if f.mutateBeforePage != nil {
		f.mutateBeforePage(startAt)
	}

	total := f.projectTotal
	if total == 0 {
		total = len(f.projects)
	}

	pageSize := f.projectPageSize
	end := startAt + pageSize
	if end > len(f.projects) {
		end = len(f.projects)
	}
	if startAt > len(f.projects) {
		startAt = len(f.projects)
	}

	writeJSON(w, http.StatusOK, ProjectListResult{
		StartAt:    startAt,
		MaxResults: pageSize,
		Total:      total,
		IsLast:     end >= total,
		Values:     f.projects[startAt:end],
	})
}

//// fixture helpers

// configure applies fn while holding the fake's lock.
func (f *fakeJira) configure(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// resetSearchCounter clears per-run request counters so a test can simulate a
// fresh page sequence (e.g. moving on to the next project) while the query
// state under test keeps accumulating.
func (f *fakeJira) resetSearchCounter() {
	f.configure(func() {
		f.searchRequests = 0
		f.rateLimitHits = 0
	})
}

// snapshot returns a consistent copy of the counters.
func (f *fakeJira) snapshot() (search, fieldSearch, rateLimits, tokenErrors, projectSearch int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.searchRequests, f.fieldSearches, f.rateLimitHits, f.tokensExpired, f.projectRequests
}

// counts reads the named counters under the lock.
func (f *fakeJira) counter(read func() int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return read()
}

func (f *fakeJira) searchCount() int { return f.counter(func() int { return f.searchRequests }) }
func (f *fakeJira) fieldCount() int  { return f.counter(func() int { return f.fieldSearches }) }
func (f *fakeJira) rateLimitCount() int {
	return f.counter(func() int { return f.rateLimitHits })
}
func (f *fakeJira) projectCount() int { return f.counter(func() int { return f.projectRequests }) }
func (f *fakeJira) tokenExpiredCount() int {
	return f.counter(func() int { return f.tokensExpired })
}

// projectTotalValue reads the configured total under the lock.
func (f *fakeJira) projectTotalValue() int {
	return f.counter(func() int {
		if f.projectTotal == 0 {
			return len(f.projects)
		}
		return f.projectTotal
	})
}

func makeIssues(projectKey string, count int) []V3Issue {
	issues := make([]V3Issue, 0, count)
	for i := 0; i < count; i++ {
		issues = append(issues, V3Issue{
			ID:   fmt.Sprintf("%s-%d", projectKey, i),
			Key:  fmt.Sprintf("%s-%d", projectKey, i),
			Self: fmt.Sprintf("https://example.atlassian.net/rest/api/3/issue/%s-%d", projectKey, i),
			Fields: V3Fields{
				Summary:   fmt.Sprintf("issue %d", i),
				Project:   V3Project{ID: "10000", Key: projectKey, Name: "Test Project"},
				IssueType: V3IssueType{Name: "Task"},
				Status:    V3Status{Name: "Open", StatusCategory: V3StatusCategory{Name: "To Do"}},
			},
		})
	}
	return issues
}

func makeProjects(count int) []Project {
	projects := make([]Project, 0, count)
	for i := 0; i < count; i++ {
		projects = append(projects, Project{
			ID:   fmt.Sprintf("%d", 1000+i),
			Key:  fmt.Sprintf("P%d", i),
			Name: fmt.Sprintf("Project %d", i),
		})
	}
	return projects
}

func makeProject(id, key, name string) Project {
	return Project{ID: id, Key: key, Name: name}
}
