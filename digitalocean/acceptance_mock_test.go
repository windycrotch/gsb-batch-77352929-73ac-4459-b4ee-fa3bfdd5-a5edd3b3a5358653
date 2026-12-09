//go:build acceptance

package digitalocean

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"time"
)

// mockUpstream is a local, in-process simulation of the DigitalOcean paginated
// list endpoints used by the four paginated tables.
//
// It is deterministic: page numbers map to stable item ids, every page has a
// fixed latency, and failure injection is scripted per page. It records every
// request (path, page, arrival time) so acceptance tests can assert that paging
// stopped issuing requests after cancellation.
type mockUpstream struct {
	totalPages   int
	itemsPerPage int
	delay        time.Duration

	// rateLimitOnPage maps a page number to the number of 429 responses it must
	// return before succeeding.
	rateLimitOnPage map[int]int
	// alwaysFailOnPage maps a page number to an HTTP status that it returns on
	// every attempt (retries can never recover).
	alwaysFailOnPage map[int]int
	// emptyPageAt returns an empty body on that page while still advertising a
	// next page.
	emptyPageAt int
	// omitNextAt returns a full page whose links carry no next marker even
	// though more pages exist upstream.
	omitNextAt int

	mu       sync.Mutex
	requests []mockRequest
	// attempted pages counter for rate-limit scripting
	attempts map[int]int
}

type mockRequest struct {
	Path string
	Page int
	At   time.Time
}

func newMockUpstream() *mockUpstream {
	return &mockUpstream{
		totalPages:       50,
		itemsPerPage:     20,
		delay:            20 * time.Millisecond,
		rateLimitOnPage:  map[int]int{},
		alwaysFailOnPage: map[int]int{},
		attempts:         map[int]int{},
	}
}

func (m *mockUpstream) start() *httptest.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/droplets", m.handle("/v2/droplets"))
	mux.HandleFunc("/v2/databases", m.handle("/v2/databases"))
	mux.HandleFunc("/v2/kubernetes/clusters", m.handle("/v2/kubernetes/clusters"))
	mux.HandleFunc("/v2/load_balancers", m.handle("/v2/load_balancers"))
	return httptest.NewServer(mux)
}

func (m *mockUpstream) requestsSnapshot() []mockRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	res := make([]mockRequest, len(m.requests))
	copy(res, m.requests)
	return res
}

func (m *mockUpstream) requestCount(path string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, r := range m.requests {
		if r.Path == path {
			n++
		}
	}
	return n
}

func (m *mockUpstream) lastRequestAfter(at time.Time) (mockRequest, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var last mockRequest
	found := false
	for _, r := range m.requests {
		if r.At.After(at) {
			if !found || r.At.After(last.At) {
				last = r
				found = true
			}
		}
	}
	return last, found
}

func (m *mockUpstream) handle(path string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		page := 1
		if p := r.URL.Query().Get("page"); p != "" {
			parsed, err := strconv.Atoi(p)
			if err != nil {
				http.Error(w, "bad page", http.StatusBadRequest)
				return
			}
			page = parsed
		}

		now := time.Now()
		m.mu.Lock()
		m.requests = append(m.requests, mockRequest{Path: path, Page: page, At: now})
		m.attempts[page]++
		attempt := m.attempts[page]
		rateLimitRemaining := 0
		if n, ok := m.rateLimitOnPage[page]; ok {
			rateLimitRemaining = n
		}
		// Consume one scripted 429 on each attempt until the budget is exhausted.
		// Because attempts are per page per path and tests use one table at a
		// time for failure injection, path granularity is not needed.
		consumeRateLimit := rateLimitRemaining > 0 && attempt <= rateLimitRemaining
		if consumeRateLimit {
			m.rateLimitOnPage[page] = rateLimitRemaining - 1
		}
		alwaysStatus := m.alwaysFailOnPage[page]
		m.mu.Unlock()

		if m.delay > 0 {
			timer := time.NewTimer(m.delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-r.Context().Done():
				return
			}
		}

		if consumeRateLimit {
			writeMockError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		if alwaysStatus != 0 {
			writeMockError(w, alwaysStatus, http.StatusText(alwaysStatus))
			return
		}

		empty := page == m.emptyPageAt
		var items []map[string]interface{}
		if !empty {
			items = m.itemsForPath(path, page)
		}

		links := m.linksFor(page, m.omitNextAt == page)
		var body map[string]interface{}
		switch path {
		case "/v2/droplets":
			body = map[string]interface{}{"droplets": items, "links": links}
		case "/v2/databases":
			body = map[string]interface{}{"databases": items, "links": links}
		case "/v2/kubernetes/clusters":
			body = map[string]interface{}{"kubernetes_clusters": items, "links": links}
		case "/v2/load_balancers":
			body = map[string]interface{}{"load_balancers": items, "links": links}
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(body); err != nil {
			return
		}
	}
}

func (m *mockUpstream) itemsForPath(path string, page int) []map[string]interface{} {
	items := make([]map[string]interface{}, 0, m.itemsPerPage)
	base := (page - 1) * m.itemsPerPage
	for i := 0; i < m.itemsPerPage; i++ {
		n := base + i + 1
		const createdAt = "2024-01-01T00:00:00Z"
		switch path {
		case "/v2/droplets":
			items = append(items, map[string]interface{}{
				"id":         n,
				"name":       fmt.Sprintf("droplet-%d", n),
				"created_at": createdAt,
				"status":     "active",
				"networks": map[string]interface{}{
					"v4": []map[string]interface{}{{
						"ip_address": "10.0.0.1", "netmask": "255.255.255.0", "gateway": "10.0.0.2", "type": "private",
					}},
					"v6": []map[string]interface{}{{
						"ip_address": "fd00::1", "netmask": 128, "gateway": "fd00::2", "type": "private",
					}},
				},
			})
		case "/v2/databases":
			items = append(items, map[string]interface{}{"id": fmt.Sprintf("db-%d", n), "name": fmt.Sprintf("db-%d", n), "created_at": createdAt})
		case "/v2/kubernetes/clusters":
			items = append(items, map[string]interface{}{"id": fmt.Sprintf("k8s-%d", n), "name": fmt.Sprintf("k8s-%d", n), "created_at": createdAt})
		case "/v2/load_balancers":
			items = append(items, map[string]interface{}{"id": fmt.Sprintf("lb-%d", n), "name": fmt.Sprintf("lb-%d", n), "created_at": createdAt, "ip": "10.0.0.5", "status": "active"})
		}
	}
	return items
}

func (m *mockUpstream) linksFor(page int, omitNext bool) map[string]interface{} {
	base := "http://mock-link"
	pages := map[string]string{
		"first": fmt.Sprintf("%s?page=1", base),
		"last":  fmt.Sprintf("%s?page=%d", base, m.totalPages),
	}
	if page > 1 {
		pages["prev"] = fmt.Sprintf("%s?page=%d", base, page-1)
	}
	if page < m.totalPages && !omitNext {
		pages["next"] = fmt.Sprintf("%s?page=%d", base, page+1)
	}
	return map[string]interface{}{"pages": pages}
}

func writeMockError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"id": "mock_error", "message": message})
}

// shutdownMock closes the httptest server.
func shutdownMock(server *httptest.Server) {
	server.Close()
}
