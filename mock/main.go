// Command mock is a reproducible local stand-in for the Hypothesis API,
// used to verify the plugin's resilience and pagination behaviour without
// touching hypothes.is.
//
//	go run ./mock -addr 127.0.0.1:9999 -token test-token
//
// Then point the plugin at it (connection config takes precedence over the
// environment variable):
//
//	connection "hypothesis" {
//	  plugin   = "hypothesis"
//	  token    = "test-token"
//	  base_url = "http://127.0.0.1:9999"
//	}
//
// or:  export HYPOTHESIS_API_BASE=http://127.0.0.1:9999 H_TOKEN=test-token
//
// Behaviour:
//   - GET /api/search serves -pages pages of -page-size deterministic rows
//     (ids ann-000000 .. ann-NNNNNN, sorted ascending) with -latency delay
//     per page, honouring limit/search_after/sort/order keyset pagination.
//   - GET /api/profile requires "Authorization: Bearer <token>" and returns
//     a fixed profile; a wrong or missing token gets a 401.
//   - A search with user=trigger-auth / trigger-ratelimit / trigger-error /
//     trigger-flaky returns 401 / 429 / 500 / two 500s-then-success, to
//     exercise the plugin's error classification and retry logic.
//   - Every request is logged with a timestamp, so "no new requests within
//     200ms of cancellation" is directly observable in the log.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

type mock struct {
	token    string
	pages    int
	pageSize int
	latency  time.Duration

	mu             sync.Mutex
	flakyRemaining map[string]int
}

func (m *mock) log(r *http.Request) {
	log.Printf("%s %s %s", time.Now().Format("15:04:05.000"), r.Method, r.URL.RequestURI())
}

func (m *mock) total() int { return m.pages * m.pageSize }

func rowID(i int) string { return fmt.Sprintf("ann-%06d", i) }

func makeRow(i int) map[string]interface{} {
	return map[string]interface{}{
		"id":      rowID(i),
		"created": "2026-01-01T00:00:00.000000+00:00",
		"updated": "2026-01-01T00:00:00.000000+00:00",
		"user":    "acct:tester@hypothes.is",
		"group":   "__world__",
		"uri":     fmt.Sprintf("https://example.com/doc-%d", i/10),
		"text":    fmt.Sprintf("annotation text %d", i),
		"tags":    []string{"mock", fmt.Sprintf("tag-%d", i%5)},
		"document": map[string]interface{}{
			"title": []string{fmt.Sprintf("Document %d", i/10)},
		},
		"target": []map[string]interface{}{
			{
				"source": fmt.Sprintf("https://example.com/doc-%d", i/10),
				"selector": []map[string]interface{}{
					{"type": "TextQuoteSelector", "exact": fmt.Sprintf("quoted text %d", i)},
				},
			},
		},
		"references": []string{},
		"user_info":  map[string]interface{}{"display_name": "Mock Tester"},
	}
}

func (m *mock) handleSearch(w http.ResponseWriter, r *http.Request) {
	m.log(r)
	q := r.URL.Query()

	// Error-injection triggers, selected via the user param.
	switch q.Get("user") {
	case "trigger-auth":
		http.Error(w, `{"status":"failure","reason":"invalid access token"}`, http.StatusUnauthorized)
		return
	case "trigger-ratelimit":
		w.Header().Set("Retry-After", "1")
		http.Error(w, `{"status":"failure","reason":"rate limit exceeded"}`, http.StatusTooManyRequests)
		return
	case "trigger-error":
		http.Error(w, `{"status":"failure","reason":"internal error"}`, http.StatusInternalServerError)
		return
	case "trigger-flaky":
		m.mu.Lock()
		remaining, ok := m.flakyRemaining[r.URL.EscapedPath()]
		if !ok {
			remaining = 2
		}
		m.mu.Unlock()
		if remaining > 0 {
			m.mu.Lock()
			m.flakyRemaining[r.URL.EscapedPath()] = remaining - 1
			m.mu.Unlock()
			http.Error(w, `{"status":"failure","reason":"transient error"}`, http.StatusInternalServerError)
			return
		}
	}

	// If a token is presented it must be valid; anonymous search is allowed.
	if auth := r.Header.Get("Authorization"); auth != "" && m.token != "" && auth != "Bearer "+m.token {
		http.Error(w, `{"status":"failure","reason":"invalid access token"}`, http.StatusUnauthorized)
		return
	}

	time.Sleep(m.latency)

	limit, err := strconv.Atoi(q.Get("limit"))
	if err != nil || limit <= 0 {
		limit = m.pageSize
	}
	start := 0
	if after := q.Get("search_after"); after != "" {
		// keyset pagination over zero-padded ids: ann-000042 -> index 43
		if n, err := strconv.Atoi(strings.TrimPrefix(after, "ann-")); err == nil {
			start = n + 1
		}
	}

	total := m.total()
	end := start + limit
	if end > total {
		end = total
	}
	rows := make([]map[string]interface{}, 0, limit)
	for i := start; i < end; i++ {
		rows = append(rows, makeRow(i))
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"total": total, "rows": rows})
}

func (m *mock) handleProfile(w http.ResponseWriter, r *http.Request) {
	m.log(r)
	if m.token == "" || r.Header.Get("Authorization") != "Bearer "+m.token {
		http.Error(w, `{"status":"failure","reason":"invalid access token"}`, http.StatusUnauthorized)
		return
	}
	time.Sleep(m.latency)
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"userid":    "acct:tester@hypothes.is",
		"authority": "hypothes.is",
		"groups": []map[string]interface{}{
			{"name": "Public", "id": "__world__", "public": true},
		},
		"user_info": map[string]interface{}{"display_name": "Mock Tester"},
	})
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9999", "listen address")
	token := flag.String("token", "test-token", "valid bearer token")
	pages := flag.Int("pages", 20, "number of search result pages")
	pageSize := flag.Int("page-size", 50, "rows per page")
	latency := flag.Duration("latency", 20*time.Millisecond, "artificial per-page latency")
	flag.Parse()

	m := &mock{
		token:          *token,
		pages:          *pages,
		pageSize:       *pageSize,
		latency:        *latency,
		flakyRemaining: map[string]int{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/search", m.handleSearch)
	mux.HandleFunc("/api/profile", m.handleProfile)

	log.Printf("mock Hypothesis API on http://%s (%d pages x %d rows, %s/page, token %q)",
		*addr, *pages, *pageSize, *latency, *token)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
