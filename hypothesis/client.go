package hypothesis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	hyp "github.com/judell/hypothesis-go"
)

const (
	// defaultBaseURL is the public Hypothesis API endpoint.
	defaultBaseURL = "https://hypothes.is"
	// envToken is the environment variable used as a fallback API token.
	envToken = "H_TOKEN"
	// envBaseURL is the environment variable used as a fallback API base URL
	// (mainly useful to point the plugin at a local mock upstream).
	envBaseURL = "HYPOTHESIS_API_BASE"

	defaultPageSize   = 200
	defaultMaxRetries = 2

	defaultBreakerThreshold = 3
	defaultBreakerCooldown  = 30 * time.Second
)

// ErrorKind classifies upstream and configuration failures so that users can
// tell them apart from the query result / error message.
type ErrorKind string

const (
	// ErrKindConfig means the query cannot even be attempted (e.g. missing token).
	ErrKindConfig ErrorKind = "config"
	// ErrKindAuth means the upstream rejected the credentials (HTTP 401/403).
	ErrKindAuth ErrorKind = "auth"
	// ErrKindRateLimit means the upstream asked us to slow down (HTTP 429).
	ErrKindRateLimit ErrorKind = "rate_limit"
	// ErrKindNetwork means the request never got a response (DNS, TCP, TLS, timeout...).
	ErrKindNetwork ErrorKind = "network"
	// ErrKindServer means the upstream returned a 5xx response.
	ErrKindServer ErrorKind = "server"
	// ErrKindClient means the upstream rejected the request itself (other 4xx).
	ErrKindClient ErrorKind = "client"
	// ErrKindCircuitOpen means the circuit breaker is open and the query
	// failed fast without touching the upstream.
	ErrKindCircuitOpen ErrorKind = "circuit_open"
)

// APIError is the single error type surfaced by both tables. Its Kind lets
// users distinguish auth failures, rate limiting and network errors.
type APIError struct {
	Kind       ErrorKind
	Op         string
	StatusCode int
	Err        error
}

func (e *APIError) Error() string {
	if e.StatusCode != 0 {
		return fmt.Sprintf("hypothesis %s failed [%s]: upstream returned status %d: %s", e.Op, e.Kind, e.StatusCode, e.Err)
	}
	return fmt.Sprintf("hypothesis %s failed [%s]: %s", e.Op, e.Kind, e.Err)
}

func (e *APIError) Unwrap() error { return e.Err }

// retryable reports whether the failure is transient and worth retrying
// within the same query. Auth and config errors are never retried.
func (e *APIError) retryable() bool {
	switch e.Kind {
	case ErrKindRateLimit, ErrKindNetwork, ErrKindServer:
		return true
	default:
		return false
	}
}

func classifyStatus(op string, status int, body string) *APIError {
	kind := ErrKindClient
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		kind = ErrKindAuth
	case status == http.StatusTooManyRequests:
		kind = ErrKindRateLimit
	case status >= 500:
		kind = ErrKindServer
	}
	if body == "" {
		body = http.StatusText(status)
	}
	return &APIError{Kind: kind, Op: op, StatusCode: status, Err: errors.New(body)}
}

// resolveToken implements the shared token resolution used by both tables:
// the connection config wins, the H_TOKEN environment variable is the
// fallback. An empty result means "no token" (anonymous access).
func resolveToken(cfg hypothesisConfig) string {
	if cfg.Token != nil && *cfg.Token != "" {
		return *cfg.Token
	}
	return os.Getenv(envToken)
}

// resolveBaseURL mirrors resolveToken for the API endpoint: connection
// config first, then HYPOTHESIS_API_BASE, then the public API.
func resolveBaseURL(cfg hypothesisConfig) string {
	if cfg.BaseURL != nil && *cfg.BaseURL != "" {
		return *cfg.BaseURL
	}
	if v := os.Getenv(envBaseURL); v != "" {
		return v
	}
	return defaultBaseURL
}

// circuitBreaker fails queries fast after too many consecutive upstream
// failures, instead of letting every query retry indefinitely. After the
// cooldown a single trial request is allowed through (half-open).
type circuitBreaker struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration

	failures int
	openedAt time.Time
}

func newCircuitBreaker(threshold int, cooldown time.Duration) *circuitBreaker {
	return &circuitBreaker{threshold: threshold, cooldown: cooldown}
}

func (b *circuitBreaker) allow(op string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.failures < b.threshold {
		return nil
	}
	if time.Since(b.openedAt) >= b.cooldown {
		// half-open: let one trial through
		return nil
	}
	return &APIError{
		Kind: ErrKindCircuitOpen,
		Op:   op,
		Err: fmt.Errorf("upstream failing fast after %d consecutive failures, retry after %s",
			b.failures, b.cooldown),
	}
}

func (b *circuitBreaker) onSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures = 0
}

func (b *circuitBreaker) onFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failures++
	if b.failures >= b.threshold {
		b.openedAt = time.Now()
	}
}

// sharedBreaker is process-wide so that consecutive failing queries (across
// both tables) trip it and subsequent queries fail fast.
var sharedBreaker = newCircuitBreaker(defaultBreakerThreshold, defaultBreakerCooldown)

// apiClient is the plugin's own HTTP client for the Hypothesis API. Unlike
// the upstream library it is context-aware, classifies errors, retries
// transient failures a bounded number of times and never panics.
type apiClient struct {
	baseURL    string
	token      string
	pageSize   int
	maxRetries int
	httpClient *http.Client
	breaker    *circuitBreaker
}

func newAPIClient(baseURL, token string, breaker *circuitBreaker) *apiClient {
	return &apiClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		token:      token,
		pageSize:   defaultPageSize,
		maxRetries: defaultMaxRetries,
		httpClient: &http.Client{Timeout: 30 * time.Second},
		breaker:    breaker,
	}
}

// newClientFromConfig builds the shared client used by both tables.
func newClientFromConfig(cfg hypothesisConfig) *apiClient {
	return newAPIClient(resolveBaseURL(cfg), resolveToken(cfg), sharedBreaker)
}

// get fetches rawURL with bounded retries and records the outcome on the
// circuit breaker. Context cancellation is never retried and never counted
// as an upstream failure.
func (c *apiClient) get(ctx context.Context, op, rawURL string, out interface{}) error {
	if err := c.breaker.allow(op); err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if attempt > 0 {
			backoff := time.Duration(50*(1<<(attempt-1))) * time.Millisecond
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
		}
		lastErr = c.getOnce(ctx, op, rawURL, out)
		if lastErr == nil {
			c.breaker.onSuccess()
			return nil
		}
		if errors.Is(lastErr, context.Canceled) || errors.Is(lastErr, context.DeadlineExceeded) {
			return lastErr
		}
		var apiErr *APIError
		if !errors.As(lastErr, &apiErr) || !apiErr.retryable() {
			break
		}
	}
	c.breaker.onFailure()
	return lastErr
}

func (c *apiClient) getOnce(ctx context.Context, op, rawURL string, out interface{}) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return &APIError{Kind: ErrKindClient, Op: op, Err: err}
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &APIError{Kind: ErrKindNetwork, Op: op, Err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return classifyStatus(op, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return &APIError{Kind: ErrKindServer, Op: op, Err: fmt.Errorf("decoding response: %w", err)}
	}
	return nil
}

// profile fetches the authenticated user's profile. A missing token is a
// explicit config error, never a silent empty result.
func (c *apiClient) profile(ctx context.Context) (*hyp.Profile, error) {
	if c.token == "" {
		return nil, &APIError{
			Kind: ErrKindConfig,
			Op:   "profile",
			Err:  errors.New("no API token configured: set 'token' in the connection config or the H_TOKEN environment variable"),
		}
	}
	var profile hyp.Profile
	if err := c.get(ctx, "profile", c.baseURL+"/api/profile", &profile); err != nil {
		return nil, err
	}
	return &profile, nil
}

// search streams annotation rows across all result pages. It stops as soon
// as stream returns false (row limit reached) or the context is cancelled;
// in both cases no further pages are requested. Rows are fetched in a
// stable order (sort=id&order=asc with search_after keyset pagination) so
// repeated executions of the same query return the same rows in the same
// order.
func (c *apiClient) search(ctx context.Context, params hyp.SearchParams, stream func(hyp.Row) bool) error {
	searchAfter := params.SearchAfter
	maxResults := 0
	if params.Limit != "" {
		maxResults, _ = strconv.Atoi(params.Limit)
	}
	streamed := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var result hyp.SearchResult
		if err := c.get(ctx, "search", c.buildSearchURL(params, searchAfter), &result); err != nil {
			return err
		}
		if len(result.Rows) == 0 {
			return nil
		}
		for _, row := range result.Rows {
			if maxResults > 0 && streamed >= maxResults {
				return nil
			}
			if !stream(row) {
				return nil
			}
			streamed++
		}
		if len(result.Rows) < c.pageSize {
			// short page: no more results upstream
			return nil
		}
		if maxResults > 0 && streamed >= maxResults {
			return nil
		}
		searchAfter = result.Rows[len(result.Rows)-1].ID
	}
}

func (c *apiClient) buildSearchURL(params hyp.SearchParams, searchAfter string) string {
	group := params.Group
	if group == "" {
		group = "__world__" // the API requires an explicit group
	}
	q := url.Values{}
	q.Set("limit", strconv.Itoa(c.pageSize))
	q.Set("sort", "id")
	q.Set("order", "asc")
	if searchAfter != "" {
		q.Set("search_after", searchAfter)
	}
	if params.User != "" {
		q.Set("user", params.User)
	}
	q.Set("group", group)
	for _, tag := range params.Tags {
		q.Add("tag", tag)
	}
	if params.Any != "" {
		q.Set("any", params.Any)
	}
	if params.Uri != "" {
		q.Set("uri", params.Uri)
	} else if params.WildcardUri != "" {
		q.Set("wildcard_uri", params.WildcardUri)
	}
	return c.baseURL + "/api/search?" + q.Encode()
}
