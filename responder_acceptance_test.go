package responder

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caddyserver/certmagic"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testSecret = "acceptance-test-secret"

// mockGitHub is a fake GitHub API that records hook registrations and
// deletions, so tests can observe how many webhooks are left behind.
type mockGitHub struct {
	*httptest.Server

	mu     sync.Mutex
	hooks  map[int64]bool
	nextID int64
}

func newMockGitHub(t *testing.T) *mockGitHub {
	t.Helper()

	m := &mockGitHub{hooks: map[int64]bool{}, nextID: 1}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()

		switch {
		case req.Method == http.MethodPost && strings.HasSuffix(req.URL.Path, "/hooks"):
			id := m.nextID
			m.nextID++
			m.hooks[id] = true

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			fmt.Fprintf(w, `{"id": %d}`, id)
		case req.Method == http.MethodDelete && strings.Contains(req.URL.Path, "/hooks/"):
			parts := strings.Split(strings.Trim(req.URL.Path, "/"), "/")
			id, _ := strconv.ParseInt(parts[len(parts)-1], 10, 64)
			delete(m.hooks, id)

			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(m.Server.Close)

	return m
}

// residualHooks reports how many registered webhooks were never deleted.
func (m *mockGitHub) residualHooks() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return len(m.hooks)
}

func signedCallbackRequest(t *testing.T, url, secret, eventType, deliveryID string, body []byte) *http.Request {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	require.NoError(t, err)

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", eventType)
	req.Header.Set("X-GitHub-Delivery", deliveryID)

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))

	return req
}

func doCallback(t *testing.T, client *http.Client, url, secret, eventType, deliveryID string, body []byte) *http.Response {
	t.Helper()

	resp, err := client.Do(signedCallbackRequest(t, url, secret, eventType, deliveryID, body))
	require.NoError(t, err)
	resp.Body.Close()

	return resp
}

func newTestResponder(t *testing.T, actions ...HookHandler) *Responder {
	t.Helper()
	t.Setenv("GITHUB_TOKEN", "test-token")

	r, err := New([]string{"owner/repo"}, "example.com", actions...)
	require.NoError(t, err)

	r.secret = testSecret

	return r
}

// TestAcceptance_Dedup - duplicate deliveries within the dedup window return
// success but only trigger the command once.
func TestAcceptance_Dedup(t *testing.T) {
	var execs atomic.Int64

	r := newTestResponder(t, func(context.Context, string, string, []byte) {
		execs.Add(1)
	})

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	body := []byte(`{"zen": "ok"}`)

	// first delivery executes the command
	resp := doCallback(t, srv.Client(), srv.URL, testSecret, "push", "delivery-1", body)
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.Empty(t, resp.Header.Get("X-Webhook-Duplicate"))

	// repeated deliveries return success but do not re-execute
	for i := 0; i < 5; i++ {
		resp = doCallback(t, srv.Client(), srv.URL, testSecret, "push", "delivery-1", body)
		assert.Equal(t, http.StatusNoContent, resp.StatusCode)
		assert.Equal(t, "true", resp.Header.Get("X-Webhook-Duplicate"))
	}

	// a different delivery ID executes again
	resp = doCallback(t, srv.Client(), srv.URL, testSecret, "push", "delivery-2", body)
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)

	require.Eventually(t, func() bool { return execs.Load() == 2 },
		2*time.Second, 5*time.Millisecond,
		"exactly 2 unique deliveries must execute the command, got %d", execs.Load())

	assert.Equal(t, 2, r.dedup.len(), "two delivery IDs must be tracked")
}

// TestAcceptance_InvalidSignature - signature failures must not consume dedup
// records nor trigger commands.
func TestAcceptance_InvalidSignature(t *testing.T) {
	var execs atomic.Int64

	r := newTestResponder(t, func(context.Context, string, string, []byte) {
		execs.Add(1)
	})

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	body := []byte(`{"zen": "ok"}`)

	// wrong secret -> 400
	resp := doCallback(t, srv.Client(), srv.URL, "wrong-secret", "push", "delivery-bad", body)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// missing signature -> 400
	req, err := http.NewRequest(http.MethodPost, srv.URL, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "push")
	req.Header.Set("X-GitHub-Delivery", "delivery-bad")

	resp, err = srv.Client().Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// the same delivery ID with a valid signature must still execute, proving
	// the failed attempts consumed no dedup record
	resp = doCallback(t, srv.Client(), srv.URL, testSecret, "push", "delivery-bad", body)
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)

	require.Eventually(t, func() bool { return execs.Load() == 1 },
		2*time.Second, 5*time.Millisecond)
	assert.Equal(t, 1, r.dedup.len(), "only the valid delivery may be recorded")
}

// TestAcceptance_RejectsWhenShuttingDown - after shutdown begins, new
// callbacks are rejected without consuming dedup records.
func TestAcceptance_RejectsWhenShuttingDown(t *testing.T) {
	var execs atomic.Int64

	r := newTestResponder(t, func(context.Context, string, string, []byte) {
		execs.Add(1)
	})

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	r.exec.shutdown()

	body := []byte(`{"zen": "ok"}`)
	resp := doCallback(t, srv.Client(), srv.URL, testSecret, "push", "delivery-late", body)
	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)

	assert.Zero(t, execs.Load())
	assert.Zero(t, r.dedup.len(), "rejected deliveries must not consume dedup records")
}

// TestAcceptance_LoadAndLatency - 200 concurrent callbacks, 40% duplicates:
// exactly the unique deliveries execute, all requests succeed, and the
// callback latency stays within P95 <= 50ms, P99 <= 120ms.
func TestAcceptance_LoadAndLatency(t *testing.T) {
	var execs atomic.Int64

	r := newTestResponder(t, func(context.Context, string, string, []byte) {
		execs.Add(1)
	})

	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)

	const (
		total    = 200
		unique   = 120 // 80 duplicate deliveries = 40%
		bodyJSON = `{"zen": "ok"}`
	)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		latents  = make([]time.Duration, 0, total)
		statuses = map[int]int{}
		dups     int
	)

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: total}}

	for i := 0; i < total; i++ {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			deliveryID := fmt.Sprintf("delivery-%d", i%unique)

			mac := hmac.New(sha256.New, []byte(testSecret))
			mac.Write([]byte(bodyJSON))

			req, err := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(bodyJSON))
			if err != nil {
				t.Error(err)

				return
			}

			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-GitHub-Event", "push")
			req.Header.Set("X-GitHub-Delivery", deliveryID)
			req.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))

			start := time.Now()
			resp, err := client.Do(req)
			elapsed := time.Since(start)

			if err != nil {
				t.Error(err)

				return
			}
			resp.Body.Close()

			mu.Lock()
			latents = append(latents, elapsed)
			statuses[resp.StatusCode]++

			if resp.Header.Get("X-Webhook-Duplicate") == "true" {
				dups++
			}
			mu.Unlock()
		}(i)
	}

	wg.Wait()

	require.Len(t, latents, total)
	assert.Equal(t, total, statuses[http.StatusNoContent],
		"every callback (including duplicates) must return success")
	assert.Equal(t, total-unique, dups, "40%% of the deliveries must be recognized as duplicates")

	require.Eventually(t, func() bool { return execs.Load() == unique },
		5*time.Second, 5*time.Millisecond,
		"exactly the %d unique deliveries must execute, got %d", unique, execs.Load())

	sort.Slice(latents, func(i, j int) bool { return latents[i] < latents[j] })

	p95 := latents[int(float64(len(latents))*0.95)-1]
	p99 := latents[int(float64(len(latents))*0.99)-1]
	t.Logf("callback latency: P95=%v P99=%v max=%v", p95, p99, latents[len(latents)-1])

	assert.LessOrEqual(t, p95, 50*time.Millisecond, "P95 must be <= 50ms")
	assert.LessOrEqual(t, p99, 120*time.Millisecond, "P99 must be <= 120ms")
}

func freePort(t *testing.T) int {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer l.Close()

	return l.Addr().(*net.TCPAddr).Port
}

// startE2E starts a full RegisterAndListen (the GitHub API must already be
// mocked via GITHUB_API_URL before the Responder was created) and returns the
// callback URL, a cancel func that triggers shutdown, and the result channel.
func startE2E(t *testing.T, r *Responder) (callbackURL string, cancel context.CancelFunc, done chan error) {
	t.Helper()

	port := freePort(t)

	oldPort := certmagic.HTTPPort
	certmagic.HTTPPort = port
	t.Cleanup(func() { certmagic.HTTPPort = oldPort })

	ctx, cancelFn := context.WithCancel(context.Background())

	done = make(chan error, 1)

	go func() { done <- r.RegisterAndListen(ctx, []string{"push"}) }()

	callbackURL = fmt.Sprintf("http://127.0.0.1:%d%s", port, getPath(r.callbackURL))

	// wait until the server accepts callbacks
	deadline := time.Now().Add(10 * time.Second)

	for {
		req, err := http.NewRequest(http.MethodPost, callbackURL, strings.NewReader("{}"))
		require.NoError(t, err)
		req.Header.Set("X-GitHub-Event", "push")

		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()

			break
		}

		require.Less(t, time.Now(), deadline, "server did not start in time")
		time.Sleep(20 * time.Millisecond)
	}

	return callbackURL, cancelFn, done
}

// TestAcceptance_GracefulShutdown - on shutdown the process stops accepting
// new callbacks, waits for the in-flight (slow) command to finish, then
// removes the registered webhook. No webhooks are left behind.
func TestAcceptance_GracefulShutdown(t *testing.T) {
	mock := newMockGitHub(t)
	t.Setenv("GITHUB_API_URL", mock.URL)
	t.Setenv("TLS_DISABLE", "true")

	var started, completed atomic.Int64

	r := newTestResponder(t, func(ctx context.Context, _, _ string, _ []byte) {
		started.Add(1)

		select {
		case <-time.After(1500 * time.Millisecond): // a slow command
			completed.Add(1)
		case <-ctx.Done():
		}
	})

	callbackURL, cancel, done := startE2E(t, r)

	// one delivery starts the slow command
	resp := doCallback(t, http.DefaultClient, callbackURL, testSecret, "push", "delivery-slow", []byte(`{}`))
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Eventually(t, func() bool { return started.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	// shut down while the command is still running
	shutdownStart := time.Now()
	cancel()

	err := <-done
	elapsed := time.Since(shutdownStart)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(1), completed.Load(),
		"the accepted command must be allowed to complete during shutdown")
	assert.GreaterOrEqual(t, elapsed, 1400*time.Millisecond,
		"shutdown must wait for the in-flight command")
	assert.Less(t, elapsed, 15*time.Second,
		"signal-to-exit must stay within 15 seconds")
	assert.Zero(t, mock.residualHooks(), "no webhooks may be left behind")
}

// TestAcceptance_ShutdownTerminatesSlowCommand - a command that outlives the
// grace period is terminated, and webhooks are still cleaned up.
func TestAcceptance_ShutdownTerminatesSlowCommand(t *testing.T) {
	mock := newMockGitHub(t)
	t.Setenv("GITHUB_API_URL", mock.URL)
	t.Setenv("TLS_DISABLE", "true")

	var started, killed atomic.Int64

	r := newTestResponder(t, func(ctx context.Context, _, _ string, _ []byte) {
		started.Add(1)

		select {
		case <-time.After(time.Minute): // a command that would run far too long
		case <-ctx.Done():
			killed.Add(1)
		}
	})

	// shrink the grace period so the test doesn't take 10s; the default is 10s
	r.exec = newExecutor(400 * time.Millisecond)

	callbackURL, cancel, done := startE2E(t, r)

	resp := doCallback(t, http.DefaultClient, callbackURL, testSecret, "push", "delivery-stuck", []byte(`{}`))
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Eventually(t, func() bool { return started.Load() == 1 }, 2*time.Second, 5*time.Millisecond)

	shutdownStart := time.Now()
	cancel()

	err := <-done
	elapsed := time.Since(shutdownStart)

	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(1), killed.Load(),
		"the over-limit command must be terminated")
	assert.GreaterOrEqual(t, elapsed, 400*time.Millisecond,
		"shutdown must wait out the grace period")
	assert.Less(t, elapsed, 15*time.Second,
		"signal-to-exit must stay within 15 seconds")
	assert.Zero(t, mock.residualHooks(), "no webhooks may be left behind")
}
