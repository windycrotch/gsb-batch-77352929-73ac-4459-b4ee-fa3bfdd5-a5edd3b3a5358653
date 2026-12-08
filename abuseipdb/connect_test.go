package abuseipdb

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// TestConnectSurvivesCacheEviction verifies the plugin still reuses one client
// when the SDK connection cache has been cleared/evicted (the cache is not the
// only source of reuse).
func TestConnectSurvivesCacheEviction(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "test-key")
	t.Setenv("ABUSEIPDB_API_URL", "http://127.0.0.1:1/api/v2")

	ResetClientInitializations()
	cache := newConnectionCache(t)

	d := newQueryData(cache)
	first, err := connect(context.Background(), d)
	if err != nil {
		t.Fatalf("first connect failed: %v", err)
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected 1 initialisation, got %d", got)
	}

	// Simulate eviction: the SDK cache no longer holds the value.
	cache.Delete(context.Background(), connectionCacheKey)

	second, err := connect(context.Background(), d)
	if err != nil {
		t.Fatalf("second connect failed: %v", err)
	}
	if second != first {
		t.Fatalf("expected the same client instance after cache eviction")
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected still 1 initialisation, got %d", got)
	}
	// And reuse should be restored to the cache.
	if cached, ok := cachedClient(context.Background(), d); !ok || cached != first {
		t.Fatalf("expected client to be re-cached after reuse")
	}
}

// TestConnectRebuildsOnCredentialChange verifies a changed key/endpoint yields
// a fresh client rather than stale credentials.
func TestConnectRebuildsOnCredentialChange(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "key-one")
	t.Setenv("ABUSEIPDB_API_URL", "http://127.0.0.1:1/api/v2")

	cache := newConnectionCache(t)
	d := newQueryData(cache)
	first, err := connect(context.Background(), d)
	if err != nil {
		t.Fatalf("first connect failed: %v", err)
	}
	if first.APIKey != "key-one" {
		t.Fatalf("unexpected key %q", first.APIKey)
	}

	firstConn := &plugin.Connection{Name: "abuseipdb"}
	key := "key-two"
	firstConn.SetConfig(abuseipdbConfig{APIKey: &key})
	d.Connection = firstConn

	second, err := connect(context.Background(), d)
	if err != nil {
		t.Fatalf("second connect failed: %v", err)
	}
	if second == first {
		t.Fatalf("expected a new client after the API key changed")
	}
	if second.APIKey != "key-two" {
		t.Fatalf("expected new key, got %q", second.APIKey)
	}
}

// TestConnectFailsWithoutAPIKey ensures the config guard still works.
func TestConnectFailsWithoutAPIKey(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "")
	cache := newConnectionCache(t)
	d := newQueryData(cache)
	if _, err := connect(context.Background(), d); err == nil {
		t.Fatalf("expected api_key configuration error")
	}
}

// TestConnectConcurrentRealQueries runs the full hydrate for all three tables
// concurrently on a single connection and asserts a single client init.
func TestConnectConcurrentRealQueries(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "test-key")
	u := newUpstream(t, func(_ int, w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v2/check":
			writeJSON(w, testCheckPayload)
		case "/api/v2/check-block":
			writeJSON(w, testCheckCidrPayload)
		case "/api/v2/blacklist":
			writeJSON(w, testDenyPayload)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})
	t.Setenv("ABUSEIPDB_API_URL", u.server.URL+"/api/v2")

	ResetClientInitializations()
	cache := newConnectionCache(t)

	const rounds = 6 // 6 rounds x 3 tables = 18 concurrent queries (> 20 requests)
	var wg sync.WaitGroup
	errCh := make(chan error, rounds*len(hydrateCases))
	for r := 0; r < rounds; r++ {
		for _, hc := range hydrateCases {
			hc := hc
			wg.Add(1)
			go func() {
				defer wg.Done()
				d, _ := hydrateQueryData(cache)
				d.EqualsQuals = map[string]*proto.QualValue{}
				for k, v := range hc.qual {
					d.EqualsQuals[k] = v
				}
				if _, err := hc.hydrate(withLogger(context.Background()), d, nil); err != nil {
					errCh <- err
				}
			}()
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected 1 client initialisation, got %d", got)
	}
}

// TestConcurrencyUnderThrottle ensures a throttled upstream does not cause
// client re-initialisation either.
func TestConcurrencyUnderThrottle(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "test-key")
	u := newUpstream(t, throttleThenSuccessHandler(1, testCheckPayload))
	t.Setenv("ABUSEIPDB_API_URL", u.server.URL+"/api/v2")

	ResetClientInitializations()
	cache := newConnectionCache(t)

	const concurrency = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			d := newQueryData(cache)
			client, err := connect(withLogger(context.Background()), d)
			if err != nil {
				errCh <- err
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = client.CheckIP(ctx, "1.2.3.4", 90)
			errCh <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected 1 client initialisation under throttle, got %d", got)
	}
}
