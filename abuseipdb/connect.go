package abuseipdb

import (
	"context"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

const connectionCacheKey = "abuseipdb"

// clientInitializations counts how many AbuseIPDB HTTP clients the plugin has
// constructed in this process. The plugin must create at most one client per
// connection, regardless of query concurrency.
var clientInitializations atomic.Int64

// ClientInitializations returns the number of AbuseIPDB clients constructed by
// this process so far. It is exposed for tests and diagnostics.
func ClientInitializations() int64 { return clientInitializations.Load() }

// ResetClientInitializations zeroes the instrumentation counter. It is
// intended for tests.
func ResetClientInitializations() { clientInitializations.Store(0) }

// clientSlots serialises client construction per connection. The lock is only
// taken on a cold cache: once a client exists, concurrent queries hit the fast
// path and never contend.
var clientSlots sync.Map // slotKey -> *clientSlot

type clientSlot struct {
	mu sync.Mutex
	// client is the instance constructed for this slot. Keeping it here means
	// reuse does not depend on the SDK cache retaining the value (Ristretto may
	// evict it), and it also works when no ConnectionCache is available.
	client *abuseipdbClient
	// fingerprint identifies the credentials/endpoint the client was built
	// with, so a config change rebuilds instead of reusing stale credentials.
	fingerprint string
}

func slotFor(key interface{}) *clientSlot {
	if existing, ok := clientSlots.Load(key); ok {
		return existing.(*clientSlot)
	}
	created := &clientSlot{}
	actual, _ := clientSlots.LoadOrStore(key, created)
	return actual.(*clientSlot)
}

// connect returns the client for this connection, creating it exactly once no
// matter how many queries run concurrently on the connection.
func connect(ctx context.Context, d *plugin.QueryData) (*abuseipdbClient, error) {
	apiKey, baseURL := resolveCredentials(d)
	// We can only validate a cached client's credentials when we know what the
	// current credentials are; without an API key there is nothing to compare.
	knownCredentials := apiKey != ""
	fingerprint := apiKey + "|" + baseURL

	if client, ok := cachedClient(ctx, d); ok {
		if !knownCredentials || clientFingerprint(client) == fingerprint {
			return client, nil
		}
	}

	// Identify this connection so cold-start construction is serialised.
	var slotKey interface{} = connectionCacheKey
	if d.ConnectionCache != nil {
		slotKey = d.ConnectionCache
	} else if d.Connection != nil {
		slotKey = "connection:" + d.Connection.Name
	}

	// Slow path: serialise construction so concurrent cache misses cannot
	// create more than one client.
	slot := slotFor(slotKey)
	slot.mu.Lock()
	defer slot.mu.Unlock()

	// Re-check under the lock: another goroutine may have created the client
	// while we waited.
	if client, ok := cachedClient(ctx, d); ok {
		if !knownCredentials || clientFingerprint(client) == fingerprint {
			slot.client = client
			slot.fingerprint = clientFingerprint(client)
			return client, nil
		}
	}

	// Error if the minimum config is not set
	if !knownCredentials {
		return nil, errors.New("api_key must be configured")
	}

	// Reuse the slot's client when the credentials still match, even if the
	// SDK cache did not retain it (eviction) or was just cleared.
	if slot.client != nil && slot.fingerprint == fingerprint {
		cacheClient(ctx, d, slot.client)
		return slot.client, nil
	}

	httpClient := &http.Client{
		Timeout: 30 * time.Second,
	}

	conn := &abuseipdbClient{
		HTTPClient: httpClient,
		APIKey:     apiKey,
		BaseURL:    baseURL,
	}
	clientInitializations.Add(1)

	slot.client = conn
	slot.fingerprint = fingerprint

	cacheClient(ctx, d, conn)

	return conn, nil
}

// cacheClient publishes the client to the SDK connection cache. Set waits for
// the value to become visible to readers, so a query starting immediately
// after this one reuses the same client.
func cacheClient(ctx context.Context, d *plugin.QueryData, client *abuseipdbClient) {
	if d.ConnectionCache == nil {
		return
	}
	if err := d.ConnectionCache.Set(ctx, connectionCacheKey, client); err != nil {
		logger(ctx).Warn("abuseipdb.connect", "cache_set_error", err)
	}
}

func cachedClient(ctx context.Context, d *plugin.QueryData) (*abuseipdbClient, bool) {
	if d.ConnectionCache == nil {
		return nil, false
	}
	cachedData, ok := d.ConnectionCache.Get(ctx, connectionCacheKey)
	if !ok {
		return nil, false
	}
	client, ok := cachedData.(*abuseipdbClient)
	return client, ok
}

func clientFingerprint(c *abuseipdbClient) string {
	return c.APIKey + "|" + c.BaseURL
}

func resolveCredentials(d *plugin.QueryData) (apiKey, baseURL string) {
	// Default to the env var settings
	apiKey = os.Getenv("ABUSEIPDB_API_KEY")
	baseURL = os.Getenv("ABUSEIPDB_API_URL")
	if baseURL == "" {
		baseURL = os.Getenv("ABUSEIPDB_BASE_URL")
	}

	// Prefer config settings
	abuseipdbConfig := GetConfig(d.Connection)

	if abuseipdbConfig.APIKey != nil {
		apiKey = *abuseipdbConfig.APIKey
	}
	if abuseipdbConfig.BaseURL != nil {
		baseURL = *abuseipdbConfig.BaseURL
	}
	return apiKey, baseURL
}
