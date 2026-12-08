package axios4go

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// BenchmarkCacheHitPath measures the pure cache-hit path through Client.Request
// (the A5 P99 <= 5ms budget path). The entry is warmed once before timing.
func BenchmarkCacheHitPath(b *testing.B) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"data":"cached-payload"}`))
	}))
	defer server.Close()

	cache := NewMemoryCache(nil)
	defer cache.Close()
	client := NewClientWithCache(server.URL, &CacheConfig{
		Cache:      cache,
		DefaultTTL: time.Minute,
	})
	opts := &RequestOptions{URL: "/hit", Cache: CacheEnabled(time.Minute)}
	if _, err := client.Request(opts); err != nil {
		b.Fatalf("warm request: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		resp, err := client.Request(opts)
		if err != nil {
			b.Fatalf("hit request: %v", err)
		}
		if resp == nil || len(resp.Body) == 0 {
			b.Fatal("empty cached response")
		}
	}
}

// BenchmarkCacheDirectGet measures MemoryCache.Get alone, isolating the cache
// machinery from request preparation and key hashing.
func BenchmarkCacheDirectGet(b *testing.B) {
	cache := NewMemoryCache(nil)
	defer cache.Close()
	entry := &CacheEntry{
		Body:       []byte(`{"ok":true}`),
		StatusCode: http.StatusOK,
		Headers:    http.Header{"Content-Type": []string{"application/json"}},
		CreatedAt:  time.Now(),
	}
	cache.Set("bench-key", entry, time.Minute)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got := cache.Get("bench-key")
		if got == nil {
			b.Fatal("expected cached entry")
		}
	}
}
