package axios4go

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Cache defines the interface for cache implementations.
// Users can implement this interface for custom storage backends (Redis, file, etc.)
type Cache interface {
	// Get retrieves a cached response by key. Returns nil if not found or expired.
	Get(key string) *CacheEntry

	// Set stores a response in the cache with the given key and TTL.
	Set(key string, entry *CacheEntry, ttl time.Duration)

	// Delete removes an entry from the cache.
	Delete(key string)

	// Clear removes all entries from the cache.
	Clear()

	// Stats returns cache statistics.
	Stats() CacheStats
}

// CacheEntry represents a cached HTTP response
type CacheEntry struct {
	Body       []byte
	StatusCode int
	Headers    http.Header
	CreatedAt  time.Time
	ExpiresAt  time.Time
}

// IsExpired checks if the cache entry has expired
func (e *CacheEntry) IsExpired() bool {
	return time.Now().After(e.ExpiresAt)
}

// CacheStats provides cache statistics
type CacheStats struct {
	Hits   int64
	Misses int64
	Size   int64
}

// CacheKeyFunc is a function type for generating cache keys. headers holds the
// final outgoing request headers, including any added by request interceptors
// and the Authorization header derived from RequestOptions.Auth. When the
// request has a body, a hash of the body is appended to the returned key.
type CacheKeyFunc func(method, fullURL string, headers map[string]string) string

// CacheConfig holds the global cache configuration for a Client
type CacheConfig struct {
	// Cache is the cache implementation to use
	Cache Cache

	// DefaultTTL is the default TTL for cached responses when per-request TTL is not specified
	// A value of 0 means no default TTL (must be specified per-request)
	DefaultTTL time.Duration

	// KeyFunc is a custom function to generate cache keys
	// If nil, DefaultCacheKeyFunc (Method + URL + hashed headers) is used
	KeyFunc CacheKeyFunc

	// CacheableMethods defines which HTTP methods can be cached
	// If nil, defaults to []string{"GET"}
	CacheableMethods []string
}

// RequestCacheOptions holds per-request cache configuration
type RequestCacheOptions struct {
	// Enabled explicitly enables/disables caching for this request
	// If nil, caching is disabled (opt-in model)
	Enabled *bool

	// TTL sets the TTL for this specific request
	// Overrides the global DefaultTTL if set
	TTL time.Duration

	// ForceRefresh bypasses the cache and fetches fresh data
	// The fresh response will still be cached
	ForceRefresh bool

	// CustomKey allows overriding the cache key for this request
	CustomKey string
}

// Bool is a helper function to create a pointer to a bool value
func Bool(v bool) *bool {
	return &v
}

// CacheEnabled returns a RequestCacheOptions with caching enabled
func CacheEnabled(ttl time.Duration) *RequestCacheOptions {
	enabled := true
	return &RequestCacheOptions{
		Enabled: &enabled,
		TTL:     ttl,
	}
}

// CacheDisabled returns a RequestCacheOptions with caching disabled
func CacheDisabled() *RequestCacheOptions {
	enabled := false
	return &RequestCacheOptions{
		Enabled: &enabled,
	}
}

// DefaultCacheKeyFunc generates a cache key from method, full URL and the
// request headers. Headers are folded into a single SHA-256 digest so any
// header that may select a different representation, such as Authorization,
// Cookie or a custom API key header, varies the key without the values
// themselves ever appearing in the key.
func DefaultCacheKeyFunc(method, fullURL string, headers map[string]string) string {
	key := strings.ToUpper(method) + ":" + fullURL
	if len(headers) == 0 {
		return key
	}
	pairs := make([]string, 0, len(headers))
	for name, value := range headers {
		pairs = append(pairs, strings.ToLower(name)+"="+value)
	}
	sort.Strings(pairs)
	sum := sha256.Sum256([]byte(strings.Join(pairs, "\n")))
	return key + ":h=" + hex.EncodeToString(sum[:])
}

// MemoryCache is a thread-safe in-memory cache implementation.
type MemoryCache struct {
	// hits and misses use atomic.Int64, which guarantees the 8-byte
	// alignment that 32-bit platforms require for atomic access.
	hits            atomic.Int64
	misses          atomic.Int64
	entries         map[string]*memoryCacheEntry
	mu              sync.RWMutex
	maxSize         int
	cleanupInterval time.Duration
	stopChan        chan struct{}
	// closed is guarded by mu and marks the cache as shut down. Once closed,
	// Set rejects new entries and the cleanup loop has been asked to stop.
	closed bool
	// cleanupWg tracks the background cleanup goroutine so Close can wait for
	// it to exit before returning, guaranteeing no background activity remains.
	cleanupWg sync.WaitGroup
	// seq assigns a monotonically increasing order to every stored entry,
	// used as a deterministic tie-breaker for oldest-entry eviction.
	seq uint64
}

type memoryCacheEntry struct {
	entry *CacheEntry
	seq   uint64
}

// MemoryCacheOptions configures the MemoryCache
type MemoryCacheOptions struct {
	// MaxSize is the maximum number of entries (0 = unlimited)
	MaxSize int

	// CleanupInterval is how often to clean expired entries (default: 5 minutes)
	CleanupInterval time.Duration
}

// NewMemoryCache creates a new in-memory cache
func NewMemoryCache(opts *MemoryCacheOptions) *MemoryCache {
	if opts == nil {
		opts = &MemoryCacheOptions{}
	}

	cleanupInterval := opts.CleanupInterval
	if cleanupInterval == 0 {
		cleanupInterval = 5 * time.Minute
	}

	mc := &MemoryCache{
		entries:         make(map[string]*memoryCacheEntry),
		maxSize:         opts.MaxSize,
		cleanupInterval: cleanupInterval,
		stopChan:        make(chan struct{}),
	}

	// Track the cleanup goroutine so Close can wait for its full exit.
	mc.cleanupWg.Add(1)
	go mc.cleanupLoop()

	return mc
}

// Get retrieves a cached response by key
func (c *MemoryCache) Get(key string) *CacheEntry {
	c.mu.RLock()
	entry, exists := c.entries[key]
	if !exists {
		c.mu.RUnlock()
		c.misses.Add(1)
		return nil
	}

	// Copy the entry while holding the lock to avoid race conditions
	entryCopy := cloneCacheEntry(entry.entry)
	c.mu.RUnlock()

	if entryCopy.IsExpired() {
		// Delete expired entry
		c.Delete(key)
		c.misses.Add(1)
		return nil
	}

	c.hits.Add(1)
	return entryCopy
}

// Set stores a response in the cache. Writes after Close are silently ignored
// so a shutting-down cache never grows new entries.
func (c *MemoryCache) Set(key string, entry *CacheEntry, ttl time.Duration) {
	if entry == nil || ttl <= 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return
	}

	// Evict only when this is a genuinely new key and the cap is reached.
	// Overwriting an existing key must not push out unrelated entries and must
	// keep the size within MaxSize.
	_, exists := c.entries[key]
	if !exists && c.maxSize > 0 && len(c.entries) >= c.maxSize {
		c.evictOldestLocked()
	}

	stored := cloneCacheEntry(entry)
	stored.ExpiresAt = time.Now().Add(ttl)
	c.seq++
	c.entries[key] = &memoryCacheEntry{
		entry: stored,
		seq:   c.seq,
	}
}

func cloneCacheEntry(entry *CacheEntry) *CacheEntry {
	if entry == nil {
		return nil
	}
	return &CacheEntry{
		Body:       append([]byte(nil), entry.Body...),
		StatusCode: entry.StatusCode,
		Headers:    entry.Headers.Clone(),
		CreatedAt:  entry.CreatedAt,
		ExpiresAt:  entry.ExpiresAt,
	}
}

// Delete removes an entry from the cache
func (c *MemoryCache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}

// peek returns a defensive copy of the entry for key without updating hit/miss
// statistics and without deleting expired entries. It is used by the request
// coalescer's leader double-check, where a second accounting Get would distort
// CacheStats. Callers must check CacheEntry.IsExpired themselves.
func (c *MemoryCache) peek(key string) *CacheEntry {
	c.mu.RLock()
	entry, exists := c.entries[key]
	if !exists {
		c.mu.RUnlock()
		return nil
	}
	clone := cloneCacheEntry(entry.entry)
	c.mu.RUnlock()
	return clone
}

// Clear removes all entries from the cache
func (c *MemoryCache) Clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[string]*memoryCacheEntry)
}

// Stats returns cache statistics
func (c *MemoryCache) Stats() CacheStats {
	c.mu.RLock()
	size := int64(len(c.entries))
	c.mu.RUnlock()

	return CacheStats{
		Hits:   c.hits.Load(),
		Misses: c.misses.Load(),
		Size:   size,
	}
}

// Close shuts down the cache. It stops the background cleanup goroutine and
// rejects subsequent Set calls. Close is safe to call repeatedly and
// concurrently: every call after the first is a no-op and never panics.
// Close blocks until the cleanup goroutine has exited, so when it returns no
// background activity of this cache remains (which also avoids shutdown races
// with in-flight cleanup).
func (c *MemoryCache) Close() {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	close(c.stopChan)
	c.mu.Unlock()

	// Wait for cleanupLoop to observe stopChan (or finish an in-progress
	// sweep). The loop signals the WaitGroup on exit.
	c.cleanupWg.Wait()
}

// evictOldestLocked removes the oldest entry to make room for a new one.
// Age is the entry's CreatedAt; the monotonic insertion sequence breaks ties
// deterministically (e.g. entries sharing a timestamp). The caller must hold
// c.mu.
func (c *MemoryCache) evictOldestLocked() {
	var oldestKey string
	var oldest *memoryCacheEntry

	for key, candidate := range c.entries {
		if oldest == nil {
			oldestKey, oldest = key, candidate
			continue
		}
		switch {
		case candidate.entry.CreatedAt.Before(oldest.entry.CreatedAt):
			oldestKey, oldest = key, candidate
		case candidate.entry.CreatedAt.Equal(oldest.entry.CreatedAt) && candidate.seq < oldest.seq:
			oldestKey, oldest = key, candidate
		}
	}

	if oldestKey != "" {
		delete(c.entries, oldestKey)
	}
}

// cleanupLoop runs periodically to remove expired entries.
func (c *MemoryCache) cleanupLoop() {
	defer c.cleanupWg.Done()

	ticker := time.NewTicker(c.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			c.cleanupExpired()
		case <-c.stopChan:
			return
		}
	}
}

// cleanupExpired removes all expired entries
func (c *MemoryCache) cleanupExpired() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for key, entry := range c.entries {
		if entry.entry.IsExpired() {
			delete(c.entries, key)
		}
	}
}

// shouldCacheRequest determines if a request should be cached
func shouldCacheRequest(cacheConfig *CacheConfig, options *RequestOptions) bool {
	// Check if client has cache configured
	if cacheConfig == nil || cacheConfig.Cache == nil {
		return false
	}

	// Check if per-request cache is explicitly disabled
	if options.Cache != nil && options.Cache.Enabled != nil && !*options.Cache.Enabled {
		return false
	}

	// Check if per-request cache is explicitly enabled
	if options.Cache != nil && options.Cache.Enabled != nil && *options.Cache.Enabled {
		return isMethodCacheable(cacheConfig, options.Method)
	}

	// Default: caching is disabled unless explicitly enabled per-request
	return false
}

// isMethodCacheable checks if the HTTP method can be cached
func isMethodCacheable(cacheConfig *CacheConfig, method string) bool {
	methods := cacheConfig.CacheableMethods
	if methods == nil {
		methods = []string{"GET"}
	}
	for _, m := range methods {
		if strings.EqualFold(m, method) {
			return true
		}
	}
	return false
}

// shouldForceRefresh checks if the request should bypass cache
func shouldForceRefresh(options *RequestOptions) bool {
	return options.Cache != nil && options.Cache.ForceRefresh
}

// generateCacheKey generates the cache key for a request. headers are the
// final outgoing request headers and bodyHash is the hex SHA-256 of the
// request body, or empty when there is no body.
func generateCacheKey(cacheConfig *CacheConfig, options *RequestOptions, fullURL string, headers map[string]string, bodyHash string) string {
	// Check for custom key in request options
	if options.Cache != nil && options.Cache.CustomKey != "" {
		return options.Cache.CustomKey
	}

	if headers == nil {
		headers = map[string]string{}
	}

	var key string
	if cacheConfig.KeyFunc != nil {
		key = cacheConfig.KeyFunc(options.Method, fullURL, headers)
	} else {
		key = DefaultCacheKeyFunc(options.Method, fullURL, headers)
	}
	if bodyHash != "" {
		key += ":body=" + bodyHash
	}
	return key
}

// getCacheTTL determines the TTL for a cached response
func getCacheTTL(cacheConfig *CacheConfig, options *RequestOptions) time.Duration {
	// Per-request TTL takes precedence
	if options.Cache != nil && options.Cache.TTL > 0 {
		return options.Cache.TTL
	}

	// Fall back to client default TTL
	return cacheConfig.DefaultTTL
}
