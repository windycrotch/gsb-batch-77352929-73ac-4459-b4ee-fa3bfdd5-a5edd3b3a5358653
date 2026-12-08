// SPDX-FileCopyrightText: 2024 Greenbone AG
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package client

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Nerzal/gocloak/v14"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testSigningKey is only used to build structurally valid test JWTs. Tokens are
// parsed without signature verification by the cache.
const testSigningKey = "test-only-signing-key" //nolint:gosec // test fixture, not a secret

// newTestAccessToken builds a JWT with the given subject and validity window.
func newTestAccessToken(t *testing.T, subject string, issuedAt, expiresAt time.Time) string {
	t.Helper()

	claims := jwt.MapClaims{
		"sub": subject,
		"iat": issuedAt.Unix(),
		"exp": expiresAt.Unix(),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(testSigningKey))
	require.NoError(t, err)

	return signed
}

// fakeKeycloakRepository issues tokens via a configurable handler and counts how
// often Keycloak was really asked for a token.
type fakeKeycloakRepository struct {
	calls   atomic.Int64
	handler func(call int) (*gocloak.JWT, error)
}

func (f *fakeKeycloakRepository) getClientToken(_, _ string) (*gocloak.JWT, error) {
	call := int(f.calls.Add(1))
	if f.handler == nil {
		return &gocloak.JWT{AccessToken: fmt.Sprintf("token-%d", call)}, nil
	}
	return f.handler(call)
}

// testClock is a mutex-protected clock that tests can advance manually.
type testClock struct {
	mutex sync.Mutex
	time  time.Time
}

func (c *testClock) now() time.Time {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return c.time
}

func (c *testClock) advance(duration time.Duration) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.time = c.time.Add(duration)
}

// fixedTokenHandler always returns a token valid for one hour starting at the
// clock time when the call is made.
func fixedTokenHandler(clock *testClock, subjectPrefix string) func(call int) (*gocloak.JWT, error) {
	return func(call int) (*gocloak.JWT, error) {
		now := clock.now()
		accessToken := newTestAccessTokenValue(subjectPrefix, call, now, now.Add(time.Hour))
		return &gocloak.JWT{AccessToken: accessToken, ExpiresIn: 3600}, nil
	}
}

// newTestAccessTokenValue is the testing.T-free variant used inside handlers.
func newTestAccessTokenValue(subjectPrefix string, call int, issuedAt, expiresAt time.Time) string {
	claims := jwt.MapClaims{
		"sub": fmt.Sprintf("%s-%d", subjectPrefix, call),
		"iat": issuedAt.Unix(),
		"exp": expiresAt.Unix(),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString([]byte(testSigningKey))
	if err != nil {
		panic(err)
	}
	return signed
}

// accessTokenSubject decodes the sub claim of a JWT without verifying the
// signature, mirroring how the cache inspects tokens.
func accessTokenSubject(t *testing.T, accessToken string) string {
	t.Helper()

	claims := jwt.MapClaims{}
	_, _, err := jwt.NewParser().ParseUnverified(accessToken, claims)
	require.NoError(t, err)

	subject, ok := claims["sub"].(string)
	require.True(t, ok, "token must carry a string subject claim")

	return subject
}

func newTestReceiver(t *testing.T, repository IKeycloakRepository, options ...KeycloakJWTReceiverOption) *KeycloakJWTReceiverCachedInMemory {
	t.Helper()
	return NewKeycloakJWTReceiverCachedInMemory(repository, options...)
}

// TestConcurrentFirstFetchIssuesSingleRequest verifies that many concurrent
// cache misses result in exactly one real token request, and that all callers
// receive the same token.
func TestConcurrentFirstFetchIssuesSingleRequest(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			// Widen the window in which other callers can join the fetch.
			time.Sleep(20 * time.Millisecond)
			return fixedTokenHandler(clock, "subject")(call)
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	const callers = 200
	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(callers)

	tokens := make([]string, callers)
	errs := make([]error, callers)
	for i := 0; i < callers; i++ {
		go func(i int) {
			defer done.Done()
			start.Wait()
			tokens[i], errs[i] = receiver.GetClientAccessToken("client", "secret")
		}(i)
	}

	start.Done()
	done.Wait()

	assert.Equal(t, int64(1), repo.calls.Load(), "concurrent cache misses must trigger exactly one fetch")
	for i := 0; i < callers; i++ {
		require.NoError(t, errs[i])
		assert.Equal(t, tokens[0], tokens[i], "all callers must receive the same token")
	}
}

// TestNearExpiryTokenIsRenewed verifies that a cached token whose remaining
// lifetime falls below the safety window is renewed before it expires.
func TestNearExpiryTokenIsRenewed(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			now := clock.now()
			return &gocloak.JWT{AccessToken: newTestAccessTokenValue("subject", call, now, now.Add(time.Hour))}, nil
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	first, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())

	// Move close enough to the expiration that the safety window is crossed.
	clock.advance(59*time.Minute + 45*time.Second)

	second, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.NotEqual(t, first, second, "a token inside the safety window must be renewed")
	assert.Equal(t, int64(2), repo.calls.Load())
}

// TestTokenOutsideSafetyWindowIsReused verifies the opposite side of the
// boundary: a token with more than the safety window left is served from cache.
func TestTokenOutsideSafetyWindowIsReused(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			now := clock.now()
			return &gocloak.JWT{AccessToken: newTestAccessTokenValue("subject", call, now, now.Add(time.Hour))}, nil
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	first, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)

	// Leave 45 seconds of validity, still more than the 30 second window.
	clock.advance(59*time.Minute + 15*time.Second)

	second, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.Equal(t, first, second)
	assert.Equal(t, int64(1), repo.calls.Load(), "a still-valid token must not be renewed")
}

// TestRefreshFailureIsExposedAndRecovers verifies that a failed renewal exposes
// the error instead of returning the near-expired cached token, and that the
// next request recovers with one fresh fetch.
func TestRefreshFailureIsExposedAndRecovers(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			if call == 2 {
				return nil, errors.New("keycloak unavailable")
			}
			now := clock.now()
			return &gocloak.JWT{AccessToken: newTestAccessTokenValue("subject", call, now, now.Add(time.Hour))}, nil
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	first, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)

	// Cross into the safety window; the renewal attempt fails.
	clock.advance(59*time.Minute + 50*time.Second)

	token, err := receiver.GetClientAccessToken("client", "secret")
	require.Error(t, err, "a failed renewal must be exposed to the caller")
	assert.Empty(t, token)
	assert.NotEqual(t, first, token, "the stale cached token must not be returned")

	// Recovery: the next request must fetch again immediately and succeed.
	second, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.NotEqual(t, first, second)
	assert.Equal(t, int64(3), repo.calls.Load(), "recovery must start a fresh fetch")
}

// TestExpiredTokenIsNeverReturnedOnFailure verifies that an already expired
// token is not served when the refresh fails.
func TestExpiredTokenIsNeverReturnedOnFailure(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			if call >= 2 {
				return nil, errors.New("keycloak unavailable")
			}
			now := clock.now()
			token := newTestAccessToken(t, "subject", now, now.Add(time.Hour))
			return &gocloak.JWT{AccessToken: token}, nil
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	_, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)

	clock.advance(2 * time.Hour) // cached token fully expired now

	token, err := receiver.GetClientAccessToken("client", "secret")
	require.Error(t, err)
	assert.Empty(t, token)
}

// TestFetchFailureIsNotCachedAndRecovers verifies that a failed initial fetch
// is exposed to the caller (rather than any cached value) and is not cached, so
// the very next request retries successfully within one request cycle.
func TestFetchFailureIsNotCachedAndRecovers(t *testing.T) {
	var calls atomic.Int64
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			calls.Add(1)
			if call == 1 {
				return nil, errors.New("keycloak unavailable")
			}
			return &gocloak.JWT{AccessToken: "recovered-token"}, nil //nolint:gosec // test fixture, not a secret
		},
	}
	receiver := newTestReceiver(t, repo)

	token, err := receiver.GetClientAccessToken("client", "secret")
	require.Error(t, err, "a failed fetch must be exposed to the caller")
	assert.Empty(t, token)

	// Failures are not cached: the next call recovers with one fresh fetch.
	token, err = receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.Equal(t, "recovered-token", token)
	assert.Equal(t, int64(2), calls.Load())
}

// TestTokenWithoutLifetimeIsNotCached verifies that a token whose expiration
// cannot be determined is returned once but never trusted across calls.
func TestTokenWithoutLifetimeIsNotCached(t *testing.T) {
	var calls atomic.Int64
	repo := &fakeKeycloakRepository{
		handler: func(int) (*gocloak.JWT, error) {
			// No exp claim and no ExpiresIn: lifetime is unknown.
			calls.Add(1)
			return &gocloak.JWT{AccessToken: "opaque-token"}, nil //nolint:gosec // test fixture, not a secret
		},
	}
	receiver := newTestReceiver(t, repo)

	first, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.Equal(t, "opaque-token", first)

	_, err = receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.Equal(t, int64(2), calls.Load(), "a token with unknown lifetime must not be cached")
}

// TestClearForcesRefetch verifies that a request started after Clear always
// performs a fresh fetch instead of reading the pre-clear token.
func TestClearForcesRefetch(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{handler: fixedTokenHandler(clock, "subject")}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	first, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	require.Equal(t, int64(1), repo.calls.Load())

	receiver.ClearClientAccessToken()

	second, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)
	assert.NotEqual(t, first, second, "clear must force a new token")
	assert.Equal(t, int64(2), repo.calls.Load())
}

// TestClearDuringInFlightFetchDoesNotServeOldToken verifies that a request
// which was already waiting for a token fetch at Clear time never receives the
// token that was fetched before the clear.
func TestClearDuringInFlightFetchDoesNotServeOldToken(t *testing.T) {
	clock := &testClock{time: time.Now()}
	gate := make(chan struct{})
	repo := &fakeKeycloakRepository{
		handler: func(call int) (*gocloak.JWT, error) {
			if call == 1 {
				<-gate // hold the first fetch open across the Clear call
			}
			return fixedTokenHandler(clock, "subject")(call)
		},
	}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	type result struct {
		token string
		err   error
	}
	results := make(chan result, 2)

	// Initiator starts the fetch.
	go func() {
		token, err := receiver.GetClientAccessToken("client", "secret")
		results <- result{token, err}
	}()
	require.Eventually(t, func() bool { return repo.calls.Load() >= 1 }, time.Second, time.Millisecond)

	// A second caller joins the in-flight fetch.
	go func() {
		token, err := receiver.GetClientAccessToken("client", "secret")
		results <- result{token, err}
	}()
	require.Eventually(t, func() bool {
		receiver.mutex.Lock()
		defer receiver.mutex.Unlock()
		return receiver.inFlight != nil
	}, time.Second, time.Millisecond)

	receiver.ClearClientAccessToken()
	close(gate)

	first := <-results
	second := <-results

	require.NoError(t, first.err)
	require.NoError(t, second.err)

	// Both must have received a post-clear token, never the pre-clear one. The
	// pre-clear token's subject is subject-1 (it was the first real fetch).
	assert.NotEqual(t, "subject-1", accessTokenSubject(t, first.token))
	assert.NotEqual(t, "subject-1", accessTokenSubject(t, second.token))
	assert.Equal(t, first.token, second.token, "callers waiting across a clear must converge on the same fresh token")
	assert.LessOrEqual(t, repo.calls.Load(), int64(3), "a clear during a fetch may need at most one extra fetch")
}

// TestConcurrentCacheHitsStayPerfomant asserts the performance envelope: under
// 200 concurrent cache hits, per-call latency stays within P95 5ms / P99 20ms
// and the number of real Keycloak fetches stays at most 3.
func TestConcurrentCacheHitsStayPerfomant(t *testing.T) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{handler: fixedTokenHandler(clock, "subject")}
	receiver := newTestReceiver(t, repo, withTimeSource(clock.now))

	// Prime the cache so the timed phase is pure cache hits.
	_, err := receiver.GetClientAccessToken("client", "secret")
	require.NoError(t, err)

	const (
		workers        = 200
		callsPerWorker = 100
	)
	samples := workers * callsPerWorker
	latencies := make([]time.Duration, samples)

	var start sync.WaitGroup
	start.Add(1)
	var done sync.WaitGroup
	done.Add(workers)
	for w := 0; w < workers; w++ {
		go func(w int) {
			defer done.Done()
			start.Wait()
			base := w * callsPerWorker
			for i := 0; i < callsPerWorker; i++ {
				begin := time.Now()
				_, err := receiver.GetClientAccessToken("client", "secret")
				latencies[base+i] = time.Since(begin)
				if err != nil {
					return
				}
			}
		}(w)
	}

	start.Done()
	done.Wait()

	assert.LessOrEqual(t, repo.calls.Load(), int64(3),
		"cache-hit stress must not trigger more than 3 real Keycloak fetches")

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(samples*95)/100]
	p99 := latencies[(samples*99)/100]

	t.Logf("cache-hit latency over %d calls: p95=%s p99=%s fetches=%d",
		samples, p95, p99, repo.calls.Load())

	assert.LessOrEqual(t, p95, 5*time.Millisecond, "P95 must not exceed 5ms")
	assert.LessOrEqual(t, p99, 20*time.Millisecond, "P99 must not exceed 20ms")
}

// BenchmarkGetClientAccessToken measures the cache-hit hot path.
func BenchmarkGetClientAccessToken(b *testing.B) {
	clock := &testClock{time: time.Now()}
	repo := &fakeKeycloakRepository{handler: fixedTokenHandler(clock, "subject")}
	receiver := NewKeycloakJWTReceiverCachedInMemory(repo, withTimeSource(clock.now))

	if _, err := receiver.GetClientAccessToken("client", "secret"); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := receiver.GetClientAccessToken("client", "secret"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
