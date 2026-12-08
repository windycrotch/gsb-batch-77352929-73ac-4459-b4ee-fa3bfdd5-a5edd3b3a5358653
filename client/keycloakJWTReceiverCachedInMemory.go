// SPDX-FileCopyrightText: 2024 Greenbone AG
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package client

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Nerzal/gocloak/v14"
	"github.com/golang-jwt/jwt/v5"
)

// DefaultRefreshSafetyWindow is the default amount of remaining validity a
// cached token must have before it is considered usable. Tokens whose remaining
// lifetime is shorter than this window are renewed before they expire so that
// callers never hand an about-to-expire token to a downstream service.
const DefaultRefreshSafetyWindow = 30 * time.Second

// KeycloakJWTReceiverCachedInMemory caches a Keycloak client token in memory and
// renews it before it expires.
//
// The cache is the single source of truth for the token. Concurrent callers
// that miss the cache share a single in-flight fetch, so at most one request to
// Keycloak is issued at any point in time. Each caller waits for that fetch and
// receives the same result instead of triggering one fetch of its own.
type KeycloakJWTReceiverCachedInMemory struct {
	keycloakRepository  IKeycloakRepository
	refreshSafetyWindow time.Duration
	now                 func() time.Time

	mutex sync.RWMutex

	// cachedToken is the cached token and cachedTokenExpiresAt is its expiration
	// time derived from the JWT claims (or ExpiresIn as a fallback).
	// cachedTokenExpirySource tracks which token the expiration time belongs to
	// so a token that was assigned directly (e.g. in tests) is re-evaluated
	// instead of being trusted with a stale expiration time.
	cachedToken             *gocloak.JWT
	cachedTokenExpiresAt    time.Time
	cachedTokenExpirySource *gocloak.JWT

	// generation is incremented whenever the cache is cleared. A fetch captures
	// the generation it started in and only publishes its result if the
	// generation is still current, which guarantees that a token fetched before
	// a Clear call can never be served afterwards.
	generation uint64

	// inFlight is the fetch currently running, if any. It is protected by mutex.
	inFlight *tokenFetch
}

// tokenFetch represents one real token request to Keycloak. Callers that find an
// in-flight fetch wait on done and share its outcome.
type tokenFetch struct {
	generation uint64
	done       chan struct{}
	token      *gocloak.JWT
	err        error
	// served is set when the fetched token was obtained before any intervening
	// Clear call and may therefore be returned to callers sharing the fetch. A
	// token whose lifetime could not be determined is returned to the callers
	// sharing this fetch but is not stored in the cache.
	served bool
}

// KeycloakJWTReceiverOption configures a KeycloakJWTReceiverCachedInMemory.
type KeycloakJWTReceiverOption func(*KeycloakJWTReceiverCachedInMemory)

// WithRefreshSafetyWindow overrides the safety window used to decide whether a
// cached token should be renewed early. Non-positive values are ignored.
func WithRefreshSafetyWindow(window time.Duration) KeycloakJWTReceiverOption {
	return func(k *KeycloakJWTReceiverCachedInMemory) {
		if window > 0 {
			k.refreshSafetyWindow = window
		}
	}
}

// withTimeSource overrides the clock used for expiration checks. It exists for
// tests that need deterministic time handling.
func withTimeSource(now func() time.Time) KeycloakJWTReceiverOption {
	return func(k *KeycloakJWTReceiverCachedInMemory) {
		if now != nil {
			k.now = now
		}
	}
}

func NewKeycloakJWTReceiverCachedInMemory(keycloakRepository IKeycloakRepository, options ...KeycloakJWTReceiverOption) *KeycloakJWTReceiverCachedInMemory {
	receiver := &KeycloakJWTReceiverCachedInMemory{
		keycloakRepository:  keycloakRepository,
		refreshSafetyWindow: DefaultRefreshSafetyWindow,
		now:                 time.Now,
	}

	for _, option := range options {
		option(receiver)
	}

	return receiver
}

// tokenExpiry derives the expiration time of an access token from its exp claim.
// If the token cannot be parsed, the ExpiresIn field reported by Keycloak is used
// as a fallback. referenceTime is the moment the token request was started, so
// the fallback does not overstate the lifetime by the duration of the request.
// A zero time means the token's lifetime cannot be determined.
func tokenExpiry(token *gocloak.JWT, referenceTime time.Time) time.Time {
	if token == nil || token.AccessToken == "" {
		return time.Time{}
	}

	claims := jwt.MapClaims{}
	if _, _, err := jwt.NewParser().ParseUnverified(token.AccessToken, claims); err == nil {
		expiration, err := claims.GetExpirationTime()
		if err == nil && expiration != nil {
			// A token that is not yet valid must not be cached as usable.
			if issuedAt, err := claims.GetIssuedAt(); err == nil && issuedAt != nil && issuedAt.After(referenceTime) {
				return time.Time{}
			}
			if notBefore, err := claims.GetNotBefore(); err == nil && notBefore != nil && notBefore.After(referenceTime) {
				return time.Time{}
			}
			return expiration.Time
		}
	}

	if token.ExpiresIn > 0 {
		return referenceTime.Add(time.Duration(token.ExpiresIn) * time.Second)
	}

	return time.Time{}
}

// isExpiryUsable reports whether the remaining lifetime, relative to now, is
// larger than the configured safety window.
func (k *KeycloakJWTReceiverCachedInMemory) isExpiryUsable(expiresAt, now time.Time) bool {
	if expiresAt.IsZero() {
		return false
	}
	return expiresAt.Sub(now) > k.refreshSafetyWindow
}

// fastCachedToken returns the cached token without taking the write lock. It
// only trusts an expiration time that was computed for the very token that is
// currently cached, so a directly assigned token falls through to the slow
// path where its expiration time is derived.
func (k *KeycloakJWTReceiverCachedInMemory) fastCachedToken() (*gocloak.JWT, bool) {
	k.mutex.RLock()
	defer k.mutex.RUnlock()

	if k.cachedToken == nil || k.cachedTokenExpirySource != k.cachedToken {
		return nil, false
	}
	if !k.isExpiryUsable(k.cachedTokenExpiresAt, k.now()) {
		return nil, false
	}

	return k.cachedToken, true
}

// prepareCachedTokenLocked makes sure the expiration time belongs to the
// currently cached token. It must be called with the write lock held.
func (k *KeycloakJWTReceiverCachedInMemory) prepareCachedTokenLocked(now time.Time) {
	if k.cachedToken == nil {
		k.cachedTokenExpiresAt = time.Time{}
		k.cachedTokenExpirySource = nil
		return
	}
	if k.cachedTokenExpirySource == k.cachedToken {
		return
	}

	k.cachedTokenExpiresAt = tokenExpiry(k.cachedToken, now)
	k.cachedTokenExpirySource = k.cachedToken
}

// cachedTokenValidLocked reports whether the cached token is usable. The write
// lock must be held and prepareCachedTokenLocked must have been called.
func (k *KeycloakJWTReceiverCachedInMemory) cachedTokenValidLocked(now time.Time) bool {
	if k.cachedToken == nil || k.cachedTokenExpirySource != k.cachedToken {
		return false
	}
	return k.isExpiryUsable(k.cachedTokenExpiresAt, now)
}

func (k *KeycloakJWTReceiverCachedInMemory) getClientToken(clientName, clientSecret string) (*gocloak.JWT, error) {
	for {
		// Fast path: a valid cached token is served without taking the write lock.
		if token, ok := k.fastCachedToken(); ok {
			return token, nil
		}

		k.mutex.Lock()
		now := k.now()
		k.prepareCachedTokenLocked(now)
		if k.cachedTokenValidLocked(now) {
			token := k.cachedToken
			k.mutex.Unlock()
			return token, nil
		}

		// Someone else is already talking to Keycloak. Wait for that fetch and
		// share its result instead of issuing another request.
		if fetch := k.inFlight; fetch != nil {
			k.mutex.Unlock()
			<-fetch.done

			// Read the outcome and the generation under one read lock. This makes
			// the read atomic with respect to Clear: a Clear that has completed
			// is observed here as a newer generation, so the pre-clear token can
			// never be handed to a caller that was waiting when it ran.
			k.mutex.RLock()
			stale := fetch.generation != k.generation
			token := fetch.token
			fetchErr := fetch.err
			k.mutex.RUnlock()

			if stale {
				// The fetch happened before a Clear call; it must not be served,
				// so start over with a fetch that happens after the clear.
				continue
			}
			if fetchErr != nil {
				// Propagate the failure to the caller. Failures are never cached,
				// so the next call starts a fresh fetch immediately.
				return nil, fetchErr
			}
			return token, nil
		}

		fetch := &tokenFetch{
			generation: k.generation,
			done:       make(chan struct{}),
		}
		k.inFlight = fetch
		fetchStartedAt := now
		k.mutex.Unlock()

		token, err := k.keycloakRepository.getClientToken(clientName, clientSecret)
		if err == nil && token == nil {
			err = errors.New("keycloak repository returned an empty token")
		}

		k.mutex.Lock()
		if k.inFlight == fetch {
			k.inFlight = nil
		}
		fetch.token = token
		stale := fetch.generation != k.generation
		if err != nil {
			// Failures are not cached: the next caller starts a new fetch
			// immediately, so recovery takes at most one request cycle.
			fetch.err = fmt.Errorf("couldn't fetch JWT access token: %w", err)
		} else if !stale {
			// A freshly fetched token may be returned even when its lifetime
			// cannot be determined, but it is then not cached: subsequent callers
			// fetch again instead of trusting an unknown lifetime.
			fetch.served = true
			if expiresAt := tokenExpiry(token, fetchStartedAt); !expiresAt.IsZero() {
				k.cachedToken = token
				k.cachedTokenExpiresAt = expiresAt
				k.cachedTokenExpirySource = token
			}
		}
		close(fetch.done)
		k.mutex.Unlock()

		if stale {
			// The cache was cleared while this fetch was running. Neither the
			// token nor the error produced before the clear may be handed to the
			// caller that is asking after the clear, so start over.
			continue
		}
		if fetch.err != nil {
			return nil, fetch.err
		}
		return token, nil
	}
}

func (k *KeycloakJWTReceiverCachedInMemory) GetClientAccessToken(clientName, clientSecret string) (string, error) {
	token, err := k.getClientToken(clientName, clientSecret)
	if err != nil {
		return "", err
	}

	return token.AccessToken, nil
}

func (k *KeycloakJWTReceiverCachedInMemory) ClearClientAccessToken() {
	k.mutex.Lock()
	defer k.mutex.Unlock()

	// Bumping the generation invalidates any fetch that is currently running as
	// well as any token cached before this call. Requests that start after this
	// call have to fetch a new token.
	k.generation++
	k.cachedToken = nil
	k.cachedTokenExpiresAt = time.Time{}
	k.cachedTokenExpirySource = nil
}
