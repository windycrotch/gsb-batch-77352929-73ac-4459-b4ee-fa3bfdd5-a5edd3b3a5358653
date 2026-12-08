package abuseipdb

import "time"

// defaultRetryPolicy is the policy used when a client does not specify one.
// It is deliberately bounded well inside the 8s terminal-state contract so
// that a throttled query always resolves (success or error) in time.
var defaultRetryPolicy = RetryPolicy{
	MaxAttempts:  5,
	InitialDelay: 250 * time.Millisecond,
	MaxDelay:     2 * time.Second,
	MaxDuration:  7 * time.Second,
}

// RetryPolicy controls how the client retries throttled/failed requests.
//
// The zero value is usable and yields the defaults above. A policy can be set
// on the client (mainly useful for tests) to shorten the delays.
type RetryPolicy struct {
	// MaxAttempts is the total number of upstream calls, including the first
	// one. Values <= 0 select the default.
	MaxAttempts int
	// InitialDelay is the wait after the first failed attempt. Values <= 0
	// select the default.
	InitialDelay time.Duration
	// MaxDelay caps the exponential backoff. Values <= 0 select the default.
	MaxDelay time.Duration
	// MaxDuration bounds the whole retry sequence, including request time.
	// Values <= 0 select the default.
	MaxDuration time.Duration
}

func (p RetryPolicy) normalised() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = defaultRetryPolicy.MaxAttempts
	}
	if p.InitialDelay <= 0 {
		p.InitialDelay = defaultRetryPolicy.InitialDelay
	}
	if p.MaxDelay <= 0 {
		p.MaxDelay = defaultRetryPolicy.MaxDelay
	}
	if p.MaxDuration <= 0 {
		p.MaxDuration = defaultRetryPolicy.MaxDuration
	}
	return p
}

// backoff returns the delay to wait after the given (1-based) failed attempt.
// The delay doubles each attempt up to MaxDelay.
func (p RetryPolicy) backoff(attempt int) time.Duration {
	delay := p.InitialDelay
	for i := 1; i < attempt; i++ {
		if delay >= p.MaxDelay {
			return p.MaxDelay
		}
		delay *= 2
	}
	if delay > p.MaxDelay {
		delay = p.MaxDelay
	}
	return delay
}
