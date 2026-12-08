package abuseipdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Sentinel errors returned by the AbuseIPDB client. They let callers (and
// users reading query errors) tell transient upstream problems apart from a
// malformed response.
var (
	// ErrRetryExhausted is returned when the upstream kept returning 429/5xx (or
	// transient transport errors) and the retry budget ran out.
	ErrRetryExhausted = errors.New("abuseipdb: upstream retries exhausted")
	// ErrParseResponse is returned when the upstream answered successfully but
	// the body could not be decoded. It is deliberately distinct from
	// ErrRetryExhausted: a parse failure is not retried.
	ErrParseResponse = errors.New("abuseipdb: failed to parse upstream response")
)

// RetryExhaustedError is the terminal error returned when the retry budget is
// spent. Use errors.Is(err, ErrRetryExhausted) to detect it.
type RetryExhaustedError struct {
	// Attempts is the number of upstream calls that were made.
	Attempts int
	// StatusCode is the last HTTP status seen, or 0 for transport errors.
	StatusCode int
	// Elapsed is the total time spent on the logical request.
	Elapsed time.Duration
	// Cause is the underlying transport error, if any.
	Cause error
}

func (e *RetryExhaustedError) Error() string {
	var b strings.Builder
	b.WriteString("abuseipdb: ")
	switch {
	case e.StatusCode == http.StatusTooManyRequests:
		b.WriteString("upstream rate limited (HTTP 429)")
	case e.StatusCode >= 500:
		fmt.Fprintf(&b, "upstream server error (HTTP %d)", e.StatusCode)
	case e.StatusCode > 0:
		fmt.Fprintf(&b, "upstream returned HTTP %d", e.StatusCode)
	default:
		b.WriteString("upstream request failed")
	}
	fmt.Fprintf(&b, ": retries exhausted after %d attempt(s)", e.Attempts)
	if e.Elapsed > 0 {
		fmt.Fprintf(&b, " in %s", e.Elapsed.Round(time.Millisecond))
	}
	if e.Cause != nil {
		fmt.Fprintf(&b, ": %v", e.Cause)
	}
	return b.String()
}

func (e *RetryExhaustedError) Unwrap() error { return e.Cause }

// Is reports membership in ErrRetryExhausted in addition to the wrapped cause.
func (e *RetryExhaustedError) Is(target error) bool {
	if target == ErrRetryExhausted {
		return true
	}
	return e.Cause != nil && errors.Is(e.Cause, target)
}

// UpstreamStatusError reports a non-retryable HTTP status (for example 401 or
// 404) whose body was not a decodable API error payload.
type UpstreamStatusError struct {
	StatusCode int
	Body       string
}

func (e *UpstreamStatusError) Error() string {
	if e.Body == "" {
		return fmt.Sprintf("abuseipdb: upstream returned HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("abuseipdb: upstream returned HTTP %d: %s", e.StatusCode, e.Body)
}

func newRetryExhausted(attempts, statusCode int, cause error, elapsed time.Duration) error {
	return &RetryExhaustedError{
		Attempts:   attempts,
		StatusCode: statusCode,
		Elapsed:    elapsed,
		Cause:      cause,
	}
}

// parseRetryAfter interprets the Retry-After header (seconds or HTTP date).
func parseRetryAfter(value string) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		if seconds <= 0 {
			return 0
		}
		return time.Duration(seconds) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil {
		if d := time.Until(when); d > 0 {
			return d
		}
	}
	return 0
}

// sleepWithContext waits for the given duration or until the context is done.
// It makes retries stop immediately on cancellation/timeout.
func sleepWithContext(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func truncateBody(body []byte, max int) string {
	trimmed := strings.TrimSpace(string(body))
	if len(trimmed) <= max {
		return trimmed
	}
	return trimmed[:max] + "..."
}
