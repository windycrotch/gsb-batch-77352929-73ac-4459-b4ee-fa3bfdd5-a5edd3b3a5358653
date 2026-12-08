package abuseipdb

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/pkg/errors"
)

const (
	defaultBaseURL = "https://api.abuseipdb.com/api/v2"
	// maxResponseBodyBytes bounds how much of an upstream body we read, so an
	// oversized response cannot stall a query indefinitely.
	maxResponseBodyBytes = 16 << 20
)

func (c *abuseipdbClient) baseURL() string {
	if c.BaseURL != "" {
		return strings.TrimRight(c.BaseURL, "/")
	}
	return defaultBaseURL
}

func (c *abuseipdbClient) retryPolicy() RetryPolicy {
	return c.Retry.normalised()
}

// Get performs a single logical GET against the upstream API, retrying
// transient failures (HTTP 429, 5xx and transport errors) with exponential
// backoff. The context bounds the whole sequence: once it is cancelled no
// further attempt is made and any in-flight request is aborted.
func (c *abuseipdbClient) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	policy := c.retryPolicy()
	start := time.Now()

	u, err := url.Parse(c.baseURL() + path)
	if err != nil {
		return nil, err
	}
	u.RawQuery = params.Encode()
	target := u.String()

	attempts := 0
	lastStatus := 0
	var lastCause error

	for {
		// Cancellation is checked before every attempt so a cancelled query
		// never emits another upstream request.
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		remaining := policy.MaxDuration - time.Since(start)
		if remaining <= 0 {
			return nil, newRetryExhausted(attempts, lastStatus, lastCause, time.Since(start))
		}

		attempts++
		attemptCtx, cancel := context.WithTimeout(ctx, remaining)

		req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, target, nil)
		if err != nil {
			cancel()
			return nil, err
		}
		req.Header.Add("User-Agent", "Steampipe")
		req.Header.Add("Accept", "application/json")
		req.Header.Add("Key", c.APIKey)

		resp, doErr := c.HTTPClient.Do(req)
		if doErr != nil {
			cancel()
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			lastStatus = 0
			lastCause = doErr
		} else {
			body, readErr := readBody(resp.Body)
			cancel()
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))

			switch {
			case readErr != nil:
				if ctxErr := ctx.Err(); ctxErr != nil {
					return nil, ctxErr
				}
				lastStatus = resp.StatusCode
				lastCause = readErr
			case resp.StatusCode >= 200 && resp.StatusCode < 300:
				if attempts > 1 {
					logger(ctx).Warn("abuseipdb.request",
						"retried_successfully", true,
						"attempts", attempts,
						"path", path,
						"elapsed_ms", time.Since(start).Milliseconds())
				}
				return body, nil

			case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
				// Retryable upstream condition.
				lastStatus = resp.StatusCode
				lastCause = nil

			default:
				// Non-retryable client error. If the body carries the API's
				// structured `errors` payload, return it so the caller can
				// surface those details; otherwise report the status explicitly.
				var probe struct {
					Errors []errorObj `json:"errors"`
				}
				if json.Unmarshal(body, &probe) == nil && len(probe.Errors) > 0 {
					return body, nil
				}
				return nil, &UpstreamStatusError{StatusCode: resp.StatusCode, Body: truncateBody(body, 256)}
			}

			// From here on the attempt failed in a retryable way.
			if attempts >= policy.MaxAttempts {
				return nil, newRetryExhausted(attempts, lastStatus, lastCause, time.Since(start))
			}
			delay := policy.backoff(attempts)
			if retryAfter > delay {
				delay = retryAfter
			}
			// Never wait past the overall budget: if the advised delay does
			// not fit in what remains (recomputed now, after the request),
			// fail now rather than blow through the terminal-state deadline.
			if remaining := policy.MaxDuration - time.Since(start); delay >= remaining {
				return nil, newRetryExhausted(attempts, lastStatus, lastCause, time.Since(start))
			}
			logRetry(ctx, path, attempts, resp.StatusCode, delay)
			if err := sleepWithContext(ctx, delay); err != nil {
				return nil, err
			}
			continue
		}

		// Transport-level failure.
		if attempts >= policy.MaxAttempts {
			return nil, newRetryExhausted(attempts, lastStatus, lastCause, time.Since(start))
		}
		delay := policy.backoff(attempts)
		if remaining := policy.MaxDuration - time.Since(start); delay >= remaining {
			return nil, newRetryExhausted(attempts, lastStatus, lastCause, time.Since(start))
		}
		logRetry(ctx, path, attempts, 0, delay)
		if err := sleepWithContext(ctx, delay); err != nil {
			return nil, err
		}
	}
}

// logRetry records a scheduled retry attempt. Errors are logged at debug level
// to avoid noise in normal operation.
func logRetry(ctx context.Context, path string, attempts, statusCode int, delay time.Duration) {
	fields := []interface{}{
		"attempt", attempts,
		"path", path,
		"delay_ms", delay.Milliseconds(),
	}
	if statusCode > 0 {
		fields = append(fields, "status_code", statusCode)
	}
	logger(ctx).Debug("abuseipdb.request.retry", fields...)
}

func readBody(body io.ReadCloser) ([]byte, error) {
	defer func() { _ = body.Close() }()
	limited := io.LimitReader(body, maxResponseBodyBytes)
	return io.ReadAll(limited)
}

func combineErrors(errs []errorObj) error {
	errStrings := []string{}
	for _, i := range errs {
		errStrings = append(errStrings, fmt.Sprintf("HTTP %d: %s", i.Status, i.Detail))
	}
	return errors.New(strings.Join(errStrings, "\n"))
}

func (c *abuseipdbClient) CheckIP(ctx context.Context, ipAddress string, maxAgeInDays int) (abuseipdbCheckData, error) {
	v := url.Values{}
	v.Set("ipAddress", ipAddress)
	v.Set("maxAgeInDays", fmt.Sprintf("%d", maxAgeInDays))
	v.Set("verbose", "1")
	bytes, err := c.Get(ctx, "/check", v)
	if err != nil {
		return abuseipdbCheckData{}, err
	}
	result := abuseipdbCheckResponse{}
	if err := json.Unmarshal(bytes, &result); err != nil {
		return abuseipdbCheckData{}, fmt.Errorf("%w: %v", ErrParseResponse, err)
	}
	if result.Errors != nil {
		return abuseipdbCheckData{}, combineErrors(result.Errors)
	}
	// Set the max age according to the request, for easier matching in the result row
	result.Data.MaxAgeInDays = &maxAgeInDays
	return result.Data, nil
}

func (c *abuseipdbClient) CheckCidr(ctx context.Context, cidr string, maxAgeInDays int) ([]abuseipdbCheckReportedAddress, error) {
	v := url.Values{}
	v.Set("network", cidr)
	v.Set("maxAgeInDays", fmt.Sprintf("%d", maxAgeInDays))
	bytes, err := c.Get(ctx, "/check-block", v)
	if err != nil {
		return []abuseipdbCheckReportedAddress{}, err
	}
	result := abuseipdbCheckCidrResponse{}
	if err := json.Unmarshal(bytes, &result); err != nil {
		return []abuseipdbCheckReportedAddress{}, fmt.Errorf("%w: %v", ErrParseResponse, err)
	}
	if result.Errors != nil {
		return []abuseipdbCheckReportedAddress{}, combineErrors(result.Errors)
	}
	// Set the max age according to the request, for easier matching in the result row
	return result.Data.ReportedAddress, nil
}

func (c *abuseipdbClient) DenyList(ctx context.Context, confidenceMinimum int, limit *int64) ([]abuseipdbDenyListItem, error) {
	v := url.Values{}
	v.Set("confidenceMinimum", fmt.Sprintf("%d", confidenceMinimum))
	if limit != nil {
		v.Set("limit", fmt.Sprintf("%d", *limit))
	}
	bytes, err := c.Get(ctx, "/blacklist", v)
	if err != nil {
		return []abuseipdbDenyListItem{}, err
	}
	result := abuseipdbDenyListResponse{}
	if err := json.Unmarshal(bytes, &result); err != nil {
		return []abuseipdbDenyListItem{}, fmt.Errorf("%w: %v", ErrParseResponse, err)
	}
	if result.Errors != nil {
		return []abuseipdbDenyListItem{}, combineErrors(result.Errors)
	}
	return result.Data, nil
}
