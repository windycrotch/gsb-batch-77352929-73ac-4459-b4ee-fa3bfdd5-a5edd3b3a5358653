package jira

import (
	"context"
	"strings"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

func isNotFoundError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "404")
}

func isBadRequestError(err error) bool {
	return err != nil && strings.Contains(err.Error(), "400")
}

// shouldRetryError is the plugin-wide retry predicate. Rate limiting for the
// paginated list tables is now handled inside those list functions (with a
// per-query retry budget), so this predicate only needs to describe the
// remaining SDK-level cases.
func shouldRetryError(retryErrors []string) plugin.ErrorPredicateWithContext {
	return func(ctx context.Context, d *plugin.QueryData, h *plugin.HydrateData, err error) bool {
		if err == nil {
			return false
		}
		// Status 429 is encoded as "Too Many Requests" on go-jira responses
		// and as the bare code on some proxies.
		if strings.Contains(err.Error(), "429") || strings.Contains(err.Error(), "Too Many Requests") {
			plugin.Logger(ctx).Debug("jira_errors.shouldRetryError", "rate_limit_error", err)
			return true
		}
		return false
	}
}
