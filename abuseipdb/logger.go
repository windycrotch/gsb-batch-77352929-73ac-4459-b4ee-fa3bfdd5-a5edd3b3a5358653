package abuseipdb

import (
	"context"

	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

var nullLogger = hclog.NewNullLogger()

// logger returns the query logger from the context, falling back to a no-op
// logger when the context did not come from the SDK (e.g. unit tests). The
// SDK's plugin.Logger panics when the context carries no logger; logging a
// retry must never take down a query.
func logger(ctx context.Context) (l hclog.Logger) {
	defer func() {
		if recover() != nil {
			l = nullLogger
		}
	}()
	return plugin.Logger(ctx)
}
