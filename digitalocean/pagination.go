package digitalocean

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/digitalocean/godo"
	"github.com/hashicorp/go-hclog"

	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

// Pagination hardening for the list calls that walk a page-numbered upstream
// (droplets, databases, kubernetes clusters and load balancers).
//
// The engine guarantees:
//   - transient upstream failures (HTTP 429 and 5xx) are retried with
//     exponential backoff, at most maxPageRetries retries per page;
//   - when retries are exhausted the call fails with an explicit error instead
//     of silently returning a partial result;
//   - cancellation is observed between items, between pages and while waiting
//     for a backoff, and no new upstream request is issued after cancellation;
//   - the cursor always advances by exactly one page, items are de-duplicated
//     by resource id and the walk is bounded by a hard page cap;
//   - an empty page or a missing "next" marker ends the walk instead of looping
//     forever, and an upstream that ignores the cursor is detected.

const (
	// defaultPageSize is the page size requested from the DigitalOcean API.
	defaultPageSize = 100
	// maxPageRetries is the number of retries after the first attempt of a
	// single page. The page is therefore requested at most 1+maxPageRetries
	// times.
	maxPageRetries = 3
	// initialRetryDelay is the first backoff interval; it doubles per retry.
	initialRetryDelay = 25 * time.Millisecond
	// maxRetryDelay caps a single backoff interval.
	maxRetryDelay = time.Second
	// maxListPages is a hard safety bound on the number of pages a single list
	// query may request. It protects against an upstream that keeps advertising
	// a next page forever.
	maxListPages = 1000
	// noProgressPageLimit ends a walk after this many consecutive pages that
	// contained only items already seen, i.e. an upstream that ignores the page
	// cursor. A single repeated page does not stop the walk.
	noProgressPageLimit = 3
	// maxDedupeEntries bounds the per-query de-duplication set. At 100 items per
	// page this covers 500 pages; beyond it de-duplication stops being applied
	// (and is logged) so that a very large account cannot grow the set without
	// bound. This keeps the per-query memory footprint small.
	maxDedupeEntries = 50000
)

// errPaginationCancelled is an internal sentinel: the caller's context was
// cancelled. paginate translates it into a clean nil return, matching how
// Steampipe treats a cancelled query (cancellation is not an error).
var errPaginationCancelled = errors.New("digitalocean: pagination cancelled")

// fetchPageFunc fetches a single page. links carries the upstream pagination
// metadata (nil when the upstream does not return any).
type fetchPageFunc[T any] func(ctx context.Context, page, perPage int) (items []T, links *godo.Links, err error)

// paginateConfig describes one paginated list call.
type paginateConfig[T any] struct {
	tableName string
	fetch     fetchPageFunc[T]
	// itemKey returns a stable identifier used to de-duplicate rows across
	// pages. Returning "" disables de-duplication for that item.
	itemKey func(item T) string
	// stop reports whether no more rows are needed (a LIMIT has been satisfied
	// or the query was cancelled). When set it is checked before every request
	// and after every streamed item, so a LIMIT query stops paging early.
	stop     func(context.Context) bool
	perPage  int
	maxPages int
}

// paginate walks the upstream page by page, streaming each new item through
// stream. It returns nil when the walk completed or the context was cancelled,
// and an explicit error when the upstream failed or the pagination did not
// converge.
func paginate[T any](ctx context.Context, stream func(context.Context, T), cfg paginateConfig[T]) error {
	perPage := cfg.perPage
	if perPage <= 0 {
		perPage = defaultPageSize
	}
	maxPages := cfg.maxPages
	if maxPages <= 0 {
		maxPages = maxListPages
	}

	var seen map[string]struct{}
	if cfg.itemKey != nil {
		seen = make(map[string]struct{}, 128)
	}
	// dedupeEnabled goes false once the set reaches maxDedupeEntries; the walk
	// continues but stops tracking ids so memory stays bounded.
	dedupeEnabled := seen != nil
	dedupeCapWarned := false

	page := 1
	noProgressPages := 0

	for fetchedPages := 0; fetchedPages < maxPages; fetchedPages++ {
		if ctx.Err() != nil || stopped(cfg, ctx) {
			return nil
		}

		items, links, err := fetchPageWithRetry(ctx, cfg, page, perPage)
		if err != nil {
			if errors.Is(err, errPaginationCancelled) {
				return nil
			}
			return err
		}

		newItems := 0
		for _, item := range items {
			if ctx.Err() != nil || stopped(cfg, ctx) {
				return nil
			}
			if dedupeEnabled {
				if key := cfg.itemKey(item); key != "" {
					if _, duplicate := seen[key]; duplicate {
						continue
					}
					if len(seen) >= maxDedupeEntries {
						dedupeEnabled = false
						if !dedupeCapWarned {
							paginationLogger(ctx).Warn("pagination: de-duplication set reached its cap, duplicate detection disabled for the rest of this list walk",
								"table", cfg.tableName, "page", page, "cap", maxDedupeEntries)
							dedupeCapWarned = true
						}
					} else {
						seen[key] = struct{}{}
					}
				}
			}
			stream(ctx, item)
			newItems++
			if ctx.Err() != nil || stopped(cfg, ctx) {
				return nil
			}
		}

		// An empty page is a definitive end-of-data signal even when the
		// upstream still advertises a next page.
		if len(items) == 0 {
			paginationLogger(ctx).Debug("pagination: empty page, ending list walk",
				"table", cfg.tableName, "page", page)
			return nil
		}

		if seen != nil {
			if newItems == 0 {
				noProgressPages++
			} else {
				noProgressPages = 0
			}
			if dedupeEnabled && noProgressPages >= noProgressPageLimit {
				paginationLogger(ctx).Warn("pagination: upstream returned only duplicate items for several consecutive pages, ending list walk",
					"table", cfg.tableName, "page", page)
				return nil
			}
		}

		if !hasNextPage(links) {
			return nil
		}
		// The cursor is derived from the page we requested, so it always
		// advances by exactly one. Parsing upstream "prev" links is not
		// required and cannot make the cursor repeat or go backwards.
		page++
	}

	return fmt.Errorf("digitalocean: %s list query aborted after %d pages: pagination did not converge", cfg.tableName, maxPages)
}

// fetchPageWithRetry requests one page, retrying 429/5xx responses with
// exponential backoff. Cancellation is checked before every attempt and while
// waiting for a backoff, so no new request is issued after the context is done.
func fetchPageWithRetry[T any](ctx context.Context, cfg paginateConfig[T], page, perPage int) ([]T, *godo.Links, error) {
	for attempt := 0; attempt <= maxPageRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, nil, errPaginationCancelled
		}

		items, links, err := cfg.fetch(ctx, page, perPage)
		if err == nil {
			return items, links, nil
		}
		if ctx.Err() != nil {
			return nil, nil, errPaginationCancelled
		}

		status, retryable := retryableStatus(err)
		if !retryable {
			return nil, nil, err
		}
		if attempt == maxPageRetries {
			if status == 0 {
				return nil, nil, fmt.Errorf(
					"digitalocean: %s list page %d failed after %d attempts: %w",
					cfg.tableName, page, attempt+1, err)
			}
			return nil, nil, fmt.Errorf(
				"digitalocean: %s list page %d failed after %d attempts (last status %d): %w",
				cfg.tableName, page, attempt+1, status, err)
		}

		delay := retryDelay(attempt)
		paginationLogger(ctx).Debug("pagination: retrying page after transient upstream error",
			"table", cfg.tableName, "page", page, "attempt", attempt+1, "status", status, "delay_ms", delay.Milliseconds())
		if !waitForRetry(ctx, delay) {
			return nil, nil, errPaginationCancelled
		}
	}

	// Unreachable: the loop either returns a result, a non-retryable error or
	// the explicit retry-exhausted error above.
	return nil, nil, fmt.Errorf("digitalocean: %s list page %d failed after %d attempts", cfg.tableName, page, maxPageRetries+1)
}

// retryableStatus reports whether err represents an HTTP 429 or 5xx response
// that should be retried, together with the observed status code.
func retryableStatus(err error) (int, bool) {
	var apiErr *godo.ErrorResponse
	if errors.As(err, &apiErr) && apiErr.Response != nil {
		status := apiErr.Response.StatusCode
		if status == http.StatusTooManyRequests || (status >= 500 && status <= 599) {
			return status, true
		}
		return status, false
	}
	// godo wraps a transport failure in a *url.Error; retry those as well since
	// they are transient by nature. A cancelled context is handled separately
	// before this function is called.
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return 0, true
	}
	return 0, false
}

func retryDelay(attempt int) time.Duration {
	delay := initialRetryDelay
	for i := 0; i < attempt; i++ {
		delay *= 2
		if delay >= maxRetryDelay {
			return maxRetryDelay
		}
	}
	if delay > maxRetryDelay {
		delay = maxRetryDelay
	}
	return delay
}

// waitForRetry sleeps for delay but returns immediately, reporting false, when
// the context is cancelled.
func waitForRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// hasNextPage interprets the upstream pagination links. A missing "next" link
// is the end-of-data signal (the same rule godo's Links.IsLastPage uses). When
// "next" is absent the walk ends even if other links are present, which keeps
// the walk finite when the upstream omits end markers.
func hasNextPage(links *godo.Links) bool {
	if links == nil || links.Pages == nil {
		return false
	}
	return links.Pages.Next != ""
}

// streamItem adapts QueryData.StreamListItem (a variadic interface{} function)
// to the typed stream callback used by paginate.
func streamItem[T any](d *plugin.QueryData) func(context.Context, T) {
	return func(ctx context.Context, item T) {
		d.StreamListItem(ctx, item)
	}
}

func stopped[T any](cfg paginateConfig[T], ctx context.Context) bool {
	return cfg.stop != nil && cfg.stop(ctx)
}

// rowsSatisfied reports whether the query has already streamed every row it
// needs (a LIMIT is satisfied) or was cancelled, in which case paging must
// stop issuing upstream requests.
func rowsSatisfied(d *plugin.QueryData) func(context.Context) bool {
	return func(ctx context.Context) bool {
		return ctx.Err() != nil || d.RowsRemaining(ctx) <= 0
	}
}

// paginationLogger returns the plugin logger when the context carries one and
// a no-op logger otherwise (unit tests call the engine with a bare context).
func paginationLogger(ctx context.Context) hclog.Logger {
	if ctx.Value(context_key.Logger) == nil {
		return hclog.NewNullLogger()
	}
	return plugin.Logger(ctx)
}

//// Shared page fetchers for the paginated tables.

func fetchDropletPage(conn *godo.Client) fetchPageFunc[godo.Droplet] {
	return func(ctx context.Context, page, perPage int) ([]godo.Droplet, *godo.Links, error) {
		items, resp, err := conn.Droplets.List(ctx, &godo.ListOptions{Page: page, PerPage: perPage})
		var links *godo.Links
		if resp != nil {
			links = resp.Links
		}
		return items, links, err
	}
}

func fetchDatabasePage(conn *godo.Client) fetchPageFunc[godo.Database] {
	return func(ctx context.Context, page, perPage int) ([]godo.Database, *godo.Links, error) {
		// godo's Databases.List does not decode the pagination links that the
		// API returns in the response body (databasesRoot only models the
		// "databases" key), which is why the table previously stopped after the
		// first page. Issue the request directly so links are available.
		path := fmt.Sprintf("/v2/databases?page=%d&per_page=%d", page, perPage)
		req, err := conn.NewRequest(ctx, http.MethodGet, path, nil)
		if err != nil {
			return nil, nil, err
		}
		root := new(databasesPageRoot)
		if _, err := conn.Do(ctx, req, root); err != nil {
			return nil, nil, err
		}
		return root.Databases, root.Links, nil
	}
}

type databasesPageRoot struct {
	Databases []godo.Database `json:"databases"`
	Links     *godo.Links     `json:"links"`
}

func fetchKubernetesClusterPage(conn *godo.Client) fetchPageFunc[*godo.KubernetesCluster] {
	return func(ctx context.Context, page, perPage int) ([]*godo.KubernetesCluster, *godo.Links, error) {
		items, resp, err := conn.Kubernetes.List(ctx, &godo.ListOptions{Page: page, PerPage: perPage})
		var links *godo.Links
		if resp != nil {
			links = resp.Links
		}
		return items, links, err
	}
}

func fetchLoadBalancerPage(conn *godo.Client) fetchPageFunc[godo.LoadBalancer] {
	return func(ctx context.Context, page, perPage int) ([]godo.LoadBalancer, *godo.Links, error) {
		items, resp, err := conn.LoadBalancers.List(ctx, &godo.ListOptions{Page: page, PerPage: perPage})
		var links *godo.Links
		if resp != nil {
			links = resp.Links
		}
		return items, links, err
	}
}
