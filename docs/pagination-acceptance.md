# Pagination acceptance harness

The four paginated tables (`digitalocean_droplet`, `digitalocean_database`,
`digitalocean_kubernetes_cluster`, `digitalocean_load_balancer`) are served by
`digitalocean/pagination.go`. That engine is exercised two ways, both of which
run without a DigitalOcean account:

```sh
make test        # engine unit tests, no network
make acceptance  # end-to-end harness against a simulated upstream
```

Both commands are repeatable and print the measured timings and memory numbers
(the acceptance run logs them with `-v`).

## Unit tests (`pagination_test.go`)

Deterministic, sub-second checks of the engine contract:

- pages are requested in order, exactly once, with no duplicate rows;
- an upstream that returns overlapping items on consecutive pages is de-duplicated;
- 429 and 5xx responses are retried (exponential backoff) and a recovered page
  yields the full result;
- when the retry budget (3 retries after the first attempt) is exhausted the
  query fails with an explicit error and streams nothing from the failed page;
- 4xx responses outside 429 are not retried;
- an empty page ends the walk even when a next page is advertised;
- a missing `next` link ends the walk;
- an upstream that ignores the cursor (same items every page) is detected and
  the walk ends after a bounded number of pages;
- the hard page cap produces an explicit error rather than endless paging;
- a satisfied `LIMIT` stops paging before the next upstream request;
- cancellation stops the walk, and cancellation during a backoff retry issues
  no further upstream request.

## Acceptance harness (`acceptance_test.go`)

`acceptance_mock_test.go` starts an in-process `httptest` server that models the
`/v2/droplets`, `/v2/databases`, `/v2/kubernetes/clusters` and
`/v2/load_balancers` list endpoints: 50 pages × 20 items, 20 ms per page, plus
scripted failures. `DIGITALOCEAN_API_URL` (read by `connect`) redirects the
plugin's godo client at that server, so the tests drive the real plugin server
(`plugin.Server` → `Execute`) and drain every streamed row.

Measured against the task budgets:

| Test | Budget | Measured (this machine) |
| --- | --- | --- |
| `TestAcceptanceCompleteListP95` — 50 pages × 20 ms, all four tables (10 measured rounds after a warm-up) | P95 ≤ 3 s | ≈ 1.1–1.3 s |
| `TestAcceptanceRateLimitRetriesP95` — three pages return 429 twice before succeeding (10 measured rounds) | P95 ≤ 6 s | ≈ 1.2 s |
| `TestAcceptanceConcurrentMemoryDelta` — 8 concurrent queries, resident delta | ≤ 64 MB | ≈ 14–15 MB |
| `TestAcceptanceCancellationStopsUpstream` — no request > 200 ms after cancel | 0 requests | 0 |
| `TestAcceptanceCancellationDoesNotAffectOtherQueries` — 1 cancelled, 7 complete | all complete | all complete |
| `TestAcceptanceRetriesExhaustedReturnsError` — page 10 always 503 | explicit error | explicit error, 4 attempts |

Timings are wall-clock and depend on the machine; the budget asserts are the
contract. The percentile is interpolated over 10 measured rounds (a warm-up
round is discarded) so a single scheduler hiccup does not define P95 — one
observed outlier of several seconds on a busy shared machine is absorbed rather
than failing the run. `TestAcceptanceCancellationStopsUpstream` also asserts that the
streamed row count stops growing and that the cancelled walk never reaches all
200 simulated pages.

The memory test reads the process working set (Windows
`K32GetProcessMemoryInfo`, Linux `/proc/self/statm`), so it is skipped only if
the platform cannot report resident memory. Peak is sampled every 10 ms while
eight queries run concurrently; the measurement is the peak minus a
post-warm-up baseline.
