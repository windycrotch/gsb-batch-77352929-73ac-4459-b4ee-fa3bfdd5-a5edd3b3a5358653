# Health probes and graceful shutdown

Spine reports the application phase through managed HTTP probes and runs a
bounded, ordered shutdown. Rolling updates can rely on the readiness probe:
it returns success only after dependency injection, the HTTP/WS adapters and
the event consumers are all prepared, and it turns unready as soon as shutdown
starts.

## Lifecycle states

The application tracks a single lifecycle state:

| State | Liveness | Readiness | Meaning |
| --- | --- | --- | --- |
| Preparing | 200 | 503 | DI, adapters and consumers are not ready yet. |
| Ready | 200 | 200 | All preparation succeeded; traffic is served. |
| Shutting down | 200 | 503 | A termination signal or `Close` started cleanup. |
| Closed | 503 | 503 | Cleanup finished; the listener is closed. |
| Failed | 503 | 503 | Preparation failed or startup was cancelled. Terminal. |

Preparation failure and startup cancellation are terminal: the probes never
return ready again for that application instance. Probes arriving while
shutdown is in progress get a stable `503` response, not an error or a reset
connection. Once the adapter stops accepting, new requests are answered `503`
at the adapter boundary until the listener closes; after that, connections are
refused, which orchestrators also read as unready.

## Managed probe endpoints

When HTTP is enabled, Spine serves two probe endpoints before any route or
interceptor, so they stay cheap and do not depend on DI:

- `GET /healthz` (liveness) and `GET /readyz` (readiness), `HEAD` included.
- `200 {"status":"ok"}` or `503 {"status":"unavailable"}` with `Cache-Control: no-cache`.
- The paths are independent of `HTTP.GlobalPrefix`.

Configure or disable them per application:

```go
options := boot.Options{
    HTTP: &boot.HTTPOptions{
        Health: boot.HealthOptions{
            // Disabled: true,             // serve no managed probes
            LivenessPath:  "/live",        // default "/healthz"
            ReadinessPath: "/ready",       // default "/readyz"
        },
    },
}
```

Probe paths must be static absolute paths, must differ from each other and
must not collide with an application route, a WebSocket path or the OpenAPI
document. `app.Validate` reports `HEALTH_PATH_INVALID` or
`HEALTH_PATH_CONFLICT` before any network work. Disabling the managed probes
lets the application register its own handlers on those paths.

## Shutdown order and budget

On a termination signal (`EnableGracefulShutdown`) or a cancelled
`RunContext` context, cleanup runs once, in a fixed order:

1. Stop accepting new requests (`StopAccepting`); in-flight requests continue.
2. WebSocket sender and runtime, HTTP adapter shutdown, HTTP listener close.
3. Event consumers and custom transports, in reverse registration order.
4. Shutdown hooks, in registration order, each receiving a context with the
   remaining shutdown deadline.
5. The event publisher gate and the publishers, last.

The whole cleanup is bounded by `ShutdownTimeout` (default 10s). Every step
gets the same deadline. If a step ignores its context and exceeds the
deadline, the remaining steps are still executed, concurrently, with a grace
of one fifth of the timeout, so resources are released even after a timeout
and the total stays within 1.2x the configured timeout. With no in-flight
requests, an idle shutdown returns long before the deadline.

Concurrent `Close` calls, or a signal racing a cancelled context, run the
cleanup exactly once; every caller waits for the same completion and observes
the same result.

## Exit codes

`Run` and `RunContext` return nil for a clean shutdown. When cleanup exceeds
the deadline, they return an error matching `spine.ErrShutdownTimeout` after
resource release has completed, so the process can distinguish a normal stop
from a forced one:

```go
if err := app.Run(options); err != nil {
    if errors.Is(err, spine.ErrShutdownTimeout) {
        os.Exit(2) // shutdown exceeded the configured timeout
    }
    log.Fatal(err) // exit 1: startup or runtime error
}
// exit 0: clean shutdown
```

The demo (`cmd/demo`) and reference (`cmd/reference`) applications use exit
code 2 for a shutdown timeout and 1 for other errors.

## Local verification

Run the lifecycle and probe tests from the repository root. The overlay
runner maps `test/unit` onto the source packages:

```sh
go run ./scripts/test test ./internal/bootstrap -run 'Health|Shutdown|Close|Idle|Readiness|RunContext' -count=1 -v
```

Key checks and where they live (`test/unit/internal/bootstrap/health_test.go`):

- `TestHealthProbesReflectLifecycle`: probes answer 200 only when ready.
- `TestHealthTrackerFailureIsTerminal`: failed preparation never recovers.
- `TestHealthProbesStayUnreadyDuringAndAfterShutdown`: probes during and
  after shutdown return a stable 503, never an error.
- `TestConcurrentCloseRunsCleanupOnce`: 32 concurrent `Close` calls run the
  hooks and publisher cleanup exactly once.
- `TestShutdownHooksRunInRegistrationOrderBeforePublisherClose`: hook order
  and publisher-last cleanup.
- `TestShutdownTimeoutStillReleasesResources`: a hook that ignores its
  context times out, the publisher is still closed and the returned error
  matches `ErrShutdownTimeout`.
- `TestIdleShutdownStaysWithinTimeoutBudget` and
  `TestRunContextProbesAndShutdownBudget`: signal to exit stays within 1.2x
  the shutdown timeout with no in-flight requests.
- `TestReadinessProbeLatencyUnderConcurrency`: 200 concurrent probers for
  1.5s; asserts readiness P95 <= 20ms and P99 <= 50ms and logs the measured
  percentiles.

For a manual smoke test, run any HTTP application and watch the probes:

```sh
curl -i localhost:8080/readyz   # 200 {"status":"ok"} once ready
kill -TERM <pid>
curl -i localhost:8080/readyz   # 503 {"status":"unavailable"} while closing
echo $?                         # 0 clean, 2 on shutdown timeout
```
