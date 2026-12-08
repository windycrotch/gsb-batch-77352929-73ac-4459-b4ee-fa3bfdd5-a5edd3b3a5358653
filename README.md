# Loop

## Installation

#### MacOS / Linux

[Homebrew](https://brew.sh)

```
brew install --cask adrianliechti/tap/loop
```

#### Windows

[Scoop](https://scoop.sh)

```shell
scoop bucket add adrianliechti https://github.com/adrianliechti/scoop-bucket
scoop install adrianliechti/loop
```

## Refresh reconciliation and local acceptance

`pkg/forward` keeps the hostnames derived from Ingress, Gateway and HTTPRoute
objects mapped to running port-forward tunnels. A single tunnel failure no
longer fails the whole refresh: healthy targets are still published, failed
addresses stay out of the hosts section and are retried on every later
refresh. Descriptor changes stop the old tunnel and release its loopback alias
before the replacement is established; concurrent refresh requests in one
cycle coalesce; cancellation and `Close` tear down every tunnel, hosts entry
and alias idempotently.

The behavior is verified without a cluster, real hosts file or administrator
rights by a fake-client acceptance harness in `pkg/refreshlab`:

```shell
# Full reproducible sample: 200 targets, 20% persistent failures,
# multi-round retry accounting, P95 < 2s/round, cleanup < 1s.
scripts/refresh-acceptance.sh

# Or directly:
go test ./pkg/refreshlab/... -v -run TestAcceptance200
go run ./cmd/refresh-acceptance
```

The command prints per-round metrics (success ratio, per-target retry counts,
alias residue, P95 and cleanup latency) and exits non-zero if a criterion is
missed. Individual semantics are covered by `go test ./pkg/forward/...`.
