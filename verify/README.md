# Hot-reload, snapshot-consistency, and shutdown verification

This directory contains a reproducible local verification harness for the
hot-reload behaviour of `yamldap`:

- a connection always performs an operation against exactly one complete
  directory snapshot;
- a successful hot reload swaps in the new snapshot atomically, and the next
  operation on an existing connection sees the new version;
- a failed hot reload (bad YAML syntax, or an entry outside the base DN) leaves
  the previous complete snapshot serving without dropping connections, and a
  later valid file still switches the server;
- shutdown stops accepting new connections, drains established ones, and exits
  within the grace period plus one second;
- 128 concurrent subtree searches across a hot reload stay within the latency
  budget, and two resident snapshots stay within the memory budget.

## Prerequisites

```bash
pip install ldap3 psutil
cargo build --locked --release
```

`psutil` is optional: without it the memory scenario reports `SKIP`.

## Run

From the repository root:

```bash
python verify/hot_reload_verify.py
```

Useful flags:

```bash
python verify/hot_reload_verify.py --skip latency        # skip the load test
python verify/hot_reload_verify.py --skip latency memory  # only correctness
python verify/hot_reload_verify.py --grace 3             # expected grace seconds
```

The harness starts a real server on a free loopback port, stages the fixtures
from `fixtures/` in a temporary directory, and rewrites that staged copy to
trigger hot reloads. Nothing in the repository is modified.

## What each scenario proves

| Scenario | How it is driven | Budget / assertion |
|---|---|---|
| Startup | bind + subtree search | serves `version=1` |
| Session consistency | search marker, then bind a password, in one session | marker and password agree on the same version |
| Failure fallback | several invalid files in a row | old snapshot keeps serving, connection stays up, later valid file switches |
| Shutdown | idle connection open, request graceful exit | exit within grace + 1s, listener closed |
| Latency | 128 connections, continuous subtree searches, two swaps mid-run | p95 <= 200ms, p99 <= 500ms, max <= 1000ms |
| Memory | one connection pins the old snapshot while the store holds the new one | peak RSS growth vs single-snapshot baseline <= 60% |

## Fixtures

- `directory-v1.yaml`: four entries, `description: version=1`, passwords
  `alice-v1` / `bob-v1`.
- `directory-v2.yaml`: same shape, `description: version=2`, passwords
  `alice-v2` / `bob-v2`.
- `directory-invalid-syntax.yaml`: malformed YAML (unterminated sequence) that
  must be rejected at parse time.
- `directory-outside-base.yaml`: structurally valid YAML whose second entry is
  outside the base DN, rejected at compile time.

## Notes

- Graceful shutdown is requested with SIGTERM on Unix and `Ctrl+Break` on
  Windows, so the harness exercises the same path a process manager would.
- The memory budget is sampled with `psutil` RSS. With structural sharing,
  unchanged entries are not copied between snapshots; only entries that changed
  between versions (here, the ones carrying the rotated password and marker)
  occupy new memory.
