# socksserver

> **Disclaimer.** This project is intended only for network protocol research, connectivity testing, and diagnostics in environments you are authorized to operate. Do not use it in any way that violates local laws or regulations, bypasses billing systems, or accesses networks without authorization. The authors accept no liability for misuse.

[<img src="https://img.shields.io/github/license/esrrhs/socksserver">](https://github.com/esrrhs/socksserver)
[<img src="https://img.shields.io/github/languages/top/esrrhs/socksserver">](https://github.com/esrrhs/socksserver)
[<img src="https://img.shields.io/github/v/release/esrrhs/socksserver">](https://github.com/esrrhs/socksserver/releases)
[<img src="https://img.shields.io/github/downloads/esrrhs/socksserver/total">](https://github.com/esrrhs/socksserver/releases)
[<img src="https://img.shields.io/docker/pulls/esrrhs/socksserver">](https://hub.docker.com/repository/docker/esrrhs/socksserver)
[<img src="https://img.shields.io/github/actions/workflow/status/esrrhs/socksserver/go.yml?branch=master">](https://github.com/esrrhs/socksserver/actions)

A lightweight, high-performance SOCKS5 proxy server with authentication and graceful shutdown support.

## Features

- **Lightweight & High Performance**: Powered by Go standard networking with zero-copy stream splicing.
- **Authentication**: Supports both unauthenticated mode and RFC 1929 username/password authentication.
- **Robust & Resilient**: Dial timeout protection and automatic connection resource reclamation to avoid leaks.
- **Observable Graceful Drain**: On `SIGINT`/`SIGTERM` the listener closes immediately (new connections are refused at the TCP layer), pre-authentication connections are torn down without counting as sessions, and authenticated sessions are tracked independently and allowed to finish within a bounded drain budget. Survivors are force-closed with the count logged; a second signal force-closes immediately. The process always exits inside the budget and the listen port is released for immediate restart.
- **Cross-Platform Packaging**: One-command cross-compilation for major OSes and architectures (Linux, macOS, Windows, ARM, etc.).
- **Minimal Docker Image**: Multi-stage Alpine build resulting in a compact ~25 MB image.

## Quick Start

### Local Execution

Without authentication:
```bash
./socksserver -l :4455
```

With username and password authentication:
```bash
./socksserver -l :1080 -u myuser -p mypassword
```

### Docker

```bash
docker run --name socksserver -d --privileged --network host --restart=always esrrhs/socksserver ./socksserver -u yourusername -p yourpassword -l :1080
```

Or pass arguments directly:
```bash
docker run --name socksserver -d --net=host --restart=always esrrhs/socksserver -u yourusername -p yourpassword -l :1080
```

## Command Line Options

| Flag | Default | Description |
| :--- | :--- | :--- |
| `-l` | (Required) | Listen address and port, e.g. `:1080` or `0.0.0.0:1080` |
| `-u` | `""` | Username for authentication (empty for no auth) |
| `-p` | `""` | Password for authentication |
| `-loglevel` | `info` | Log level (`debug`, `info`, `warn`, `error`) |
| `-drain-timeout` | `3s` | Maximum time to wait for authenticated sessions to finish naturally after a stop signal before force-closing them (alias `-drain`). Signal-to-exit stays within `drain-timeout` plus a short reclamation grace, well inside the 5s rolling-release budget. |
| `-nolog` | `0` | Disable log file output (`1` to disable writing to log files) |
| `-noprint` | `0` | Disable stdout printing (`1` to disable printing to stdout) |
| `-v` | `false` | Show version and build date |

## Graceful Shutdown / Drain Contract

Stop signals (`SIGINT`, `SIGTERM`; on Windows `CTRL_C`/`CTRL_BREAK` map to the
same handler) start a bounded, observable drain implemented in
[`internal/sockd`](internal/sockd/server.go):

1. **Stop accepting** — the listening socket is closed immediately, so new
   TCP connections are refused/reset by the kernel instead of hanging.
2. **Pre-auth connections** (handshake/auth/CONNECT not completed) are tracked
   separately as `pending`, closed at once and never counted as active
   sessions; they cannot delay exit.
3. **Authenticated sessions** are registered only after successful auth and a
   successful target dial + CONNECT reply. They keep forwarding traffic during
   the drain and end naturally when their byte streams close.
4. **Budget expiry** — sessions still open after `-drain-timeout` are
   force-closed; the number is recorded in the warning log
   (`force_closed_sessions=N`) and in `Server.Stats().ForcedClosed`. Clients
   observe a real connection close rather than an indefinite wait.
5. **Convergence** — every serving goroutine is waited on (bounded grace), the
   listener and all client/target sockets are released, and the process exits;
   the same `host:port` can be bound again immediately. A second stop signal
   triggers an immediate `CloseNow` hard stop.

Key log tokens for operators and automated probes:

- `drain started: active_sessions=N pending_closed=M drain_timeout=...`
- `drain progress: remaining_sessions=K elapsed=... budget=...` (every 500ms)
- `drain completed naturally: sessions=N elapsed=...`
- `drain budget ... exhausted: force-closed N active authenticated sessions (force_closed_sessions=N ...)`
- `shutdown finished: elapsed=... stats={accepted=... auth_failed=... dial_failed=... completed=... forced_closed=... active=0 pending=0}`

The in-package test suite (`internal/sockd/server_test.go`) covers the 200
session / 5s budget, forced-close counting and client-visible close,
drain-time rejection, pending-handshake non-blocking, auth/dial failure cleanup,
immediate port reuse, idempotent shutdown and P95 latency. The repository also
vendors its dependencies (`vendor/`) so `go test ./...` works offline.

## Build & Test

A handy `Makefile` is provided for standard workflows:

```bash
# Build binary
make build

# Run tests and race detector
make test
make race

# Build Docker image
make docker

# Cross-platform packaging
make pack-fast   # Quickly pack major platforms (linux/darwin/windows, amd64/arm64)
make pack        # Pack all supported architectures
```
