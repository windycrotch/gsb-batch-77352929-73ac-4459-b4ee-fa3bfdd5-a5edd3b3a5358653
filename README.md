# swift
Swift is an easy to use, fast, distributed, supporting multi process  multi process game server framework written by Golang.  

# warning
**This framework is under development, so please don't try it at the moment.**


# how to use
````
import (
	"github.com/pengzj/swift"
	"./app/servers/connector/handler"
)

func main()  {
	app := swift.CreateApp()
	app.SetConfigPath("/Users/francis.peng/Work/PfsGame/config")
	app.SetLogPath("/Users/francis.peng/Project/logs/pfs")

	app.HandleFunc("user.login", handler.UserLogin)
	app.RegisterHandler("onChat")

	app.Run()
}

````

# server config directory
**include files**:  
|-- master.json  
|-- servers.json  
|-- secret.key 

master.json
```
{
  "id": "master-server-1",
  "host": "127.0.0.1",
  "port": "3015"
}
```
servers.json  
````
[
  {"type": "connector", "id": "connector-server-1","clientHost": "127.0.0.1", "clientPort": "3301", "host": "127.0.0.1", "port": "3401", "frontend": true, "connType": "tcp"},
  {"type": "connector", "id": "connector-server-2","clientHost": "127.0.0.1", "clientPort": "3302", "host": "127.0.0.1", "port": "3402", "frontend": true, "connType": "tcp"},
  {"type": "rank", "id": "rank-server-1","host": "127.0.0.1", "port": "3403", "frontend": false}
]
````
secret.key
````
asdfkksad$sadfk
````

# to do list
 
data  async  to db  **in progress**  
optimize internal interface  
manage tool  
service    
test case  
benchmark 

# session lifecycle

Every connection is represented by a `hub.Session` whose state only moves
forward:

```
NEW ──handshake──▶ HANDSHAKED ──kick/timeout/peer-close/shutdown──▶ CLOSED
 └──────────────────────────────▶ CLOSED   (dropped before handshake)
```

Guarantees:

- **Handshake gate.** A connection must complete the handshake
  (`TYPE_HANDSHAKE` → `TYPE_HANDSHAKE_ACK`) before any business packet is
  processed. Requests arriving first, or on a kicked/closed session, are
  rejected with an identifiable `TYPE_ERROR` (0x09) packet carrying the
  original request id and a JSON body (`code` 401 = no handshake,
  403 = session closed).
- **Single close.** `Session.Close` is backed by `sync.Once`. Whether the
  read pump, write pump, a kick timer or shutdown triggers it, the transport
  is closed and the online slot released exactly once. The outbound channel
  is never closed; writers select on the session's `done` channel, so a
  send-on-closed-channel panic is impossible.
- **No writes after close.** `Write` on a closed/full queue returns
  `ErrSessionClosed` instead of blocking or panicking. A saturated queue
  tears the slow session down cleanly.
- **Authoritative online list.** Registration/removal happen under the hub
  lock and are paired 1:1 with the lifecycle, so `Hub.Size()` always equals
  the number of live connections.

## shutdown

On `SIGINT`/`SIGTERM` (or `Application.Shutdown`):

1. the listener stops accepting new connections (in-flight accepts during
   shutdown are refused),
2. every online session is closed and the hub waits for the list to empty,
   bounded by `hub.DrainTimeout` (**2 s**),
3. the internal RPC server stops.

`Application.ShutdownBudget` (**3 s**) hard-caps the whole sequence. Queued
but unsent messages may be dropped; nothing panics or writes to a closed
channel.

## local acceptance

Everything runs over loopback — no external network or real client:

```bash
./scripts/acceptance.sh
```

It runs the race-enabled test suite plus three self-contained programs:

| program | verifies |
| --- | --- |
| `cmd/loadtest` | 200 connections × 20 req/s: P95/P99 latency, zero online-count drift, drain timing |
| `cmd/lifecycledemo` | handshake gate, `TYPE_ERROR` rejection, kick → single close |
| `cmd/shutdowndemo` | 100 sessions drained within 2 s and every socket closed |

Observed on this machine: request P95 ≈ 0.5–1 ms, P99 ≈ 3–5 ms (limits
50 ms / 120 ms), steady-state online drift 0, drain ≈ 5–12 ms.

