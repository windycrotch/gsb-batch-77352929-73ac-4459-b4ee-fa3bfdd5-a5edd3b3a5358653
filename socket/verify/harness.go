package verify

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"runtime"
	"time"

	"github.com/kwa0x2/swiftchat-backend/socket/adapter"
	"github.com/kwa0x2/swiftchat-backend/socket/gateway"
	"github.com/kwa0x2/swiftchat-backend/socket/presence"
	"github.com/zishang520/socket.io/socket"
)

// Server is a fully wired verification instance: the REAL Socket.IO server,
// the REAL adapter and gateway, the REAL presence registry, and in-memory
// implementations of the service interfaces. It is used both by `go test`
// probes (in-process, random port) and by cmd/verifyserver (standalone binary
// for the Node/scripted load generator).
type Server struct {
	Socket   *socket.Server
	HTTP     *http.Server
	Listener net.Listener
	URL      string

	Store    *MemoryMessageService
	Presence *presence.Registry
	Adapter  adapter.ISocketAdapter

	startTime time.Time
}

// Start listens on addr (use "127.0.0.1:0" for a random free port).
func Start(addr string) (*Server, error) {
	socketServer := socket.NewServer(nil, nil)

	gw := gateway.NewSocketGateway(socketServer, "/chat")
	store := NewMemoryMessageService()
	registry := presence.NewRegistry()

	ad := adapter.NewSocketAdapter(
		gw,
		store,
		&MemoryFriendService{},
		&MemoryRequestService{},
		adapter.WithPresenceRegistry(registry),
	)
	// Registers the real connection/disconnect/message event handlers.
	ad.HandleConnection()

	socketHandler := socketServer.ServeHandler(nil)

	s := &Server{
		Socket:    socketServer,
		Store:     store,
		Presence:  registry,
		Adapter:   ad,
		startTime: time.Now(),
	}

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", authInject(socketHandler))
	mux.HandleFunc("/debug/presence", func(w http.ResponseWriter, _ *http.Request) {
		emails := registry.Snapshot()
		writeJSON(w, http.StatusOK, map[string]any{
			"emails": emails,
			"count":  len(emails),
		})
	})
	mux.HandleFunc("/debug/store", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"messages":   store.Count(),
			"read_flips": store.ReadCount(),
		})
	})
	mux.HandleFunc("/debug/runtime", func(w http.ResponseWriter, _ *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		writeJSON(w, http.StatusOK, map[string]any{
			"heap_alloc_bytes":   ms.HeapAlloc,
			"heap_sys_bytes":     ms.HeapSys,
			"sys_bytes":          ms.Sys,
			"goroutines":         runtime.NumGoroutine(),
			"rss_bytes":          processRSS(),
			"gc_pause_total_ns":  ms.PauseTotalNs,
			"uptime_seconds":     time.Since(s.startTime).Seconds(),
		})
	})

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.Listener = listener
	s.URL = "http://" + listener.Addr().String()

	s.HTTP = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = s.HTTP.Serve(listener)
	}()

	return s, nil
}

// Close shuts the HTTP listener down. Test clients are expected to close
// themselves so the server-side disconnect handlers run.
func (s *Server) Close() error {
	return s.HTTP.Close()
}

// authInject mirrors middlewares.SessionMiddleware for the verification
// server: identity is taken from the handshake query parameters and placed in
// the request context that the Socket.IO socket exposes via Request().Context().
func authInject(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		uid := q.Get("uid")
		email := q.Get("email")
		if uid != "" && email != "" {
			ctx := context.WithValue(r.Context(), "id", uid)
			ctx = context.WithValue(ctx, "email", email)
			r = r.WithContext(ctx)
		}
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "*")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
