package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/b0bbywan/go-odio-api/backend"
	"github.com/b0bbywan/go-odio-api/events"
	"github.com/b0bbywan/go-odio-api/logger"
)

// sseConfig holds optional behavior for the /events stream.
type sseConfig struct {
	// snapshot, when set, provides the current full state emitted once to
	// brand-new connections (no resume cursor). It lets a client that connects
	// without a Last-Event-ID reconcile state it never observed.
	snapshot func() []events.Event
}

// SSEOption customises sseHandler.
type SSEOption func(*sseConfig)

// WithSnapshot registers a full-state snapshot provider for new connections.
func WithSnapshot(snapshot func() []events.Event) SSEOption {
	return func(c *sseConfig) {
		c.snapshot = snapshot
	}
}

// sseHandler returns an http.HandlerFunc that streams SSE events to clients.
//
// Resume protocol: every bus event is written with an SSE `id:` equal to its
// monotonic sequence. A reconnecting client (the browser EventSource sends
// Last-Event-ID automatically; API clients may also use ?since=<seq> or
// ?lastEventId=<seq>) receives exactly the retained events after that cursor
// before live events, with no gap and no duplicate. A connection without a
// cursor may receive an initial state snapshot when one is configured.
func sseHandler(b *backend.Broadcaster, opts ...SSEOption) http.HandlerFunc {
	cfg := &sseConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	return func(w http.ResponseWriter, r *http.Request) {
		filter, err := parseFilter(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		keepAliveDuration, err := parseKeepAlive(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		cursor := parseResumeCursor(r)

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		// Subscribe before writing anything so an event published between the
		// hello write and subscription cannot be lost. SubscribeAfter with a
		// cursor also queues the missed history atomically with registration.
		ch := b.SubscribeAfter(filter, cursor)
		defer b.Unsubscribe(ch)

		if err := sendServerInfoToFlusher(flusher, w, "connected"); err != nil {
			return
		}

		// Fresh connection (no cursor): reconcile the current full state once.
		// Cursor connections get exact sequence replay instead; sending a
		// snapshot there could duplicate the same state the replay delivers.
		if cursor == 0 && cfg.snapshot != nil {
			for _, e := range cfg.snapshot() {
				if e.Internal {
					continue // bus-only event, not for external clients
				}
				if filter != nil && !filter(e) {
					continue
				}
				if err := sendToFlusher(flusher, w, e); err != nil {
					return
				}
			}
		}

		keepAlive := time.NewTimer(keepAliveDuration)
		defer keepAlive.Stop()

		for {
			select {
			case <-r.Context().Done():
				if err := sendServerInfoToFlusher(flusher, w, "bye"); err != nil {
					logger.Warn("[sse] failed to close events connection: %v", err)
				}
				return
			case <-keepAlive.C:
				if err := sendServerInfoToFlusher(flusher, w, "love"); err != nil {
					logger.Warn("[sse] failed to send keepalive, closing: %v", err)
					return
				}
				keepAlive.Reset(keepAliveDuration)
			case e, ok := <-ch:
				if !ok {
					return
				}
				if e.Internal {
					continue // bus-only event, not for external clients
				}
				if err := sendToFlusher(flusher, w, e); err != nil {
					return
				}
				keepAlive.Reset(keepAliveDuration)
			}
		}
	}
}

// parseResumeCursor extracts the last seen event sequence from the standard
// Last-Event-ID request header or the since / lastEventId / last_event_id query
// parameters. A missing or malformed cursor yields 0 (live-only connect).
func parseResumeCursor(r *http.Request) uint64 {
	raw := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if raw == "" {
		q := r.URL.Query()
		for _, key := range []string{"since", "lastEventId", "last_event_id", "last-event-id"} {
			if v := strings.TrimSpace(q.Get(key)); v != "" {
				raw = v
				break
			}
		}
	}
	if raw == "" {
		return 0
	}
	// Some clients append a timestamp or comma list; take the first
	// parseable integer prefix.
	if i := strings.IndexAny(raw, ",; "); i >= 0 {
		raw = raw[:i]
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func sendServerInfoToFlusher(flusher http.Flusher, w http.ResponseWriter, message string) error {
	return sendToFlusher(
		flusher,
		w,
		events.Event{Type: events.TypeServerInfo, Data: message},
	)
}

func sendToFlusher(flusher http.Flusher, w http.ResponseWriter, e events.Event) error {
	data, err := json.Marshal(e.Data)
	if err != nil {
		logger.Warn("[sse] failed to marshal event data: %v", err)
		return err
	}
	// The id line is the resume cursor the client echoes as Last-Event-ID.
	// Synthetic events (server.info, snapshots) carry Seq=0 and get no id,
	// so keepalives and snapshots never advance the cursor.
	if e.Seq > 0 {
		if _, err = fmt.Fprintf(w, "id: %d\n", e.Seq); err != nil {
			logger.Error("[sse] failed to write event id: %v", err)
			return err
		}
	}
	if _, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Type, data); err != nil {
		logger.Error("[sse] failed to write to flusher: %v", err)
		http.Error(w, "failed to send data to flusher", http.StatusInternalServerError)
		return err
	}
	flusher.Flush()
	return nil
}

// parseKeepAlive reads the optional ?keepalive=<seconds> query parameter.
// Default: 30s. Min: 10s. Max: 120s.
func parseKeepAlive(r *http.Request) (time.Duration, error) {
	const defaultKeepalive = 30 * time.Second
	raw := r.URL.Query().Get("keepalive")
	if raw == "" {
		return defaultKeepalive, nil
	}
	secs, err := strconv.Atoi(raw)
	if err != nil {
		return 0, errors.New("keepalive must be an integer (seconds)")
	}
	if secs < 10 || secs > 120 {
		return 0, errors.New("keepalive must be between 10 and 120 seconds")
	}
	return time.Duration(secs) * time.Second, nil
}

// parseFilter builds an event filter from the request's query parameters:
//   - ?types=player.updated,player.added  — comma-separated event type names to include
//   - ?backend=mpris,audio               — comma-separated backend names to include (resolved via events.BackendTypes)
//   - ?exclude=player.position           — comma-separated event type names to exclude
//
// server.info is always included when include filters are specified.
// Returns an error if server.info is in the exclude list.
func parseFilter(r *http.Request) (func(events.Event) bool, error) {
	q := r.URL.Query()

	var include []string
	for _, t := range strings.Split(q.Get("types"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			include = append(include, t)
		}
	}
	for _, name := range strings.Split(q.Get("backend"), ",") {
		include = append(include, events.BackendTypes[strings.TrimSpace(name)]...)
	}
	if len(include) > 0 && !slices.Contains(include, events.TypeServerInfo) {
		include = append(include, events.TypeServerInfo)
	}

	var exclude []string
	for _, t := range strings.Split(q.Get("exclude"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			if t == events.TypeServerInfo {
				return nil, errors.New("server.info cannot be excluded")
			}
			exclude = append(exclude, t)
		}
	}

	return events.NewFilter(include, exclude), nil
}
