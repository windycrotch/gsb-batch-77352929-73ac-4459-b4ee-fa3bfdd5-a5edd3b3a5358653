package main

import (
	"bufio"
	"io"
	"strings"
	"sync"
)

// maxConsoleLines is the maximum number of output lines retained for new
// subscribers. The previous implementation truncated by repeatedly splitting
// and joining the whole scrollback on every received line, which was O(n^2)
// and took the console lock for the entire broadcast.
const maxConsoleLines = 2500

// consoleQueueSize is the per-subscriber buffer. A subscriber that cannot drain
// its queue faster than output arrives is treated as a slow consumer and
// disconnected instead of blocking the broadcaster (and every other client).
const consoleQueueSize = 512

// ConsoleHub owns the bounded console scrollback and the set of live
// subscribers for one managed process.
//
// Every broadcast is a non-blocking send into each subscriber's buffered
// channel. A full channel means the consumer is slow or stalled: that
// subscription is evicted and its channel closed so the WebSocket writer can
// tear the connection down. The hub therefore never blocks on a subscriber.
type ConsoleHub struct {
	mu       sync.Mutex
	lines    []string
	clients  map[chan any]struct{}
	closed   bool
	closeMsg string
}

// NewConsoleHub creates an empty console hub.
func NewConsoleHub() *ConsoleHub {
	return &ConsoleHub{clients: make(map[chan any]struct{})}
}

// Subscribe registers a new subscriber. The returned channel receives the
// full current scrollback as its first value (a single string) followed by
// live output lines (strings). When the hub is closed (process removed) or the
// subscriber is evicted as a slow consumer, the channel is closed.
//
// The scrollback snapshot and registration happen atomically under the hub
// lock, so no line is lost or delivered out of order.
func (h *ConsoleHub) Subscribe() (chan any, string) {
	out := make(chan any, consoleQueueSize)
	h.mu.Lock()
	defer h.mu.Unlock()
	backlog := strings.Join(h.lines, "\n")
	if h.closed {
		close(out)
		return out, backlog
	}
	h.clients[out] = struct{}{}
	// The buffer has room and we hold the lock, so this cannot block or race
	// with a concurrent PublishLine.
	out <- backlog
	return out, backlog
}

// Unsubscribe removes a subscriber. It is safe to call for a channel that was
// already removed/closed by the hub. The channel is closed exactly once by the
// hub (here or by an eviction/CloseAll path), never by the WebSocket handler.
func (h *ConsoleHub) Unsubscribe(out chan any) {
	if out == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, exists := h.clients[out]; exists {
		delete(h.clients, out)
		close(out)
	}
}

// PublishLine appends a line to the scrollback and fans it out to all
// subscribers without blocking. Slow subscribers are evicted.
func (h *ConsoleHub) PublishLine(line string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.lines = append(h.lines, line)
	if len(h.lines) > maxConsoleLines {
		// Keep the newest maxConsoleLines lines. Reslicing the backing array
		// would retain the old prefix; copy instead.
		trimmed := make([]string, maxConsoleLines)
		copy(trimmed, h.lines[len(h.lines)-maxConsoleLines:])
		h.lines = trimmed
	}
	for ch := range h.clients {
		select {
		case ch <- line:
		default:
			// Slow/stalled consumer: drop the subscription and close its
			// queue. Draining writers will flush queued messages first.
			delete(h.clients, ch)
			close(ch)
		}
	}
}

// CloseAll terminates every subscriber (e.g. when the managed app is removed
// from configuration). Queued messages are still drained by the WebSocket
// writer before the channel close is observed, so clients receive the final
// notice followed by a WebSocket close frame.
func (h *ConsoleHub) CloseAll(reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	h.closeMsg = reason
	for ch := range h.clients {
		close(ch)
	}
	h.clients = make(map[chan any]struct{})
}

// Pump reads lines from r (typically the process stdout/stderr pipe) and
// publishes them to the hub. It exits when the reader reaches EOF or an
// error; the hub itself remains usable for direct notices until CloseAll.
func (h *ConsoleHub) Pump(r io.Reader) {
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 0, 64*1024) // Start with 64 KiB.
	scanner.Buffer(buf, 1024*1024)  // Support lines up to 1 MiB.
	for scanner.Scan() {
		h.PublishLine(scanner.Text())
	}
}

// ClientCount returns the number of currently registered subscribers. It is
// intended for tests and diagnostics.
func (h *ConsoleHub) ClientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// Lines returns a copy of the retained scrollback lines. It is intended for
// tests and diagnostics; production delivery goes through subscriptions.
func (h *ConsoleHub) Lines() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]string, len(h.lines))
	copy(out, h.lines)
	return out
}
