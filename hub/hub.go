package hub

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"
)

// DrainTimeout bounds how long Stop waits for in-flight sessions to finish
// closing. The acceptance contract requires every online session to be gone
// within 2 seconds; Stop returns earlier when cleanup is faster.
var DrainTimeout = 2 * time.Second

// Hub owns the online session set. All mutations happen under mu so the
// reported Size() always equals the number of live, registered sessions.
type Hub struct {
	mu       sync.RWMutex
	sessions map[string]*Session

	wg      sync.WaitGroup // one Add per registered session, Done on removal
	stopped bool

	// closed is signalled once shutdown begins; connectors stop accepting
	// new connections when it fires.
	closed   chan struct{}
	closeOne sync.Once
}

func NewHub() *Hub {
	return &Hub{
		sessions: make(map[string]*Session),
		closed:   make(chan struct{}),
	}
}

// std is held in an atomic pointer so test harnesses that replace the hub
// (and production code that reads it while a session closes) never race on
// the global reference.
var std atomic.Pointer[Hub]

// Closed is signalled when the hub starts shutting down.
func (hub *Hub) Closed() <-chan struct{} {
	return hub.closed
}

// IsStopped reports whether shutdown has begun (no new sessions allowed).
func (hub *Hub) IsStopped() bool {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return hub.stopped
}

// add registers a freshly accepted session. Once shutdown has started the
// registration is rejected and the caller must close the connection itself.
func (hub *Hub) add(session *Session) bool {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	if hub.stopped {
		return false
	}
	if _, exists := hub.sessions[session.Id]; exists {
		return false
	}
	hub.sessions[session.Id] = session
	hub.wg.Add(1)
	return true
}

// remove deletes a session and releases its slot. Idempotent: the read pump,
// write pump and shutdown path may all race here, only the first removal
// counts against the WaitGroup.
func (hub *Hub) remove(session *Session) {
	hub.mu.Lock()
	if _, ok := hub.sessions[session.Id]; !ok {
		hub.mu.Unlock()
		return
	}
	delete(hub.sessions, session.Id)
	hub.mu.Unlock()
	hub.wg.Done()
}

// Run used to pump the old register/unregister channels. The hub is now
// synchronous, so it is a retained no-op for API compatibility.
func (hub *Hub) Run() {}

// Stop begins shutdown with the default DrainTimeout and returns once every
// session has been removed (or the timeout elapses). It is idempotent.
func (hub *Hub) Stop() {
	hub.StopWithTimeout(DrainTimeout)
}

// StopWithTimeout shuts the hub down:
//  1. marks the hub stopped and signals Closed() so listeners stop accepting,
//  2. closes every still-online session exactly once (each session's own
//     closeOnce also guards this),
//  3. waits for all online slots to be released, bounded by timeout.
//
// Queued-but-unsent outbound messages may be dropped; nothing writes to a
// closed channel and the function never panics.
func (hub *Hub) StopWithTimeout(timeout time.Duration) {
	hub.closeOne.Do(func() {
		hub.mu.Lock()
		hub.stopped = true
		sessions := make([]*Session, 0, len(hub.sessions))
		for _, s := range hub.sessions {
			sessions = append(sessions, s)
		}
		hub.mu.Unlock()

		close(hub.closed)

		// Every Close is idempotent; sessions that close themselves during
		// the loop simply no-op here.
		for _, s := range sessions {
			s.Close()
		}
	})

	done := make(chan struct{})
	go func() {
		hub.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(timeout):
	}
}

func (hub *Hub) GetSessionById(id string) *Session {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return hub.sessions[id]
}

// Kick tears a specific session down. The session itself guarantees a single
// effective close even if Kick races with a read/write failure.
func (hub *Hub) Kick(session *Session) {
	if session == nil {
		return
	}
	session.Kick([]byte("kicked by server"))
}

// Size is the authoritative online count. Because add/remove are paired with
// the actual session lifecycle under the same lock, Size() equals the number
// of currently alive connections at every instant.
func (hub *Hub) Size() int {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	return len(hub.sessions)
}

// Snapshot returns a copy of the online sessions, used by shutdown and
// diagnostics.
func (hub *Hub) Snapshot() []*Session {
	hub.mu.RLock()
	defer hub.mu.RUnlock()
	out := make([]*Session, 0, len(hub.sessions))
	for _, s := range hub.sessions {
		out = append(out, s)
	}
	return out
}

func GetHub() *Hub {
	return std.Load()
}

func init() {
	std.Store(NewHub())

	inter = new(interEntity)
	inter.handlerList = []string{}
	inter.handlerMap = map[string]func(*Session, []byte) []byte{}
	inter.routeMap = map[string]func(*Session) string{}

	handler := func(*Session, []byte) []byte {
		var body = struct {
			Code    int
			Message string
		}{
			Code:    404,
			Message: "method not exists",
		}
		data, _ := json.Marshal(body)
		return data
	}

	HandleFunc("notFound", handler)
}
