// Package presence maintains the authoritative online-email roster for the
// Socket.IO layer.
//
// The roster is keyed by email and, per email, by the set of live socket
// connection IDs. That gives two guarantees that the previous flat slice did
// not provide:
//
//   - Every email appears at most once, no matter how many sockets (multiple
//     tabs, devices or rapid reconnects) that email has open at the same time.
//   - An email is removed only when its LAST connection goes away, so closing
//     one tab of a multi-tab user never drops the user from the roster while
//     another connection is still alive.
//
// All methods are safe for concurrent use. Snapshot returns a sorted copy so
// callers can broadcast it without holding the registry lock.
package presence

import (
	"sort"
	"sync"
)

// Registry is a concurrency-safe set of online emails with per-email
// connection reference counts.
type Registry struct {
	mu          sync.Mutex
	connections map[string]map[string]struct{}
}

// NewRegistry creates an empty Registry.
func NewRegistry() *Registry {
	return &Registry{
		connections: make(map[string]map[string]struct{}),
	}
}

// Connect records that connID (a Socket.IO socket id) is live for email.
// It returns the sorted unique-email snapshot after the change. Adding the
// same connection twice is a no-op.
func (r *Registry) Connect(email, connID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	conns, ok := r.connections[email]
	if !ok {
		conns = make(map[string]struct{})
		r.connections[email] = conns
	}
	conns[connID] = struct{}{}

	return r.snapshotLocked()
}

// Disconnect removes connID from email's connection set. If that was the
// last connection for the email, the email is removed from the roster.
// It returns the sorted unique-email snapshot after the change. Removing an
// unknown connection is a no-op.
func (r *Registry) Disconnect(email, connID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	conns, ok := r.connections[email]
	if !ok {
		return r.snapshotLocked()
	}

	delete(conns, connID)
	if len(conns) == 0 {
		delete(r.connections, email)
	}

	return r.snapshotLocked()
}

// Snapshot returns a sorted copy of the currently online emails.
func (r *Registry) Snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshotLocked()
}

// Count returns the number of unique online emails (the roster length).
func (r *Registry) Count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.connections)
}

// ConnectionCount returns the number of live socket connections for an email.
// It is intended for diagnostics and tests.
func (r *Registry) ConnectionCount(email string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.connections[email])
}

// Has reports whether email currently has at least one live connection.
func (r *Registry) Has(email string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.connections[email]) > 0
}

func (r *Registry) snapshotLocked() []string {
	snapshot := make([]string, 0, len(r.connections))
	for email := range r.connections {
		snapshot = append(snapshot, email)
	}
	sort.Strings(snapshot)
	return snapshot
}
