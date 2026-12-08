package topology

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// ClusterStartingNodeID is the first node number allocated by ClusterRegistry.
// It mirrors core.StartingNodeID for familiarity; the new cluster stack uses
// uint64 node numbers so the legacy 16-bit ServiceID node field does not limit
// session identity and recycled ids can never collide with a stale binding.
const ClusterStartingNodeID uint64 = 10

// ErrRegistryClosed is returned when the registry is draining/closed and a new
// registration is attempted.
var ErrRegistryClosed = errors.New("topology: cluster registry is closed (master shutting down)")

// ErrFencedConnection is returned when a frame arrives on a connection whose
// session has been superseded by a newer registration of the same node name.
// Such a connection is "the old connection" and must never mutate state again.
var ErrFencedConnection = errors.New("topology: connection session was superseded by a newer registration")

// ErrEmptyNodeName is returned when a node registers without a name.
var ErrEmptyNodeName = errors.New("topology: node name must not be empty")

// NameSpec is one global service name as registered by a node. SvcID is the
// node-local service id; the registry treats it as opaque data.
type NameSpec struct {
	Name  string `json:"name"`
	SvcID uint64 `json:"svc_id"`
}

// NameBinding is the authoritative answer for "which valid node/session owns
// this global name right now". Epoch is the session fencing token: every
// (re)registration of a node name creates a fresh epoch, so a binding from an
// old session can never be confused with the current one.
type NameBinding struct {
	Name     string `json:"name"`
	NodeName string `json:"node_name"`
	NodeID   uint64 `json:"node_id"`
	Epoch    uint64 `json:"epoch"`
	ConnID   uint64 `json:"conn_id"`
	SvcID    uint64 `json:"svc_id"`
}

// NodeInfo is an immutable snapshot of a live node session.
type NodeInfo struct {
	NodeName    string        `json:"node_name"`
	NodeID      uint64        `json:"node_id"`
	Epoch       uint64        `json:"epoch"`
	ConnID      uint64        `json:"conn_id"`
	Addr        string        `json:"addr"`
	ConnectedAt time.Time     `json:"connected_at"`
	Names       []NameBinding `json:"names,omitempty"`
}

// CloseResult describes what CloseConnection reclaimed. WasCurrent is false
// when the closed connection had already been superseded by a reconnecting
// registration; in that case the close event is a stale event and must not
// touch the new session.
type CloseResult struct {
	WasCurrent bool
	NodeName   string
	NodeID     uint64
	Epoch      uint64
	Removed    []NameBinding
}

// RegistrySnapshot is a point-in-time copy of the registry for tests, metrics
// and diagnostics.
type RegistrySnapshot struct {
	Nodes      []NodeInfo
	Names      []NameBinding
	ConnOwners map[uint64]string
	Closed     bool
}

type clusterSession struct {
	info  NodeInfo
	names map[string]NameBinding
}

// ClusterRegistry is the concurrency-safe authoritative state machine for the
// cluster: node-name identity, node-number allocation, global-name index and
// connection/session fencing.
//
// Invariants maintained under mu:
//   - A node name maps to at most one live session (and therefore at most one
//     valid node number at any instant).
//   - Every name in names is owned by exactly one live session and vice versa.
//   - A connection id owns at most one session; closing a conn only reclaims
//     the session that is still bound to that exact conn id.
//   - Node numbers are monotonic and never recycled, so a stale message carrying
//     an old node number can never be routed to a new connection.
type ClusterRegistry struct {
	mu sync.RWMutex

	closed bool

	// nodeByName is the canonical node-name -> current session index.
	nodeByName map[string]*clusterSession
	// nodeByID is the current node-number -> session index (forwarding lookup).
	nodeByID map[uint64]*clusterSession
	// names is the global service-name -> current binding index.
	names map[string]NameBinding
	// connOwner maps a server-assigned connection id -> node name.
	connOwner map[uint64]string

	nextNodeID uint64
	nextEpoch  uint64

	lookups       atomic.Uint64
	forwardMisses atomic.Uint64
	registrations atomic.Uint64
	reclaims      atomic.Uint64
}

// NewClusterRegistry creates an empty registry with node numbers starting at
// ClusterStartingNodeID.
func NewClusterRegistry() *ClusterRegistry {
	return &ClusterRegistry{
		nodeByName: make(map[string]*clusterSession),
		nodeByID:   make(map[uint64]*clusterSession),
		names:      make(map[string]NameBinding),
		connOwner:  make(map[uint64]string),
		nextNodeID: ClusterStartingNodeID,
	}
}

// MarkClosing rejects future RegisterNode/RegisterNames calls. Existing state
// is left intact so in-flight handling and shutdown notifications can still
// read it. It is idempotent.
func (r *ClusterRegistry) MarkClosing() {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
}

// IsClosed reports whether the registry is draining.
func (r *ClusterRegistry) IsClosed() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.closed
}

// LookupCount returns the number of name lookups served.
func (r *ClusterRegistry) LookupCount() uint64 { return r.lookups.Load() }

// ForwardMissCount returns the number of forward resolutions that failed
// because the target session was gone or fenced.
func (r *ClusterRegistry) ForwardMissCount() uint64 { return r.forwardMisses.Load() }

// RegisterNode binds nodeName to the TCP connection identified by connID.
//
// If the same node name already has a live session on a different connection
// (the disconnect/reconnect cross race), the old session is atomically
// superseded: its node number is removed from the routing index and every name
// it registered is removed from the global index and returned in replaced so
// the caller can broadcast NameDeleted. The new session gets a fresh monotonic
// node number and a fresh fencing epoch.
//
// Registering again on the exact same connID is idempotent and returns the
// existing session.
func (r *ClusterRegistry) RegisterNode(nodeName string, connID uint64, addr string) (NodeInfo, []NameBinding, error) {
	if nodeName == "" {
		return NodeInfo{}, nil, ErrEmptyNodeName
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return NodeInfo{}, nil, ErrRegistryClosed
	}

	var replaced []NameBinding
	if old, ok := r.nodeByName[nodeName]; ok {
		if old.info.ConnID == connID {
			// Duplicate registration on the same connection: keep the session.
			return cloneNodeInfo(old), nil, nil
		}
		// New connection wins; fence the old session atomically.
		replaced = r.removeSessionLocked(old)
	}

	nodeID := r.nextNodeID
	r.nextNodeID++
	r.nextEpoch++
	epoch := r.nextEpoch

	sess := &clusterSession{
		info: NodeInfo{
			NodeName:    nodeName,
			NodeID:      nodeID,
			Epoch:       epoch,
			ConnID:      connID,
			Addr:        addr,
			ConnectedAt: time.Now(),
			Names:       []NameBinding{},
		},
		names: make(map[string]NameBinding),
	}
	r.nodeByName[nodeName] = sess
	r.nodeByID[nodeID] = sess
	r.connOwner[connID] = nodeName
	r.registrations.Add(1)

	return cloneNodeInfo(sess), replaced, nil
}

// RegisterNames atomically commits a batch of global names for the connection's
// current session. A frame arriving on a fenced (superseded) connection is
// rejected with ErrFencedConnection so a delayed old-connection registration
// can never repopulate the index.
func (r *ClusterRegistry) RegisterNames(nodeName string, connID uint64, specs []NameSpec) ([]NameBinding, []NameBinding, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, nil, ErrRegistryClosed
	}

	owner, ok := r.connOwner[connID]
	if !ok || owner != nodeName {
		return nil, nil, ErrFencedConnection
	}
	sess, ok := r.nodeByName[nodeName]
	if !ok || sess.info.ConnID != connID {
		return nil, nil, ErrFencedConnection
	}

	committed := make([]NameBinding, 0, len(specs))
	var displaced []NameBinding
	for _, spec := range specs {
		if spec.Name == "" {
			continue
		}
		b := NameBinding{
			Name:     spec.Name,
			NodeName: nodeName,
			NodeID:   sess.info.NodeID,
			Epoch:    sess.info.Epoch,
			ConnID:   connID,
			SvcID:    spec.SvcID,
		}
		if old, exists := r.names[spec.Name]; exists {
			if old.ConnID != connID {
				// Name conflict with a different live node: the new registration
				// wins and the displaced owner loses the name consistently.
				if oldSess, ok := r.nodeByName[old.NodeName]; ok && oldSess.info.ConnID == old.ConnID {
					delete(oldSess.names, spec.Name)
					oldSess.info.Names = bindingsFromMap(oldSess.names)
				}
				displaced = append(displaced, old)
			}
		}
		r.names[spec.Name] = b
		sess.names[spec.Name] = b
		committed = append(committed, b)
	}
	sess.info.Names = bindingsFromMap(sess.names)
	return committed, displaced, nil
}

// CloseConnection reclaims the session bound to connID. It is the single
// disconnect-reclamation entry point. A close for a connection that was already
// superseded (stale close event) is a no-op with WasCurrent=false, so the
// concurrent register/close cross always converges to the new session valid.
func (r *ClusterRegistry) CloseConnection(connID uint64) CloseResult {
	r.mu.Lock()
	defer r.mu.Unlock()

	nodeName, ok := r.connOwner[connID]
	if !ok {
		return CloseResult{WasCurrent: false}
	}
	sess, ok := r.nodeByName[nodeName]
	if !ok || sess.info.ConnID != connID {
		delete(r.connOwner, connID)
		return CloseResult{WasCurrent: false, NodeName: nodeName}
	}

	result := CloseResult{
		WasCurrent: true,
		NodeName:   nodeName,
		NodeID:     sess.info.NodeID,
		Epoch:      sess.info.Epoch,
		Removed:    r.removeSessionLocked(sess),
	}
	r.reclaims.Add(1)
	return result
}

// LookupName returns the current binding for a global name.
func (r *ClusterRegistry) LookupName(name string) (NameBinding, bool) {
	r.lookups.Add(1)
	r.mu.RLock()
	defer r.mu.RUnlock()
	b, ok := r.names[name]
	return b, ok
}

// SessionByConn returns the current session for a connection id.
func (r *ClusterRegistry) SessionByConn(connID uint64) (NodeInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	name, ok := r.connOwner[connID]
	if !ok {
		return NodeInfo{}, false
	}
	sess, ok := r.nodeByName[name]
	if !ok {
		return NodeInfo{}, false
	}
	return cloneNodeInfo(sess), true
}

// ResolveForward resolves a forward target. dstEpoch != 0 must match the
// current session epoch (fencing); a missing node number or a stale epoch is
// rejected and counted as a forward miss.
func (r *ClusterRegistry) ResolveForward(dstNodeID, dstEpoch uint64) (NodeInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	sess, ok := r.nodeByID[dstNodeID]
	if !ok {
		r.forwardMisses.Add(1)
		return NodeInfo{}, false
	}
	if dstEpoch != 0 && dstEpoch != sess.info.Epoch {
		r.forwardMisses.Add(1)
		return NodeInfo{}, false
	}
	return cloneNodeInfo(sess), true
}

// CountNodes returns the number of live node sessions.
func (r *ClusterRegistry) CountNodes() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.nodeByName)
}

// CountNames returns the number of currently queryable global names.
func (r *ClusterRegistry) CountNames() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.names)
}

// Snapshot returns a consistent copy of the whole registry.
func (r *ClusterRegistry) Snapshot() RegistrySnapshot {
	r.mu.RLock()
	defer r.mu.RUnlock()
	snap := RegistrySnapshot{
		Closed:     r.closed,
		ConnOwners: make(map[uint64]string, len(r.connOwner)),
	}
	for id, name := range r.connOwner {
		snap.ConnOwners[id] = name
	}
	for _, sess := range r.nodeByName {
		snap.Nodes = append(snap.Nodes, cloneNodeInfo(sess))
	}
	for _, b := range r.names {
		snap.Names = append(snap.Names, b)
	}
	sort.Slice(snap.Nodes, func(i, j int) bool { return snap.Nodes[i].NodeID < snap.Nodes[j].NodeID })
	sort.Slice(snap.Names, func(i, j int) bool { return snap.Names[i].Name < snap.Names[j].Name })
	return snap
}

// CheckConsistency validates the internal invariants. It is intended for tests.
func (r *ClusterRegistry) CheckConsistency() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var problems []string

	// Every nodeByID entry must be the current session of its name.
	for id, sess := range r.nodeByID {
		if sess.info.NodeID != id {
			problems = append(problems, "nodeByID key mismatch")
		}
		cur, ok := r.nodeByName[sess.info.NodeName]
		if !ok || cur != sess {
			problems = append(problems, "nodeByID points at non-current session: "+sess.info.NodeName)
		}
	}
	// connOwner must point at the current session's conn.
	for connID, name := range r.connOwner {
		sess, ok := r.nodeByName[name]
		if !ok {
			problems = append(problems, "connOwner points at missing node: "+name)
			continue
		}
		if sess.info.ConnID != connID {
			problems = append(problems, "connOwner stale for "+name)
		}
	}
	// Every name index binding must match the owner session map.
	for name, b := range r.names {
		sess, ok := r.nodeByName[b.NodeName]
		if !ok {
			problems = append(problems, "name "+name+" owned by missing node "+b.NodeName)
			continue
		}
		cb, ok := sess.names[name]
		if !ok {
			problems = append(problems, "session "+b.NodeName+" missing name "+name)
			continue
		}
		if cb != b {
			problems = append(problems, "binding mismatch for "+name)
		}
		if b.NodeID != sess.info.NodeID || b.Epoch != sess.info.Epoch || b.ConnID != sess.info.ConnID {
			problems = append(problems, "binding fence mismatch for "+name)
		}
	}
	// Every session name must be in the global index.
	for name, sess := range r.nodeByName {
		if len(sess.names) != len(sess.info.Names) {
			problems = append(problems, "session info names stale for "+name)
		}
		for n, b := range sess.names {
			gb, ok := r.names[n]
			if !ok || gb != b {
				problems = append(problems, "session name not in global index: "+n)
			}
		}
	}
	return problems
}

// removeSessionLocked deletes a session from every index and returns all names
// it owned (the reclaimed bindings). The caller must hold mu.
func (r *ClusterRegistry) removeSessionLocked(sess *clusterSession) []NameBinding {
	delete(r.nodeByID, sess.info.NodeID)
	delete(r.connOwner, sess.info.ConnID)
	delete(r.nodeByName, sess.info.NodeName)

	removed := make([]NameBinding, 0, len(sess.names))
	for name, b := range sess.names {
		delete(r.names, name)
		removed = append(removed, b)
	}
	sess.names = nil
	sess.info.Names = nil
	return removed
}

func cloneNodeInfo(sess *clusterSession) NodeInfo {
	info := sess.info
	info.Names = bindingsFromMap(sess.names)
	return info
}

func bindingsFromMap(m map[string]NameBinding) []NameBinding {
	if len(m) == 0 {
		return []NameBinding{}
	}
	out := make([]NameBinding, 0, len(m))
	for _, b := range m {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
