package topology

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Logger is the minimal logging surface used by the cluster stack. A nil
// logger means silent operation (tests keep output clean).
type Logger interface {
	Printf(format string, args ...interface{})
}

type nopLogger struct{}

func (nopLogger) Printf(string, ...interface{}) {}

// ClusterEventKind identifies a lifecycle event emitted by ClusterMaster.
type ClusterEventKind string

const (
	EventNodeRegistered  ClusterEventKind = "node_registered"
	EventNamesAdded      ClusterEventKind = "names_added"
	EventNodeReclaimed   ClusterEventKind = "node_reclaimed"
	EventForwardRejected ClusterEventKind = "forward_rejected"
	EventShutdownPhase   ClusterEventKind = "shutdown_phase"
)

// ClusterEvent is an observation of a state transition. The Reclaimed event
// carries the exact names removed for a disconnect, which lets tests and the
// sample measure reclamation latency from the server's perspective.
type ClusterEvent struct {
	Kind     ClusterEventKind
	At       time.Time
	NodeName string
	NodeID   uint64
	Epoch    uint64
	ConnID   uint64
	Removed  []NameBinding
	Detail   string
}

// ShutdownReport records the ordered shutdown timeline.
type ShutdownReport struct {
	StartedAt        time.Time
	DrainAt          time.Time // phase 1: new registrations rejected
	ExitNotifiedAt   time.Time // phase 2: Exit frames sent to all nodes
	ListenerClosedAt time.Time // phase 3: listener closed
	FinishedAt       time.Time
	Phase1Drain      time.Duration
	Phase2Notify     time.Duration
	Phase3Listener   time.Duration
	Total            time.Duration
	NotifiedConns    int
	ActiveConnsLeft  int
	NodesReclaimed   int
}

const (
	clusterStateRunning int32 = iota
	clusterStateDraining
	clusterStateClosed
)

type masterConn struct {
	id      uint64
	conn    net.Conn
	writeMu sync.Mutex
	closed  atomic.Bool
}

func (c *masterConn) writeFrame(f *ClusterFrame) error {
	buf, err := encodeClusterFrame(f)
	if err != nil {
		return err
	}
	return c.writeEncoded(buf)
}

// writeEncoded writes an already-encoded frame under the connection write lock.
func (c *masterConn) writeEncoded(buf []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := writeFull(c.conn, buf)
	_ = c.conn.SetWriteDeadline(time.Time{})
	if err != nil {
		c.closed.Store(true)
	}
	return err
}

// ClusterMaster is the authoritative cluster node: it accepts node TCP
// connections, drives a ClusterRegistry, broadcasts name changes and routes
// forwarded messages to the current session of each target node.
//
// All registry mutations happen through ClusterRegistry's mutex; the master's
// per-connection read loops therefore provide concurrent registration/disconnect
// handling with a single linearizable state machine.
type ClusterMaster struct {
	addr string
	ln   net.Listener
	reg  *ClusterRegistry
	log  Logger

	connSeq atomic.Uint64

	mu    sync.Mutex
	conns map[uint64]*masterConn

	serveWG sync.WaitGroup

	state atomic.Int32

	// OnEvent, if non-nil, is called for every lifecycle transition. The
	// callback must be non-blocking (tests use a channel or mutex slice).
	OnEvent func(ClusterEvent)

	// ShutdownGrace is how long Shutdown waits for peers to close themselves
	// after receiving Exit before force-closing their connections.
	ShutdownGrace time.Duration
}

// NewClusterMaster creates a master listening on addr (use "127.0.0.1:0" for
// an ephemeral port; call Addr after Start to discover it).
func NewClusterMaster(addr string) *ClusterMaster {
	return &ClusterMaster{
		addr:          addr,
		reg:           NewClusterRegistry(),
		log:           nopLogger{},
		conns:         make(map[uint64]*masterConn),
		ShutdownGrace: 800 * time.Millisecond,
	}
}

// WithLogger installs a logger. Returns m for chaining.
func (m *ClusterMaster) WithLogger(l Logger) *ClusterMaster {
	if l != nil {
		m.log = l
	}
	return m
}

// Registry exposes the underlying state machine (read-only use recommended;
// tests may call it directly to exercise the race paths).
func (m *ClusterMaster) Registry() *ClusterRegistry { return m.reg }

// Addr returns the actual listen address (valid after Start).
func (m *ClusterMaster) Addr() string {
	if m.ln != nil {
		return m.ln.Addr().String()
	}
	return m.addr
}

// ActiveConns returns the number of currently tracked TCP connections.
func (m *ClusterMaster) ActiveConns() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.conns)
}

// Start listens and begins the accept loop.
func (m *ClusterMaster) Start() error {
	ln, err := net.Listen("tcp", m.addr)
	if err != nil {
		return err
	}
	m.ln = ln
	m.state.Store(clusterStateRunning)
	m.serveWG.Add(1)
	go m.acceptLoop()
	return nil
}

func (m *ClusterMaster) acceptLoop() {
	defer m.serveWG.Done()
	for {
		tcpConn, err := m.ln.Accept()
		if err != nil {
			if m.state.Load() == clusterStateRunning {
				m.log.Printf("cluster master accept error: %v", err)
			}
			return
		}
		// Enable keepalive where the OS supports it (best effort).
		if tc, ok := tcpConn.(*net.TCPConn); ok {
			_ = tc.SetKeepAlive(true)
		}
		id := m.connSeq.Add(1)
		mc := &masterConn{id: id, conn: tcpConn}
		m.mu.Lock()
		m.conns[id] = mc
		m.mu.Unlock()

		m.serveWG.Add(1)
		go m.serveConn(mc)
	}
}

func (m *ClusterMaster) serveConn(mc *masterConn) {
	defer m.serveWG.Done()
	defer m.unregisterConn(mc)

	for {
		f, err := readClusterFrame(mc.conn)
		if err != nil {
			if !isClosedConnErr(err) && m.state.Load() == clusterStateRunning {
				m.log.Printf("cluster master conn %d read error: %v", mc.id, err)
			}
			break
		}
		m.handleFrame(mc, f)
	}

	// Remove the dead connection from the tracking map before reclamation and
	// fan-out so the NameDeleted broadcast never writes back to this socket.
	// The deferred unregisterConn is idempotent and performs the final close.
	m.unregisterConn(mc)

	// Connection gone: run the disconnect reclamation exactly once.
	res := m.reg.CloseConnection(mc.id)
	if res.WasCurrent {
		m.emit(ClusterEvent{
			Kind:     EventNodeReclaimed,
			At:       time.Now(),
			NodeName: res.NodeName,
			NodeID:   res.NodeID,
			Epoch:    res.Epoch,
			ConnID:   mc.id,
			Removed:  res.Removed,
		})
		// During an ordered shutdown all peers are exiting anyway; skip the
		// NameDeleted fan-out to avoid writes racing connection teardown.
		if m.state.Load() == clusterStateRunning {
			m.broadcast(&ClusterFrame{
				Type:    FrameNameDeleted,
				Removed: res.Removed,
			})
		}
	}
}

func (m *ClusterMaster) unregisterConn(mc *masterConn) {
	m.mu.Lock()
	if cur, ok := m.conns[mc.id]; ok && cur == mc {
		delete(m.conns, mc.id)
	}
	m.mu.Unlock()
	_ = mc.conn.Close()
}

func (m *ClusterMaster) handleFrame(mc *masterConn, f *ClusterFrame) {
	switch f.Type {
	case FrameRegisterNode:
		m.handleRegisterNode(mc, f)
	case FrameRegisterNames:
		m.handleRegisterNames(mc, f)
	case FrameLookupName:
		m.handleLookup(mc, f)
	case FrameForward:
		m.handleForward(mc, f)
	case FramePing:
		_ = mc.writeFrame(&ClusterFrame{Type: FramePong, ReqID: f.ReqID})
	case FrameExit:
		// Node initiated goodbye; close the socket, serveConn reclaims.
		_ = mc.conn.Close()
	case FramePong:
		// Heartbeat reply; nothing to do server-side.
	default:
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameError, ReqID: f.ReqID,
			Reason: "unknown frame type: " + f.Type,
		})
	}
}

func (m *ClusterMaster) handleRegisterNode(mc *masterConn, f *ClusterFrame) {
	if m.state.Load() != clusterStateRunning || m.reg.IsClosed() {
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameRegisterNodeRet, ReqID: f.ReqID,
			OK: false, Reason: "master is shutting down; registration rejected",
		})
		return
	}
	info, replaced, err := m.reg.RegisterNode(f.NodeName, mc.id, mc.conn.RemoteAddr().String())
	if err != nil {
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameRegisterNodeRet, ReqID: f.ReqID, OK: false, Reason: err.Error(),
		})
		return
	}
	_ = mc.writeFrame(&ClusterFrame{
		Type: FrameRegisterNodeRet, ReqID: f.ReqID, OK: true,
		NodeName: info.NodeName, NodeID: info.NodeID, Epoch: info.Epoch, ConnID: info.ConnID,
	})
	m.emit(ClusterEvent{
		Kind: EventNodeRegistered, At: time.Now(),
		NodeName: info.NodeName, NodeID: info.NodeID, Epoch: info.Epoch, ConnID: info.ConnID,
	})
	if len(replaced) > 0 {
		// The reconnecting node's old session was superseded before its old
		// connection closed: invalidate the old names on every peer immediately.
		m.broadcast(&ClusterFrame{Type: FrameNameDeleted, Removed: replaced})
	}
}

func (m *ClusterMaster) handleRegisterNames(mc *masterConn, f *ClusterFrame) {
	bindings, displaced, err := m.reg.RegisterNames(f.NodeName, mc.id, f.Names)
	if err != nil {
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameRegisterNamesRet, ReqID: f.ReqID, OK: false, Reason: err.Error(),
		})
		return
	}
	_ = mc.writeFrame(&ClusterFrame{
		Type: FrameRegisterNamesRet, ReqID: f.ReqID, OK: true, Bindings: bindings,
	})
	m.emit(ClusterEvent{
		Kind: EventNamesAdded, At: time.Now(), NodeName: f.NodeName, ConnID: mc.id,
		Removed: displaced,
	})
	if len(bindings) > 0 {
		m.broadcast(&ClusterFrame{Type: FrameNameAdd, Bindings: bindings})
	}
	if len(displaced) > 0 {
		m.broadcast(&ClusterFrame{Type: FrameNameDeleted, Removed: displaced})
	}
}

func (m *ClusterMaster) handleLookup(mc *masterConn, f *ClusterFrame) {
	b, ok := m.reg.LookupName(f.Name)
	resp := &ClusterFrame{Type: FrameLookupNameRet, ReqID: f.ReqID, Found: ok}
	if ok {
		bc := b
		resp.Binding = &bc
	}
	_ = mc.writeFrame(resp)
}

func (m *ClusterMaster) handleForward(mc *masterConn, f *ClusterFrame) {
	// Authenticate the source session from the connection, never trust the
	// sender's self-reported identity.
	src, srcOK := m.reg.SessionByConn(mc.id)

	info, ok := m.reg.ResolveForward(f.DstNodeID, f.DstEpoch)
	if !ok {
		m.emit(ClusterEvent{
			Kind: EventForwardRejected, At: time.Now(), ConnID: mc.id,
			Detail: "dst_node=" + itoa(f.DstNodeID) + " epoch=" + itoa(f.DstEpoch),
		})
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameForwardRejected, ReqID: f.ReqID,
			Reason: "destination node session is disconnected or fenced",
			NodeID: f.DstNodeID, Epoch: f.DstEpoch,
		})
		return
	}

	target := m.connByID(info.ConnID)
	if target == nil {
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameForwardRejected, ReqID: f.ReqID,
			Reason: "destination connection not tracked",
			NodeID: f.DstNodeID, Epoch: f.DstEpoch,
		})
		return
	}

	out := &ClusterFrame{
		Type: FrameForward,
		// Destination addressing.
		DstNodeID: info.NodeID, DstEpoch: info.Epoch, DstSvcID: f.DstSvcID,
		// Source identity filled by the master.
		SrcNodeName: src.NodeName,
		SrcNodeID:   src.NodeID,
		SrcEpoch:    src.Epoch,
		SrcSvcID:    0,
		Payload:     f.Payload,
	}
	if srcOK {
		// Keep the sender's service id if the client supplied one in the
		// envelope (the field is carried opaquely).
		out.SrcSvcID = f.SrcSvcID
	}
	if err := target.writeFrame(out); err != nil {
		_ = mc.writeFrame(&ClusterFrame{
			Type: FrameForwardRejected, ReqID: f.ReqID,
			Reason: "write to destination failed: " + err.Error(),
		})
	}
}

func (m *ClusterMaster) connByID(id uint64) *masterConn {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.conns[id]
}

// broadcast writes f to every tracked connection. The frame is encoded once
// and the same bytes are fanned out. Write failures close the offending
// connection; its read loop performs the reclamation.
func (m *ClusterMaster) broadcast(f *ClusterFrame) {
	buf, err := encodeClusterFrame(f)
	if err != nil {
		m.log.Printf("cluster master broadcast encode failed: %v", err)
		return
	}
	m.mu.Lock()
	conns := make([]*masterConn, 0, len(m.conns))
	for _, mc := range m.conns {
		conns = append(conns, mc)
	}
	m.mu.Unlock()
	for _, mc := range conns {
		if err := mc.writeEncoded(buf); err != nil {
			m.log.Printf("cluster master broadcast to conn %d failed: %v", mc.id, err)
			_ = mc.conn.Close()
		}
	}
}

// BeginDrain is phase 1 of shutdown: reject all new registrations. It is also
// called by Shutdown and exposed for tests of the draining state.
func (m *ClusterMaster) BeginDrain() {
	m.state.Store(clusterStateDraining)
	m.reg.MarkClosing()
}

// Shutdown performs the ordered master shutdown within the given context budget
// (callers should pass a ~5s deadline to meet the SLA):
//
//	phase 1: stop accepting new registrations (registry closed to RegisterNode);
//	phase 2: notify every connected node with an Exit frame and wait briefly
//	         for peers to close themselves;
//	phase 3: close the listener last, then force-close any remaining
//	         connections and wait for all serve goroutines to exit.
//
// It returns a timeline report and an error only if the context expires before
// all connection goroutines exited (a leaked-connection signal).
func (m *ClusterMaster) Shutdown(ctx context.Context) (ShutdownReport, error) {
	report := ShutdownReport{StartedAt: time.Now()}

	// Phase 1: stop accepting new registrations.
	m.BeginDrain()
	report.DrainAt = time.Now()
	report.Phase1Drain = report.DrainAt.Sub(report.StartedAt)
	m.emit(ClusterEvent{Kind: EventShutdownPhase, At: report.DrainAt, Detail: "drain: reject new registrations"})

	// Phase 2: notify all slave nodes to exit.
	m.mu.Lock()
	conns := make([]*masterConn, 0, len(m.conns))
	for _, mc := range m.conns {
		conns = append(conns, mc)
	}
	m.mu.Unlock()
	exitFrame := &ClusterFrame{Type: FrameExit, Reason: "master is shutting down"}
	for _, mc := range conns {
		if err := mc.writeFrame(exitFrame); err != nil {
			m.log.Printf("cluster master exit notify conn %d failed: %v", mc.id, err)
		}
	}
	report.NotifiedConns = len(conns)
	report.ExitNotifiedAt = time.Now()
	report.Phase2Notify = report.ExitNotifiedAt.Sub(report.DrainAt)
	m.emit(ClusterEvent{Kind: EventShutdownPhase, At: report.ExitNotifiedAt, Detail: "exit notified", ConnID: uint64(len(conns))})

	// Give well-behaved peers a short grace period to close after Exit.
	grace := m.ShutdownGrace
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < grace {
			grace = remaining
		}
	}
	if grace > 0 {
		deadline := time.Now().Add(grace)
		// Poll until peers close themselves or the grace/budget expires.
		for m.ActiveConns() > 0 && time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Millisecond):
			}
		}
	}

	// Phase 3: close the listener LAST (after registration stopped and exit
	// notifications were sent).
	if m.ln != nil {
		_ = m.ln.Close()
	}
	report.ListenerClosedAt = time.Now()
	report.Phase3Listener = report.ListenerClosedAt.Sub(report.ExitNotifiedAt)
	m.state.Store(clusterStateClosed)
	m.emit(ClusterEvent{Kind: EventShutdownPhase, At: report.ListenerClosedAt, Detail: "listener closed"})

	// Close every remaining connection and wait for serve goroutines.
	m.mu.Lock()
	remaining := make([]*masterConn, 0, len(m.conns))
	for _, mc := range m.conns {
		remaining = append(remaining, mc)
	}
	m.mu.Unlock()
	for _, mc := range remaining {
		_ = mc.conn.Close()
	}

	done := make(chan struct{})
	go func() {
		m.serveWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		report.ActiveConnsLeft = m.ActiveConns()
		report.FinishedAt = time.Now()
		report.Total = report.FinishedAt.Sub(report.StartedAt)
		return report, errors.New("cluster master shutdown timed out waiting for connection goroutines")
	}

	report.ActiveConnsLeft = m.ActiveConns()
	report.NodesReclaimed = m.reg.CountNodes() // registry sessions are reclaimed as conns close
	report.FinishedAt = time.Now()
	report.Total = report.FinishedAt.Sub(report.StartedAt)
	return report, nil
}

func (m *ClusterMaster) emit(ev ClusterEvent) {
	if m.OnEvent != nil {
		m.OnEvent(ev)
	}
}

func isClosedConnErr(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, net.ErrClosed)
}

func itoa(v uint64) string {
	if v == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
