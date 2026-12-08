package topology

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ForwardMessage is a forwarded data-plane message delivered to a node handler.
type ForwardMessage struct {
	SrcNodeName string
	SrcNodeID   uint64
	SrcEpoch    uint64
	SrcSvcID    uint64
	DstSvcID    uint64
	Payload     []byte
}

// NameEvent is delivered to ClusterNode.NameHandler when the master broadcasts
// a global-name add/delete.
type NameEvent struct {
	Added    bool
	Bindings []NameBinding
}

// ClusterNodeConfig configures a ClusterNode (one slave node in the cluster).
type ClusterNodeConfig struct {
	MasterAddr string
	NodeName   string

	// DialTimeout bounds TCP dialing. Defaults to 3s.
	DialTimeout time.Duration
	// RPCTimeout bounds register/lookup request/response waits. Defaults to 5s.
	RPCTimeout time.Duration
	// HeartbeatInterval, when > 0, sends ping frames at this interval. The
	// master answers pong; a failed write tears the connection down.
	HeartbeatInterval time.Duration

	// OnForward handles forwarded messages. Must be non-blocking or hand off
	// to a channel quickly; it runs on the node's read loop goroutine.
	OnForward func(*ForwardMessage)
	// OnNameEvent receives NameAdd/NameDeleted broadcasts (cache invalidation).
	OnNameEvent func(NameEvent)
	// OnMasterExit is called when the master sends FrameExit (shutdown).
	OnMasterExit func()
	// OnForwardRejected is called when the master rejects a forward (stale or
	// disconnected destination).
	OnForwardRejected func(*ClusterFrame)

	Logger Logger
}

// ClusterNode is a slave-side cluster client. It owns one TCP connection to the
// master at a time and implements the full recovery flow: connect -> register
// node (obtain node id + fencing epoch) -> register global names; after a
// disconnect, Reconnect dials a fresh connection and repeats registration so
// the master installs a brand-new session and the old session stays fenced.
type ClusterNode struct {
	cfg ClusterNodeConfig
	log Logger

	connMu  sync.Mutex
	conn    net.Conn
	writeMu sync.Mutex // serializes frame writes on the current connection

	pendingMu sync.Mutex
	pending   map[uint64]chan *ClusterFrame
	reqSeq    atomic.Uint64

	session atomic.Pointer[NodeInfo]

	connected atomic.Bool
	closed    atomic.Bool // user-initiated Close

	readWG sync.WaitGroup
	hbStop chan struct{}

	rejectedCount atomic.Uint64

	cacheMu sync.RWMutex
	cache   map[string]NameBinding
}

// NewClusterNode creates a node client. Call ConnectAndRegister to establish the
// first session.
func NewClusterNode(cfg ClusterNodeConfig) *ClusterNode {
	if cfg.DialTimeout == 0 {
		cfg.DialTimeout = 3 * time.Second
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = nopLogger{}
	}
	return &ClusterNode{
		cfg:     cfg,
		log:     cfg.Logger,
		pending: make(map[uint64]chan *ClusterFrame),
		cache:   make(map[string]NameBinding),
		hbStop:  make(chan struct{}),
	}
}

// NodeName returns the configured node name.
func (n *ClusterNode) NodeName() string { return n.cfg.NodeName }

// Session returns the current registered session snapshot, or false before
// successful registration.
func (n *ClusterNode) Session() (NodeInfo, bool) {
	s := n.session.Load()
	if s == nil {
		return NodeInfo{}, false
	}
	return *s, true
}

// NodeID returns the current node number (0 before registration).
func (n *ClusterNode) NodeID() uint64 {
	if s := n.session.Load(); s != nil {
		return s.NodeID
	}
	return 0
}

// Epoch returns the current fencing epoch (0 before registration).
func (n *ClusterNode) Epoch() uint64 {
	if s := n.session.Load(); s != nil {
		return s.Epoch
	}
	return 0
}

// ConnID returns the master-assigned connection id of the current session.
func (n *ClusterNode) ConnID() uint64 {
	if s := n.session.Load(); s != nil {
		return s.ConnID
	}
	return 0
}

// IsConnected reports whether the TCP connection is up.
func (n *ClusterNode) IsConnected() bool { return n.connected.Load() }

// RejectedForwardCount returns how many forwards were rejected by the master.
func (n *ClusterNode) RejectedForwardCount() uint64 { return n.rejectedCount.Load() }

// CachedName returns the node's locally cached binding for a name (updated by
// registration responses and broadcast events).
func (n *ClusterNode) CachedName(name string) (NameBinding, bool) {
	n.cacheMu.RLock()
	defer n.cacheMu.RUnlock()
	b, ok := n.cache[name]
	return b, ok
}

// Connect dials the master, starts the read loop and registers the node name.
// On success the new session is stored and returned.
func (n *ClusterNode) ConnectAndRegister(ctx context.Context) (NodeInfo, error) {
	if err := n.dial(ctx); err != nil {
		return NodeInfo{}, err
	}
	resp, err := n.call(ctx, &ClusterFrame{Type: FrameRegisterNode, NodeName: n.cfg.NodeName}, n.cfg.RPCTimeout)
	if err != nil {
		n.teardownConn()
		return NodeInfo{}, err
	}
	if !resp.OK {
		n.teardownConn()
		return NodeInfo{}, errors.New("register node rejected: " + resp.Reason)
	}
	info := NodeInfo{
		NodeName: resp.NodeName, NodeID: resp.NodeID, Epoch: resp.Epoch, ConnID: resp.ConnID,
	}
	n.session.Store(&info)
	n.connected.Store(true)
	return info, nil
}

// RegisterNames registers the node's global service names on the current
// session and updates the local cache.
func (n *ClusterNode) RegisterNames(ctx context.Context, names []NameSpec) ([]NameBinding, error) {
	resp, err := n.call(ctx, &ClusterFrame{
		Type: FrameRegisterNames, NodeName: n.cfg.NodeName, Names: names,
	}, n.cfg.RPCTimeout)
	if err != nil {
		return nil, err
	}
	if !resp.OK {
		return nil, errors.New("register names rejected: " + resp.Reason)
	}
	n.cacheMu.Lock()
	for _, b := range resp.Bindings {
		n.cache[b.Name] = b
	}
	n.cacheMu.Unlock()
	return resp.Bindings, nil
}

// LookupName asks the master for the current binding of a global name.
func (n *ClusterNode) LookupName(ctx context.Context, name string) (NameBinding, bool, error) {
	resp, err := n.call(ctx, &ClusterFrame{Type: FrameLookupName, Name: name}, n.cfg.RPCTimeout)
	if err != nil {
		return NameBinding{}, false, err
	}
	if !resp.Found || resp.Binding == nil {
		return NameBinding{}, false, nil
	}
	return *resp.Binding, true, nil
}

// SendForward forwards an opaque payload to the binding's current session. The
// master re-resolves and fences the target; a rejection is observed via
// RejectedForwardCount / OnForwardRejected.
func (n *ClusterNode) SendForward(ctx context.Context, dst NameBinding, dstSvcID uint64, payload []byte) error {
	return n.write(&ClusterFrame{
		Type:        FrameForward,
		DstNodeID:   dst.NodeID,
		DstEpoch:    dst.Epoch,
		DstSvcID:    dstSvcID,
		SrcNodeName: n.cfg.NodeName,
		SrcNodeID:   n.NodeID(),
		SrcEpoch:    n.Epoch(),
		Payload:     payload,
	})
}

// SendForwardTo is the low-level forward used by tests to inject stale
// addressing (e.g. an old node id / epoch from a previous session).
func (n *ClusterNode) SendForwardTo(dstNodeID, dstEpoch, dstSvcID uint64, payload []byte) error {
	return n.write(&ClusterFrame{
		Type: FrameForward, DstNodeID: dstNodeID, DstEpoch: dstEpoch, DstSvcID: dstSvcID,
		SrcNodeName: n.cfg.NodeName, SrcNodeID: n.NodeID(), SrcEpoch: n.Epoch(),
		Payload: payload,
	})
}

// Ping sends a ping and waits for pong (used by tests and heartbeat checks).
func (n *ClusterNode) Ping(ctx context.Context) error {
	resp, err := n.call(ctx, &ClusterFrame{Type: FramePing}, n.cfg.RPCTimeout)
	if err != nil {
		return err
	}
	if resp.Type != FramePong {
		return errors.New("unexpected ping response: " + resp.Type)
	}
	return nil
}

// SimulateNetworkDrop abruptly closes the underlying TCP connection without
// marking the node closed. The read loop exits and the master reclaims the
// session; the node object can later Reconnect. This models a network jitter
// disconnect that the local OS reports promptly on loopback.
func (n *ClusterNode) SimulateNetworkDrop() {
	n.connMu.Lock()
	c := n.conn
	n.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
}

// Reconnect closes any current connection, dials the master again, registers
// the same node name (getting a fresh node id + epoch) and re-registers all
// names. It returns the new session and bindings.
//
// The old connection's server-side close may be processed before or after the
// new registration; ClusterRegistry fencing makes both orders converge to the
// new session valid and the old one invalid.
func (n *ClusterNode) Reconnect(ctx context.Context, names []NameSpec) (NodeInfo, []NameBinding, error) {
	// Tear down the old socket and wait for its read loop to stop.
	n.teardownConn()

	info, err := n.ConnectAndRegister(ctx)
	if err != nil {
		return NodeInfo{}, nil, err
	}
	var bindings []NameBinding
	if len(names) > 0 {
		bindings, err = n.RegisterNames(ctx, names)
		if err != nil {
			return info, nil, err
		}
	}
	// Drop stale cache entries that belonged to the old session; the
	// re-registration above repopulates this node's own names. Broadcasts from
	// the master (NameDeleted/NameAdd) keep other entries coherent.
	n.cacheMu.Lock()
	n.cache = make(map[string]NameBinding)
	for _, b := range bindings {
		n.cache[b.Name] = b
	}
	n.cacheMu.Unlock()
	return info, bindings, nil
}

// Close gracefully shuts the node client down: sends Exit (best effort),
// closes the socket and waits for the read loop. It is idempotent.
func (n *ClusterNode) Close() error {
	n.closed.Store(true)
	// Stop heartbeat goroutine if running.
	select {
	case <-n.hbStop:
	default:
		close(n.hbStop)
	}
	n.connMu.Lock()
	c := n.conn
	n.connMu.Unlock()
	if c != nil {
		_ = n.writeTo(c, &ClusterFrame{Type: FrameExit})
		_ = c.Close()
	}
	n.readWG.Wait()
	n.connected.Store(false)
	return nil
}

func (n *ClusterNode) dial(ctx context.Context) error {
	d := net.Dialer{Timeout: n.cfg.DialTimeout}
	c, err := d.DialContext(ctx, "tcp", n.cfg.MasterAddr)
	if err != nil {
		return err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
	}

	n.connMu.Lock()
	// If a previous read loop is still around (should not normally happen),
	// release it.
	old := n.conn
	n.conn = c
	n.connMu.Unlock()
	if old != nil {
		_ = old.Close()
	}

	// Fresh pending map for the new connection.
	n.pendingMu.Lock()
	n.pending = make(map[uint64]chan *ClusterFrame)
	n.pendingMu.Unlock()

	n.readWG.Add(1)
	go n.readLoop(c)

	if n.cfg.HeartbeatInterval > 0 {
		go n.heartbeatLoop(c)
	}
	return nil
}

func (n *ClusterNode) readLoop(c net.Conn) {
	defer n.readWG.Done()
	defer n.connected.Store(false)
	for {
		f, err := readClusterFrame(c)
		if err != nil {
			if !n.closed.Load() && !isClosedConnErr(err) {
				n.log.Printf("cluster node %s read error: %v", n.cfg.NodeName, err)
			}
			return
		}
		n.dispatch(f)
	}
}

func (n *ClusterNode) heartbeatLoop(c net.Conn) {
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-n.hbStop:
			return
		case <-ticker.C:
			if err := n.writeTo(c, &ClusterFrame{Type: FramePing}); err != nil {
				_ = c.Close()
				return
			}
		}
	}
}

func (n *ClusterNode) dispatch(f *ClusterFrame) {
	// Correlated RPC responses.
	if f.ReqID != 0 {
		n.pendingMu.Lock()
		ch := n.pending[f.ReqID]
		n.pendingMu.Unlock()
		if ch != nil {
			select {
			case ch <- f:
			default:
			}
			return
		}
	}

	switch f.Type {
	case FrameNameAdd:
		n.cacheMu.Lock()
		for _, b := range f.Bindings {
			n.cache[b.Name] = b
		}
		n.cacheMu.Unlock()
		if n.cfg.OnNameEvent != nil {
			n.cfg.OnNameEvent(NameEvent{Added: true, Bindings: f.Bindings})
		}
	case FrameNameDeleted:
		n.cacheMu.Lock()
		for _, b := range f.Removed {
			delete(n.cache, b.Name)
		}
		n.cacheMu.Unlock()
		if n.cfg.OnNameEvent != nil {
			n.cfg.OnNameEvent(NameEvent{Added: false, Bindings: f.Removed})
		}
	case FrameForward:
		if n.cfg.OnForward != nil {
			n.cfg.OnForward(&ForwardMessage{
				SrcNodeName: f.SrcNodeName, SrcNodeID: f.SrcNodeID, SrcEpoch: f.SrcEpoch,
				SrcSvcID: f.SrcSvcID, DstSvcID: f.DstSvcID, Payload: f.Payload,
			})
		}
	case FrameForwardRejected:
		n.rejectedCount.Add(1)
		if n.cfg.OnForwardRejected != nil {
			n.cfg.OnForwardRejected(f)
		}
	case FrameExit:
		n.log.Printf("cluster node %s received exit from master", n.cfg.NodeName)
		if n.cfg.OnMasterExit != nil {
			n.cfg.OnMasterExit()
		}
		// Close the socket; the read loop exits and the node is disconnected.
		n.connMu.Lock()
		c := n.conn
		n.connMu.Unlock()
		if c != nil {
			_ = c.Close()
		}
	case FramePong:
		// Routed via pending when a Ping RPC was used; unsolicited pongs ignored.
	case FrameError:
		n.log.Printf("cluster node %s received error: %s", n.cfg.NodeName, f.Reason)
	default:
		n.log.Printf("cluster node %s received unhandled frame %s", n.cfg.NodeName, f.Type)
	}
}

func (n *ClusterNode) call(ctx context.Context, f *ClusterFrame, timeout time.Duration) (*ClusterFrame, error) {
	if f.ReqID == 0 {
		f.ReqID = n.reqSeq.Add(1)
	}
	ch := make(chan *ClusterFrame, 1)
	n.pendingMu.Lock()
	n.pending[f.ReqID] = ch
	n.pendingMu.Unlock()
	defer func() {
		n.pendingMu.Lock()
		delete(n.pending, f.ReqID)
		n.pendingMu.Unlock()
	}()

	if err := n.write(f); err != nil {
		return nil, err
	}

	timeoutTimer := time.NewTimer(timeout)
	defer timeoutTimer.Stop()
	select {
	case resp := <-ch:
		return resp, nil
	case <-timeoutTimer.C:
		return nil, errors.New("topology: cluster RPC timeout for " + f.Type)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (n *ClusterNode) write(f *ClusterFrame) error {
	n.connMu.Lock()
	c := n.conn
	n.connMu.Unlock()
	if c == nil {
		return errors.New("topology: cluster node is not connected")
	}
	return n.writeTo(c, f)
}

func (n *ClusterNode) writeTo(c net.Conn, f *ClusterFrame) error {
	// Serialize concurrent writes (RPC calls, heartbeats and forwards may
	// originate from different goroutines).
	n.writeMu.Lock()
	defer n.writeMu.Unlock()
	_ = c.SetWriteDeadline(time.Now().Add(10 * time.Second))
	err := writeClusterFrame(c, f)
	_ = c.SetWriteDeadline(time.Time{})
	return err
}

func (n *ClusterNode) teardownConn() {
	n.closed.Store(false) // Reconnect wants the node object reusable
	n.connMu.Lock()
	c := n.conn
	n.conn = nil
	n.connMu.Unlock()
	if c != nil {
		_ = c.Close()
	}
	n.readWG.Wait()
	n.connected.Store(false)
}
