// Package dualchannel implements the independent recovery lifecycle of the two
// upstream connections maintained by the Matrix<->Meta bridge:
//
//   - ChannelMeta: the Meta main channel (Messenger / Instagram) carrying the
//     ordinary messaging traffic and the account credentials;
//   - ChannelE2EE: the WhatsApp encrypted channel (E2EE) carried through the
//     Meta/instameow stack.
//
// The two channels recover independently, but every status update is folded
// into a single merged account state reported to Matrix/users. The merge
// contract implemented here is:
//
//   - If the Meta (main) channel reports bad credentials, the whole account is
//     BAD_CREDENTIALS. Only a main-channel credential failure produces an
//     account-level credential error.
//   - If the main channel is healthy (CONNECTED) while the E2EE channel is
//     faulty, the account stays CONNECTED and the E2EE diagnostic is attached
//     as a note/error detail. An E2EE credential-style failure never escalates
//     to an account credential error.
//   - While the main channel itself is connecting / transiently failing /
//     terminally failed, the merged event follows the main channel's worst
//     status; the E2EE detail is preserved alongside it.
//
// Updates are fenced by a per-channel connection generation (epoch): a
// callback belonging to an old connection can never overwrite the state of a
// newer connection.
//
// The package is standard-library-only so the acceptance simulation and its
// tests run without downloading the bridge's heavy dependency tree.
package dualchannel

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Channel identifies one of the two independently recovered connections.
type Channel string

const (
	// ChannelMeta is the Meta main channel.
	ChannelMeta Channel = "meta"
	// ChannelE2EE is the WhatsApp end-to-end-encrypted channel.
	ChannelE2EE Channel = "e2ee"
)

// Status is the channel-level lifecycle state.
type Status int

const (
	// StatusIdle means the channel has never been started.
	StatusIdle Status = iota
	// StatusConnecting means a connection attempt is in flight.
	StatusConnecting
	// StatusConnected means the channel is fully usable.
	StatusConnected
	// StatusTransient means a temporary network/upstream failure and a
	// bounded backoff reconnect is scheduled.
	StatusTransient
	// StatusFailed is a channel-level terminal failure (retries exhausted or
	// a permanent upstream error). A later explicit reconnect may recover it.
	StatusFailed
	// StatusBadCredentials is a credential invalidation on this channel.
	// For ChannelE2EE it is intentionally downgraded by the merge.
	StatusBadCredentials
)

// String returns a stable lowercase identifier for logs and test reports.
func (s Status) String() string {
	switch s {
	case StatusConnecting:
		return "connecting"
	case StatusConnected:
		return "connected"
	case StatusTransient:
		return "transient_disconnect"
	case StatusFailed:
		return "unknown_error"
	case StatusBadCredentials:
		return "bad_credentials"
	default:
		return "idle"
	}
}

// Canonical bridgev2 status event names. These are the exact string values of
// maunium.net/go/mautrix/bridgev2/status.BridgeStateEvent, kept as constants
// here so the connector adapter can assign them without importing the heavy
// module in the simulation core.
const (
	EventConnecting          = "CONNECTING"
	EventConnected           = "CONNECTED"
	EventTransientDisconnect = "TRANSIENT_DISCONNECT"
	EventUnknownError        = "UNKNOWN_ERROR"
	EventBadCredentials      = "BAD_CREDENTIALS"
)

// Account event names produced by Merge.
const (
	AccountConnecting          = EventConnecting
	AccountConnected           = EventConnected
	AccountTransientDisconnect = EventTransientDisconnect
	AccountUnknownError        = EventUnknownError
	AccountBadCredentials      = EventBadCredentials
)

// ChannelState is a point-in-time snapshot of one channel.
type ChannelState struct {
	Channel Channel
	Status  Status
	// Reason is a short machine-readable error code (e.g. "WAConnectError").
	Reason string
	// Message is the human-readable diagnostic attached to the state.
	Message string
	// Generation is the connection epoch that produced this state. Updates
	// with a generation older than the channel's current epoch are rejected.
	Generation uint64
	// At is the observation time. Zero is allowed and treated as time.Now by
	// the merger when recording snapshots.
	At time.Time
}

// AccountState is the single merged view of both channels.
type AccountState struct {
	// Event is the canonical bridge state event to send outward.
	Event string
	// Meta is the latest accepted Meta channel state.
	Meta ChannelState
	// E2EE is the latest accepted E2EE channel state.
	E2EE ChannelState
	// Detail is the primary user-visible error description for the merged
	// event (meta error when the main channel is unhealthy, otherwise the
	// E2EE note when only the encrypted channel is faulty).
	Detail string
	// Reason is the machine-readable code for Detail.
	Reason string
	// E2EENote carries the encrypted-channel diagnostic when the account
	// remains CONNECTED because the main channel is healthy.
	E2EENote string
	// CredentialChannel is non-empty exactly when the merged event is
	// BAD_CREDENTIALS and identifies the channel whose credentials failed.
	// The merge contract guarantees this is always ChannelMeta.
	CredentialChannel Channel
	// Sequence is the monotonic number of accepted updates that produced this
	// snapshot (1-based).
	Sequence uint64
	// At is when the merge was computed.
	At time.Time
}

// Unhealthy reports whether the channel is not in a usable connected state.
func (c ChannelState) Unhealthy() bool {
	return c.Status != StatusConnected && c.Status != StatusIdle
}

// note returns the best diagnostic text for the channel.
func (c ChannelState) note() (reason, message string) {
	if c.Message != "" {
		return c.Reason, c.Message
	}
	return c.Reason, c.Reason
}

// Merge combines the two channel snapshots into one account state using the
// documented contract. It is a pure function: no locks, no allocation beyond
// the returned struct, and safe to call concurrently. It is the function whose
// P95 latency is measured by TestStateLatency.
func Merge(meta, e2ee ChannelState) AccountState {
	now := time.Now()
	out := AccountState{Meta: meta, E2EE: e2ee, At: now}

	// Rule 1: a main-channel credential failure is the only account-level
	// credential error. E2EE credential failures never reach this branch.
	if meta.Status == StatusBadCredentials {
		out.Event = AccountBadCredentials
		out.CredentialChannel = ChannelMeta
		out.Reason, out.Detail = meta.note()
		if e2ee.Unhealthy() {
			_, out.E2EENote = e2ee.note()
		}
		return out
	}

	metaWorse := meta.Status != StatusConnected && meta.Status != StatusIdle
	if metaWorse {
		// Rule 2: the main channel is the primary connection; while it is
		// not healthy the merged event follows its lifecycle status.
		switch meta.Status {
		case StatusConnecting:
			out.Event = AccountConnecting
		case StatusTransient:
			out.Event = AccountTransientDisconnect
		case StatusFailed:
			out.Event = AccountUnknownError
		default:
			out.Event = AccountUnknownError
		}
		out.Reason, out.Detail = meta.note()
		if e2ee.Unhealthy() {
			_, out.E2EENote = e2ee.note()
		}
		return out
	}

	// Rule 3: the main channel is healthy. The account stays CONNECTED even
	// when the encrypted channel is down; its diagnostic is attached as a note.
	out.Event = AccountConnected
	if e2ee.Unhealthy() {
		out.Reason, out.E2EENote = e2ee.note()
		// The merged connected event carries the E2EE error as its detail so
		// bridges/clients that only read the top-level error still see it.
		out.Detail = out.E2EENote
		out.Reason = e2ee.Reason
	}
	return out
}

// UpdateResult describes the outcome of a Merger.Update call.
type UpdateResult struct {
	// State is the merged snapshot after the update (or the current snapshot
	// when the update was rejected as stale).
	State AccountState
	// Accepted is false when the update was discarded because its generation
	// is older than the channel's current epoch.
	Accepted bool
	// Stale is true when the update was rejected by the epoch fence.
	Stale bool
}

// StateListener receives every accepted merged snapshot. The callback must not
// call back into the Merger synchronously in a way that deadlocks; listeners
// are invoked outside the merger lock.
type StateListener func(AccountState)

// Merger is the thread-safe, epoch-fenced holder of the two channel states.
type Merger struct {
	mu        sync.RWMutex
	meta      ChannelState
	e2ee      ChannelState
	gen       map[Channel]uint64
	sequence  uint64
	listeners []StateListener

	// accepted/rejected counters for observability and tests.
	accepted atomic.Int64
	stale    atomic.Int64
}

// NewMerger creates an empty merger. Both channels start as StatusIdle; callers
// typically push StatusConnecting for both when a connection cycle starts.
func NewMerger() *Merger {
	return &Merger{gen: make(map[Channel]uint64, 2)}
}

// AddListener registers a callback for accepted state updates.
func (m *Merger) AddListener(l StateListener) {
	if l == nil {
		return
	}
	m.mu.Lock()
	m.listeners = append(m.listeners, l)
	m.mu.Unlock()
}

// Snapshot returns the current merged account state.
func (m *Merger) Snapshot() AccountState {
	m.mu.RLock()
	meta, e2ee := m.meta, m.e2ee
	seq := m.sequence
	m.mu.RUnlock()
	out := Merge(meta, e2ee)
	out.Sequence = seq
	return out
}

// ChannelSnapshot returns the latest accepted state for one channel.
func (m *Merger) ChannelSnapshot(ch Channel) ChannelState {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if ch == ChannelMeta {
		return m.meta
	}
	return m.e2ee
}

// Counters returns the number of accepted and stale-rejected updates.
func (m *Merger) Counters() (accepted, stale int64) {
	return m.accepted.Load(), m.stale.Load()
}

// Update applies a channel state update, fencing out callbacks from older
// connection generations.
func (m *Merger) Update(st ChannelState) UpdateResult {
	m.mu.Lock()
	currentGen := m.gen[st.Channel]
	if st.Generation < currentGen {
		m.stale.Add(1)
		snapshot := m.buildSnapshotLocked()
		m.mu.Unlock()
		return UpdateResult{State: snapshot, Accepted: false, Stale: true}
	}
	m.gen[st.Channel] = st.Generation
	if st.At.IsZero() {
		st.At = time.Now()
	}
	switch st.Channel {
	case ChannelMeta:
		m.meta = st
	case ChannelE2EE:
		m.e2ee = st
	default:
		// Unknown channel: accept into the merge anyway but keep it out of the
		// two known slots? Treat as no-op for storage but count accepted.
	}
	m.sequence++
	snapshot := m.buildSnapshotLocked()
	listeners := append([]StateListener(nil), m.listeners...)
	m.mu.Unlock()

	m.accepted.Add(1)
	for _, l := range listeners {
		l(snapshot)
	}
	return UpdateResult{State: snapshot, Accepted: true}
}

// Reset clears all channel state and generation fences. It is used by a full
// disconnect/logout teardown. The next connection cycle starts from zero.
func (m *Merger) Reset() {
	m.mu.Lock()
	m.meta = ChannelState{Channel: ChannelMeta}
	m.e2ee = ChannelState{Channel: ChannelE2EE}
	m.gen = make(map[Channel]uint64, 2)
	m.sequence = 0
	m.mu.Unlock()
}

func (m *Merger) buildSnapshotLocked() AccountState {
	out := Merge(m.meta, m.e2ee)
	out.Sequence = m.sequence
	return out
}

// EventLog records merged state events with monotonic observation times. It
// is a test/acceptance helper used to assert the state event sequence and
// convergence timing.
type EventLog struct {
	mu     sync.Mutex
	events []EventRecord
}

// EventRecord is one observed merged state transition.
type EventRecord struct {
	Seq      uint64
	Event    string
	Detail   string
	E2EENote string
	At       time.Time
	// SinceStart is the offset from the log's creation (or a supplied base).
	SinceStart time.Duration
}

// NewEventLog creates an empty event log starting at now.
func NewEventLog() *EventLog {
	return &EventLog{}
}

// Record appends an event. It is safe for concurrent use.
func (l *EventLog) Record(s AccountState) {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := EventRecord{
		Seq:      s.Sequence,
		Event:    s.Event,
		Detail:   s.Detail,
		E2EENote: s.E2EENote,
		At:       s.At,
	}
	l.events = append(l.events, rec)
}

// Events returns a copy of the recorded events.
func (l *EventLog) Events() []EventRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]EventRecord, len(l.events))
	copy(out, l.events)
	return out
}

// EventNames returns just the canonical event names in order.
func (l *EventLog) EventNames() []string {
	evs := l.Events()
	out := make([]string, len(evs))
	for i, e := range evs {
		out[i] = e.Event
	}
	return out
}

// CountEvent returns how many records have the given event name.
func (l *EventLog) CountEvent(name string) int {
	n := 0
	for _, e := range l.Events() {
		if e.Event == name {
			n++
		}
	}
	return n
}

// LastEvent returns the most recent event record and true if the log is non-empty.
func (l *EventLog) LastEvent() (EventRecord, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.events) == 0 {
		return EventRecord{}, false
	}
	return l.events[len(l.events)-1], true
}

// WaitForEvent polls the log until an event matching pred appears or the
// deadline elapses. It returns the matched record and whether it was found.
// The polling interval is small to keep convergence measurements accurate.
func (l *EventLog) WaitForEvent(deadline time.Time, pred func(EventRecord) bool) (EventRecord, bool) {
	interval := 2 * time.Millisecond
	for time.Now().Before(deadline) {
		for _, e := range l.Events() {
			if pred(e) {
				return e, true
			}
		}
		time.Sleep(interval)
	}
	for _, e := range l.Events() {
		if pred(e) {
			return e, true
		}
	}
	return EventRecord{}, false
}

// P95 returns the 95th percentile of the supplied durations using the nearest-rank
// method (the smallest value v such that at least 95% of samples are <= v).
func P95(durations []time.Duration) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	// nearest rank: ceil(0.95 * n), 1-based index -> index-1.
	rank := int(float64(len(sorted))*0.95 + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
