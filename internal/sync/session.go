package sync

import (
	"cmp"
	"slices"
	"strconv"
	"strings"
	gosync "sync"
	"time"
	"unicode/utf8"

	"github.com/SyncYomi/SyncYomi/internal/domain"
)

const (
	idleLimitWithoutStart = 2 * time.Minute
	idleLimitAfterStart   = 30 * time.Minute
	maxOpenSessionsPerKey = 50

	maxSessionDeviceKeyBytes = 128

	// failedRequestGrace is how long a session stays listed after its last
	// request failed and no terminal event arrived, the window in which a
	// client may retry. It settles as interrupted inside the five seconds the
	// progress page allows, instead of lingering as syncing.
	failedRequestGrace = 2 * time.Second
)

func sessionDeviceKey(dev domain.DeviceInfo) string {
	return strings.ToValidUTF8(dev.Key(), "")
}

func isTrackable(apiKey string, dev domain.DeviceInfo) bool {
	key := sessionDeviceKey(dev)
	return apiKey != "" && key != "" && len(key) <= maxSessionDeviceKeyBytes
}

type mergeObservation struct {
	full          bool
	uploadedItems int
	sentItems     int
	bytesReceived int64
	changes       domain.SyncChanges
}

type closedSync struct {
	apiKey     string
	entry      domain.SyncLogEntry
	sawRequest bool
	hasMerged  bool
}

type syncSession struct {
	id            string
	deviceID      string
	deviceName    string
	startedAt     time.Time
	lastActiveAt  time.Time
	startReported bool
	replaced      bool
	sawRequest    bool
	hasMerged     bool
	inFlight      int
	failureSeen   bool
	failedAt      time.Time
	full          bool
	uploadedItems int
	sentItems     int
	bytesReceived int64
	changes       domain.SyncChanges
	progress      sessionProgress
}

func (s *syncSession) kind() domain.SyncLogKind {
	if s.full {
		return domain.SyncLogKindFull
	}
	return domain.SyncLogKindDelta
}

func (s *syncSession) protocol() string {
	if s.sawRequest {
		return ProtocolV2
	}
	return ""
}

func (s *syncSession) idleLimit() time.Duration {
	if s.startReported {
		return idleLimitAfterStart
	}
	return idleLimitWithoutStart
}

func (s *syncSession) isIdle(now time.Time) bool {
	return s.inFlight == 0 && now.Sub(s.lastActiveAt) >= s.idleLimit()
}

// failedRequest is true once the session's last in-flight request ended badly
// and the client has had its grace window to retry.
func (s *syncSession) failedRequest(now time.Time) bool {
	return s.failureSeen && s.inFlight == 0 && now.Sub(s.failedAt) >= failedRequestGrace
}

// settled reports whether the session is worth a history row: it merged
// something, reported a start, still has a request in flight, or a request
// failed. A bare capabilities probe that already ended leaves nothing.
func (s *syncSession) settled() bool {
	return s.hasMerged || s.startReported || s.inFlight > 0 || s.failureSeen
}

func (s *syncSession) abandon(apiKey string, status domain.SyncLogStatus) []closedSync {
	if !s.settled() {
		return nil
	}
	return []closedSync{s.close(apiKey, status, "", s.lastActiveAt)}
}

func (s *syncSession) close(apiKey string, status domain.SyncLogStatus, message string, finishedAt time.Time) closedSync {
	return closedSync{
		apiKey:     apiKey,
		sawRequest: s.sawRequest,
		hasMerged:  s.hasMerged,
		entry: domain.SyncLogEntry{
			SessionID:     s.id,
			DeviceID:      s.deviceID,
			DeviceName:    s.deviceName,
			Protocol:      s.protocol(),
			Kind:          s.kind(),
			Status:        status,
			Message:       message,
			StartedAt:     s.startedAt,
			FinishedAt:    finishedAt,
			DurationMS:    finishedAt.Sub(s.startedAt).Milliseconds(),
			UploadedItems: s.uploadedItems,
			SentItems:     s.sentItems,
			BytesReceived: s.bytesReceived,
			Changes:       s.changes,
		},
	}
}

type sessionTracker struct {
	mu            gosync.Mutex
	now           func() time.Time
	onClosed      func(closedSync)
	open          map[string]map[string]*syncSession
	nextSessionID int64
}

func newSessionTracker(now func() time.Time, onClosed func(closedSync)) *sessionTracker {
	return &sessionTracker{now: now, onClosed: onClosed, open: map[string]map[string]*syncSession{}}
}

func (t *sessionTracker) newIDLocked() string {
	t.nextSessionID++
	return strconv.FormatInt(t.nextSessionID, 36)
}

func (t *sessionTracker) emit(closed []closedSync) {
	for _, c := range closed {
		t.onClosed(c)
	}
}

func (t *sessionTracker) touchLocked(apiKey string, dev domain.DeviceInfo, now time.Time) (*syncSession, []closedSync) {
	sessions := t.open[apiKey]
	if sessions == nil {
		sessions = map[string]*syncSession{}
		t.open[apiKey] = sessions
	}
	device := sessionDeviceKey(dev)
	session := sessions[device]
	var evicted []closedSync
	if session == nil {
		evicted = t.makeRoomLocked(apiKey)
		session = &syncSession{id: t.newIDLocked(), deviceID: device, startedAt: now}
		sessions[device] = session
	}
	session.lastActiveAt = now
	if name := domain.CleanDeviceLabel(dev.Name); name != "" {
		session.deviceName = name
	}
	return session, evicted
}

func (t *sessionTracker) makeRoomLocked(apiKey string) []closedSync {
	sessions := t.open[apiKey]
	var evicted []closedSync
	for len(sessions) >= maxOpenSessionsPerKey {
		victim := ""
		for key, s := range sessions {
			if victim == "" || s.evictsBefore(sessions[victim]) {
				victim = key
			}
		}
		evicted = append(evicted, sessions[victim].abandon(apiKey, domain.SyncLogStatusUnreported)...)
		delete(sessions, victim)
	}
	return evicted
}

func (s *syncSession) evictionRank() int {
	switch {
	case s.inFlight > 0:
		return 2
	case s.hasMerged || s.startReported:
		return 1
	}
	return 0
}

func (s *syncSession) evictsBefore(o *syncSession) bool {
	return cmp.Or(cmp.Compare(s.evictionRank(), o.evictionRank()), s.lastActiveAt.Compare(o.lastActiveAt)) < 0
}

func (t *sessionTracker) observe(apiKey string, dev domain.DeviceInfo, update func(*syncSession)) {
	if !isTrackable(apiKey, dev) {
		return
	}
	t.mu.Lock()
	session, evicted := t.touchLocked(apiKey, dev, t.now())
	update(session)
	t.mu.Unlock()
	t.emit(evicted)
}

func (t *sessionTracker) request(apiKey string, dev domain.DeviceInfo) (finished func()) {
	session := t.openRequest(apiKey, dev)
	if session == nil {
		return func() {}
	}
	var once gosync.Once
	return func() {
		once.Do(func() { t.endRequest(session, false) })
	}
}

func (t *sessionTracker) openRequest(apiKey string, dev domain.DeviceInfo) *syncSession {
	var session *syncSession
	t.observe(apiKey, dev, func(s *syncSession) {
		s.sawRequest = true
		s.replaced = false
		s.failureSeen = false
		s.inFlight++
		session = s
	})
	return session
}

func (t *sessionTracker) endRequest(session *syncSession, failed bool) {
	if session == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if session.inFlight > 0 {
		session.inFlight--
	}
	session.lastActiveAt = t.now()
	if failed {
		session.failureSeen = true
		session.failedAt = session.lastActiveAt
	}
}

// failRequest marks the session of a request that the server could not
// complete (a broken body, a store error, a client that left mid-upload) as
// failed, so it is settled as interrupted shortly after instead of lingering
// until the two-minute idle limit.
func (t *sessionTracker) failRequest(apiKey string, dev domain.DeviceInfo, sessionID string) {
	if !isTrackable(apiKey, dev) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.open[apiKey][sessionDeviceKey(dev)]
	if s == nil || (sessionID != "" && s.id != sessionID) {
		return
	}
	s.lastActiveAt = t.now()
	s.failureSeen = true
	s.failedAt = s.lastActiveAt
}

// currentSessionID is the identity of the session a request joined, so an
// observation that arrives after the device started another sync cannot be
// counted into the new one.
func (t *sessionTracker) currentSessionID(apiKey string, dev domain.DeviceInfo) string {
	if !isTrackable(apiKey, dev) {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if s := t.open[apiKey][sessionDeviceKey(dev)]; s != nil {
		return s.id
	}
	return ""
}

func (t *sessionTracker) merged(apiKey string, dev domain.DeviceInfo, o mergeObservation) {
	t.mergedFor(apiKey, dev, "", o)
}

func (t *sessionTracker) mergedFor(apiKey string, dev domain.DeviceInfo, sessionID string, o mergeObservation) {
	t.mu.Lock()
	defer t.mu.Unlock()
	s := t.open[apiKey][sessionDeviceKey(dev)]
	if s == nil {
		return
	}
	if sessionID != "" && s.id != sessionID {
		return
	}
	s.lastActiveAt = t.now()
	s.sawRequest = true
	s.hasMerged = true
	s.replaced = false
	s.full = s.full || o.full
	s.uploadedItems += o.uploadedItems
	s.sentItems += o.sentItems
	s.bytesReceived += o.bytesReceived
	s.changes = s.changes.Plus(o.changes)
}

// started treats a second start report as a new sync, because a client that
// crashed never reports the end of the first. The replaced session's late
// reports are kept off the new one by the session identity.
func (t *sessionTracker) started(apiKey string, dev domain.DeviceInfo) {
	if !isTrackable(apiKey, dev) {
		return
	}
	t.mu.Lock()
	now := t.now()
	var closed []closedSync
	device := sessionDeviceKey(dev)
	if previous := t.open[apiKey][device]; previous != nil && previous.startReported && previous.sawRequest {
		closed = previous.abandon(apiKey, domain.SyncLogStatusUnreported)
		delete(t.open[apiKey], device)
	}
	session, evicted := t.touchLocked(apiKey, dev, now)
	session.startReported = true
	session.replaced = len(closed) > 0
	t.mu.Unlock()
	t.emit(append(closed, evicted...))
}

// finish closes the device's session on a terminal event. It reports whether
// the event was taken as the end of the current session. A terminal event for
// a session that no longer exists — a repeat of an already recorded ending, or
// a late report from a session a new start replaced — is ignored, so it can
// never rewrite the new session's state.
func (t *sessionTracker) finish(apiKey string, dev domain.DeviceInfo, status domain.SyncLogStatus, message string) (closed closedSync, accepted bool) {
	if !isTrackable(apiKey, dev) {
		return closedSync{}, false
	}
	t.mu.Lock()
	now := t.now()
	device := sessionDeviceKey(dev)
	session := t.open[apiKey][device]
	if session == nil {
		t.mu.Unlock()
		return closedSync{}, false
	}
	// A session a start just replaced has not proven itself yet: the first
	// terminal event after it belongs to the sync that just ended, not to it.
	if session.replaced && !session.sawRequest && !session.hasMerged {
		t.mu.Unlock()
		return closedSync{}, false
	}
	if name := domain.CleanDeviceLabel(dev.Name); name != "" {
		session.deviceName = name
	}
	t.removeLocked(apiKey, device)
	closed = session.close(apiKey, status, failureMessage(status, message), now)
	t.mu.Unlock()
	t.onClosed(closed)
	return closed, true
}

func (t *sessionTracker) removeLocked(apiKey, device string) {
	delete(t.open[apiKey], device)
	if len(t.open[apiKey]) == 0 {
		delete(t.open, apiKey)
	}
}

func failureMessage(status domain.SyncLogStatus, message string) string {
	if status != domain.SyncLogStatusFailed && status != domain.SyncLogStatusError {
		return ""
	}
	message = strings.ToValidUTF8(message, "")
	if utf8.RuneCountInString(message) > domain.SyncLogMaxMessageRunes {
		message = string([]rune(message)[:domain.SyncLogMaxMessageRunes])
	}
	return message
}

// removed: isSyncing/partsOutstanding live in progress.go
func (t *sessionTracker) expireIdle() {
	t.mu.Lock()
	now := t.now()
	var closed []closedSync
	for apiKey, sessions := range t.open {
		for device, s := range sessions {
			var status domain.SyncLogStatus
			switch {
			case s.failedRequest(now):
				status = domain.SyncLogStatusInterrupted
			case s.isIdle(now):
				status = domain.SyncLogStatusUnreported
			default:
				continue
			}
			closed = append(closed, s.abandon(apiKey, status)...)
			t.removeLocked(apiKey, device)
		}
	}
	t.mu.Unlock()
	t.emitSorted(closed)
}

// closeAll settles every open session on shutdown. Nothing may keep saying it
// is syncing after the process stops.
func (t *sessionTracker) closeAll() {
	t.mu.Lock()
	var closed []closedSync
	for apiKey, sessions := range t.open {
		for device, s := range sessions {
			closed = append(closed, s.abandon(apiKey, domain.SyncLogStatusInterrupted)...)
			t.removeLocked(apiKey, device)
		}
	}
	t.mu.Unlock()
	t.emitSorted(closed)
}

func (t *sessionTracker) emitSorted(closed []closedSync) {
	slices.SortFunc(closed, func(a, b closedSync) int { return a.entry.StartedAt.Compare(b.entry.StartedAt) })
	t.emit(closed)
}

func (t *sessionTracker) openSyncs(apiKey string) []domain.OpenSync {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]domain.OpenSync, 0, len(t.open[apiKey]))
	for _, s := range t.open[apiKey] {
		out = append(out, domain.OpenSync{
			SessionID:     s.id,
			DeviceID:      s.deviceID,
			DeviceName:    s.deviceName,
			Protocol:      s.protocol(),
			Kind:          s.kind(),
			StartedAt:     s.startedAt,
			LastActiveAt:  s.lastActiveAt,
			UploadedItems: s.uploadedItems,
			SentItems:     s.sentItems,
			BytesReceived: s.bytesReceived,
			Changes:       s.changes,
		})
	}
	slices.SortFunc(out, func(a, b domain.OpenSync) int {
		return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.DeviceID, b.DeviceID))
	})
	return out
}
