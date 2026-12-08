package sync

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"runtime/debug"
	"slices"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/SyncYomi/SyncYomi/internal/domain"
	"github.com/rs/zerolog"
)

const (
	progressQuietLimit = idleLimitWithoutStart

	// settleLimit bounds how long a request-less session stays on the progress
	// page. A session whose terminal event never arrived is dropped within this
	// window, so a device that disconnects mid-sync stops reading as syncing.
	settleLimit = 5 * time.Second
)

type UploadInfo struct {
	Full          bool
	Part          *Part
	ExpectedBytes int64
}

type sessionProgress struct {
	active       map[*RequestProgress]struct{}
	full         bool
	partsTotal   int
	partsDone    map[int]struct{}
	displayName  string
	nameResolved bool
}

type sessionSnapshot struct {
	domain.SyncProgress
	nameResolved bool
}

type RequestProgress struct {
	tracker   *sessionTracker
	log       zerolog.Logger
	session   *syncSession
	apiKey    string
	deviceKey string
	sessionID string
	finished  func()
	end       gosync.Once
	ended     bool
	upload    UploadInfo
	received  atomic.Int64
	stage     domain.SyncStage
}

func UntrackedRequest(finished func()) *RequestProgress {
	return &RequestProgress{finished: finished, stage: domain.SyncStageWaiting}
}

func stageRank(stage domain.SyncStage) int {
	switch stage {
	case domain.SyncStageReceiving:
		return 1
	case domain.SyncStageMerging:
		return 2
	case domain.SyncStageSending:
		return 3
	default:
		return 0
	}
}

// SessionID identifies the session this request belongs to, so an observation
// made when the request finishes is not counted into a session the device may
// have started since.
func (p *RequestProgress) SessionID() string {
	if p == nil {
		return ""
	}
	return p.sessionID
}

func (s *syncSession) snapshot() sessionSnapshot {
	sp := &s.progress
	out := domain.SyncProgress{
		SessionID:     s.id,
		DeviceID:      s.deviceID,
		DeviceName:    cmp.Or(sp.displayName, s.deviceName),
		Kind:          domain.SyncLogKindDelta,
		Stage:         domain.SyncStageWaiting,
		BytesReceived: s.bytesReceived,
		UploadedItems: s.uploadedItems,
		SentItems:     s.sentItems,
		StartedAt:     s.startedAt,
	}
	if s.full || sp.full {
		out.Kind = domain.SyncLogKindFull
	}
	if sp.partsTotal > 0 {
		out.Parts = &domain.SyncProgressParts{Done: len(sp.partsDone), Total: sp.partsTotal}
	}
	lengthUnknown := false
	for p := range sp.active {
		if stageRank(p.stage) > stageRank(out.Stage) {
			out.Stage = p.stage
		}
		out.Upload.Received += p.received.Load()
		out.Upload.Expected += max(p.upload.ExpectedBytes, 0)
		lengthUnknown = lengthUnknown || p.upload.ExpectedBytes < 0
	}
	if lengthUnknown {
		out.Upload.Expected = 0
	}
	return sessionSnapshot{SyncProgress: out, nameResolved: sp.nameResolved}
}

// isSyncing decides what the progress page and the syncing count show. A
// session with a request in flight is syncing. Once its last request ends it
// stays listed while that ending is fresh — long enough to pair with the
// terminal event the client sends right after — and no longer: a session
// whose ending never arrived is dropped inside settleLimit instead of lingering
// at a mid-progress value.
func (s *syncSession) isSyncing(now time.Time) bool {
	return s.sawRequest && (s.inFlight > 0 || now.Sub(s.lastActiveAt) < settleLimit)
}

func (t *sessionTracker) beginRequest(log zerolog.Logger, apiKey string, dev domain.DeviceInfo) *RequestProgress {
	session := t.openRequest(apiKey, dev)
	if session == nil {
		return UntrackedRequest(func() {})
	}
	var once gosync.Once
	finished := func() {
		once.Do(func() { t.endRequest(session, false) })
	}
	return &RequestProgress{
		tracker: t, log: log, session: session,
		apiKey: apiKey, deviceKey: sessionDeviceKey(dev), sessionID: session.id,
		finished: finished, stage: domain.SyncStageWaiting,
	}
}

func (p *RequestProgress) recoverHook() {
	if recovered := recover(); recovered != nil {
		p.log.Error().Str("stage", string(p.stage)).Interface("panic", recovered).Bytes("stack", debug.Stack()).
			Msg("sync progress reporting panicked; the sync carries on")
	}
}

func (p *RequestProgress) update(change func(sp *sessionProgress, attached bool)) {
	defer p.recoverHook()
	if p.session == nil {
		return
	}
	p.tracker.mu.Lock()
	defer p.tracker.mu.Unlock()
	if p.ended {
		return
	}
	// The device may have started a new session since this request began. Its
	// hooks then belong to the old session and must not touch what the page
	// shows for the new one.
	if current := p.tracker.open[p.apiKey][p.deviceKey]; current != nil && current != p.session {
		p.ended = true
		return
	}
	sp := &p.session.progress
	_, attached := sp.active[p]
	change(sp, attached)
}

func (p *RequestProgress) advance(stage domain.SyncStage) {
	if p == nil {
		return
	}
	p.update(func(_ *sessionProgress, attached bool) {
		if attached {
			p.stage = stage
		}
	})
}

func (p *RequestProgress) Receiving(upload UploadInfo) {
	if p == nil {
		return
	}
	p.update(func(sp *sessionProgress, _ bool) {
		p.upload, p.stage = upload, domain.SyncStageReceiving
		if sp.active == nil {
			sp.active = map[*RequestProgress]struct{}{}
		}
		sp.active[p] = struct{}{}
		sp.full = sp.full || upload.Full || upload.Part != nil
		if upload.Part != nil && upload.Part.Count != sp.partsTotal {
			sp.partsTotal, sp.partsDone = upload.Part.Count, map[int]struct{}{}
		}
	})
}

func (p *RequestProgress) Received(total int64) {
	if p != nil {
		p.received.Store(total)
	}
}

func (p *RequestProgress) Merging() { p.advance(domain.SyncStageMerging) }

func (p *RequestProgress) Sending() { p.advance(domain.SyncStageSending) }

func (p *RequestProgress) Answered() {
	if p == nil {
		return
	}
	p.update(func(sp *sessionProgress, attached bool) {
		if part := p.upload.Part; attached && part != nil && part.Count == sp.partsTotal {
			sp.partsDone[part.Index] = struct{}{}
		}
	})
}

// Fail marks this session as one whose last request could not complete: a body
// the server rejected, a store error, or a client that left mid-upload. It is
// settled as interrupted instead of lingering as syncing.
func (p *RequestProgress) Fail() {
	if p == nil || p.session == nil {
		return
	}
	p.tracker.failRequest(p.apiKey, p.deviceKey, p.sessionID)
}

func (p *RequestProgress) End() {
	if p == nil {
		return
	}
	p.end.Do(func() {
		if p.finished != nil {
			defer p.finished()
		}
		if p.session != nil {
			p.tracker.mu.Lock()
			p.ended = true
			p.tracker.mu.Unlock()
		}
	})
}

func (t *sessionTracker) progress(apiKey string) []sessionSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	out := make([]sessionSnapshot, 0, len(t.open[apiKey]))
	for _, s := range t.open[apiKey] {
		if s.isSyncing(now) {
			out = append(out, s.snapshot())
		}
	}
	slices.SortFunc(out, func(a, b sessionSnapshot) int {
		return cmp.Or(a.StartedAt.Compare(b.StartedAt), cmp.Compare(a.DeviceID, b.DeviceID))
	})
	return out
}

func (t *sessionTracker) syncing(apiKey string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	count := 0
	for _, s := range t.open[apiKey] {
		if s.isSyncing(now) {
			count++
		}
	}
	return count
}

func (t *sessionTracker) rememberDisplayNames(apiKey string, names map[string]string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for device, s := range t.open[apiKey] {
		if !s.progress.nameResolved {
			s.progress.displayName, s.progress.nameResolved = names[device], true
		}
	}
}

func (t *sessionTracker) forgetKey(apiKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.open, apiKey)
}

func (s *service) ForgetKey(apiKey string) {
	s.sessions.forgetKey(apiKey)
}

func (s *service) TrackSyncRequest(apiKey string, dev domain.DeviceInfo) *RequestProgress {
	return s.sessions.beginRequest(s.log, apiKey, dev)
}

func (s *service) SyncProgress(ctx context.Context, apiKey string) ([]domain.SyncProgress, error) {
	if _, err := s.apiRepo.Get(ctx, apiKey); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			s.sessions.forgetKey(apiKey)
			return nil, domain.ErrNotFound
		}
		return nil, err
	}

	open := s.sessions.progress(apiKey)
	if slices.ContainsFunc(open, func(o sessionSnapshot) bool { return !o.nameResolved }) {
		s.resolveDisplayNames(ctx, apiKey, open)
	}
	out := make([]domain.SyncProgress, len(open))
	for i, o := range open {
		out[i] = o.SyncProgress
	}
	return out, nil
}

func (s *service) resolveDisplayNames(ctx context.Context, apiKey string, open []sessionSnapshot) {
	devices, err := s.repo.ListDevices(ctx, apiKey)
	if err != nil {
		s.log.Debug().Err(err).Msg("could not look up device names for the sync progress")
		return
	}
	names := make(map[string]string, len(devices))
	for _, d := range devices {
		names[d.DeviceID] = d.DisplayName
	}
	s.sessions.rememberDisplayNames(apiKey, names)
	for i := range open {
		if name := names[open[i].DeviceID]; name != "" && !open[i].nameResolved {
			open[i].DeviceName = name
		}
	}
}
