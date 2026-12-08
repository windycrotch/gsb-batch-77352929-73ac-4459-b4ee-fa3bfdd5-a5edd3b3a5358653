package settlement

import (
	"context"
	"sort"
	"sync"
	"time"
)

// MessageState is the lifecycle state of an outbox notification.
type MessageState string

const (
	// MsgPending is queued for its first delivery attempt.
	MsgPending MessageState = "pending"
	// MsgRetry is waiting for exponential-backoff after a transient failure.
	MsgRetry MessageState = "retry"
	// MsgWaitingAttach is parked because the target order is not visible yet;
	// retried at the attach cadence and bounded by the PendingRegistry TTL.
	MsgWaitingAttach MessageState = "waiting_attach"
	// MsgDelivered is terminal success (the order side acknowledged).
	MsgDelivered MessageState = "delivered"
	// MsgDead is terminal failure after the attach window/cap was exhausted
	// or a non-retryable error. The effective transaction record remains for
	// offline reconciliation.
	MsgDead MessageState = "dead"
)

// Active reports whether the message still needs delivery.
func (s MessageState) Active() bool {
	return s == MsgPending || s == MsgRetry || s == MsgWaitingAttach
}

// Message is one outbox entry: an effective callback awaiting/under delivery.
type Message struct {
	Key        string
	Callback   Callback
	State      MessageState
	Attempts   int
	NextRunAt  time.Time
	LastError  string
	EnqueuedAt time.Time
	UpdatedAt  time.Time
}

// OutboxStore is the queue port. The in-memory implementation is used by the
// sample/tests; production can back it with a table (the kernel only relies
// on this interface).
type OutboxStore interface {
	// Add enqueues msg. Adding an existing Key is a no-op (idempotent).
	Add(ctx context.Context, msg *Message) error
	// Due returns up to limit active messages whose NextRunAt <= now, ordered
	// by NextRunAt.
	Due(ctx context.Context, now time.Time, limit int) ([]*Message, error)
	// Get returns a copy of one message.
	Get(ctx context.Context, key string) (*Message, error)
	// MarkDelivered transitions the message to MsgDelivered.
	MarkDelivered(ctx context.Context, key string) error
	// MarkRetry schedules another attempt with backoff.
	MarkRetry(ctx context.Context, key string, nextRunAt time.Time, errText string) error
	// MarkWaitingAttach parks the message until the attach cadence.
	MarkWaitingAttach(ctx context.Context, key string, nextRunAt time.Time, errText string) error
	// MarkDead terminates the message with a reason.
	MarkDead(ctx context.Context, key string, reason string) error
	// Snapshot returns all messages (inspection / WaitSettled).
	Snapshot(ctx context.Context) []*Message
	// Stats returns counts by state.
	Stats(ctx context.Context) OutboxStats
}

// OutboxStats counts messages per state.
type OutboxStats struct {
	Pending       int
	Retry         int
	WaitingAttach int
	Delivered     int
	Dead          int
}

// Active is the number of messages still requiring delivery.
func (s OutboxStats) Active() int { return s.Pending + s.Retry + s.WaitingAttach }

// MemoryOutbox is a concurrency-safe in-memory OutboxStore.
type MemoryOutbox struct {
	mu       sync.Mutex
	messages map[string]*Message
}

// NewMemoryOutbox creates an empty outbox.
func NewMemoryOutbox() *MemoryOutbox {
	return &MemoryOutbox{messages: make(map[string]*Message)}
}

// Add implements OutboxStore.
func (o *MemoryOutbox) Add(_ context.Context, msg *Message) error {
	if msg == nil || msg.Key == "" {
		return ErrInvalidCallback
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if _, exists := o.messages[msg.Key]; exists {
		return nil
	}
	cp := *msg
	if cp.EnqueuedAt.IsZero() {
		cp.EnqueuedAt = time.Now().UTC()
	}
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = cp.EnqueuedAt
	}
	if cp.State == "" {
		cp.State = MsgPending
	}
	o.messages[msg.Key] = &cp
	return nil
}

// Due implements OutboxStore.
func (o *MemoryOutbox) Due(_ context.Context, now time.Time, limit int) ([]*Message, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var due []*Message
	for _, m := range o.messages {
		if !m.State.Active() {
			continue
		}
		if m.NextRunAt.IsZero() || !m.NextRunAt.After(now) {
			cp := *m
			due = append(due, &cp)
		}
	}
	sort.Slice(due, func(i, j int) bool { return due[i].NextRunAt.Before(due[j].NextRunAt) })
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	return due, nil
}

// Get implements OutboxStore.
func (o *MemoryOutbox) Get(_ context.Context, key string) (*Message, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.messages[key]
	if !ok {
		return nil, ErrRecordNotFound
	}
	cp := *m
	return &cp, nil
}

// MarkDelivered implements OutboxStore.
func (o *MemoryOutbox) MarkDelivered(_ context.Context, key string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.messages[key]
	if !ok {
		return ErrRecordNotFound
	}
	m.State = MsgDelivered
	m.NextRunAt = time.Time{}
	m.UpdatedAt = time.Now().UTC()
	return nil
}

// MarkRetry implements OutboxStore.
func (o *MemoryOutbox) MarkRetry(_ context.Context, key string, nextRunAt time.Time, errText string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.messages[key]
	if !ok {
		return ErrRecordNotFound
	}
	m.State = MsgRetry
	m.Attempts++
	m.NextRunAt = nextRunAt
	m.LastError = errText
	m.UpdatedAt = time.Now().UTC()
	return nil
}

// MarkWaitingAttach implements OutboxStore.
func (o *MemoryOutbox) MarkWaitingAttach(_ context.Context, key string, nextRunAt time.Time, errText string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.messages[key]
	if !ok {
		return ErrRecordNotFound
	}
	m.State = MsgWaitingAttach
	m.Attempts++
	m.NextRunAt = nextRunAt
	m.LastError = errText
	m.UpdatedAt = time.Now().UTC()
	return nil
}

// MarkDead implements OutboxStore.
func (o *MemoryOutbox) MarkDead(_ context.Context, key string, reason string) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	m, ok := o.messages[key]
	if !ok {
		return ErrRecordNotFound
	}
	m.State = MsgDead
	m.NextRunAt = time.Time{}
	m.LastError = reason
	m.UpdatedAt = time.Now().UTC()
	return nil
}

// Snapshot implements OutboxStore.
func (o *MemoryOutbox) Snapshot(_ context.Context) []*Message {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]*Message, 0, len(o.messages))
	for _, m := range o.messages {
		cp := *m
		out = append(out, &cp)
	}
	return out
}

// Stats implements OutboxStore.
func (o *MemoryOutbox) Stats(_ context.Context) OutboxStats {
	o.mu.Lock()
	defer o.mu.Unlock()
	var st OutboxStats
	for _, m := range o.messages {
		switch m.State {
		case MsgPending:
			st.Pending++
		case MsgRetry:
			st.Retry++
		case MsgWaitingAttach:
			st.WaitingAttach++
		case MsgDelivered:
			st.Delivered++
		case MsgDead:
			st.Dead++
		}
	}
	return st
}
