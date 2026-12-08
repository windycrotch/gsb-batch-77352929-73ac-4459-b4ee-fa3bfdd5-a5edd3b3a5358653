package settlement

import (
	"context"
	"errors"
	"time"
)

// Dispatcher owns the single delivery loop that drains the outbox, expires
// pending-attach entries and pushes notifications to the order service with
// classification-aware retry/park behaviour.
type Dispatcher struct {
	cfg     Config
	outbox  OutboxStore
	pending *PendingRegistry
	pusher  OrderPusher
	metrics *Metrics

	wakeCh chan struct{}
}

func newDispatcher(cfg Config, outbox OutboxStore, pending *PendingRegistry, pusher OrderPusher, metrics *Metrics) *Dispatcher {
	return &Dispatcher{
		cfg:     cfg,
		outbox:  outbox,
		pending: pending,
		pusher:  pusher,
		metrics: metrics,
		wakeCh:  make(chan struct{}, 1),
	}
}

// Wake asks the loop to scan immediately (non-blocking; coalesced).
func (d *Dispatcher) Wake() {
	select {
	case d.wakeCh <- struct{}{}:
	default:
	}
}

// run executes the pump loop until ctx is cancelled. It is intended to run in
// its own goroutine tracked by the caller's WaitGroup.
func (d *Dispatcher) run(ctx context.Context) {
	tick := d.cfg.DispatcherTick
	if tick <= 0 {
		tick = 200 * time.Millisecond
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()

	d.pump(ctx) // drain anything already queued before the first tick
	for {
		select {
		case <-ctx.Done():
			return
		case <-d.wakeCh:
			d.pump(ctx)
		case <-ticker.C:
			d.pump(ctx)
		}
	}
}

// pump performs one scan+deliver pass.
func (d *Dispatcher) pump(ctx context.Context) {
	now := d.cfg.now()

	// 1) Expire wait-and-attach entries past their hard window. Their outbox
	//    messages become dead so the bounded buffer cannot retain them.
	for _, e := range d.pending.Expire() {
		_ = d.outbox.MarkDead(ctx, e.Key, "pending attach window expired")
		d.metrics.pendingExpire.Add(1)
		d.metrics.deadLettered.Add(1)
	}

	// 2) Deliver all due messages in bounded batches.
	due, err := d.outbox.Due(ctx, now, d.cfg.DeliveryBatch)
	if err != nil {
		return
	}
	for _, m := range due {
		d.deliver(ctx, m)
	}
}

// deliver attempts one message and applies the convergence policy.
func (d *Dispatcher) deliver(parent context.Context, m *Message) {
	d.metrics.deliveryCalls.Add(1)

	attemptCtx, cancel := context.WithTimeout(parent, d.cfg.AttemptTimeout)
	defer cancel()

	err := d.pusher.PushOrderStatus(attemptCtx, m.Callback)
	if err == nil {
		if err := d.outbox.MarkDelivered(parent, m.Key); err == nil {
			_ = d.pending.Remove(m.Key)
			d.metrics.delivered.Add(1)
		}
		return
	}

	switch {
	case errors.Is(err, ErrOrderNotFound):
		// Order not visible yet: park in the bounded/TTL registry and retry at
		// the attach cadence. The callback is NOT dropped.
		_, evicted := d.pending.Add(m.Callback)
		for _, key := range evicted {
			_ = d.outbox.MarkDead(parent, key, "pending cap eviction")
			d.metrics.pendingEvict.Add(1)
			d.metrics.deadLettered.Add(1)
		}
		d.metrics.parked.Add(1)
		next := d.cfg.now().Add(d.cfg.AttachInterval)
		_ = d.outbox.MarkWaitingAttach(parent, m.Key, next, err.Error())

	case errors.Is(err, ErrDownstreamUnavailable), errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		// Transient downstream outage / timeout: exponential backoff; the
		// backlog drains automatically after recovery.
		next := d.cfg.now().Add(d.cfg.backoff(m.Attempts + 1))
		_ = d.outbox.MarkRetry(parent, m.Key, next, err.Error())
		d.metrics.retries.Add(1)

	default:
		// Unknown transport/error class is treated as transient so a brief
		// failure never leaves a permanent gap; backoff bounds the retry rate.
		next := d.cfg.now().Add(d.cfg.backoff(m.Attempts + 1))
		_ = d.outbox.MarkRetry(parent, m.Key, next, err.Error())
		d.metrics.retries.Add(1)
	}
}
