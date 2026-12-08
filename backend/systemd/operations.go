package systemd

import (
	"context"
	"errors"
	"sync"
)

// ErrOperationQueueClosed is returned when an operation is submitted after
// the backend shut its per-unit queues down.
var ErrOperationQueueClosed = errors.New("systemd operation queue is closed")

// opKey identifies the serialization domain of a unit: scope plus name.
// Operations on the same (scope, unit) are ordered; different units are
// independent and may execute concurrently.
type opKey struct {
	scope UnitScope
	name  string
}

// queuedOp is one serialized mutating operation.
type queuedOp struct {
	ctx context.Context
	run func(context.Context) error
	res chan error
}

// opQueue serializes mutating operations that target the same unit.
//
// Each key owns one worker goroutine draining a buffered channel, so
// operations for one unit execute strictly in acceptance (enqueue) order.
// When the panel fires start then stop for the same unit in quick succession,
// the stop is the last operation executed and its result is the final state;
// an earlier, slower D-Bus job can no longer land after the last accepted
// operation and roll the observable state backwards.
//
// A failed operation returns its error to its own caller and does not block or
// reorder later operations; the caller's state store is only updated on
// success (see SystemdBackend.Execute).
type opQueue struct {
	mu     sync.Mutex
	queues map[opKey]chan queuedOp
	wg     sync.WaitGroup
	closed bool
}

func newOpQueue() *opQueue {
	return &opQueue{queues: make(map[opKey]chan queuedOp)}
}

// submit enqueues run for key and blocks until the operation has executed and
// its result is available. If ctx ends while queued or while waiting for the
// result, ctx.Err() is returned; an already-queued operation still runs to
// preserve acceptance ordering and state convergence.
func (q *opQueue) submit(ctx context.Context, key opKey, run func(context.Context) error) error {
	if q == nil {
		// Hand-built backends in tests may omit the queue: run inline so the
		// Execute seam stays usable without construction.
		return run(ctx)
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return ErrOperationQueueClosed
	}
	ch, ok := q.queues[key]
	if !ok {
		ch = make(chan queuedOp, 64)
		q.queues[key] = ch
		q.wg.Add(1)
		go q.worker(ch)
	}
	q.mu.Unlock()

	res := make(chan error, 1)
	op := queuedOp{ctx: ctx, run: run, res: res}

	select {
	case ch <- op:
	case <-ctx.Done():
		return ctx.Err()
	}

	select {
	case err := <-res:
		return err
	case <-ctx.Done():
		// The caller stopped waiting (e.g. its HTTP request went away); the
		// worker still executes the accepted operation and the buffered result
		// is discarded by the worker's non-blocking send.
		return ctx.Err()
	}
}

func (q *opQueue) worker(ch chan queuedOp) {
	defer q.wg.Done()
	for op := range ch {
		err := op.run(op.ctx)
		select {
		case op.res <- err:
		default:
			// res is buffered (capacity 1); this only guards a caller that
			// abandoned its result channel reference.
		}
	}
}

// close closes every key channel. Workers drain queued operations and exit;
// close waits for all workers so no queue goroutine outlives the backend.
func (q *opQueue) close() {
	if q == nil {
		return
	}

	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		q.wg.Wait()
		return
	}
	q.closed = true
	chs := make([]chan queuedOp, 0, len(q.queues))
	for _, ch := range q.queues {
		chs = append(chs, ch)
	}
	q.queues = make(map[opKey]chan queuedOp)
	q.mu.Unlock()

	for _, ch := range chs {
		close(ch)
	}
	q.wg.Wait()
}

// wait blocks until all worker goroutines have exited. Intended for tests.
func (q *opQueue) wait() {
	q.wg.Wait()
}
