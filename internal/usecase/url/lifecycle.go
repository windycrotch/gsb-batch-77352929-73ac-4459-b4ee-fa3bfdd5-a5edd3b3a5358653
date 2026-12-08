package url

import (
	"context"
	"sync"
	"sync/atomic"

	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
)

// customerGate serializes the quota decision for creates of one customer.
// The ledger (used/seeded) is the process-local authoritative admission
// counter of active URLs for the customer: it is seeded from the database on
// first use and adjusted by successful create/delete transitions.
//
// Admission uses a reserve-then-persist pattern: while holding the gate the
// service checks the ledger against the budget and reserves one slot
// (used++). The gate is released before ID generation and the INSERT, so the
// per-customer critical section stays O(1) and the admitted inserts run
// concurrently. Every granted slot corresponds to one admitted create and
// slots are released when persistence fails, so the number of committed rows
// for the customer can never exceed the configured budget.
type customerGate struct {
	mu     sync.Mutex
	used   int
	seeded bool
}

// CountCounter is the subset of storage.Repository used to seed a ledger.
type CountCounter interface {
	CountByCustomer(ctx context.Context, customerID string) (int, error)
}

// tokenGate serializes the terminal delete transition against preview (OG)
// writes for a single token. The tombstone is set before the delete is issued
// and the delete plus any competing preview write are linearized on this
// lock, which guarantees that a preview fetch still in flight when delete
// commits can never write metadata back for the deleted token.
type tokenGate struct {
	mu      sync.Mutex
	deleted bool
}

// Lifecycle is the single convergence point for the create, delete and
// preview-refresh paths. It owns:
//   - one customerGate per customer (serial quota admission + ledger),
//   - one tokenGate per token (delete tombstone + serialized OG writes),
//   - the shutdown admission flag and the final write cutoff,
//   - the WaitGroup/context tracking detached background OG jobs so shutdown
//     can drain them within the grace budget.
//
// Gates are keyed by customer/token so unrelated traffic never serializes.
type Lifecycle struct {
	budget int

	customerGates sync.Map // customerID string -> *customerGate
	tokenGates    sync.Map // token string -> *tokenGate
	owners        sync.Map // token string -> customerID (best effort quota release)

	// accepting is flipped to false the moment a shutdown signal is handled;
	// new create/refresh calls are rejected with ShuttingDownErr.
	accepting atomic.Bool

	// writeMu guards writeClosed. Once the drain deadline expires the cutoff
	// is closed and every repository write attempted through the lifecycle
	// fails fast instead of landing after shutdown.
	writeMu     sync.Mutex
	writeClosed bool

	// bgWG tracks detached post-create OG fetch jobs.
	bgWG sync.WaitGroup

	bgCtx    context.Context
	bgCancel context.CancelFunc

	shutdownOnce sync.Once
}

// NewLifecycle creates a Lifecycle with a cancellable context for background
// preview jobs.
func NewLifecycle(budget int) *Lifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	l := &Lifecycle{
		budget:   budget,
		bgCtx:    ctx,
		bgCancel: cancel,
	}
	l.accepting.Store(true)
	return l
}

// Budget returns the configured per-customer limit.
func (l *Lifecycle) Budget() int { return l.budget }

// CustomerGate returns the per-customer gate, creating it on first use.
func (l *Lifecycle) CustomerGate(customerID string) *customerGate {
	if g, ok := l.customerGates.Load(customerID); ok {
		return g.(*customerGate)
	}
	g := &customerGate{}
	actual, _ := l.customerGates.LoadOrStore(customerID, g)
	return actual.(*customerGate)
}

// TokenGate returns the per-token lifecycle gate, creating it on first use.
func (l *Lifecycle) TokenGate(token string) *tokenGate {
	if g, ok := l.tokenGates.Load(token); ok {
		return g.(*tokenGate)
	}
	g := &tokenGate{}
	actual, _ := l.tokenGates.LoadOrStore(token, g)
	return actual.(*tokenGate)
}

// BindOwner records the token->customer relationship used to release quota on
// delete without an extra database lookup.
func (l *Lifecycle) BindOwner(token, customerID string) {
	if token != "" && customerID != "" {
		l.owners.Store(token, customerID)
	}
}

// Owner returns the cached owner customer id for a token.
func (l *Lifecycle) Owner(token string) (string, bool) {
	v, ok := l.owners.Load(token)
	if !ok {
		return "", false
	}
	return v.(string), true
}

// AcceptingReports reports whether the service still accepts new mutating
// requests.
func (l *Lifecycle) Accepting() bool { return l.accepting.Load() }

// BeginShutdown stops admission of new create/refresh requests. It is safe to
// call repeatedly.
func (l *Lifecycle) BeginShutdown() {
	l.accepting.Store(false)
}

// CheckWriteGate returns ShuttingDownErr after the final write cutoff.
func (l *Lifecycle) CheckWriteGate() error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	if l.writeClosed {
		return intErr.ShuttingDownErr
	}
	return nil
}

// CloseWrites closes the write cutoff and cancels the context of tracked
// background jobs, aborting in-flight preview HTTP fetches and database
// statements. It is idempotent.
func (l *Lifecycle) CloseWrites() {
	l.shutdownOnce.Do(func() {
		l.writeMu.Lock()
		l.writeClosed = true
		l.writeMu.Unlock()
		l.bgCancel()
	})
}

// BackgroundContext is the parent context for detached OG fetch jobs.
func (l *Lifecycle) BackgroundContext() context.Context { return l.bgCtx }

// AddBackground tracks a detached background job.
func (l *Lifecycle) AddBackground() { l.bgWG.Add(1) }

// DoneBackground marks a detached background job finished.
func (l *Lifecycle) DoneBackground() { l.bgWG.Done() }

// WaitBackground waits for all tracked background jobs to finish or for ctx to
// expire. It returns ctx.Err() on timeout.
func (l *Lifecycle) WaitBackground(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		l.bgWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ReserveCustomerSlot serializes the quota decision for customerID and, when
// a slot is available, reserves it in the ledger (used is incremented) and
// returns a release function. The caller MUST call release if the create does
// not commit (persistence failure / shutdown); on success the reservation
// becomes the durable row and must not be released.
//
// Quota rejection (budget reached) and shutdown return the corresponding
// sentinel error with a nil release and consume no ID. The ledger is seeded
// from the persisted count on the first admission for the customer.
func (l *Lifecycle) ReserveCustomerSlot(ctx context.Context, customerID string, counter CountCounter, budget int) (func(), error) {
	g := l.CustomerGate(customerID)

	g.mu.Lock()
	defer g.mu.Unlock()

	if !l.accepting.Load() {
		return nil, intErr.ShuttingDownErr
	}
	if err := l.CheckWriteGate(); err != nil {
		return nil, err
	}

	if !g.seeded {
		count, err := counter.CountByCustomer(ctx, customerID)
		if err != nil {
			return nil, err
		}
		g.used = count
		g.seeded = true
	}

	if g.used >= budget {
		return nil, intErr.BudgetExceededErr
	}

	// Reserve the slot before persistence; the serialized check-and-increment
	// is the linearization point that bounds committed rows by the budget.
	g.used++

	var released atomic.Bool
	release := func() {
		if released.CompareAndSwap(false, true) {
			g.mu.Lock()
			if g.used > 0 {
				g.used--
			}
			g.mu.Unlock()
		}
	}
	return release, nil
}

// ReleaseCustomer decrements the ledger after a successful delete, never
// below zero.
func (l *Lifecycle) ReleaseCustomer(customerID string) {
	if customerID == "" {
		return
	}
	g, ok := l.customerGates.Load(customerID)
	if !ok {
		return
	}
	cg := g.(*customerGate)
	cg.mu.Lock()
	if cg.used > 0 {
		cg.used--
	}
	cg.mu.Unlock()
}

// IsDeleted reports whether the token's delete has committed (tombstone).
func (l *Lifecycle) IsDeleted(token string) bool {
	tg := l.TokenGate(token)
	tg.mu.Lock()
	defer tg.mu.Unlock()
	return tg.deleted
}

// DeleteToken runs the repository delete inside the token's lifecycle
// critical section with the tombstone set first. On delete failure the
// tombstone is rolled back so the token remains usable. On success the
// tombstone stays forever and any later preview write is suppressed.
func (l *Lifecycle) DeleteToken(ctx context.Context, token string, deleteFn func(context.Context) error) error {
	tg := l.TokenGate(token)
	tg.mu.Lock()
	defer tg.mu.Unlock()

	if err := l.CheckWriteGate(); err != nil {
		return err
	}

	tg.deleted = true
	if err := deleteFn(ctx); err != nil {
		tg.deleted = false
		return err
	}
	return nil
}

// StoreOGWrite serializes an OG metadata write for token against the delete
// transition and the shutdown cutoff. If the token is tombstoned or writes
// are closed, the write is skipped and the corresponding sentinel is
// returned. The write callback performs the single atomic UPDATE.
func (l *Lifecycle) StoreOGWrite(ctx context.Context, token string, writeFn func(context.Context) error) error {
	tg := l.TokenGate(token)
	tg.mu.Lock()
	defer tg.mu.Unlock()

	if tg.deleted {
		return intErr.TokenDeletedErr
	}
	if err := l.CheckWriteGate(); err != nil {
		return err
	}
	return writeFn(ctx)
}
