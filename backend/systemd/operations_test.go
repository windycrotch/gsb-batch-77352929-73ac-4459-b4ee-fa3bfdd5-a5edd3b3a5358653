package systemd

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coreos/go-systemd/v22/dbus"

	"github.com/b0bbywan/go-odio-api/cache"
	"github.com/b0bbywan/go-odio-api/config"
)

// TestOpQueue_FIFOOrdering verifies strict acceptance order for one unit:
// op0 occupies the single worker (blocked on a gate), ops 1..4 are enqueued
// into the key channel in a known order, and the worker drains them 0..4.
func TestOpQueue_FIFOOrdering(t *testing.T) {
	q := newOpQueue()
	defer q.close()

	key := opKey{scope: ScopeUser, name: "svc.service"}
	var mu sync.Mutex
	var order []int
	record := func(i int) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			return nil
		}
	}

	op0Started := make(chan struct{})
	releaseOp0 := make(chan struct{})
	op0Done := make(chan struct{})
	go func() {
		defer close(op0Done)
		_ = q.submit(context.Background(), key, func(context.Context) error {
			mu.Lock()
			order = append(order, 0)
			mu.Unlock()
			close(op0Started)
			<-releaseOp0
			return nil
		})
	}()

	select {
	case <-op0Started:
	case <-time.After(2 * time.Second):
		t.Fatal("op0 did not start")
	}

	// Enqueue ops 1..4 directly into the per-key channel in a deterministic
	// order (the same channel send the Submit path performs under the queue
	// lock; Go channels serialize sends in call order).
	q.mu.Lock()
	ch := q.queues[key]
	q.mu.Unlock()
	results := make([]chan error, 4)
	for i := 1; i <= 4; i++ {
		results[i-1] = make(chan error, 1)
		ch <- queuedOp{ctx: context.Background(), run: record(i), res: results[i-1]}
	}
	if got := len(ch); got != 4 {
		t.Fatalf("queued ops = %d, want 4", got)
	}

	close(releaseOp0)
	for i, res := range results {
		select {
		case err := <-res:
			if err != nil {
				t.Fatalf("queued op %d failed: %v", i+1, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("queued op %d did not complete", i+1)
		}
	}
	select {
	case <-op0Done:
	case <-time.After(2 * time.Second):
		t.Fatal("op0 caller did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	want := []int{0, 1, 2, 3, 4}
	if len(order) != len(want) {
		t.Fatalf("execution order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("execution order = %v, want %v (FIFO violated)", order, want)
		}
	}
}

// TestOpQueue_DifferentKeysRunConcurrently verifies independent units do not
// serialize against each other.
func TestOpQueue_DifferentKeysRunConcurrently(t *testing.T) {
	q := newOpQueue()
	defer q.close()

	keyA := opKey{scope: ScopeUser, name: "a.service"}
	keyB := opKey{scope: ScopeUser, name: "b.service"}

	block := make(chan struct{})
	startedA := make(chan struct{})
	done := make(chan struct{}, 2)

	go func() {
		_ = q.submit(context.Background(), keyA, func(context.Context) error {
			close(startedA)
			<-block
			done <- struct{}{}
			return nil
		})
	}()
	<-startedA

	finishedB := make(chan struct{})
	go func() {
		_ = q.submit(context.Background(), keyB, func(context.Context) error {
			close(finishedB)
			return nil
		})
	}()

	select {
	case <-finishedB:
	case <-time.After(2 * time.Second):
		t.Fatal("op for a different unit was blocked behind key A")
	}
	close(block)
	<-done
}

func TestOpQueue_CloseRejectsNewAndStopsWorkers(t *testing.T) {
	q := newOpQueue()
	key := opKey{scope: ScopeUser, name: "svc.service"}
	if err := q.submit(context.Background(), key, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("first submit: %v", err)
	}
	q.close()
	if err := q.submit(context.Background(), key, func(context.Context) error { return nil }); !errors.Is(err, ErrOperationQueueClosed) {
		t.Fatalf("submit after close err = %v, want ErrOperationQueueClosed", err)
	}
	// Idempotent.
	q.close()
}

// TestSystemdBackend_CloseIdempotent verifies shutdown can be reached from more
// than one path (signal handler + server error) without panicking on a double
// close of the events channel or queue.
func TestSystemdBackend_CloseIdempotent(t *testing.T) {
	sd := NewConfigured(&config.SystemdConfig{Enabled: true})

	// Create a queue worker so Close exercises its drain/wait path.
	q := sd.operationQueue()
	key := opKey{scope: ScopeUser, name: "svc.service"}
	if err := q.submit(context.Background(), key, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("queue submit: %v", err)
	}

	sd.Close()
	sd.Close() // must not panic
}

// TestExecute_ConcurrentSameUnit_SerializedAndLastWriteWins drives Execute
// with many concurrent start/stop-style fake actions whose simulated latency
// varies. The per-key queue must make executions non-overlapping and the final
// applied model state must equal the effect of the last executed (hence last
// accepted) operation.
func TestExecute_ConcurrentSameUnit_SerializedAndLastWriteWins(t *testing.T) {
	b := &SystemdBackend{
		listener: &Listener{
			userWatched: map[string]bool{"shared.service": true},
		},
		cache: cache.New[[]Service](0),
	}

	var active int32
	var maxActive int32
	var mu sync.Mutex
	var execOrder []string
	var modelMu sync.Mutex
	modelState := "inactive"

	mkAction := func(kind string, latency time.Duration) unitActionFunc {
		return func(_ context.Context, _ *dbus.Conn, _ string) error {
			cur := atomic.AddInt32(&active, 1)
			for {
				prev := atomic.LoadInt32(&maxActive)
				if cur <= prev || atomic.CompareAndSwapInt32(&maxActive, prev, cur) {
					break
				}
			}
			time.Sleep(latency) // emulate D-Bus job completion latency
			mu.Lock()
			execOrder = append(execOrder, kind)
			mu.Unlock()
			// The action's effect on the externally visible state, applied
			// synchronously inside the serialized worker (mirrors the real
			// post-action refresh ordering).
			modelMu.Lock()
			modelState = kind
			modelMu.Unlock()
			atomic.AddInt32(&active, -1)
			return nil
		}
	}

	const ops = 10
	startBarrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < ops; i++ {
		wg.Add(1)
		kind := "active"
		latency := 2 * time.Millisecond
		if i%2 == 1 {
			kind = "inactive"
			latency = 8 * time.Millisecond // stop "slower" to provoke reordering
		}
		go func(kind string, latency time.Duration) {
			defer wg.Done()
			<-startBarrier
			err := b.Execute(context.Background(), "shared.service", ScopeUser, mkAction(kind, latency))
			if err != nil {
				t.Errorf("Execute(%s): %v", kind, err)
			}
		}(kind, latency)
	}
	close(startBarrier)
	wg.Wait()

	if got := atomic.LoadInt32(&maxActive); got != 1 {
		t.Errorf("max concurrent executions for one unit = %d, want 1 (operations overlapped)", got)
	}

	mu.Lock()
	order := append([]string(nil), execOrder...)
	mu.Unlock()
	if len(order) != ops {
		t.Fatalf("executed %d ops, want %d", len(order), ops)
	}

	modelMu.Lock()
	finalState := modelState
	modelMu.Unlock()
	lastExecuted := order[len(order)-1]
	if finalState != lastExecuted {
		t.Errorf("final model state = %q, but last executed op effect = %q (stale rollback)", finalState, lastExecuted)
	}

	// The queue worker must have exited after Backend.Close-like shutdown.
	b.ops.close()
}

// TestExecute_FailureKeepsPreviousStateAndReturnsReason verifies the boundary
// requirement: a failed operation (unit missing) propagates the reason to the
// caller, is classified as UnitNotFoundError, and leaves the cached state and
// version untouched.
func TestExecute_FailureKeepsPreviousStateAndReturnsReason(t *testing.T) {
	b := &SystemdBackend{
		listener: &Listener{
			userWatched: map[string]bool{"svc.service": true},
		},
		cache: cache.New[[]Service](0),
	}
	previous := Service{
		Name:        "svc.service",
		Scope:       ScopeUser,
		ActiveState: "active",
		SubState:    "running",
		Running:     true,
		Exists:      true,
	}
	b.cache.Set(cacheKey, []Service{previous})

	dbusErr := errors.New("Unit svc.service not found.")
	called := false
	action := func(_ context.Context, _ *dbus.Conn, _ string) error {
		called = true
		return dbusErr
	}

	err := b.Execute(context.Background(), "svc.service", ScopeUser, action)
	if err == nil {
		t.Fatal("expected error from failing action, got nil")
	}
	if !called {
		t.Error("action was not invoked")
	}
	var notFound *UnitNotFoundError
	if !errors.As(err, &notFound) {
		t.Fatalf("error %T (%v) is not *UnitNotFoundError", err, err)
	}
	if !errors.Is(err, dbusErr) {
		t.Errorf("error does not wrap the underlying failure reason: %v", err)
	}
	if got := err.Error(); !strings.Contains(got, "svc.service") || !strings.Contains(strings.ToLower(got), "not found") {
		t.Errorf("error message %q does not expose the failure reason", got)
	}

	svc, ok := b.GetService("svc.service", ScopeUser)
	if !ok {
		t.Fatal("previous service vanished from cache after failed op")
	}
	if !svc.Running || svc.ActiveState != "active" || svc.SubState != "running" {
		t.Errorf("cache state rolled back/changed after failure: %+v", svc)
	}
	if v := b.ServiceVersion("svc.service", ScopeUser); v != 0 {
		t.Errorf("state version = %d after failed op, want 0 (no state write)", v)
	}

	// A generic failure is returned unchanged (mapped to 500 by the HTTP layer).
	generic := errors.New("permission denied by polkit")
	err = b.Execute(context.Background(), "svc.service", ScopeUser,
		func(context.Context, *dbus.Conn, string) error { return generic })
	if !errors.Is(err, generic) {
		t.Errorf("generic error not propagated unchanged: %v", err)
	}
}

// TestExecute_PermissionFailureDoesNotRunAction verifies whitelist enforcement
// still happens inside the serialized Execute path and the action is never
// called for system scope or unmanaged user units.
func TestExecute_PermissionFailureDoesNotRunAction(t *testing.T) {
	b := &SystemdBackend{
		listener: &Listener{
			sysWatched:  map[string]bool{"sys.service": true},
			userWatched: map[string]bool{"managed.service": true},
		},
		cache: cache.New[[]Service](0),
	}

	for _, tc := range []struct {
		name  string
		unit  string
		scope UnitScope
		check func(error) bool
	}{
		{"system scope blocked", "sys.service", ScopeSystem, func(err error) bool {
			var p *PermissionSystemError
			return errors.As(err, &p)
		}},
		{"unmanaged user blocked", "rogue.service", ScopeUser, func(err error) bool {
			var p *PermissionUserError
			return errors.As(err, &p)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			err := b.Execute(context.Background(), tc.unit, tc.scope,
				func(context.Context, *dbus.Conn, string) error {
					called = true
					return nil
				})
			if called {
				t.Error("action must not run when permission check fails")
			}
			if err == nil {
				t.Fatal("expected permission error")
			}
			if !tc.check(err) {
				t.Fatalf("err = %T (%v), want the matching permission error type", err, err)
			}
		})
	}
}

// TestSystemdBackend_ConcurrentCacheWritesAndReads stresses the copy-on-write
// store under -race.
func TestSystemdBackend_ConcurrentCacheWritesAndReads(t *testing.T) {
	b := &SystemdBackend{cache: cache.New[[]Service](0)}
	b.cache.Set(cacheKey, []Service{{Name: "svc.service", Scope: ScopeUser, ActiveState: "inactive"}})

	var wg sync.WaitGroup
	for g := 0; g < 10; g++ {
		wg.Add(2)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = b.UpdateService(Service{
					Name:        "svc.service",
					Scope:       ScopeUser,
					ActiveState: "active",
					SubState:    "running",
					Running:     true,
					Description: "updated",
				})
			}
		}(g)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if _, err := b.PublicServices(); err != nil {
					t.Errorf("PublicServices: %v", err)
					return
				}
				if _, ok := b.GetService("svc.service", ScopeUser); !ok {
					t.Error("GetService lost the unit")
					return
				}
			}
		}()
	}
	wg.Wait()

	svc, ok := b.GetService("svc.service", ScopeUser)
	if !ok || !svc.Running {
		t.Fatalf("final state wrong: %+v ok=%v", svc, ok)
	}
}
