package responder

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExecutor_DispatchRunsHandler(t *testing.T) {
	e := newExecutor(time.Second)
	defer e.shutdown()

	done := make(chan string, 1)
	ok := e.dispatch(func(_ context.Context, _, deliveryID string, _ []byte) {
		done <- deliveryID
	}, "push", "id-1", nil)

	require.True(t, ok)
	assert.Equal(t, "id-1", <-done)
}

func TestExecutor_ShutdownWaitsForInflight(t *testing.T) {
	e := newExecutor(5 * time.Second)

	var completed atomic.Bool

	e.dispatch(func(context.Context, string, string, []byte) {
		time.Sleep(300 * time.Millisecond)
		completed.Store(true)
	}, "push", "id-1", nil)

	start := time.Now()
	allDone := e.shutdown()
	elapsed := time.Since(start)

	assert.True(t, allDone, "shutdown must report completion within the grace period")
	assert.True(t, completed.Load(), "in-flight handler must complete")
	assert.GreaterOrEqual(t, elapsed, 300*time.Millisecond)
	assert.Less(t, elapsed, 5*time.Second)
}

func TestExecutor_ShutdownTerminatesAfterGracePeriod(t *testing.T) {
	e := newExecutor(200 * time.Millisecond)

	var killed atomic.Bool

	e.dispatch(func(ctx context.Context, _, _ string, _ []byte) {
		select {
		case <-time.After(time.Minute):
		case <-ctx.Done():
			killed.Store(true)
		}
	}, "push", "id-1", nil)

	// let the handler start
	time.Sleep(50 * time.Millisecond)

	start := time.Now()
	allDone := e.shutdown()
	elapsed := time.Since(start)

	assert.False(t, allDone, "shutdown must report the grace period was exceeded")
	assert.True(t, killed.Load(), "handler context must be cancelled after the grace period")
	assert.GreaterOrEqual(t, elapsed, 200*time.Millisecond)
	assert.Less(t, elapsed, 5*time.Second, "terminated handlers must not linger")
}

func TestExecutor_RejectsDispatchAfterShutdown(t *testing.T) {
	e := newExecutor(time.Second)
	e.shutdown()

	var ran atomic.Bool
	ok := e.dispatch(func(context.Context, string, string, []byte) {
		ran.Store(true)
	}, "push", "id-1", nil)

	assert.False(t, ok, "dispatch after shutdown must be rejected")
	assert.False(t, ran.Load(), "rejected handler must not run")
	assert.False(t, e.isAccepting())
}
