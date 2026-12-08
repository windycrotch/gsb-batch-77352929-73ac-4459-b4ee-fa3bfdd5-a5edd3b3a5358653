package tcp

import (
	"testing"

	"go.uber.org/zap"
)

func TestApplyNegotiatedDataCapClampsPoolSizing(t *testing.T) {
	t.Parallel()

	c := NewPoolClient(&ConnectorConfig{
		ServerAddr: "localhost:443",
		LocalPort:  3000,
		PoolMin:    4,
		PoolSize:   16,
		PoolMax:    32,
	}, zap.NewNop())
	t.Cleanup(func() { _ = c.Close() })

	if c.maxSessions != 32 {
		t.Fatalf("precondition maxSessions = %d, want 32", c.maxSessions)
	}

	// Server only allows 4 data connections -> total ceiling is cap+1.
	c.mu.Lock()
	c.applyNegotiatedDataCapLocked(4)
	c.mu.Unlock()

	if c.maxSessions != 5 {
		t.Fatalf("maxSessions after cap = %d, want 5 (cap 4 + primary)", c.maxSessions)
	}
	if c.minSessions != 4 {
		t.Fatalf("minSessions after cap = %d, want 4", c.minSessions)
	}
	if c.initialSessions != 5 {
		t.Fatalf("initialSessions after cap = %d, want 5", c.initialSessions)
	}
}

func TestApplyNegotiatedDataCapNeverRaisesLimits(t *testing.T) {
	t.Parallel()

	c := NewPoolClient(&ConnectorConfig{
		ServerAddr: "localhost:443",
		LocalPort:  3000,
		PoolMin:    1,
		PoolSize:   2,
		PoolMax:    3,
	}, zap.NewNop())
	t.Cleanup(func() { _ = c.Close() })

	// A generous server cap must not enlarge a deliberately small local pool.
	c.mu.Lock()
	c.applyNegotiatedDataCapLocked(64)
	c.mu.Unlock()

	if c.maxSessions != 3 || c.minSessions != 1 || c.initialSessions != 2 {
		t.Fatalf("pool sizing changed upward: max=%d min=%d initial=%d",
			c.maxSessions, c.minSessions, c.initialSessions)
	}
}
