package main

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestKeys(t *testing.T) {
	expected := []string{"foo", "bar", "baz"}
	pairs := []string{"foo=1", "bar=2", "baz"}
	assert.EqualValues(t, expected, keys(pairs))
}

func TestResolveEnv(t *testing.T) {
	expected := []string{"foo=1", "bar=2", "baz=", "USER=" + os.Getenv("USER")}
	pairs := []string{"foo=1", "bar=2", "baz", "USER"}
	assert.EqualValues(t, expected, resolveEnv(pairs))

	assert.EqualValues(t, os.Environ(), resolveEnv(nil))
	assert.EqualValues(t, os.Environ(), resolveEnv([]string{}))
}

// TestExecArgsKilledOnContextCancel verifies that a slow command started by
// execArgs is terminated when the handler context is cancelled (which is how
// shutdown stops commands that exceed the grace period).
func TestExecArgsKilledOnContextCancel(t *testing.T) {
	if os.Getenv("GO_WANT_HELPER_PROCESS") == "1" {
		// helper process: pretend to be a very slow command
		time.Sleep(time.Minute)
		os.Exit(0)
	}

	// the child inherits the environment, marking it as the helper
	t.Setenv("GO_WANT_HELPER_PROCESS", "1")

	ctx, cancel := context.WithCancel(context.Background())
	handler := execArgs(nil, os.Args[0], "-test.run=TestExecArgsKilledOnContextCancel")

	done := make(chan struct{})

	go func() {
		handler(ctx, "push", "delivery-1", []byte(`{}`))
		close(done)
	}()

	// let the command start, then cancel like an expired shutdown grace period
	time.Sleep(500 * time.Millisecond)
	cancel()

	select {
	case <-done:
		// command was terminated
	case <-time.After(15 * time.Second):
		t.Fatal("slow command was not terminated on context cancellation")
	}
}
