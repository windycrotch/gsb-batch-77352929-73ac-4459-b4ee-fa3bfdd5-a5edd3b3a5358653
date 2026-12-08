package verify

import (
	"testing"
	"time"
)

// toStringSlice decodes a Socket.IO JSON argument that arrived as []any.
func toStringSlice(v any) []string {
	switch list := v.(type) {
	case []string:
		return append([]string(nil), list...)
	case []any:
		out := make([]string, 0, len(list))
		for _, item := range list {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// messageEnvelope extracts the {action, data} envelope delivered by the adapter.
func messageEnvelope(args []any) map[string]any {
	if len(args) < 1 {
		return nil
	}
	env, ok := args[0].(map[string]any)
	if !ok {
		return nil
	}
	return env
}

func envelopeMessageID(env map[string]any) string {
	if env == nil {
		return ""
	}
	if data, ok := env["data"].(map[string]any); ok {
		if id, ok := data["message_id"].(string); ok {
			return id
		}
	}
	if id, ok := env["message_id"].(string); ok {
		return id
	}
	return ""
}

// waitFor polls cond until it returns true or the timeout elapses, failing the
// test with a useful message otherwise.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

// waitForNoError is like waitFor but reports the last observed state.
func waitForValue[T any](t *testing.T, timeout time.Duration, get func() (T, bool), msg string) T {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var zero T
	for time.Now().Before(deadline) {
		if v, ok := get(); ok {
			return v
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("value not available within %s: %s", timeout, msg)
	return zero
}
