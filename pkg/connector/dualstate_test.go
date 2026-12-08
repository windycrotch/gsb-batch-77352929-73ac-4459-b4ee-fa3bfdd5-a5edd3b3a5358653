package connector

import (
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/status"
)

// TestMergeBridgeState verifies the production FillBridgeState merge contract
// used by the real MetaClient status queue, including the outgoing-state
// reconciliation for ad-hoc Meta terminal sends that bypass the stored
// m.metaState field.
func TestMergeBridgeState(t *testing.T) {
	connected := status.BridgeState{StateEvent: status.StateConnected}

	t.Run("both connected stays connected", func(t *testing.T) {
		got := mergeBridgeState(connected, connected, connected)
		if got.StateEvent != status.StateConnected {
			t.Fatalf("event = %q, want CONNECTED", got.StateEvent)
		}
		if got.Error != "" || got.Message != "" {
			t.Fatalf("unexpected diagnostics: error=%q message=%q", got.Error, got.Message)
		}
	})

	t.Run("e2ee unknown error with meta connected stays connected with detail", func(t *testing.T) {
		wa := status.BridgeState{
			StateEvent: status.StateUnknownError,
			Error:      WAConnectError,
			Message:    "socket closed",
			Info:       map[string]any{"go_error": "boom"},
		}
		// The WA send passes a clone of m.waState as the Fill input.
		outgoing := wa
		outgoing.Info = map[string]any{"go_error": "boom"}
		got := mergeBridgeState(outgoing, connected, wa)
		if got.StateEvent != status.StateConnected {
			t.Fatalf("event = %q, want CONNECTED (meta healthy, e2ee faulty)", got.StateEvent)
		}
		if got.Error != WAConnectError || got.Message != "socket closed" {
			t.Fatalf("e2ee diagnostic not attached: error=%q message=%q", got.Error, got.Message)
		}
		if got.Info["e2ee_state"] != string(status.StateUnknownError) {
			t.Fatalf("missing e2ee_state info: %+v", got.Info)
		}
		if got.Info["go_error"] != "boom" {
			t.Fatalf("carrier info lost: %+v", got.Info)
		}
	})

	t.Run("e2ee transient disconnect also downgraded (regression)", func(t *testing.T) {
		// Before the fix, a WhatsApp *events.Disconnected (TRANSIENT_DISCONNECT)
		// was reported as a whole-account transient disconnect even though Meta
		// was healthy.
		wa := status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: WADisconnected}
		got := mergeBridgeState(wa, connected, wa)
		if got.StateEvent != status.StateConnected {
			t.Fatalf("event = %q, want CONNECTED", got.StateEvent)
		}
		if got.Error != WADisconnected {
			t.Fatalf("error = %q, want %s attached as note", got.Error, WADisconnected)
		}
	})

	t.Run("e2ee credential failure never becomes account bad credentials", func(t *testing.T) {
		wa := status.BridgeState{StateEvent: status.StateBadCredentials, Error: WAPermanentError, Message: "logged out"}
		got := mergeBridgeState(wa, connected, wa)
		if got.StateEvent != status.StateConnected {
			t.Fatalf("event = %q, want CONNECTED", got.StateEvent)
		}
		if got.Error != WAPermanentError {
			t.Fatalf("e2ee error should be attached as note, got %q", got.Error)
		}
	})

	t.Run("ad-hoc meta bad credentials overrides stale connecting stored state", func(t *testing.T) {
		// connectWithRetry sends terminal Meta states directly without updating
		// m.metaState, which still holds CONNECTING from connect().
		storedMeta := status.BridgeState{StateEvent: status.StateConnecting}
		storedWA := status.BridgeState{StateEvent: status.StateConnecting}
		adHoc := status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      MetaCookieRemoved,
			UserAction: status.UserActionRestart,
			Info:       map[string]any{"open_url": "https://example.com/login"},
		}
		got := mergeBridgeState(adHoc, storedMeta, storedWA)
		if got.StateEvent != status.StateBadCredentials {
			t.Fatalf("event = %q, want BAD_CREDENTIALS", got.StateEvent)
		}
		if got.Error != MetaCookieRemoved {
			t.Fatalf("error = %q, want %s", got.Error, MetaCookieRemoved)
		}
		if got.UserAction != status.UserActionRestart {
			t.Fatalf("user action = %q, want RESTART", got.UserAction)
		}
		if got.Info["open_url"] != "https://example.com/login" {
			t.Fatalf("meta info lost: %+v", got.Info)
		}
	})

	t.Run("stored meta bad credentials drives account bad credentials", func(t *testing.T) {
		meta := status.BridgeState{StateEvent: status.StateBadCredentials, Error: DGWConnectionUnauthorized}
		wa := status.BridgeState{StateEvent: status.StateConnected}
		got := mergeBridgeState(meta, meta, wa)
		if got.StateEvent != status.StateBadCredentials || got.Error != DGWConnectionUnauthorized {
			t.Fatalf("merge = %+v, want BAD_CREDENTIALS/%s", got, DGWConnectionUnauthorized)
		}
	})

	t.Run("meta transient dominates and e2ee detail is preserved", func(t *testing.T) {
		meta := status.BridgeState{StateEvent: status.StateTransientDisconnect, Error: MetaTransientDisconnect}
		wa := status.BridgeState{StateEvent: status.StateUnknownError, Error: WAConnectError}
		got := mergeBridgeState(meta, meta, wa)
		if got.StateEvent != status.StateTransientDisconnect {
			t.Fatalf("event = %q, want TRANSIENT_DISCONNECT", got.StateEvent)
		}
		if got.Error != MetaTransientDisconnect {
			t.Fatalf("meta error should drive, got %q", got.Error)
		}
		if got.Info["e2ee_error"] != string(WAConnectError) {
			t.Fatalf("e2ee detail missing: %+v", got.Info)
		}
	})

	t.Run("meta connected outgoing keeps e2ee note when stored wa still faulty", func(t *testing.T) {
		wa := status.BridgeState{StateEvent: status.StateUnknownError, Error: WAConnectError, Message: "down"}
		got := mergeBridgeState(connected, connected, wa)
		if got.StateEvent != status.StateConnected || got.Error != WAConnectError {
			t.Fatalf("merge = event=%s error=%q, want CONNECTED with e2ee note", got.StateEvent, got.Error)
		}
	})
}

// TestMergeBridgeStateLatency asserts the production merge stays well inside
// the 50ms P95 budget. Matches the generated probe naming
// `go test ./pkg/connector/... -run TestStateLatency`.
func TestMergeBridgeStateLatency(t *testing.T) {
	meta := status.BridgeState{StateEvent: status.StateConnected}
	wa := status.BridgeState{
		StateEvent: status.StateUnknownError,
		Error:      WAConnectError,
		Message:    "simulated e2ee failure with a reasonably long diagnostic message",
		Info:       map[string]any{"go_error": "something went wrong", "attempt": 3},
	}
	const samples = 20000
	durations := make([]time.Duration, 0, samples)
	sink := status.BridgeState{}
	for i := 0; i < samples; i++ {
		t0 := time.Now()
		sink = mergeBridgeState(wa, meta, wa)
		durations = append(durations, time.Since(t0))
	}
	p95 := percentileDuration(durations, 0.95)
	t.Logf("mergeBridgeState samples=%d P95=%s result_event=%s", samples, p95, sink.StateEvent)
	if p95 > 50*time.Millisecond {
		t.Fatalf("mergeBridgeState P95 = %s exceeds 50ms", p95)
	}
}

// BenchmarkMergeBridgeState measures the production merge cost.
func BenchmarkMergeBridgeState(b *testing.B) {
	meta := status.BridgeState{StateEvent: status.StateConnected}
	wa := status.BridgeState{
		StateEvent: status.StateUnknownError,
		Error:      WAConnectError,
		Message:    "e2ee down",
		Info:       map[string]any{"go_error": "boom"},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = mergeBridgeState(wa, meta, wa)
	}
}

func percentileDuration(d []time.Duration, p float64) time.Duration {
	sorted := make([]time.Duration, len(d))
	copy(sorted, d)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j] < sorted[j-1]; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	rank := int(float64(len(sorted))*p + 0.999999)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
