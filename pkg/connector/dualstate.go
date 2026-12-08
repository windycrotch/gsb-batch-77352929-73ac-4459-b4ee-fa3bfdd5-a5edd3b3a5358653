package connector

import (
	"context"
	"encoding/json"
	"maps"

	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/dualchannel"
	"go.mau.fi/mautrix-meta/pkg/metadb"
)

// metaDualCacheStore adapts the bridge's MetaDB reconnection-state table to the
// dependency-free dualchannel.CacheStore seam used by the tested cache
// coordinator.
type metaDualCacheStore struct {
	db *metadb.MetaDB
}

// PutReconnectionState implements dualchannel.CacheStore.
func (s *metaDualCacheStore) PutReconnectionState(ctx context.Context, accountID string, state []byte) error {
	return s.db.PutReconnectionState(ctx, networkid.UserLoginID(accountID), json.RawMessage(state))
}

// DeleteReconnectionState implements dualchannel.CacheStore.
func (s *metaDualCacheStore) DeleteReconnectionState(ctx context.Context, accountID string) error {
	return s.db.DeleteReconnectionState(ctx, networkid.UserLoginID(accountID))
}

// toDualChannelState maps a bridgev2 BridgeState for one channel onto the
// core lifecycle status used by dualchannel.Merge. Only StateConnected is
// considered fully healthy; every other non-empty event is unhealthy in the
// merge contract.
func toDualChannelState(ch dualchannel.Channel, s status.BridgeState) dualchannel.ChannelState {
	cs := dualchannel.ChannelState{
		Channel: ch,
		Reason:  string(s.Error),
		Message: s.Message,
	}
	switch s.StateEvent {
	case status.StateConnected:
		cs.Status = dualchannel.StatusConnected
	case status.StateConnecting, status.StateStarting, status.StateRunning, status.StateBackfilling:
		cs.Status = dualchannel.StatusConnecting
	case status.StateTransientDisconnect:
		cs.Status = dualchannel.StatusTransient
	case status.StateBadCredentials, status.StateLoggedOut:
		cs.Status = dualchannel.StatusBadCredentials
	case "":
		cs.Status = dualchannel.StatusIdle
	default: // StateUnknownError, StateBridgeUnreachable, StateUnconfigured, ...
		cs.Status = dualchannel.StatusFailed
	}
	return cs
}

// sameChannelDiagnostic reports whether two BridgeState values carry the same
// channel-level identity (event plus error/message/user-action). It is used to
// attribute an outgoing Fill state to the Meta or E2EE channel.
func sameChannelDiagnostic(a, b status.BridgeState) bool {
	return a.StateEvent == b.StateEvent &&
		a.Error == b.Error &&
		a.Message == b.Message &&
		a.UserAction == b.UserAction
}

// reconcileOutgoingState attributes the state currently being sent (the Fill
// input) to one of the two stored channel states. Every send site updates its
// channel's stored state first, so a send that matches a stored channel is
// attributed there; ad-hoc Meta terminal states sent directly by the
// connection retry loop (which historically were not stored) are treated as
// the freshest Meta signal.
func reconcileOutgoingState(outgoing, meta, wa status.BridgeState) (effectiveMeta, effectiveWA status.BridgeState) {
	effectiveMeta, effectiveWA = meta, wa
	if outgoing.StateEvent == "" {
		return
	}
	matchesWA := sameChannelDiagnostic(outgoing, wa)
	matchesMeta := sameChannelDiagnostic(outgoing, meta)
	switch {
	case matchesWA && !matchesMeta:
		effectiveWA = outgoing
	case matchesMeta:
		// Matches the stored Meta state (or both stored states, e.g. plain
		// CONNECTED) — the Meta snapshot is the authoritative carrier for the
		// outgoing trigger.
		effectiveMeta = outgoing
	case matchesWA:
		// Matches both stored states: keep both as stored.
	default:
		// Ad-hoc state from the Meta connection/retry path that was never
		// written to m.metaState: it is the newest Meta signal and must win
		// over the stale stored Meta snapshot.
		effectiveMeta = outgoing
	}
	return
}

// bridgeStateUnhealthy reports whether a channel state is not a healthy
// connected state.
func bridgeStateUnhealthy(s status.BridgeState) bool {
	return s.StateEvent != "" && s.StateEvent != status.StateConnected
}

// copyDiagnosticFields copies the user-visible diagnostic fields from src into
// dst without touching the event (the caller sets the merged event).
func copyDiagnosticFields(dst *status.BridgeState, src status.BridgeState) {
	dst.Error = src.Error
	dst.Message = src.Message
	dst.UserAction = src.UserAction
	if len(src.Info) > 0 {
		dst.Info = maps.Clone(src.Info)
	}
}

// mergeBridgeState is the production equivalent of dualchannel.Merge adapted
// to bridgev2 status types. It implements the account-level merge contract:
//
//   - a Meta (main channel) BAD_CREDENTIALS state makes the whole account
//     BAD_CREDENTIALS with the Meta diagnostic and user action;
//   - while Meta is healthy, any E2EE fault keeps the account CONNECTED and
//     attaches the E2EE error/message/info (including E2EE credential-style
//     failures, which must never be reported as account credential errors);
//   - while Meta is connecting/transient/unknown-error, the merged event
//     follows Meta and the E2EE diagnostic is preserved under info keys.
//
// The function is pure (apart from map cloning) and is covered by
// TestMergeBridgeState* in this package.
func mergeBridgeState(outgoing, meta, wa status.BridgeState) status.BridgeState {
	effMeta, effWA := reconcileOutgoingState(outgoing, meta, wa)
	merged := dualchannel.Merge(
		toDualChannelState(dualchannel.ChannelMeta, effMeta),
		toDualChannelState(dualchannel.ChannelE2EE, effWA),
	)

	result := outgoing
	result.StateEvent = status.BridgeStateEvent(merged.Event)
	// Start with a fresh info map so channel-specific keys never alias stored
	// state maps.
	info := map[string]any{}
	if len(outgoing.Info) > 0 {
		info = maps.Clone(outgoing.Info)
	}
	result.Info = info
	result.Error = ""
	result.Message = ""
	result.UserAction = ""

	switch merged.Event {
	case dualchannel.EventBadCredentials:
		// Only the main channel can drive the account into BAD_CREDENTIALS.
		copyDiagnosticFields(&result, effMeta)
		if bridgeStateUnhealthy(effWA) {
			result.Info["e2ee_state"] = string(effWA.StateEvent)
			if effWA.Error != "" {
				result.Info["e2ee_error"] = string(effWA.Error)
			}
			if effWA.Message != "" {
				result.Info["e2ee_message"] = effWA.Message
			}
		}
	case dualchannel.EventConnected:
		if bridgeStateUnhealthy(effWA) {
			// Main channel healthy: account stays connected, E2EE detail rides
			// on the connected event.
			copyDiagnosticFields(&result, effWA)
			if result.Info == nil {
				result.Info = map[string]any{}
			}
			result.Info["e2ee_state"] = string(effWA.StateEvent)
			// Keep the cloned E2EE info (copyDiagnosticFields replaced Info
			// with a clone of effWA.Info); re-add outgoing-only keys after.
			for k, v := range info {
				if _, ok := result.Info[k]; !ok {
					result.Info[k] = v
				}
			}
		}
		// Both channels healthy: leave the outgoing connected state's fields as
		// they are (typically empty diagnostics).
	default:
		// Meta drives the event (CONNECTING / TRANSIENT_DISCONNECT /
		// UNKNOWN_ERROR); preserve its diagnostic and attach E2EE detail.
		copyDiagnosticFields(&result, effMeta)
		if bridgeStateUnhealthy(effWA) {
			if result.Info == nil {
				result.Info = map[string]any{}
			}
			result.Info["e2ee_state"] = string(effWA.StateEvent)
			if effWA.Error != "" {
				result.Info["e2ee_error"] = string(effWA.Error)
			}
			if effWA.Message != "" {
				result.Info["e2ee_message"] = effWA.Message
			}
		}
	}
	return result
}
