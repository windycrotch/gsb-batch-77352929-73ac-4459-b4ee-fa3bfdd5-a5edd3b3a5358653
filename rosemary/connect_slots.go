package main

import (
	"sync"

	"github.com/blue0x1/rosemary/rosemary/connectlimit"
)

// Product concurrency limits for connection *establishment* (dial/connect
// handshake), not for the lifetime of tunneled data connections.
const (
	maxAgentConnectDials  = connectlimit.DefaultAgentLimit  // 8 per agent
	maxTargetConnectDials = connectlimit.DefaultTargetLimit // 4 per agent+target
	connectQueueWait      = connectlimit.DefaultWaitTimeout // 3s max queue wait
	connectConvergeBudget = connectlimit.ConvergenceBudget  // 2s teardown SLA
)

// connectLimitManager is the process-wide bounded establishment limiter used
// by every agent-facing connect path: server-side reverse forwards, SOCKS5
// agent tunnels, transparent-proxy dials and agent-listener forwards whose
// open is dialed by the server.
var connectLimitManager = connectlimit.New(connectlimit.DefaultConfig())

// connectTargetKey preserves the historical agent+target key format.
func connectTargetKey(agentID, targetHost string, targetPort int) string {
	return connectlimit.TargetKey(agentID, targetHost, targetPort)
}

// acquireConnectSlot admits one establishment for (agentID, targetHost:port).
//
// It returns:
//   - release: an idempotent function that returns the slot; callers defer it
//     and also invoke it as soon as the connect response/dial completes so
//     the slot is held only for the establishment phase;
//   - abort: a channel captured with the lease that closes when this exact
//     scope is torn down (agent disconnect, forward deletion, server
//     shutdown); establishment waits select on it alongside the
//     connect_response/dial timeout so teardown converges immediately;
//   - err: a *connectlimit.LimitError with a stable Code
//     (connect_queue_timeout / connect_agent_unavailable /
//     connect_forward_removed / connect_server_shutdown) when admission
//     fails; errors.Is(err, connectlimit.ErrQueueTimeout) also works.
func acquireConnectSlot(agentID, targetHost string, targetPort int) (release func(), abort <-chan struct{}, err error) {
	lease, err := connectLimitManager.Acquire(nil, agentID, targetHost, targetPort)
	if err != nil {
		return nil, nil, err
	}
	var once sync.Once
	release = func() {
		once.Do(lease.Release)
	}
	return release, lease.Abort(), nil
}

// releaseConnectSlotsForAgent clears every queued wait and outstanding
// establishment lease belonging to an agent. It is invoked from
// cleanupAgentConn when the agent's control session is removed; the limiter
// generation is reset so a later reconnect reusing the same agent ID starts
// from zero counters and stale releases are no-ops.
func releaseConnectSlotsForAgent(agentID string) {
	connectLimitManager.ResetAgent(agentID)
}

// cancelConnectSlotsForTarget clears waits/leases for one agent+target scope.
// It is invoked when a port forward or reverse forward pointing at that
// target is deleted; other targets of the same agent are unaffected and a
// re-created forward on the same key is admitted immediately.
func cancelConnectSlotsForTarget(agentID, targetHost string, targetPort int) {
	connectLimitManager.CancelTarget(agentID, targetHost, targetPort)
}

// shutdownConnectSlots fails all waiting requests, closes every abort channel
// and drops all accounting. Invoked when the server begins shutting down.
func shutdownConnectSlots() {
	connectLimitManager.Shutdown()
}

// connectLimitErrorCode extracts the stable machine-recognizable failure code
// from a slot acquisition error (returns "" for non-limit errors).
func connectLimitErrorCode(err error) string {
	return connectlimit.ErrorCode(err)
}
