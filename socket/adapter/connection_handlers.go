package adapter

import "fmt"

// region "handleDisconnect" removes one socket connection from the presence
// registry. The email disappears from the roster only when its last live
// connection closes (or immediately for a single-connection user), so a
// graceful disconnect is reflected in the next roster broadcast well within
// the 2s bound. Reconnecting with the same identity registers a fresh
// connection and restores the email; the client re-emits joinRoom to restore
// its room membership.
//
// Only the registry update and a coalescing wake-up happen here; the roster
// broadcast is performed asynchronously by the single publisher goroutine. This
// matters because the Socket.IO library can invoke disconnect handlers
// re-entrantly from inside a failing broadcast write, and emitting inline under
// a lock could self-deadlock.
func (adapter *socketAdapter) handleDisconnect(email, connID string) {
	snapshot := adapter.presence.Disconnect(email, connID)
	fmt.Println(email, " connection ", connID, " offline; roster emails: ", len(snapshot))
	adapter.notifyRosterChanged()
}

// endregion
