package adapter

import (
	"fmt"
	"sync"

	"github.com/getsentry/sentry-go"
	"github.com/kwa0x2/swiftchat-backend/service"
	"github.com/kwa0x2/swiftchat-backend/socket/gateway"
	"github.com/kwa0x2/swiftchat-backend/socket/presence"
	"github.com/zishang520/socket.io/socket"
)

type ISocketAdapter interface {
	HandleConnection()
	EmitToFriendsAndSentRequests(event, userEmail string, emitData interface{}) error
}

// Option configures a socketAdapter.
type Option func(*socketAdapter)

// WithPresenceRegistry injects an externally owned presence registry (used by
// tests and the local verification server so they can inspect roster state).
func WithPresenceRegistry(registry *presence.Registry) Option {
	return func(a *socketAdapter) {
		if registry != nil {
			a.presence = registry
		}
	}
}

// WithDedupCapacity overrides the bounded broadcast dedup cache capacity.
func WithDedupCapacity(capacity int) Option {
	return func(a *socketAdapter) {
		if capacity > 0 {
			a.dedup = newBroadcastDedup(capacity)
		}
	}
}

type socketAdapter struct {
	Gateway        gateway.ISocketGateway
	MessageService service.IMessageService
	FriendService  service.IFriendService
	RequestService service.IRequestService
	presence       *presence.Registry
	dedup          *broadcastDedup
	rosterWake     chan struct{} // coalescing wake-up for the roster publisher
}

func NewSocketAdapter(gateway gateway.ISocketGateway, messageService service.IMessageService, friendService service.IFriendService, requestService service.IRequestService, opts ...Option) ISocketAdapter {
	a := &socketAdapter{
		Gateway:        gateway,
		MessageService: messageService,
		FriendService:  friendService,
		RequestService: requestService,
		presence:       presence.NewRegistry(),
		dedup:          newBroadcastDedup(defaultDedupCapacity),
		rosterWake:     make(chan struct{}, 1),
	}
	for _, opt := range opts {
		opt(a)
	}
	a.startRosterPublisher()
	return a
}

// PresenceRegistry exposes the authoritative roster for diagnostics and tests.
func (a *socketAdapter) PresenceRegistry() *presence.Registry {
	return a.presence
}

// notifyRosterChanged wakes the single roster publisher. The signal channel
// has capacity one and sends are non-blocking, so a burst of connect/disconnect
// transitions coalesces into the latest snapshot without dropping the final
// state (each wake re-reads the registry under its own lock).
//
// Notification is asynchronous and never holds a lock across a Socket.IO emit:
// the socket library can synchronously re-enter disconnect handlers while a
// broadcast is failing, and a synchronous mutex-held emit here would self-
// deadlock against that re-entrant disconnect path.
func (a *socketAdapter) notifyRosterChanged() {
	select {
	case a.rosterWake <- struct{}{}:
	default:
	}
}

// startRosterPublisher runs the single goroutine that serializes roster
// broadcasts. Each wake drains coalesced signals and emits one current
// snapshot, so broadcasts stay ordered and the last quiescent state is always
// published.
func (a *socketAdapter) startRosterPublisher() {
	go func() {
		for range a.rosterWake {
			a.drainRosterWake()
			a.Gateway.Emit("onlineUsers", a.presence.Snapshot())
		}
	}()
}

// drainRosterWake consumes all currently pending wake signals so a burst of
// transitions results in a single fresh snapshot per publisher cycle.
func (a *socketAdapter) drainRosterWake() {
	for {
		select {
		case <-a.rosterWake:
		default:
			return
		}
	}
}

// presenceIdentity extracts the authenticated identity attached to the socket
// handshake by the session middleware. It never panics on a missing or
// mistyped value.
func presenceIdentity(socketio *socket.Socket) (userID, userMail string, ok bool) {
	ctx := socketio.Request().Context()
	idValue := ctx.Value("id")
	mailValue := ctx.Value("email")
	userID, okID := idValue.(string)
	userMail, okMail := mailValue.(string)
	if !okID || !okMail || userID == "" || userMail == "" {
		return "", "", false
	}
	return userID, userMail, true
}

// region "HandleConnection" manages user connections
func (adapter *socketAdapter) HandleConnection() {
	adapter.Gateway.OnConnection(func(socketio *socket.Socket) {
		connectedUserID, connectedUserMail, authenticated := presenceIdentity(socketio)
		if !authenticated {
			// The HTTP route is behind the session middleware, so this should
			// be unreachable; close the socket instead of panicking inside the
			// library's event dispatch.
			fmt.Println("socket connection without authenticated identity, rejecting")
			socketio.Disconnect(true)
			return
		}

		connID := string(socketio.Id())
		fmt.Println(connectedUserMail, " is  online (conn ", connID, ")")

		// Register the connection in the reference-counted registry and ask
		// the single roster publisher to broadcast the fresh unique list.
		adapter.presence.Connect(connectedUserMail, connID)
		adapter.notifyRosterChanged()

		socketio.On("disconnect", func(...any) {
			adapter.handleDisconnect(connectedUserMail, connID)
		})

		socketio.On("joinRoom", func(roomData ...any) {
			adapter.handleJoinRoom(socketio, roomData...)
		})

		socketio.On("sendMessage", func(args ...any) {
			adapter.handleSendMessage(connectedUserID, connectedUserMail, args...)
		})

		socketio.On("deleteMessage", func(args ...any) {
			adapter.handleDeleteMessage(args...)
		})

		socketio.On("editMessage", func(args ...any) {
			adapter.handleEditMessage(args...)
		})

		socketio.On("updateMessageStarred", func(args ...any) {
			adapter.handleUpdateMessageStarred(args...)
		})

		socketio.On("readMessage", func(args ...any) {
			adapter.handleReadMessage(connectedUserID, args...)
		})

		// Signal that every per-socket listener (in particular joinRoom) is
		// registered. The Socket.IO library sends the namespace CONNECT ack
		// before it invokes this connection callback, so a client that emits
		// joinRoom immediately after its own "connect" can race the listener
		// registration and lose the join under scheduling contention. Clients
		// should wait for "server_ready" before emitting joinRoom. The event is
		// additive and ignored by the existing frontend.
		_ = socketio.Emit("server_ready", map[string]any{
			"email": connectedUserMail,
			"id":    connectedUserID,
		})
	})
}

// endregion

// region "EmitToFriendsAndSentRequests" sends a specified event and data to all friends, sent friend requests, and blocked users of the given user.
func (adapter *socketAdapter) EmitToFriendsAndSentRequests(event, userEmail string, emitData interface{}) error {
	// Retrieve the list of friends for the given userEmail.
	friends, err := adapter.FriendService.GetFriends(userEmail, true)
	if err != nil {
		sentry.CaptureException(err)
		return err
	}

	// Retrieve the list of sent friend requests by the user.
	requests, ReqErr := adapter.RequestService.GetSentRequests(userEmail)
	if ReqErr != nil {
		sentry.CaptureException(ReqErr)
		return ReqErr
	}

	// Retrieve the list of blocked users.
	blockedUsers, BlockedErr := adapter.FriendService.GetBlockedUsers(userEmail)
	if BlockedErr != nil {
		sentry.CaptureException(BlockedErr)
		return BlockedErr
	}

	// Use a map to avoid duplicate emails.
	emailSet := make(map[string]struct{})

	// Add friends' emails to the map.
	for _, friend := range friends {
		emailSet[friend.UserEmail] = struct{}{}
	}

	// Add the receiver's emails from the sent requests to the map.
	for _, request := range requests {
		emailSet[request.ReceiverEmail] = struct{}{}
	}

	// Add blocked users' emails to the map.
	for _, blockedUser := range blockedUsers {
		emailSet[blockedUser.UserEmail] = struct{}{}
	}

	// Use a WaitGroup to synchronize the event emission to all emails.
	var wg sync.WaitGroup
	for email := range emailSet {
		wg.Add(1) // Increment the WaitGroup counter.
		go func(email string) {
			defer wg.Done() // Decrement the counter when the goroutine completes.
			// Emit the event to the friend's notification room with the provided data.
			adapter.Gateway.EmitToNotificationRoom(event, email, emitData)
		}(email) // Pass the unique email to the goroutine.
	}
	wg.Wait() // Wait for all goroutines to finish.

	return nil // Return nil indicating success.
}

// endregion
