package adapter

import (
	"github.com/zishang520/engine.io/utils"
	"github.com/zishang520/socket.io/socket"
)

// ReservedRoomNotification is the shared Socket.IO room every client joins so
// that per-email notification events (friend requests, etc.) can be delivered
// under the listener named after the user's email.
const ReservedRoomNotification = "notification"

// region "handleJoinRoom" handles the event when a socket joins a specific room.
//
// A client joins a room by emitting "joinRoom" with the room id (the same room
// id used by sendMessage and the room-scoped broadcasts). Joining is
// idempotent for a socket: repeated joinRoom calls for the same room are
// harmless, which matters for reconnect logic that re-subscribes.
//
// Room names are opaque strings: chat rooms use UUIDs while the notification
// channel uses the reserved name ReservedRoomNotification.
func (adapter *socketAdapter) handleJoinRoom(socketio *socket.Socket, roomData ...any) {
	if len(roomData) == 0 {
		utils.Log().Error(`joinRoom missing room data socketid: %s`, socketio.Id())
		return
	}

	roomId, ok := roomData[0].(string)
	if !ok || roomId == "" {
		utils.Log().Error(`socket message type error socketid: %s`, socketio.Id())
		return
	}

	adapter.Gateway.JoinRoom(socketio, roomId)
}

// endregion
