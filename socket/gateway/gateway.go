package gateway

import (
	"github.com/zishang520/socket.io/socket"
)

type ISocketGateway interface {
	OnConnection(callback func(socketio *socket.Socket))
	EmitRoom(room, event string, data interface{})
	JoinRoom(socketio *socket.Socket, room string)
	Emit(event string, data interface{})
	EmitToNotificationRoom(notifyAction, receiverMail string, notifyObj any)
	EmitToRoomId(notifyAction, roomId string, notifyObj any)
}

type socketGateway struct {
	Server    *socket.Server
	namespace string
}

func NewSocketGateway(server *socket.Server, namespace string) ISocketGateway {
	return &socketGateway{
		Server:    server,
		namespace: namespace,
	}
}

// region "OnConnection" sets up a listener for new socket connections.
func (g *socketGateway) OnConnection(callback func(socketio *socket.Socket)) {
	// When a new connection is established, the provided callback is invoked.
	g.Server.Of(g.namespace, nil).On("connection", func(clients ...any) {
		socketio := clients[0].(*socket.Socket) // Extract the socket from the clients.
		callback(socketio)                      // Invoke the callback with the connected socket.
	})
}

// endregion

// region "EmitRoom" sends an event with data to all sockets in a specific room.
func (g *socketGateway) EmitRoom(room, event string, data interface{}) {
	g.Server.Of(g.namespace, nil).To(socket.Room(room)).Emit(event, data)
}

// endregion

// region "Emit" sends an event with data to all connected sockets in the namespace.
func (g *socketGateway) Emit(event string, data interface{}) {
	g.Server.Of(g.namespace, nil).Emit(event, data)
}

// endregion

// region "JoinRoom" adds a socket to a specified room.
func (g *socketGateway) JoinRoom(socketio *socket.Socket, room string) {
	socketio.Join(socket.Room(room)) // Add the socket to the specified room.
}

// endregion

// region "EmitToNotificationRoom" sends a notification action with data to a
// user's personal notification event.
//
// Every client joins the shared "notification" Socket.IO room on connect and
// registers a listener for an event named after its own email. The packet is
// therefore emitted to the "notification" room under the receiver's email
// event name, carrying the standard {action, data} envelope.
func (g *socketGateway) EmitToNotificationRoom(notifyAction, receiverMail string, notifyObj any) {
	data := map[string]interface{}{
		"action": notifyAction,
		"data":   notifyObj,
	}

	g.EmitRoom("notification", receiverMail, data)
}

// endregion

// region "EmitToRoomId" sends a room-scoped action event to every socket that
// has joined the room identified by roomId.
//
// The event name is the action (for example "new_message") and the payload is
// the same {action, data} envelope used by the notification channel, so every
// client in the room receives the event exactly once through Socket.IO room
// delivery.
func (g *socketGateway) EmitToRoomId(notifyAction, roomId string, notifyObj any) {
	data := map[string]interface{}{
		"action": notifyAction,
		"data":   notifyObj,
	}

	g.EmitRoom(roomId, notifyAction, data)
}

// endregion
