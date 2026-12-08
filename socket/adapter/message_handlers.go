package adapter

import (
	"errors"

	"github.com/getsentry/sentry-go"
	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/types"
	"github.com/kwa0x2/swiftchat-backend/utils"
)

// stringField extracts a required string field from a socket payload map.
func stringField(data map[string]interface{}, key string) (string, bool) {
	value, ok := data[key]
	if !ok || value == nil {
		return "", false
	}
	text, ok := value.(string)
	if !ok || text == "" {
		return "", false
	}
	return text, true
}

// optionalStringField extracts an optional string field; a missing or empty
// value yields ("", true) so callers can treat it as "not supplied".
func optionalStringField(data map[string]interface{}, key string) (string, bool) {
	value, ok := data[key]
	if !ok || value == nil {
		return "", true
	}
	text, ok := value.(string)
	if !ok {
		return "", false
	}
	return text, true
}

// extractPayload returns the event data map and the optional acknowledgement
// callback. Unlike utils.ExtractArgs it accepts events emitted WITHOUT an ack
// (callback == nil), which high-rate fire-and-forget producers use; responses
// are then skipped by the nil-safe utils.SendResponse/Log* helpers.
func extractPayload(args []any) (map[string]interface{}, func([]interface{}, error)) {
	if len(args) == 0 {
		return nil, nil
	}
	data, ok := args[0].(map[string]interface{})
	if !ok || data == nil {
		return nil, nil
	}
	var callback func([]interface{}, error)
	if len(args) >= 2 {
		callback, _ = args[1].(func([]interface{}, error))
	}
	return data, callback
}

// region "handleSendMessage" processes sending a message in a chat room.
func (adapter *socketAdapter) handleSendMessage(connectedUserID, connectedUserMail string, args ...any) {
	data, callback := extractPayload(args)
	if data == nil {
		utils.SendResponse(callback, "error", "Invalid arguments")
		return
	}

	roomIDText, ok := stringField(data, "room_id")
	if !ok {
		utils.LogError(callback, "invalid room_id format")
		return
	}
	roomID, err := uuid.Parse(roomIDText)
	if err != nil {
		utils.LogError(callback, "invalid room_id format")
		return
	}

	content, ok := stringField(data, "message_content")
	if !ok {
		utils.LogError(callback, "invalid message_content format")
		return
	}

	messageTypeText, ok := stringField(data, "message_type")
	if !ok {
		messageTypeText = string(types.Text)
	}
	if !types.MessageType(messageTypeText).Valid() {
		utils.LogError(callback, "invalid message_type format")
		return
	}

	receiverMail, ok := stringField(data, "user_email")
	if !ok {
		utils.LogError(callback, "invalid user_email format")
		return
	}

	messageObj := models.Message{
		SenderID:       connectedUserID,
		MessageContent: content,
		RoomID:         roomID,
		MessageType:    types.MessageType(messageTypeText),
	}

	// Optional client-supplied message id acts as the idempotency key for
	// retries. When absent the service assigns a fresh UUID.
	if clientMessageID, present := data["message_id"]; present && clientMessageID != nil {
		idText, ok := clientMessageID.(string)
		if !ok || idText == "" {
			utils.LogError(callback, "invalid message_id format")
			return
		}
		parsedID, parseErr := uuid.Parse(idText)
		if parseErr != nil {
			utils.LogError(callback, "invalid message_id format")
			return
		}
		messageObj.MessageID = parsedID
	}

	addedMessageId, sendErr := adapter.SendMessage(&messageObj, connectedUserMail, receiverMail)
	if sendErr != nil {
		utils.LogError(callback, sendErr.Error())
		return
	}

	utils.LogSuccess(callback, addedMessageId)
}

// endregion

// region "SendMessage" handles the actual sending of a message and notification to the recipient.
//
// Persistence (including idempotent insert and monotonic room pointer update)
// happens inside MessageService before any fan-out, so a broadcast failure or
// a disconnect during fan-out can never lose a committed message or move the
// room's last-message pointer backwards. The bounded dedup guard ensures a
// retried submission carrying the same message_id is broadcast to the room at
// most once.
func (adapter *socketAdapter) SendMessage(messageObj *models.Message, senderMail, receiverMail string) (string, error) {
	// Check if the sender has blocked the receiver.
	isBlocked, err := adapter.FriendService.IsBlocked(senderMail, receiverMail)
	if err != nil {
		return "", err
	}
	if isBlocked {
		return "", errors.New("friend is blocked") // Return error if blocked.
	}

	// Insert the message (idempotent on message_id) and update the room
	// last-message pointer monotonically in one transaction.
	addedMessageData, messageErr := adapter.MessageService.InsertAndUpdateRoom(messageObj)
	if messageErr != nil {
		return "", messageErr
	}

	messageID := addedMessageData.MessageID.String()

	// Exactly-once room fan-out per message_id within this process. A retry of
	// the same id (concurrent or after a lost acknowledgement) reaches here
	// with the stored row but is suppressed at the broadcast layer.
	if adapter.dedup.SeenOrMark(messageID) {
		return messageID, nil
	}

	// Prepare notification data to send to the recipient's personal channel.
	notifyData := map[string]interface{}{
		"room_id":         addedMessageData.RoomID,
		"message_content": addedMessageData.MessageContent,
		"message_id":      addedMessageData.MessageID,
		"updatedAt":       addedMessageData.UpdatedAt,
		"message_type":    addedMessageData.MessageType,
	}

	// Emit new message event to every socket currently in the chat room.
	adapter.Gateway.EmitToRoomId("new_message", messageObj.RoomID.String(), addedMessageData)
	// Emit notification of the new message to the recipient's email channel.
	adapter.Gateway.EmitToNotificationRoom("new_message", receiverMail, notifyData)
	return messageID, nil
}

// endregion

// region "handleDeleteMessage" processes message deletion requests.
func (adapter *socketAdapter) handleDeleteMessage(args ...any) {
	data, callback := extractPayload(args)
	if data == nil {
		utils.SendResponse(callback, "error", "Invalid arguments")
		return
	}

	messageIDText, ok := stringField(data, "message_id")
	if !ok {
		utils.LogError(callback, "invalid message_id format")
		return
	}
	messageID, err := uuid.Parse(messageIDText)
	if err != nil {
		utils.LogError(callback, "invalid message_id format")
		return
	}

	roomIDText, ok := stringField(data, "room_id")
	if !ok {
		utils.LogError(callback, "invalid room_id format")
		return
	}
	userEmail, ok := stringField(data, "user_email")
	if !ok {
		utils.LogError(callback, "invalid user_email format")
		return
	}

	deleteErr := adapter.DeleteMessage(userEmail, roomIDText, messageID)
	if deleteErr != nil {
		utils.LogError(callback, deleteErr.Error())
		return
	}

	utils.LogSuccess(callback, "Message deleted successfully")
}

// endregion

// region "DeleteMessage" handles the deletion of a message from the database and notifies clients.
func (adapter *socketAdapter) DeleteMessage(connectedUserMail, roomId string, messageId uuid.UUID) error {
	// Delete the message by its ID.
	if err := adapter.MessageService.DeleteById(messageId); err != nil {
		return err
	}

	notifyData := map[string]interface{}{
		"room_id":    roomId,
		"message_id": messageId,
	}

	// Emit message deletion event to the chat room.
	adapter.Gateway.EmitToRoomId("delete_message", roomId, notifyData)
	// Emit notification of the deleted message to the user.
	adapter.Gateway.EmitToNotificationRoom("delete_message", connectedUserMail, notifyData)
	return nil
}

// endregion

// region "handleEditMessage" processes message edit requests.
func (adapter *socketAdapter) handleEditMessage(args ...any) {
	data, callback := extractPayload(args)
	if data == nil {
		utils.SendResponse(callback, "error", "Invalid arguments")
		return
	}

	messageIDText, ok := stringField(data, "message_id")
	if !ok {
		utils.LogError(callback, "invalid message_id format")
		return
	}
	messageID, err := uuid.Parse(messageIDText)
	if err != nil {
		sentry.CaptureException(err)
		utils.LogError(callback, "invalid message_id format")
		return
	}

	roomIDText, ok := stringField(data, "room_id")
	if !ok {
		utils.LogError(callback, "invalid room_id format")
		return
	}
	userEmail, ok := stringField(data, "user_email")
	if !ok {
		utils.LogError(callback, "invalid user_email format")
		return
	}
	editedMessage, ok := stringField(data, "edited_message")
	if !ok {
		utils.LogError(callback, "invalid edited_message format")
		return
	}

	editErr := adapter.EditMessage(userEmail, roomIDText, editedMessage, messageID)
	if editErr != nil {
		sentry.CaptureException(editErr)
		utils.LogError(callback, editErr.Error())
		return
	}
	utils.LogSuccess(callback, "Message edited successfully")
}

// endregion

// region "EditMessage" updates a message in the database and notifies clients of the change.
func (adapter *socketAdapter) EditMessage(connectedUserMail, roomId, editedMessage string, messageId uuid.UUID) error {
	// Update the message by its ID.
	if err := adapter.MessageService.UpdateMessageById(messageId, editedMessage); err != nil {
		sentry.CaptureException(err)
		return err
	}

	// Prepare notification data for the edited message.
	notifyData := map[string]interface{}{
		"message_id":     messageId,
		"edited_message": editedMessage,
	}

	// Emit message edit event to the chat room.
	adapter.Gateway.EmitToRoomId("edit_message", roomId, notifyData)
	// Emit notification of the edited message to the user.
	adapter.Gateway.EmitToNotificationRoom("edit_message", connectedUserMail, notifyData)
	return nil
}

// endregion

// region "handleUpdateMessageStarred" processes requests to update message type.
func (adapter *socketAdapter) handleUpdateMessageStarred(args ...any) {
	data, callback := extractPayload(args)
	if data == nil {
		utils.SendResponse(callback, "error", "Invalid arguments")
		return
	}

	messageIDText, ok := stringField(data, "message_id")
	if !ok {
		utils.LogError(callback, "invalid message_id format")
		return
	}
	messageID, err := uuid.Parse(messageIDText)
	if err != nil {
		sentry.CaptureException(err)
		utils.LogError(callback, "invalid message_id format")
		return
	}

	roomIDText, ok := stringField(data, "room_id")
	if !ok {
		utils.LogError(callback, "invalid room_id format")
		return
	}
	starred, _ := data["message_starred"].(bool)

	starErr := adapter.UpdateMessageStarred(roomIDText, messageID, starred)
	if starErr != nil {
		sentry.CaptureException(starErr)
		utils.LogError(callback, starErr.Error())
		return
	}
	utils.LogSuccess(callback, "Message starred boolean updated successfully")
}

// endregion

// region "updateMessageStarred" updates the message type and notifies clients.
func (adapter *socketAdapter) UpdateMessageStarred(roomId string, messageId uuid.UUID, messageStarred bool) error {
	// Update the message type in the database.
	if err := adapter.MessageService.UpdateMessageStarredById(messageId, messageStarred); err != nil {
		sentry.CaptureException(err)
		return err
	}

	notifyData := map[string]interface{}{
		"message_id":      messageId,
		"message_starred": messageStarred,
	}

	adapter.Gateway.EmitToRoomId("updated_message_starred", roomId, notifyData)
	return nil
}

// endregion

// region "handleReadMessage" processes marking messages as read.
func (adapter *socketAdapter) handleReadMessage(connectedUserID string, args ...any) {
	data, callback := extractPayload(args)
	if data == nil {
		utils.SendResponse(callback, "error", "Invalid arguments")
		return
	}

	roomIDText, ok := stringField(data, "room_id")
	if !ok {
		utils.LogError(callback, "invalid room_id format")
		return
	}

	messageIDText, ok := optionalStringField(data, "message_id")
	if !ok {
		utils.LogError(callback, "invalid message_id format")
		return
	}

	var messageId *string
	if messageIDText != "" {
		if _, err := uuid.Parse(messageIDText); err != nil {
			utils.LogError(callback, "invalid message_id format")
			return
		}
		messageId = &messageIDText
	}

	// Attempt to mark the room's unread messages from other senders as read.
	err := adapter.ReadMessage(connectedUserID, roomIDText, messageId)
	if err != nil {
		sentry.CaptureException(err)
		utils.LogError(callback, err.Error())
		return
	}

	if messageId == nil {
		utils.LogSuccess(callback, "Room read successfully without message ID")
	} else {
		utils.LogSuccess(callback, "Message read successfully with message ID")
	}
}

// endregion

// region "ReadMessage" marks message(s) as read in the database and notifies clients.
//
// The repository scope guarantees that only rows belonging to OTHER senders
// (sender_id != the reading user) that are still unread are touched; the
// reading user's own messages are never modified.
func (adapter *socketAdapter) ReadMessage(connectedUserID, roomId string, messageId *string) error {
	if err := adapter.MessageService.ReadMessageByRoomId(connectedUserID, roomId, messageId); err != nil {
		return err
	}

	notifyData := map[string]interface{}{
		"room_id": roomId,
	}

	adapter.Gateway.EmitToRoomId("read_message", roomId, notifyData)
	return nil
}

// endregion
