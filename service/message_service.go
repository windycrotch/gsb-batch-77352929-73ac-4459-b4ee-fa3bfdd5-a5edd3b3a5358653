package service

import (
	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/repository"
	"gorm.io/gorm"
)

type IMessageService interface {
	Create(tx *gorm.DB, message *models.Message) (*models.Message, error)
	InsertAndUpdateRoom(message *models.Message) (*models.Message, error)
	GetMessageHistoryByRoomID(roomId uuid.UUID) ([]*models.Message, error)
	DeleteById(messageId uuid.UUID) error
	UpdateMessageById(messageId uuid.UUID, message string) error
	UpdateMessageStarredById(messageId uuid.UUID, messageStarred bool) error
	ReadMessageByRoomId(connectedUserID, roomId string, messageId *string) error
}

type messageService struct {
	MessageRepository repository.IMessageRepository
	RoomService       IRoomService
}

func NewMessageService(messageRepo repository.IMessageRepository, roomService IRoomService) IMessageService {
	return &messageService{
		MessageRepository: messageRepo,
		RoomService:       roomService,
	}
}

// region "Create" adds a new message to the database
func (s *messageService) Create(tx *gorm.DB, message *models.Message) (*models.Message, error) {
	return s.MessageRepository.Create(tx, message)
}

// endregion

// region "InsertAndUpdateRoom" creates a new message and updates the corresponding room.
//
// The submission is idempotent on MessageID: a retry carrying the same
// message_id inserts nothing and returns the already-stored row. The room's
// last-message pointer is advanced by a monotonic, conflict-safe SQL update so
// concurrent or out-of-order transactions can never move it backwards.
func (s *messageService) InsertAndUpdateRoom(message *models.Message) (*models.Message, error) {
	// Assign the idempotency key up front when the caller did not supply one.
	// This keeps the broadcast payload and the room pointer stable for the
	// lifetime of the request.
	if message.MessageID == uuid.Nil {
		message.MessageID = uuid.New()
	}

	// Start a new database transaction.
	tx := s.MessageRepository.GetDB().Begin()
	if tx.Error != nil {
		// If starting the transaction failed, return the error.
		return nil, tx.Error
	}

	// Idempotently create the new message.
	created, createErr := s.MessageRepository.CreateIfNotExists(tx, message)
	if createErr != nil {
		// Rollback the transaction in case of an error.
		tx.Rollback()
		return nil, createErr
	}

	if !created {
		// Same message_id was already committed by an earlier (possibly
		// retried) submission. End the empty transaction and return the
		// stored record; the adapter's broadcast dedup suppresses a repeat
		// fan-out.
		tx.Rollback()
		existing, getErr := s.MessageRepository.GetByMessageID(message.MessageID)
		if getErr != nil {
			return nil, getErr
		}
		return existing, nil
	}

	// Advance the room last-message pointer with a monotonic guard inside the
	// same transaction as the insert.
	if updateErr := s.MessageRepository.UpdateRoomLastMessageMonotonic(tx, message.RoomID, message.MessageID); updateErr != nil {
		// Rollback the transaction if the pointer update fails.
		tx.Rollback()
		return nil, updateErr
	}

	// Commit the transaction if everything went smoothly.
	if commitErr := tx.Commit().Error; commitErr != nil {
		return nil, commitErr // Return the error if committing the transaction fails.
	}

	// Return the added message.
	return message, nil
}

// endregion

// region "GetMessageHistoryByRoomID" retrieves the message history for a specific room
func (s *messageService) GetMessageHistoryByRoomID(roomId uuid.UUID) ([]*models.Message, error) {
	return s.MessageRepository.GetMessageHistoryByRoomID(roomId)
}

// endregion

// region "DeleteById" removes a message by its ID from the database
func (s *messageService) DeleteById(messageId uuid.UUID) error {
	// Prepare the message data for deletion.
	whereMessage := &models.Message{
		MessageID: messageId, // Specify the message to delete using its ID.
	}

	return s.MessageRepository.Delete(whereMessage)
}

// endregion

// region "UpdateMessageById" updates the content of a message identified by its ID
func (s *messageService) UpdateMessageById(messageId uuid.UUID, message string) error {
	// Prepare the message data for updating.
	whereMessage := &models.Message{
		MessageID: messageId, // Specify the message to update using its ID.
	}

	updateMessage := &models.Message{
		MessageContent: message, // Set the new message content.
	}

	return s.MessageRepository.Update(whereMessage, updateMessage, false, true)
}

// endregion

// region "UpdateMessageStarredById" updates the message type by its ID.
func (s *messageService) UpdateMessageStarredById(messageId uuid.UUID, messageStarred bool) error {
	// Prepare the message data for starring.
	whereMessage := &models.Message{
		MessageID: messageId, // Specify the message to star using its ID.
	}

	updateMessage := &models.Message{
		MessageStarred: messageStarred, // Update the message type.
	}

	return s.MessageRepository.Update(whereMessage, updateMessage, false, false)
}

// endregion

// region "ReadMessageByRoomId" marks a message as read for a specific user and room
func (s *messageService) ReadMessageByRoomId(connectedUserID, roomId string, messageId *string) error {
	return s.MessageRepository.ReadMessageByRoomId(connectedUserID, roomId, messageId)
}

// endregion
