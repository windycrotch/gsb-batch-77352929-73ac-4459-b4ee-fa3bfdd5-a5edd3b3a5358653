package repository

import (
	"github.com/getsentry/sentry-go"
	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/types"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type IMessageRepository interface {
	Create(tx *gorm.DB, message *models.Message) (*models.Message, error)
	// CreateIfNotExists inserts message atomically. When a row with the same
	// primary key (message_id) already exists it does nothing and returns
	// created=false instead of a unique-constraint error.
	CreateIfNotExists(tx *gorm.DB, message *models.Message) (created bool, err error)
	GetByMessageID(messageID uuid.UUID) (*models.Message, error)
	// UpdateRoomLastMessageMonotonic advances ROOM.last_message_id to
	// messageID only when the new message's monotonic seq is not older than
	// the seq of the currently pointed-to message. This makes concurrent
	// transactions unable to move the pointer backwards.
	UpdateRoomLastMessageMonotonic(tx *gorm.DB, roomID, messageID uuid.UUID) error
	Update(whereMessage *models.Message, updateMessage *models.Message, isUnscoped, exceptUpdatedAt bool) error
	Delete(whereMessage *models.Message) error
	ReadMessageByRoomId(connectedUserID, roomId string, messageId *string) error
	GetMessageHistoryByRoomID(roomId uuid.UUID) ([]*models.Message, error)
	GetDB() *gorm.DB
}

type messageRepository struct {
	DB *gorm.DB
}

func NewMessageRepository(db *gorm.DB) IMessageRepository {
	return &messageRepository{
		DB: db,
	}
}

// region "Create" adds a new message to the database
func (r *messageRepository) Create(tx *gorm.DB, message *models.Message) (*models.Message, error) {
	db := r.DB
	if tx != nil {
		db = tx // Use the provided transaction if available
	}

	if err := db.Create(&message).Error; err != nil {
		sentry.CaptureException(err)
		return nil, err
	}
	return message, nil
}

// endregion

// region "CreateIfNotExists" idempotently inserts a message keyed by message_id.
func (r *messageRepository) CreateIfNotExists(tx *gorm.DB, message *models.Message) (bool, error) {
	db := r.DB
	if tx != nil {
		db = tx // Use the provided transaction if available
	}

	result := db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "message_id"}},
		DoNothing: true,
	}).Create(message)
	if result.Error != nil {
		sentry.CaptureException(result.Error)
		return false, result.Error
	}
	// RowsAffected is 0 when the conflict made the insert a no-op.
	return result.RowsAffected > 0, nil
}

// endregion

// region "GetByMessageID" fetches a message by its primary key, including soft-deleted rows.
func (r *messageRepository) GetByMessageID(messageID uuid.UUID) (*models.Message, error) {
	var message models.Message
	if err := r.DB.Unscoped().Where("message_id = ?", messageID).First(&message).Error; err != nil {
		sentry.CaptureException(err)
		return nil, err
	}
	return &message, nil
}

// endregion

// region "UpdateRoomLastMessageMonotonic" advances the room pointer without regression.
func (r *messageRepository) UpdateRoomLastMessageMonotonic(tx *gorm.DB, roomID, messageID uuid.UUID) error {
	db := r.DB
	if tx != nil {
		db = tx // Use the provided transaction if available
	}

	// The new MESSAGE row was inserted in the same transaction and its
	// IDENTITY seq is visible here. The guard compares seq against the
	// currently referenced message, so a late-committing older transaction
	// cannot overwrite a newer pointer.
	sql := `
		UPDATE "ROOM" AS room
		SET last_message_id = ?, "updatedAt" = NOW()
		FROM "MESSAGE" AS new_msg
		WHERE room.room_id = ?
		  AND new_msg.message_id = ?
		  AND (
		        room.last_message_id IS NULL
		     OR EXISTS (
		            SELECT 1 FROM "MESSAGE" AS cur
		            WHERE cur.message_id = room.last_message_id
		              AND new_msg.seq >= cur.seq
		        )
		  )`
	if err := db.Exec(sql, messageID, roomID, messageID).Error; err != nil {
		sentry.CaptureException(err)
		return err
	}
	return nil
}

// endregion

// region "Update" updates a message record in the database based on the provided conditions.
func (r *messageRepository) Update(whereMessage *models.Message, updateMessage *models.Message, isUnscoped, exceptUpdatedAt bool) error {
	query := r.DB.Model(&models.Message{}).Where(whereMessage)

	// If isUnscoped is true, it includes soft-deleted records in the update.
	if isUnscoped {
		query = query.Unscoped()
	}

	// If exceptUpdatedAt is true, use Updates, which automatically handles `updated_at`.
	if exceptUpdatedAt {
		if err := query.Updates(updateMessage).Error; err != nil {
			sentry.CaptureException(err)
			return err
		}
		return nil
	}

	// Otherwise, use UpdateColumns to update specific fields without updating `updated_at`.
	if err := query.UpdateColumns(updateMessage).Error; err != nil {
		sentry.CaptureException(err)
		return err
	}
	return nil
}

// endregion

// region "Delete" removes a message from the database
func (r *messageRepository) Delete(whereMessage *models.Message) error {
	if err := r.DB.Delete(whereMessage).Error; err != nil {
		sentry.CaptureException(err)
		return err
	}
	return nil
}

// endregion

// region "ReadMessageByRoomId" marks the current user's unread incoming
// (other-sender) messages in a room as read. The reading user's own messages
// are excluded by sender_id and already-read rows are left untouched.
func (r *messageRepository) ReadMessageByRoomId(connectedUserID, roomId string, messageId *string) error {
	query := r.DB.Model(&models.Message{}).Unscoped().
		Where("sender_id <> ? AND room_id = ?", connectedUserID, roomId).
		Where("message_read_status = ?", types.Unread)

	if messageId != nil && *messageId != "" {
		query = query.Where("message_id = ?", *messageId) // Filter by message ID if provided
	}

	if err := query.UpdateColumns(&models.Message{MessageReadStatus: types.Readed}).Error; err != nil {
		sentry.CaptureException(err)
		return err
	}
	return nil
}

// endregion

// region "GetMessageHistoryByRoomID" retrieves the message history for a specific room
func (r *messageRepository) GetMessageHistoryByRoomID(roomId uuid.UUID) ([]*models.Message, error) {
	var messages []*models.Message
	if err := r.DB.Unscoped().
		Select(`
			message_id,
			sender_id,
			room_id,
			message_read_status,
			message_starred,
			message_type,
			"createdAt",
			"updatedAt",
			"deletedAt",
			CASE WHEN "deletedAt" IS NOT NULL THEN '' ELSE message_content END as message_content
		`).
		Where(&models.Message{RoomID: roomId}).
		Order(`"createdAt" ASC`).
		Find(&messages).Error; err != nil {
		sentry.CaptureException(err)
		return nil, err
	}

	return messages, nil
}

// endregion

// region "GetDB" returns the underlying gorm.DB instance
func (r *messageRepository) GetDB() *gorm.DB {
	return r.DB // Return the database instance
}

// endregion
