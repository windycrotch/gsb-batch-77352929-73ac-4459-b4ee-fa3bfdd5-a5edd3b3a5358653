package models

import (
	"github.com/google/uuid"
	"gorm.io/gorm"
	"time"

	"github.com/kwa0x2/swiftchat-backend/types"
)

type Message struct {
	MessageID         uuid.UUID         `json:"message_id" gorm:"not null;type:uuid;primaryKey;default:gen_random_uuid()"`
	// Seq is a database-assigned monotonically increasing per-table sequence
	// used to order room last-message pointer updates under concurrent
	// transactions so the pointer can never move backwards. It is read-only
	// from GORM's perspective (the IDENTITY column owns generation).
	Seq               int64             `json:"seq" gorm:"column:seq;->"`
	MessageContent    string            `json:"message_content" gorm:"not null"`
	SenderID          string            `json:"sender_id" gorm:"not null"`
	RoomID            uuid.UUID         `json:"room_id" gorm:"not null;type:uuid"`
	MessageReadStatus types.ReadStatus  `json:"message_read_status" gorm:"type:read_status;not null;default:unread"`
	MessageType       types.MessageType `json:"message_type" gorm:"type:message_type;not null;default:text"`
	MessageStarred    bool              `json:"message_starred" gorm:"not null;default:false"`

	CreatedAt time.Time      `json:"createdAt" gorm:"not null;column:createdAt;default:CURRENT_TIMESTAMP"`
	UpdatedAt time.Time      `json:"updatedAt" gorm:"not null;column:updatedAt;default:CURRENT_TIMESTAMP"`
	DeletedAt gorm.DeletedAt `json:"deletedAt" gorm:"column:deletedAt"`
}

func (Message) TableName() string {
	return "MESSAGE"
}
