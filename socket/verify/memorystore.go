package verify

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/service"
	"github.com/kwa0x2/swiftchat-backend/types"
	"gorm.io/gorm"
)

// MemoryMessageService is an in-process implementation of
// service.IMessageService that reproduces the exact concurrency semantics of
// the PostgreSQL-backed path used in production:
//
//   - InsertAndUpdateRoom is idempotent on MessageID (one row per message_id).
//   - Every stored message gets a monotonic Seq; the room last-message pointer
//     advances only when the new seq is >= the pointed message's seq, so
//     concurrent submissions cannot roll the pointer backwards.
//   - ReadMessageByRoomId touches only unread messages whose sender is not the
//     reading user (and optionally the given message id).
//
// It is safe for concurrent use.
type MemoryMessageService struct {
	mu         sync.RWMutex
	messages   map[uuid.UUID]*models.Message
	seq        atomic.Int64
	roomPointer map[uuid.UUID]uuid.UUID
	readCount  int64 // total rows flipped to readed (for assertions)
}

func NewMemoryMessageService() *MemoryMessageService {
	return &MemoryMessageService{
		messages:    make(map[uuid.UUID]*models.Message),
		roomPointer: make(map[uuid.UUID]uuid.UUID),
	}
}

var _ service.IMessageService = (*MemoryMessageService)(nil)

func (m *MemoryMessageService) Create(_ *gorm.DB, message *models.Message) (*models.Message, error) {
	if message.MessageID == uuid.Nil {
		message.MessageID = uuid.New()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.messages[message.MessageID]; exists {
		return message, nil
	}
	cp := *message
	m.messages[message.MessageID] = &cp
	return &cp, nil
}

// InsertAndUpdateRoom mirrors MessageService.InsertAndUpdateRoom.
func (m *MemoryMessageService) InsertAndUpdateRoom(message *models.Message) (*models.Message, error) {
	if message.MessageID == uuid.Nil {
		message.MessageID = uuid.New()
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if existing, ok := m.messages[message.MessageID]; ok {
		// Idempotent retry: return the stored row, do not move the pointer.
		cp := *existing
		return &cp, nil
	}

	seq := m.seq.Add(1)
	now := time.Now().UTC()
	stored := *message
	stored.Seq = seq
	if stored.CreatedAt.IsZero() {
		stored.CreatedAt = now
	}
	if stored.UpdatedAt.IsZero() {
		stored.UpdatedAt = now
	}
	if stored.MessageReadStatus == "" {
		stored.MessageReadStatus = types.Unread
	}
	if stored.MessageType == "" {
		stored.MessageType = types.Text
	}
	m.messages[stored.MessageID] = &stored

	// Monotonic room pointer guard (equivalent to the SQL comparison).
	currentPtr, hasPtr := m.roomPointer[stored.RoomID]
	if !hasPtr {
		m.roomPointer[stored.RoomID] = stored.MessageID
	} else if cur, ok := m.messages[currentPtr]; ok {
		if seq >= cur.Seq {
			m.roomPointer[stored.RoomID] = stored.MessageID
		}
	} else {
		m.roomPointer[stored.RoomID] = stored.MessageID
	}

	cp := stored
	return &cp, nil
}

func (m *MemoryMessageService) GetMessageHistoryByRoomID(roomId uuid.UUID) ([]*models.Message, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*models.Message
	for _, msg := range m.messages {
		if msg.RoomID == roomId {
			cp := *msg
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryMessageService) DeleteById(messageId uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.messages, messageId)
	return nil
}

func (m *MemoryMessageService) UpdateMessageById(messageId uuid.UUID, content string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if msg, ok := m.messages[messageId]; ok {
		msg.MessageContent = content
		msg.UpdatedAt = time.Now().UTC()
	}
	return nil
}

func (m *MemoryMessageService) UpdateMessageStarredById(messageId uuid.UUID, starred bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if msg, ok := m.messages[messageId]; ok {
		msg.MessageStarred = starred
	}
	return nil
}

// ReadMessageByRoomId mirrors repository.ReadMessageByRoomId.
func (m *MemoryMessageService) ReadMessageByRoomId(connectedUserID, roomId string, messageId *string) error {
	roomUUID, err := uuid.Parse(roomId)
	if err != nil {
		return err
	}
	var filterID *uuid.UUID
	if messageId != nil && *messageId != "" {
		id, err := uuid.Parse(*messageId)
		if err != nil {
			return err
		}
		filterID = &id
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	for _, msg := range m.messages {
		if msg.RoomID != roomUUID {
			continue
		}
		if msg.SenderID == connectedUserID {
			continue // never touch the reader's own messages
		}
		if msg.MessageReadStatus != types.Unread {
			continue // only unread incoming messages
		}
		if filterID != nil && msg.MessageID != *filterID {
			continue
		}
		msg.MessageReadStatus = types.Readed
		m.readCount++
	}
	return nil
}

// ---- Test/diagnostic accessors ----

func (m *MemoryMessageService) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.messages)
}

func (m *MemoryMessageService) GetByID(id uuid.UUID) *models.Message {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if msg, ok := m.messages[id]; ok {
		cp := *msg
		return &cp
	}
	return nil
}

func (m *MemoryMessageService) RoomLastMessageID(roomID uuid.UUID) (uuid.UUID, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.roomPointer[roomID]
	return id, ok
}

// ReadStatusOf returns the read status of a message (test assertions).
func (m *MemoryMessageService) ReadStatusOf(id uuid.UUID) (types.ReadStatus, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	msg, ok := m.messages[id]
	if !ok {
		return "", false
	}
	return msg.MessageReadStatus, true
}

// ReadCount reports how many message rows were flipped to readed.
func (m *MemoryMessageService) ReadCount() int64 {
	return atomic.LoadInt64(&m.readCount)
}

// MemoryFriendService is a no-blocking friend service for verification.
type MemoryFriendService struct{}

var _ service.IFriendService = (*MemoryFriendService)(nil)

func (f *MemoryFriendService) Create(_ *gorm.DB, _ *models.Friend) error { return nil }
func (f *MemoryFriendService) Update(_ *gorm.DB, _, _ *models.Friend) error {
	return nil
}
func (f *MemoryFriendService) UpdateFriendStatusByMail(_ *gorm.DB, _, _ string, _ types.FriendStatus) error {
	return nil
}
func (f *MemoryFriendService) Delete(_, _ string) error { return nil }
func (f *MemoryFriendService) GetFriends(_ string, _ bool) ([]*models.Friend, error) {
	return nil, nil
}
func (f *MemoryFriendService) GetSpecificFriend(_, _ string) (*models.Friend, error) {
	return nil, nil
}
func (f *MemoryFriendService) GetBlockedUsers(_ string) ([]*models.Friend, error) {
	return nil, nil
}
func (f *MemoryFriendService) Block(_, _ string) error { return nil }
func (f *MemoryFriendService) IsBlocked(_, _ string) (bool, error) {
	return false, nil
}

// MemoryRequestService is an empty friend-request service for verification.
type MemoryRequestService struct{}

var _ service.IRequestService = (*MemoryRequestService)(nil)

func (r *MemoryRequestService) Create(_ *gorm.DB, _ *models.Request) error { return nil }
func (r *MemoryRequestService) Update(_ *gorm.DB, _, _ *models.Request) error {
	return nil
}
func (r *MemoryRequestService) DeleteByEmail(_ *gorm.DB, _, _ string) error { return nil }
func (r *MemoryRequestService) GetRequests(_ string) ([]*models.Request, error) {
	return nil, nil
}
func (r *MemoryRequestService) GetSentRequests(_ string) ([]*models.Request, error) {
	return nil, nil
}
func (r *MemoryRequestService) UpdateFriendshipRequest(_, _ string, _ types.RequestStatus) (map[string]interface{}, error) {
	return nil, nil
}
func (r *MemoryRequestService) InsertAndReturnUser(_ *models.Request) (map[string]interface{}, error) {
	return nil, nil
}
