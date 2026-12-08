package repository

import (
	"os"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/types"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// TestPostgresMessageSemantics validates the production SQL paths
// (idempotent insert, monotonic room pointer guard, scoped read update)
// against a real PostgreSQL instance. It is skipped unless
// TEST_POSTGRES_DSN is set, e.g. via scripts/verify/run-fullstack.sh.
//
//	TEST_POSTGRES_DSN="postgres://postgres:postgres@127.0.0.1:5437/swiftchat?sslmode=disable" \
//	  go test ./repository/ -run TestPostgresMessageSemantics -v -count=1
func TestPostgresMessageSemantics(t *testing.T) {
	dsn := os.Getenv("TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("TEST_POSTGRES_DSN not set; skipping real-Postgres repository test")
	}

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open postgres: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()
	if err := sqlDB.Ping(); err != nil {
		t.Fatalf("ping postgres: %v", err)
	}

	// Minimal schema matching sql/init.sql for the tables under test.
	stmts := []string{
		`DO $$ BEGIN CREATE TYPE read_status AS ENUM ('unread','readed'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;`,
		`DO $$ BEGIN CREATE TYPE message_type AS ENUM ('text','photo','file'); EXCEPTION WHEN duplicate_object THEN NULL; END $$;`,
		`CREATE TABLE IF NOT EXISTS "USER" (user_id varchar NOT NULL PRIMARY KEY, user_email varchar(50) NOT NULL UNIQUE, user_name varchar(10) NOT NULL, user_photo varchar, "createdAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "updatedAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "deletedAt" timestamp DEFAULT CURRENT_TIMESTAMP);`,
		`CREATE TABLE IF NOT EXISTS "ROOM" (room_id uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, created_user_id varchar NOT NULL, last_message_id uuid, "updatedAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "createdAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "deletedAt" timestamp DEFAULT CURRENT_TIMESTAMP);`,
		`CREATE TABLE IF NOT EXISTS "MESSAGE" (message_id uuid NOT NULL DEFAULT gen_random_uuid() PRIMARY KEY, seq bigint NOT NULL GENERATED ALWAYS AS IDENTITY, message_content text NOT NULL, sender_id varchar NOT NULL, room_id uuid NOT NULL, message_read_status read_status NOT NULL DEFAULT 'unread', message_type message_type NOT NULL DEFAULT 'text', message_starred boolean NOT NULL DEFAULT false, "createdAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "updatedAt" timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP, "deletedAt" timestamp DEFAULT CURRENT_TIMESTAMP);`,
	}
	for _, stmt := range stmts {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("schema setup %q: %v", stmt, err)
		}
	}

	repo := NewMessageRepository(db)
	roomID := uuid.New()
	creator := "pg-user-1"
	if err := db.Exec(`INSERT INTO "USER"(user_id,user_email,user_name) VALUES (?,?,?) ON CONFLICT (user_id) DO NOTHING`,
		creator, "pg1@example.test", "pg1").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO "ROOM"(room_id,created_user_id) VALUES (?,?) ON CONFLICT (room_id) DO NOTHING`,
		roomID, creator).Error; err != nil {
		t.Fatal(err)
	}

	// A8: same message_id inserted twice -> one row, second is no-op.
	idemID := uuid.New()
	msg := &models.Message{MessageID: idemID, MessageContent: "idem", SenderID: creator, RoomID: roomID, MessageType: types.Text}
	created1, err := repo.CreateIfNotExists(nil, msg)
	if err != nil {
		t.Fatalf("first CreateIfNotExists: %v", err)
	}
	created2, err := repo.CreateIfNotExists(nil, &models.Message{MessageID: idemID, MessageContent: "idem-retry", SenderID: creator, RoomID: roomID, MessageType: types.Text})
	if err != nil {
		t.Fatalf("second CreateIfNotExists: %v", err)
	}
	if !created1 || created2 {
		t.Fatalf("idempotency flags: first=%v want true, second=%v want false", created1, created2)
	}
	var count int64
	if err := db.Model(&models.Message{}).Where("message_id = ?", idemID).Count(&count).Error; err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("message rows for idem id = %d, want 1", count)
	}

	// A7: concurrent inserts + monotonic pointer updates; final pointer must
	// reference the message with the greatest seq in the room (never regress).
	const writers = 24
	var wg sync.WaitGroup
	ids := make([]uuid.UUID, writers)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := uuid.New()
			ids[w] = id
			m := &models.Message{MessageID: id, MessageContent: "concurrent", SenderID: creator, RoomID: roomID, MessageType: types.Text}
			if _, err := repo.CreateIfNotExists(nil, m); err != nil {
				t.Errorf("concurrent insert %d: %v", w, err)
				return
			}
			if err := repo.UpdateRoomLastMessageMonotonic(nil, roomID, id); err != nil {
				t.Errorf("pointer update %d: %v", w, err)
			}
		}(w)
	}
	wg.Wait()

	var pointer uuid.UUID
	if err := db.Raw(`SELECT last_message_id FROM "ROOM" WHERE room_id = ?`, roomID).Scan(&pointer).Error; err != nil {
		t.Fatal(err)
	}
	var pointerSeq int64
	var maxSeq int64
	if err := db.Raw(`SELECT seq FROM "MESSAGE" WHERE message_id = ?`, pointer).Scan(&pointerSeq).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Raw(`SELECT COALESCE(MAX(seq),0) FROM "MESSAGE" WHERE room_id = ?`, roomID).Scan(&maxSeq).Error; err != nil {
		t.Fatal(err)
	}
	if pointerSeq != maxSeq {
		t.Fatalf("room pointer seq=%d but max room seq=%d (pointer regressed or stale)", pointerSeq, maxSeq)
	}

	// A3: read scoping against real SQL.
	reader := "pg-reader"
	if err := db.Exec(`INSERT INTO "USER"(user_id,user_email,user_name) VALUES (?,?,?) ON CONFLICT (user_id) DO NOTHING`,
		reader, "reader@example.test", "reader").Error; err != nil {
		t.Fatal(err)
	}
	own := &models.Message{MessageID: uuid.New(), MessageContent: "own", SenderID: reader, RoomID: roomID, MessageReadStatus: types.Unread, MessageType: types.Text}
	otherUnread := &models.Message{MessageID: uuid.New(), MessageContent: "other unread", SenderID: creator, RoomID: roomID, MessageReadStatus: types.Unread, MessageType: types.Text}
	otherRead := &models.Message{MessageID: uuid.New(), MessageContent: "other read", SenderID: creator, RoomID: roomID, MessageReadStatus: types.Readed, MessageType: types.Text}
	for _, m := range []*models.Message{own, otherUnread, otherRead} {
		if _, err := repo.Create(nil, m); err != nil {
			t.Fatalf("seed read message: %v", err)
		}
	}
	if err := repo.ReadMessageByRoomId(reader, roomID.String(), nil); err != nil {
		t.Fatalf("ReadMessageByRoomId: %v", err)
	}
	var ownStatus, otherStatus, readStatus types.ReadStatus
	db.Raw(`SELECT message_read_status FROM "MESSAGE" WHERE message_id = ?`, own.MessageID).Scan(&ownStatus)
	db.Raw(`SELECT message_read_status FROM "MESSAGE" WHERE message_id = ?`, otherUnread.MessageID).Scan(&otherStatus)
	db.Raw(`SELECT message_read_status FROM "MESSAGE" WHERE message_id = ?`, otherRead.MessageID).Scan(&readStatus)
	if ownStatus != types.Unread {
		t.Fatalf("reader own message status = %q, want unread", ownStatus)
	}
	if otherStatus != types.Readed {
		t.Fatalf("other unread message status = %q, want readed", otherStatus)
	}
	if readStatus != types.Readed {
		t.Fatalf("already-read message status = %q, want readed", readStatus)
	}

	t.Logf("Postgres semantics OK: idempotent insert, monotonic pointer seq=%d/%d, read scoping", pointerSeq, maxSeq)
}
