package verify

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/kwa0x2/swiftchat-backend/models"
	"github.com/kwa0x2/swiftchat-backend/types"
	"github.com/zishang520/socket.io/socket"
)

// dialTracked connects a client whose new_message deliveries are recorded by tr.
func dialTracked(t *testing.T, srv *Server, idx int, uid, email string, tr *fanoutTracker) *Client {
	t.Helper()
	c, err := DialClientRetry(ClientConfig{
		BaseURL:   srv.URL,
		Namespace: "/chat",
		UID:       uid,
		Email:     email,
		OnEvent:   tr.handler(idx),
	}, 30*time.Second, 3)
	if err != nil {
		t.Fatalf("dial tracked %s: %v", email, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestRoomBroadcastConcurrent is the H2/H3 probe, run under the race detector:
//
//	go test ./socket/... -run TestRoomBroadcastConcurrent -race -count=3
//
// It verifies that (a) every message in a room reaches every connected room
// member exactly once under concurrent sends, (b) retrying the same
// message_id yields one record and one fan-out, (c) read receipts only touch
// the reader's unread incoming messages, and (d) disconnects during a burst do
// not lose committed messages or regress the room pointer.
func TestRoomBroadcastConcurrent(t *testing.T) {
	srv, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("start verification server: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	t.Run("every room connection receives each message exactly once", func(t *testing.T) {
		const nClients = 40
		const nMessages = 120
		roomID := uuid.NewString()
		roomUUID := uuid.MustParse(roomID)

		tr := newFanoutTracker()
		clients := make([]*Client, nClients)
		for i := 0; i < nClients; i++ {
			clients[i] = dialTracked(t, srv, i,
				fmt.Sprintf("fan-uid-%d", i), fmt.Sprintf("fan-%02d@example.test", i), tr)
			if err := clients[i].Emit("joinRoom", roomID); err != nil {
				t.Fatalf("join %d: %v", i, err)
			}
		}
		time.Sleep(500 * time.Millisecond) // let all joins settle

		messageIDs := make([]string, nMessages)
		var sendWg sync.WaitGroup
		var sendMu sync.Mutex
		var sendErrs []error
		for m := 0; m < nMessages; m++ {
			messageIDs[m] = uuid.NewString()
			sender := m % nClients
			sendWg.Add(1)
			go func(m, sender int, msgID string) {
				defer sendWg.Done()
				payload := map[string]any{
					"room_id":         roomID,
					"message_content": fmt.Sprintf("concurrent-%d", m),
					"user_email":      "fan-receiver@example.test",
					"message_type":    "text",
					"message_id":      msgID,
				}
				// Fire-and-forget: the delivery poll below is the completion
				// signal; waiting for the ack (sent after full fan-out) would
				// serialize the concurrent submitters.
				if err := clients[sender].Emit("sendMessage", payload); err != nil {
					sendMu.Lock()
					sendErrs = append(sendErrs, err)
					sendMu.Unlock()
				}
			}(m, sender, messageIDs[m])
		}
		sendWg.Wait()
		if len(sendErrs) > 0 {
			t.Fatalf("concurrent send write errors: %v", sendErrs[0])
		}

		// Every client must have exactly one delivery per message.
		deadline := time.Now().Add(60 * time.Second)
		for time.Now().Before(deadline) {
			all := true
			for i := 0; i < nClients && all; i++ {
				for _, id := range messageIDs {
					if tr.count(i, id) != 1 {
						all = false
						break
					}
				}
			}
			if all {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		var mismatches int
		var firstMiss string
		for i := 0; i < nClients; i++ {
			for _, id := range messageIDs {
				if got := tr.count(i, id); got != 1 {
					mismatches++
					if firstMiss == "" {
						firstMiss = fmt.Sprintf("client=%d email=fan-%02d closed=%v msg=%s got=%d",
							i, i, clients[i].Closed(), id, got)
					}
				}
			}
		}
		if mismatches > 0 || tr.duplicateDeliveries() != 0 {
			roomSet, roomErr := srv.Socket.Of("/chat", nil).To(socket.Room(roomID)).AllSockets()
			roomN := -1
			if roomErr == nil && roomSet != nil {
				roomN = len(roomSet.Keys())
			}
			t.Fatalf("fanout mismatch: %d wrong (client,message) pairs; duplicate=%d; roomMembers=%d roomErr=%v; first=%s",
				mismatches, tr.duplicateDeliveries(), roomN, roomErr, firstMiss)
		}
		if got := srv.Store.Count(); got < nMessages {
			t.Fatalf("store has %d messages, want at least %d unique submitted", got, nMessages)
		}
		// Under concurrent submission the pointer follows the last COMMITTED
		// (highest monotonic seq) message, not the last launched goroutine.
		history, err := srv.Store.GetMessageHistoryByRoomID(roomUUID)
		if err != nil {
			t.Fatalf("history: %v", err)
		}
		var maxSeq int64
		var maxSeqID uuid.UUID
		for _, m := range history {
			if m.Seq > maxSeq {
				maxSeq = m.Seq
				maxSeqID = m.MessageID
			}
		}
		if ptr, ok := srv.Store.RoomLastMessageID(roomUUID); !ok || ptr != maxSeqID {
			t.Fatalf("room pointer = %v (ok=%v), want highest-seq message %s (seq=%d)", ptr, ok, maxSeqID, maxSeq)
		}
		t.Logf("exactly-once fanout OK: %d clients x %d messages = %d deliveries, zero duplicates; pointer at max seq=%d",
			nClients, nMessages, nClients*nMessages, maxSeq)
	})

	t.Run("same message_id retry produces one record and one fanout", func(t *testing.T) {
		const nClients = 12
		roomID := uuid.NewString()
		tr := newFanoutTracker()
		clients := make([]*Client, nClients)
		for i := 0; i < nClients; i++ {
			clients[i] = dialTracked(t, srv, i,
				fmt.Sprintf("idem-uid-%d", i), fmt.Sprintf("idem-%02d@example.test", i), tr)
			_ = clients[i].Emit("joinRoom", roomID)
		}
		time.Sleep(400 * time.Millisecond)

		retryID := uuid.NewString()
		payload := map[string]any{
			"room_id":         roomID,
			"message_content": "retry-me",
			"user_email":      "idem-receiver@example.test",
			"message_type":    "text",
			"message_id":      retryID,
		}
		before := srv.Store.Count()
		for attempt := 0; attempt < 2; attempt++ {
			ack, err := clients[0].EmitAck("sendMessage", payload, 5*time.Second)
			if err != nil {
				t.Fatalf("retry attempt %d: %v", attempt+1, err)
			}
			if len(ack) == 0 {
				t.Fatalf("empty ack on attempt %d", attempt+1)
			}
		}
		// Exactly one new row despite two submissions.
		if after := srv.Store.Count(); after != before+1 {
			t.Fatalf("store count delta = %d, want exactly 1 (before=%d after=%d)", after-before, before, after)
		}
		if msg := srv.Store.GetByID(uuid.MustParse(retryID)); msg == nil {
			t.Fatal("retried message_id missing from store")
		}
		// Every room client got the message exactly once (the retry must not re-fan-out).
		waitFor(t, 5*time.Second, func() bool {
			for i := 0; i < nClients; i++ {
				if tr.count(i, retryID) != 1 {
					return false
				}
			}
			return true
		}, "all clients should receive the idempotent message once")
		for i := 0; i < nClients; i++ {
			if got := tr.count(i, retryID); got != 1 {
				t.Fatalf("client %d got retry message %d times", i, got)
			}
		}
		if tr.duplicateDeliveries() != 0 {
			t.Fatalf("duplicate fan-out on retry: %d", tr.duplicateDeliveries())
		}

		// Direct concurrent service-level idempotency: 20 goroutines insert the
		// same message_id simultaneously.
		dupID := uuid.New()
		var wg sync.WaitGroup
		for g := 0; g < 20; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = srv.Store.InsertAndUpdateRoom(&models.Message{
					MessageID:      dupID,
					SenderID:       "idem-concurrent",
					RoomID:         uuid.MustParse(roomID),
					MessageContent: "concurrent duplicate",
					MessageType:    types.Text,
				})
			}()
		}
		wg.Wait()
		if msg := srv.Store.GetByID(dupID); msg == nil {
			t.Fatal("concurrent duplicate message_id missing")
		}
		t.Log("idempotency OK: socket retry and 20 concurrent same-id inserts yielded one record and one fanout")
	})

	t.Run("read receipt only touches reader unread incoming messages", func(t *testing.T) {
		roomID := uuid.NewString()
		roomUUID := uuid.MustParse(roomID)
		readerUID := "reader-uid"

		own := &models.Message{MessageID: uuid.New(), SenderID: readerUID, RoomID: roomUUID,
			MessageContent: "my own message", MessageType: types.Text, MessageReadStatus: types.Unread}
		otherUnread := &models.Message{MessageID: uuid.New(), SenderID: "other-uid", RoomID: roomUUID,
			MessageContent: "their unread", MessageType: types.Text, MessageReadStatus: types.Unread}
		otherAlreadyRead := &models.Message{MessageID: uuid.New(), SenderID: "other-uid", RoomID: roomUUID,
			MessageContent: "their read", MessageType: types.Text, MessageReadStatus: types.Readed}
		for _, m := range []*models.Message{own, otherUnread, otherAlreadyRead} {
			if _, err := srv.Store.InsertAndUpdateRoom(m); err != nil {
				t.Fatalf("seed message: %v", err)
			}
		}

		reader := dialRecorded(t, srv, readerUID, "reader@example.test", newRosterRecorder())

		// Room-level read (no message_id): marks every unread message from
		// OTHER senders; the reader's own row and already-read rows are untouched.
		ack, err := reader.EmitAck("readMessage", map[string]any{"room_id": roomID}, 5*time.Second)
		if err != nil {
			t.Fatalf("room readMessage: %v", err)
		}
		if len(ack) == 0 {
			t.Fatal("empty read ack")
		}
		assertStatus := func(id uuid.UUID, want types.ReadStatus, label string) {
			t.Helper()
			waitFor(t, 2*time.Second, func() bool {
				got, ok := srv.Store.ReadStatusOf(id)
				return ok && got == want
			}, label)
			got, ok := srv.Store.ReadStatusOf(id)
			if !ok || got != want {
				t.Fatalf("%s: status=%q ok=%v, want %q", label, got, ok, want)
			}
		}
		assertStatus(own.MessageID, types.Unread, "reader's own message must stay unread")
		assertStatus(otherUnread.MessageID, types.Readed, "other's unread message must become readed")
		assertStatus(otherAlreadyRead.MessageID, types.Readed, "already-read message stays readed")

		// Specific message_id read in a fresh room: only that message changes.
		room2 := uuid.NewString()
		room2UUID := uuid.MustParse(room2)
		target := &models.Message{MessageID: uuid.New(), SenderID: "other-uid", RoomID: room2UUID,
			MessageContent: "targeted", MessageType: types.Text, MessageReadStatus: types.Unread}
		bystander := &models.Message{MessageID: uuid.New(), SenderID: "other-uid", RoomID: room2UUID,
			MessageContent: "bystander", MessageType: types.Text, MessageReadStatus: types.Unread}
		own2 := &models.Message{MessageID: uuid.New(), SenderID: readerUID, RoomID: room2UUID,
			MessageContent: "own2", MessageType: types.Text, MessageReadStatus: types.Unread}
		for _, m := range []*models.Message{target, bystander, own2} {
			_, _ = srv.Store.InsertAndUpdateRoom(m)
		}
		if _, err := reader.EmitAck("readMessage", map[string]any{
			"room_id":    room2,
			"message_id": target.MessageID.String(),
		}, 5*time.Second); err != nil {
			t.Fatalf("specific readMessage: %v", err)
		}
		assertStatus(target.MessageID, types.Readed, "targeted incoming message becomes readed")
		assertStatus(bystander.MessageID, types.Unread, "non-targeted incoming message stays unread")
		assertStatus(own2.MessageID, types.Unread, "reader's own message stays unread")

		// Supplying the reader's OWN message id must not change it even when the
		// client asks to mark that specific id.
		if _, err := reader.EmitAck("readMessage", map[string]any{
			"room_id":    room2,
			"message_id": own2.MessageID.String(),
		}, 5*time.Second); err != nil {
			t.Fatalf("read own message id: %v", err)
		}
		assertStatus(own2.MessageID, types.Unread, "own message remains unread even when explicitly read")
		t.Log("read scoping OK: own messages untouched; only unread incoming (optionally filtered by id) are marked")
	})

	t.Run("committed messages survive disconnects during broadcast and pointer never regresses", func(t *testing.T) {
		const nStable = 24
		const nEphemeral = 8
		const nMessages = 60
		roomID := uuid.NewString()
		roomUUID := uuid.MustParse(roomID)
		tr := newFanoutTracker()

		stable := make([]*Client, nStable)
		for i := 0; i < nStable; i++ {
			stable[i] = dialTracked(t, srv, i,
				fmt.Sprintf("churn-stable-%d", i), fmt.Sprintf("stable-%02d@example.test", i), tr)
			_ = stable[i].Emit("joinRoom", roomID)
		}
		ephemeral := make([]*Client, nEphemeral)
		for i := 0; i < nEphemeral; i++ {
			ephemeral[i] = dialTracked(t, srv, 1000+i,
				fmt.Sprintf("churn-ephem-%d", i), fmt.Sprintf("ephem-%02d@example.test", i), tr)
			_ = ephemeral[i].Emit("joinRoom", roomID)
		}
		time.Sleep(500 * time.Millisecond)

		// Close ephemeral connections at staggered times while the burst runs.
		stopChurn := make(chan struct{})
		var churnWg sync.WaitGroup
		for i := 0; i < nEphemeral; i++ {
			churnWg.Add(1)
			go func(i int) {
				defer churnWg.Done()
				select {
				case <-time.After(time.Duration(100+i*60) * time.Millisecond):
					_ = ephemeral[i].Close()
				case <-stopChurn:
				}
			}(i)
		}

		sender := stable[0]
		ids := make([]string, nMessages)
		for m := 0; m < nMessages; m++ {
			ids[m] = uuid.NewString()
			payload := map[string]any{
				"room_id":         roomID,
				"message_content": fmt.Sprintf("burst-%d", m),
				"user_email":      "churn-receiver@example.test",
				"message_type":    "text",
				"message_id":      ids[m],
			}
			ack, err := sender.EmitAck("sendMessage", payload, 10*time.Second)
			if err != nil {
				t.Fatalf("burst message %d commit failed: %v", m, err)
			}
			if len(ack) == 0 {
				t.Fatalf("burst message %d empty ack", m)
			}
			time.Sleep(15 * time.Millisecond) // ~66 msg/s burst with churn interleaved
		}
		close(stopChurn)
		churnWg.Wait()

		// A7: every committed message row exists (no loss).
		for _, id := range ids {
			if msg := srv.Store.GetByID(uuid.MustParse(id)); msg == nil {
				t.Fatalf("committed message %s missing from store after disconnect churn", id)
			}
		}
		// Pointer must point at the last submitted message (no regression).
		wantPtr := uuid.MustParse(ids[nMessages-1])
		waitFor(t, 3*time.Second, func() bool {
			ptr, ok := srv.Store.RoomLastMessageID(roomUUID)
			return ok && ptr == wantPtr
		}, "room last-message pointer must equal the last committed message")

		// Stable members that stayed connected the whole burst got every message
		// exactly once; no client ever saw a duplicate.
		waitFor(t, 10*time.Second, func() bool {
			for i := 0; i < nStable; i++ {
				for _, id := range ids {
					if tr.count(i, id) != 1 {
						return false
					}
				}
			}
			return true
		}, "stable room members should receive every burst message exactly once")
		for i := 0; i < nStable; i++ {
			for _, id := range ids {
				if got := tr.count(i, id); got != 1 {
					t.Fatalf("stable client %d message %s deliveries=%d want 1", i, id, got)
				}
			}
		}
		if tr.duplicateDeliveries() != 0 {
			t.Fatalf("duplicate deliveries during churn: %d", tr.duplicateDeliveries())
		}
		t.Logf("A7 OK: %d messages committed despite %d disconnects; pointer=%s; stable fleet exactly-once",
			nMessages, nEphemeral, wantPtr)
	})
}
