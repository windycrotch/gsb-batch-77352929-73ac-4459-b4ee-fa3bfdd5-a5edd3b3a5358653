package verify

import (
	"testing"
	"time"
)

func TestSmokeConnectAndMessage(t *testing.T) {
	srv, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("start harness: %v", err)
	}
	defer srv.Close()

	gotRoster := make(chan []string, 8)
	gotMsg := make(chan map[string]any, 8)

	mkClient := func(uid, email string) *Client {
		c, err := DialClient(ClientConfig{
			BaseURL:   srv.URL,
			Namespace: "/chat",
			UID:       uid,
			Email:     email,
			OnEvent: func(name string, args []any) {
				t.Logf("client %s event %s args=%#v", email, name, args)
				if name == "onlineUsers" && len(args) == 1 {
					if list, ok := args[0].([]any); ok {
						out := make([]string, 0, len(list))
						for _, v := range list {
							if s, ok := v.(string); ok {
								out = append(out, s)
							}
						}
						select {
						case gotRoster <- out:
						default:
						}
					}
				}
				if name == "new_message" && len(args) == 1 {
					if env, ok := args[0].(map[string]any); ok {
						select {
						case gotMsg <- env:
						default:
						}
					}
				}
			},
		}, 10*time.Second)
		if err != nil {
			t.Fatalf("dial %s: %v", email, err)
		}
		return c
	}

	c1 := mkClient("u1", "alice@example.com")
	defer c1.Close()
	c2 := mkClient("u2", "bob@example.com")
	defer c2.Close()

	// Wait for a roster that contains both emails.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case roster := <-gotRoster:
			t.Logf("roster: %v", roster)
			if contains(roster, "alice@example.com") && contains(roster, "bob@example.com") {
				goto joined
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	t.Fatal("never saw roster with both users")

joined:
	const room = "11111111-1111-4111-8111-111111111111"
	if err := c1.Emit("joinRoom", room); err != nil {
		t.Fatalf("join c1: %v", err)
	}
	if err := c2.Emit("joinRoom", room); err != nil {
		t.Fatalf("join c2: %v", err)
	}
	time.Sleep(500 * time.Millisecond)

	payload := map[string]any{
		"room_id":         room,
		"message_content": "hello room",
		"user_email":       "bob@example.com",
		"message_type":    "text",
		"message_id":       "22222222-2222-4222-8222-222222222222",
	}
	ack, err := c1.EmitAck("sendMessage", payload, 5*time.Second)
	if err != nil {
		t.Fatalf("sendMessage ack: %v", err)
	}
	t.Logf("ack: %#v", ack)

	select {
	case env := <-gotMsg:
		t.Logf("received envelope: %#v", env)
	case <-time.After(3 * time.Second):
		t.Fatal("no new_message received")
	}

	if srv.Store.Count() != 1 {
		t.Fatalf("store count = %d, want 1", srv.Store.Count())
	}
}

func contains(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}
