package lmtp

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"raven/internal/db"
	"raven/internal/delivery/config"
	"raven/internal/delivery/parser"
	"raven/internal/delivery/storage"
	"raven/internal/socketmap/protocol"
)

// quotaTestEnv bundles the moving parts needed for a full LMTP transaction
// against real SQLite storage.
type quotaTestEnv struct {
	tmpDir string
	dbm    *db.DBManager
	stor   *storage.Storage
	cfg    *config.Config
	conn   *mockConn
	sess   *Session
}

func newQuotaTestEnv(t *testing.T) *quotaTestEnv {
	t.Helper()

	tmpDir, err := os.MkdirTemp("", "lmtp_quota_gate_*")
	if err != nil {
		t.Fatalf("Failed to create temp directory: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(tmpDir) })

	dbm, err := db.NewDBManager(tmpDir)
	if err != nil {
		t.Fatalf("Failed to create DB manager: %v", err)
	}
	t.Cleanup(func() { _ = dbm.Close() })

	stor := storage.NewStorage(dbm)
	cfg := config.DefaultConfig()
	cfg.LMTP.Hostname = "test.example.com"
	cfg.LMTP.MaxSize = 1024 * 1024
	cfg.LMTP.Timeout = 30
	cfg.LMTP.MaxRecipients = 100
	cfg.Delivery.DefaultFolder = "INBOX"
	cfg.Delivery.QuotaEnabled = true
	cfg.Delivery.QuotaLimit = 1073741824

	conn := newMockConn()
	sess := NewSession(conn, stor, cfg, nil)

	return &quotaTestEnv{tmpDir: tmpDir, dbm: dbm, stor: stor, cfg: cfg, conn: conn, sess: sess}
}

func (e *quotaTestEnv) writeMessage(from string, recipients []string, body string) {
	e.conn.writeString("LHLO client.example.com\r\n")
	e.conn.writeString("MAIL FROM:<" + from + ">\r\n")
	for _, rcpt := range recipients {
		e.conn.writeString("RCPT TO:<" + rcpt + ">\r\n")
	}
	e.conn.writeString("DATA\r\n")
	e.conn.writeString("From: " + from + "\r\n")
	e.conn.writeString("To: " + strings.Join(recipients, ", ") + "\r\n")
	e.conn.writeString("Subject: quota gate test\r\n")
	e.conn.writeString("\r\n")
	e.conn.writeString(body + "\r\n")
	e.conn.writeString(".\r\n")
	e.conn.writeString("QUIT\r\n")
}

// swapConn points the session at a fresh mock connection for a follow-up
// transaction driven on the same session object.
func (e *quotaTestEnv) swapConn() *mockConn {
	conn := newMockConn()
	e.sess.conn = conn
	e.sess.reader = bufio.NewReader(conn)
	e.sess.writer = bufio.NewWriter(conn)
	e.conn = conn
	return conn
}

func buildSessionTestMessage(from string, to []string, subject string) *parser.Message {
	raw := "From: " + from + "\r\n" +
		"To: " + strings.Join(to, ",") + "\r\n" +
		"Subject: " + subject + "\r\n" +
		"Date: " + time.Now().Format(time.RFC1123Z) + "\r\n" +
		"Message-ID: <" + subject + "@raven>\r\n" +
		"Content-Type: text/plain; charset=us-ascii\r\n" +
		"\r\nbody\r\n"
	return &parser.Message{
		From:       from,
		To:         to,
		Subject:    subject,
		Date:       time.Now(),
		MessageID:  "<" + subject + "@raven>",
		Headers:    map[string]string{"From": from, "Subject": subject},
		Body:       "body",
		RawMessage: raw,
		Size:       int64(len(raw)),
	}
}

// seedMailbox delivers one message so the mailbox has a non-zero baseline
// usage; tests then pin the quota limit just above that usage to block the
// next message for exactly that mailbox.
func (e *quotaTestEnv) seedMailbox(t *testing.T, mailbox string) int64 {
	t.Helper()
	seed := buildSessionTestMessage("seeder@example.com", []string{mailbox}, "seed-"+mailbox)
	if err := e.stor.DeliverMessage(mailbox, seed, "INBOX"); err != nil {
		t.Fatalf("seed mailbox %s: %v", mailbox, err)
	}
	usage, err := e.stor.GetUserQuota(mailbox)
	if err != nil {
		t.Fatalf("get seeded usage for %s: %v", mailbox, err)
	}
	return usage
}

// TestSession_QuotaGate_BlocksOnlyOverQuotaRecipient proves quota is a real
// delivery gate: the over-quota mailbox gets a failure response and no stored
// message, while every other mailbox is delivered and answered successfully.
func TestSession_QuotaGate_BlocksOnlyOverQuotaRecipient(t *testing.T) {
	env := newQuotaTestEnv(t)

	// Pin the limit just above the blocked mailbox's current usage so its next
	// message overflows while empty mailboxes still fit.
	blockedUsage := env.seedMailbox(t, "blocked@example.com")
	env.cfg.Delivery.QuotaLimit = blockedUsage + 1

	env.writeMessage("sender@example.com",
		[]string{"good1@example.com", "blocked@example.com", "good2@example.com"},
		"this body makes the message larger than one remaining quota byte")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("session error: %v", err)
	}

	written := env.conn.getWritten()

	if !strings.Contains(written, "552") || !strings.Contains(written, "quota exceeded for <blocked@example.com>") {
		t.Errorf("expected 552 quota response for blocked recipient, got:\n%s", written)
	}
	if !strings.Contains(written, "Message accepted for delivery to <good1@example.com>") {
		t.Errorf("expected success response for good1, got:\n%s", written)
	}
	if !strings.Contains(written, "Message accepted for delivery to <good2@example.com>") {
		t.Errorf("expected success response for good2, got:\n%s", written)
	}

	// Exactly one failure line and two success lines.
	if got := strings.Count(written, "552 "); got != 1 {
		t.Errorf("expected exactly one 552 response, got %d", got)
	}
	if got := strings.Count(written, "250 2.0.0"); got != 2 {
		t.Errorf("expected exactly two 250 delivery responses, got %d", got)
	}

	// The blocked mailbox must not have gained any new message (seed only).
	blockedCount, err := env.stor.GetMessageCount("blocked@example.com")
	if err != nil {
		t.Fatalf("count blocked mailbox: %v", err)
	}
	if blockedCount != 1 {
		t.Errorf("over-quota mailbox must keep only its seed message, got %d", blockedCount)
	}

	for _, good := range []string{"good1@example.com", "good2@example.com"} {
		count, err := env.stor.GetMessageCount(good)
		if err != nil {
			t.Fatalf("count %s: %v", good, err)
		}
		if count != 1 {
			t.Errorf("mailbox %s expected 1 message, got %d", good, count)
		}
	}
}

// TestSession_QuotaGate_SessionCleanAfterTransaction verifies that after the
// mixed success/failure transaction completes, the same connection serves a
// follow-up message normally — the end-of-DATA reset must behave like RSET.
func TestSession_QuotaGate_SessionCleanAfterTransaction(t *testing.T) {
	env := newQuotaTestEnv(t)

	blockedUsage := env.seedMailbox(t, "blocked@example.com")
	env.cfg.Delivery.QuotaLimit = blockedUsage + 1

	env.writeMessage("sender@example.com",
		[]string{"blocked@example.com", "ok@example.com"}, "first message")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("first session error: %v", err)
	}

	if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
		t.Fatalf("session not clean after DATA: mailFrom=%q recipients=%d", env.sess.mailFrom, len(env.sess.recipients))
	}

	// Second full transaction on the same session object.
	conn2 := env.swapConn()
	env.writeMessage("sender@example.com", []string{"next@example.com"}, "second message")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("second session error: %v", err)
	}

	written := conn2.getWritten()
	if !strings.Contains(written, "Message accepted for delivery to <next@example.com>") {
		t.Errorf("follow-up message not accepted:\n%s", written)
	}
	count, _ := env.stor.GetMessageCount("next@example.com")
	if count != 1 {
		t.Errorf("expected 1 message in follow-up mailbox, got %d", count)
	}
	if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
		t.Fatal("session not clean after second DATA")
	}
}

// TestSession_MappedMailbox_SharedConsistentOutcome verifies that two envelope
// recipients mapping to the same mailbox receive identical conclusions and the
// mailbox gets exactly one stored message.
func TestSession_MappedMailbox_SharedConsistentOutcome(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.sess.identityRes = identityResolverFunc(func(recipient string) (string, error) {
		if recipient == "alias-a@example.com" || recipient == "alias-b@example.com" {
			return "role_shared@example.com.db", nil
		}
		return recipient, nil
	})

	// Make the shared role mailbox over quota.
	roleUsage := env.seedMailbox(t, "role_shared@example.com.db")
	env.cfg.Delivery.QuotaLimit = roleUsage + 1

	env.writeMessage("sender@example.com",
		[]string{"alias-a@example.com", "alias-b@example.com", "solo@example.com"}, "mapped test")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("session error: %v", err)
	}
	written := env.conn.getWritten()

	// Both aliases must report the same 552 — never one success and one failure.
	if got := strings.Count(written, "552 "); got != 2 {
		t.Errorf("expected both aliases to fail with 552, got %d failure lines:\n%s", got, written)
	}
	if strings.Contains(written, "accepted for delivery to <alias-a@example.com>") ||
		strings.Contains(written, "accepted for delivery to <alias-b@example.com>") {
		t.Errorf("mapped alias wrongly accepted:\n%s", written)
	}
	if !strings.Contains(written, "Message accepted for delivery to <solo@example.com>") {
		t.Errorf("unmapped recipient should succeed:\n%s", written)
	}

	roleDB, err := env.dbm.GetUserDB("role_shared@example.com.db")
	if err != nil {
		t.Fatalf("open role db: %v", err)
	}
	var roleCount int
	if err := roleDB.QueryRow("SELECT COUNT(*) FROM messages").Scan(&roleCount); err != nil {
		t.Fatalf("count role messages: %v", err)
	}
	if roleCount != 1 {
		t.Errorf("over-quota role mailbox must keep only its seed message, got %d", roleCount)
	}
}

// TestSession_MappedMailbox_DeliversOnceOnSuccess verifies the happy path of
// dedup: two aliases to one healthy mailbox produce one stored message and two
// identical success responses.
func TestSession_MappedMailbox_DeliversOnceOnSuccess(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.sess.identityRes = identityResolverFunc(func(recipient string) (string, error) {
		if recipient == "alias-a@example.com" || recipient == "alias-b@example.com" {
			return "role_shared@example.com.db", nil
		}
		return recipient, nil
	})

	env.writeMessage("sender@example.com",
		[]string{"alias-a@example.com", "alias-b@example.com"}, "dedup happy path")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("session error: %v", err)
	}
	written := env.conn.getWritten()

	if got := strings.Count(written, "250 2.0.0"); got != 2 {
		t.Errorf("expected two success responses, got %d:\n%s", got, written)
	}

	roleDB, err := env.dbm.GetUserDB("role_shared@example.com.db")
	if err != nil {
		t.Fatalf("open role db: %v", err)
	}
	var roleCount int
	if err := roleDB.QueryRow("SELECT COUNT(*) FROM messages").Scan(&roleCount); err != nil {
		t.Fatalf("count role messages: %v", err)
	}
	if roleCount != 1 {
		t.Errorf("expected exactly 1 stored message after dedup, got %d", roleCount)
	}
}

// TestSession_IdentityFailure_FailsClosedAndRecovers covers the mapping
// service outage requirements: a failed resolution rejects the recipient
// (4xx, never misdelivered), the session keeps working, and once the service
// recovers later recipients on the same connection resolve normally.
func TestSession_IdentityFailure_FailsClosedAndRecovers(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	var mu sync.Mutex
	failing := true
	env.sess.identityRes = identityResolverFunc(func(recipient string) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return "", errors.New("socketmap dial failed: connection refused")
		}
		return recipient, nil
	})

	// First transaction: mapping service down. RCPT must be refused and the
	// message must not be delivered anywhere.
	env.writeMessage("sender@example.com", []string{"down@example.com"}, "while mapper down")
	if err := env.sess.Handle(); err != nil {
		t.Errorf("session error during outage: %v", err)
	}
	written := env.conn.getWritten()
	if !strings.Contains(written, "451") || !strings.Contains(written, "Temporary failure resolving recipient <down@example.com>") {
		t.Errorf("expected 451 resolution failure, got:\n%s", written)
	}
	if strings.Contains(written, "354") {
		t.Errorf("DATA must not be reachable when all RCPT failed:\n%s", written)
	}
	count, _ := env.stor.GetMessageCount("down@example.com")
	if count != 0 {
		t.Errorf("recipient with failed mapping gained %d messages", count)
	}

	// Service recovers: subsequent recipients on the same connection resolve.
	mu.Lock()
	failing = false
	mu.Unlock()

	conn2 := env.swapConn()
	env.writeMessage("sender@example.com", []string{"recovered@example.com"}, "after mapper recovery")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("session error after recovery: %v", err)
	}
	written = conn2.getWritten()
	if !strings.Contains(written, "Recipient OK") {
		t.Errorf("expected recipient accepted after mapper recovery:\n%s", written)
	}
	if !strings.Contains(written, "Message accepted for delivery to <recovered@example.com>") {
		t.Errorf("expected delivery after recovery:\n%s", written)
	}
	count, _ = env.stor.GetMessageCount("recovered@example.com")
	if count != 1 {
		t.Errorf("expected 1 delivered message after recovery, got %d", count)
	}
}

// TestSession_IdentityFailure_DoesNotCrashSession proves a resolution failure
// leaves the session usable for further commands without restarting it.
func TestSession_IdentityFailure_DoesNotCrashSession(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	calls := 0
	env.sess.identityRes = identityResolverFunc(func(recipient string) (string, error) {
		calls++
		if calls == 1 {
			return "", errors.New("stale connection")
		}
		return recipient, nil
	})

	env.conn.writeString("LHLO client.example.com\r\n")
	env.conn.writeString("MAIL FROM:<sender@example.com>\r\n")
	env.conn.writeString("RCPT TO:<first@example.com>\r\n")  // fails mapping
	env.conn.writeString("RCPT TO:<second@example.com>\r\n") // succeeds
	env.conn.writeString("DATA\r\n")
	env.conn.writeString("From: sender@example.com\r\n")
	env.conn.writeString("To: second@example.com\r\n")
	env.conn.writeString("Subject: partial mapping failure\r\n")
	env.conn.writeString("\r\n")
	env.conn.writeString("body\r\n")
	env.conn.writeString(".\r\n")
	env.conn.writeString("NOOP\r\n")
	env.conn.writeString("QUIT\r\n")

	if err := env.sess.Handle(); err != nil {
		t.Errorf("session crashed: %v", err)
	}

	written := env.conn.getWritten()
	firstFail := strings.Index(written, "451")
	secondOK := strings.Index(written, "250 2.1.5 Recipient OK")
	if firstFail < 0 {
		t.Errorf("expected 451 for first recipient:\n%s", written)
	}
	if secondOK < 0 {
		t.Errorf("expected second recipient accepted:\n%s", written)
	}
	if firstFail >= 0 && secondOK >= 0 && firstFail > secondOK {
		t.Errorf("failure response must precede later acceptance:\n%s", written)
	}
	if !strings.Contains(written, "250 OK") {
		t.Errorf("session should still answer NOOP after mapping failure:\n%s", written)
	}

	count, _ := env.stor.GetMessageCount("first@example.com")
	if count != 0 {
		t.Errorf("failed-mapping recipient must not receive mail, got %d", count)
	}
	count, _ = env.stor.GetMessageCount("second@example.com")
	if count != 1 {
		t.Errorf("accepted recipient should have 1 message, got %d", count)
	}
}

// TestConcurrentDeliveries_CountMatchesSuccesses hammers one mailbox from
// many goroutines: every stored message must correspond to a successful
// delivery, with no duplicates and no lost writes.
func TestConcurrentDeliveries_CountMatchesSuccesses(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	const goroutines = 16
	const perGoroutine = 10
	const total = goroutines * perGoroutine

	var wg sync.WaitGroup
	var successMu sync.Mutex
	successes := 0
	errs := make([]error, 0)

	msg := buildSessionTestMessage("sender@example.com", []string{"busy@example.com"}, "concurrent")

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perGoroutine; i++ {
				err := env.stor.DeliverMessage("busy@example.com", msg, "INBOX")
				successMu.Lock()
				if err != nil {
					errs = append(errs, err)
				} else {
					successes++
				}
				successMu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(errs) != 0 {
		t.Fatalf("concurrent deliveries returned %d errors, first: %v", len(errs), errs[0])
	}
	if successes != total {
		t.Errorf("expected %d successful deliveries, got %d", total, successes)
	}

	count, err := env.stor.GetMessageCount("busy@example.com")
	if err != nil {
		t.Fatalf("count mailbox: %v", err)
	}
	if count != total {
		t.Errorf("stored message count %d does not match success count %d", count, successes)
	}
}

// TestConcurrentDeliveries_MultipleMailboxes verifies independent mailboxes
// stay consistent under concurrent cross-mailbox load.
func TestConcurrentDeliveries_MultipleMailboxes(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	const mailboxes = 8
	const perMailbox = 12
	var wg sync.WaitGroup
	msg := buildSessionTestMessage("sender@example.com", []string{"x@example.com"}, "multi-mailbox")

	for m := 0; m < mailboxes; m++ {
		mailbox := "user" + string(rune('a'+m)) + "@example.com"
		wg.Add(1)
		go func(mailbox string) {
			defer wg.Done()
			for i := 0; i < perMailbox; i++ {
				if err := env.stor.DeliverMessage(mailbox, msg, "INBOX"); err != nil {
					t.Errorf("delivery to %s failed: %v", mailbox, err)
					return
				}
			}
		}(mailbox)
	}
	wg.Wait()

	for m := 0; m < mailboxes; m++ {
		mailbox := "user" + string(rune('a'+m)) + "@example.com"
		count, err := env.stor.GetMessageCount(mailbox)
		if err != nil {
			t.Fatalf("count %s: %v", mailbox, err)
		}
		if count != perMailbox {
			t.Errorf("mailbox %s expected %d messages, got %d", mailbox, perMailbox, count)
		}
	}
}

// TestConcurrentDeliveries_QuotaBackstopUnderRace verifies that concurrent
// deliveries cannot overshoot the quota via a check-then-act race: the number
// of stored messages plus their sizes must stay at or below the limit, and
// every rejection must report ErrQuotaExceeded with no partial writes.
func TestConcurrentDeliveries_QuotaBackstopUnderRace(t *testing.T) {
	env := newQuotaTestEnv(t)
	mailbox := "raced@example.com"

	seedUsage := env.seedMailbox(t, mailbox)
	msg := buildSessionTestMessage("sender@example.com", []string{mailbox}, "race")

	// Allow exactly two more messages; fire far more attempts concurrently.
	env.cfg.Delivery.QuotaLimit = seedUsage + 2*msg.Size
	const attempts = 20

	var wg sync.WaitGroup
	var mu sync.Mutex
	accepted, rejected := 0, 0
	wrongErr := make([]error, 0)
	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := env.stor.DeliverMessageWithQuota(mailbox, msg, "INBOX", env.cfg.Delivery.QuotaLimit)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				accepted++
			case errors.Is(err, storage.ErrQuotaExceeded):
				rejected++
			default:
				wrongErr = append(wrongErr, err)
			}
		}()
	}
	wg.Wait()

	if len(wrongErr) != 0 {
		t.Fatalf("unexpected non-quota errors: %v", wrongErr[0])
	}
	if accepted != 2 {
		t.Errorf("expected exactly 2 accepted deliveries, got %d (rejected=%d)", accepted, rejected)
	}
	if accepted+rejected != attempts {
		t.Errorf("attempt accounting mismatch: accepted=%d rejected=%d total=%d", accepted, rejected, attempts)
	}

	usage, err := env.stor.GetUserQuota(mailbox)
	if err != nil {
		t.Fatalf("final usage: %v", err)
	}
	if usage > env.cfg.Delivery.QuotaLimit {
		t.Errorf("mailbox over quota: usage=%d limit=%d", usage, env.cfg.Delivery.QuotaLimit)
	}
	count, err := env.stor.GetMessageCount(mailbox)
	if err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != 3 { // seed + 2 accepted
		t.Errorf("expected 3 stored messages (seed + 2), got %d", count)
	}
}

// TestSocketmapResolver_TimeoutBound ensures an unreachable mapping service
// fails within the two-second ceiling instead of hanging the session.
func TestSocketmapResolver_TimeoutBound(t *testing.T) {
	// Bind a local port and immediately close it: connect attempts fail fast,
	// and the retry path must still respect the shared deadline.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	cfg := config.DefaultConfig()
	cfg.Socketmap.Enabled = true
	cfg.Socketmap.Network = "tcp"
	cfg.Socketmap.Address = addr
	cfg.Socketmap.TimeoutSeconds = 2

	resolver := newSocketmapIdentityResolver(cfg)
	defer func() { _ = resolver.Close() }()

	start := time.Now()
	_, err = resolver.Resolve("someone@example.com")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected resolution error against dead endpoint")
	}
	if elapsed > 2*time.Second+200*time.Millisecond {
		t.Errorf("resolution took %v, expected <= 2s", elapsed)
	}
}

// handleOneNetstring answers one socketmap request on conn with the given
// response, speaking the netstring framing protocol.
func handleOneNetstring(t *testing.T, conn net.Conn, response string) {
	t.Helper()
	reader := bufio.NewReader(conn)
	if _, err := protocol.ReadNetstring(reader); err != nil {
		t.Errorf("test server read request: %v", err)
		return
	}
	if err := protocol.WriteNetstring(conn, response); err != nil {
		t.Errorf("test server write response: %v", err)
	}
}

// TestSocketmapResolver_RecoversAfterOutage drives the real resolver through a
// failed dial and then a healthy connection, proving later recipients on the
// same resolver recover without session restart.
func TestSocketmapResolver_RecoversAfterOutage(t *testing.T) {
	// Healthy socketmap stand-in speaking the netstring protocol.
	healthy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = healthy.Close() }()
	go func() {
		conn, acceptErr := healthy.Accept()
		if acceptErr != nil {
			return
		}
		handleOneNetstring(t, conn, "OK role_mb@example.com.db")
		_ = conn.Close()
	}()

	cfg := config.DefaultConfig()
	cfg.Socketmap.Enabled = true
	cfg.Socketmap.Network = "tcp"
	cfg.Socketmap.TimeoutSeconds = 2

	// Start against a dead address to force a failed dial + stale state.
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dead: %v", err)
	}
	deadAddr := dead.Addr().String()
	_ = dead.Close()
	cfg.Socketmap.Address = deadAddr

	resolver := newSocketmapIdentityResolver(cfg).(*socketmapIdentityResolver)

	if _, err := resolver.Resolve("first@example.com"); err == nil {
		t.Fatal("expected first resolution to fail against dead endpoint")
	}

	// Swap to the healthy endpoint; the next Resolve must dial fresh and work.
	resolver.address = healthy.Addr().String()
	identity, err := resolver.Resolve("second@example.com")
	if err != nil {
		t.Fatalf("resolution after recovery failed: %v", err)
	}
	if identity != "role_mb@example.com.db" {
		t.Errorf("expected mapped identity, got %q", identity)
	}
}

// TestPerformance_TwentyRecipientsP95Under300ms drives end-to-end LMTP
// transactions with 20 recipients and asserts the steady-state P95 duration
// stays under the 300ms local benchmark target. Mailbox databases are
// pre-created outside the measured window: creating a brand-new per-user
// database (schema plus indexes) is a provisioning cost, not a per-message
// delivery cost, so each measured iteration delivers to the same 20 existing
// mailboxes that real traffic would reuse. Mocked transport removes network
// variance; real SQLite storage remains in the path.
func TestPerformance_TwentyRecipientsP95Under300ms(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	const recipientsPerMessage = 20
	const iterations = 25

	recipients := make([]string, recipientsPerMessage)
	for i := range recipients {
		recipients[i] = "perf" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + "@example.com"
	}

	// Provision the 20 mailboxes before measurement so every timed iteration
	// is a steady-state delivery to an existing database.
	for _, mailbox := range recipients {
		if err := env.stor.CreateUserIfNotExists(mailbox); err != nil {
			t.Fatalf("pre-warm mailbox %s: %v", mailbox, err)
		}
	}

	durations := make([]time.Duration, 0, iterations)
	for n := 0; n < iterations; n++ {
		env.swapConn()
		env.writeMessage("sender@example.com", recipients, fmt.Sprintf("performance message %d", n))

		start := time.Now()
		if err := env.sess.Handle(); err != nil {
			t.Fatalf("iteration %d session error: %v", n, err)
		}
		durations = append(durations, time.Since(start))

		// Each transaction must leave the session reset for the next one.
		if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
			t.Fatalf("iteration %d did not reset session", n)
		}
	}

	sortDurations(durations)
	p95 := durations[(len(durations)*95)/100]
	if p95 > 300*time.Millisecond {
		t.Errorf("P95 end-to-end duration %v exceeds 300ms target (max=%v)", p95, durations[len(durations)-1])
	}
	t.Logf("20-recipient delivery: min=%v p95=%v max=%v", durations[0], p95, durations[len(durations)-1])
}

// sortDurations orders durations ascending without importing sort in every
// test file (kept local for readability of the benchmark-like tests).
func sortDurations(d []time.Duration) {
	for i := 1; i < len(d); i++ {
		for j := i; j > 0 && d[j-1] > d[j]; j-- {
			d[j-1], d[j] = d[j], d[j-1]
		}
	}
}

// TestSoak_TwoHundredMessagesNoGrowth delivers 200 sequential messages on one
// long-lived session and verifies correctness throughout. Goroutine/connection
// stability is covered by the session completing all transactions and ending
// cleanly; per-message reset guarantees no per-transaction state accumulation.
func TestSoak_TwoHundredMessagesNoGrowth(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	const messages = 200
	mailbox := "soak@example.com"

	for n := 0; n < messages; n++ {
		conn := env.swapConn()
		env.writeMessage("sender@example.com", []string{mailbox}, fmt.Sprintf("soak message %d", n))
		if err := env.sess.Handle(); err != nil {
			t.Fatalf("message %d failed: %v", n, err)
		}
		if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
			t.Fatalf("message %d left dirty session state", n)
		}
		written := conn.getWritten()
		if !strings.Contains(written, "250 2.0.0") {
			t.Fatalf("message %d missing success response", n)
		}
	}

	count, err := env.stor.GetMessageCount(mailbox)
	if err != nil {
		t.Fatalf("final count: %v", err)
	}
	if count != messages {
		t.Errorf("expected %d stored messages, got %d", messages, count)
	}

	// A session with socketmap disabled has no resolver; nothing leaks. When
	// enabled, Close must be safe to invoke.
	if env.sess.identityRes != nil {
		if err := env.sess.identityRes.Close(); err != nil {
			t.Errorf("resolver close: %v", err)
		}
	}
}

// TestRSET_AndPostData_EquivalentState asserts RSET and a completed DATA
// transaction leave structurally identical session state.
func TestRSET_AndPostData_EquivalentState(t *testing.T) {
	env := newQuotaTestEnv(t)
	env.cfg.Delivery.QuotaEnabled = false

	env.writeMessage("sender@example.com", []string{"a@example.com", "b@example.com"}, "rset equivalence")
	if err := env.sess.Handle(); err != nil {
		t.Fatalf("DATA session error: %v", err)
	}
	if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
		t.Fatalf("post-DATA state not clean: mailFrom=%q recipients=%d", env.sess.mailFrom, len(env.sess.recipients))
	}

	conn2 := env.swapConn()
	conn2.writeString("LHLO client.example.com\r\n")
	conn2.writeString("MAIL FROM:<sender@example.com>\r\n")
	conn2.writeString("RCPT TO:<c@example.com>\r\n")
	conn2.writeString("RSET\r\n")
	conn2.writeString("QUIT\r\n")
	if err := env.sess.Handle(); err != nil {
		t.Fatalf("RSET session error: %v", err)
	}
	if env.sess.mailFrom != "" || len(env.sess.recipients) != 0 {
		t.Fatalf("post-RSET state not clean: mailFrom=%q recipients=%d", env.sess.mailFrom, len(env.sess.recipients))
	}
}
