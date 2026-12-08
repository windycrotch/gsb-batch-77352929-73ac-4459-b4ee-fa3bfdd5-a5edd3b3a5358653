package storage

import (
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"raven/internal/blobstorage"
	"raven/internal/db"
	"raven/internal/delivery/parser"
)

// ErrQuotaExceeded is returned when a mailbox has no room for an incoming
// message. Callers can distinguish it from transient quota infrastructure
// failures (locked database, I/O error) with errors.Is so LMTP can answer
// 552 (permanent over-quota) versus 452 (temporary failure).
var ErrQuotaExceeded = errors.New("mailbox quota exceeded")

func isValidRecipient(recipient string) bool {
	recipient = strings.TrimSpace(recipient)
	if recipient == "" {
		return false
	}
	if strings.Count(recipient, "@") != 1 {
		return false
	}
	parts := strings.SplitN(recipient, "@", 2)
	if parts[0] == "" || parts[1] == "" {
		return false
	}
	if strings.ContainsAny(recipient, " \t\r\n") {
		return false
	}
	return true
}

// isSpamByHeaders checks if a message should be classified as spam based on Rspamd headers
func isSpamByHeaders(headers map[string]string) bool {
	// Primary check: X-Rspamd-Action header
	if action, ok := headers["X-Rspamd-Action"]; ok {
		actionLower := strings.ToLower(strings.TrimSpace(action))
		// Treat these actions as spam
		if actionLower == "reject" || actionLower == "rewrite subject" || actionLower == "add header" {
			return true
		}
	}

	// Secondary check: X-Spam-Status header
	if status, ok := headers["X-Spam-Status"]; ok {
		statusLower := strings.ToLower(strings.TrimSpace(status))
		// Check if status starts with "yes" (case-insensitive)
		if strings.HasPrefix(statusLower, "yes") {
			return true
		}
	}

	// Not spam based on Rspamd headers
	return false
}

// determineTargetFolder determines which folder to deliver the message to based on spam headers
func determineTargetFolder(headers map[string]string, defaultFolder string) string {
	if isSpamByHeaders(headers) {
		return "Spam"
	}
	return defaultFolder
}

// Storage handles message storage operations
type Storage struct {
	dbManager *db.DBManager
	s3Storage *blobstorage.S3BlobStorage
}

// NewStorage creates a new storage handler
func NewStorage(dbManager *db.DBManager) *Storage {
	return &Storage{
		dbManager: dbManager,
		s3Storage: nil,
	}
}

// NewStorageWithS3 creates a new storage handler with S3 blob storage
func NewStorageWithS3(dbManager *db.DBManager, s3Storage *blobstorage.S3BlobStorage) *Storage {
	return &Storage{
		dbManager: dbManager,
		s3Storage: s3Storage,
	}
}

// noQuotaLimit tells deliverParsed to skip the in-transaction quota
// check (quota enforcement disabled in configuration).
const noQuotaLimit int64 = -1

// DeliverMessage stores a message for a recipient without in-transaction
// quota enforcement. Prefer DeliverMessageWithQuota on the inbound mail path
// so quota cannot be bypassed by a race between a preliminary check and the
// actual write.
func (s *Storage) DeliverMessage(recipient string, msg *parser.Message, folder string) error {
	parsed, err := parser.ParseMIMEMessage(msg.RawMessage)
	if err != nil {
		return fmt.Errorf("failed to parse message: %w", err)
	}
	return s.deliverParsed(recipient, msg, parsed, folder, noQuotaLimit)
}

// DeliverMessageWithQuota stores a message only if the mailbox still fits
// within quotaLimit as observed inside the delivery transaction. Because each
// mailbox database uses a single pooled connection, concurrent deliveries
// serialize here: a message that would overflow the mailbox is rejected with
// ErrQuotaExceeded before any row is written, and the transaction rolls back.
// A negative quotaLimit disables the check.
func (s *Storage) DeliverMessageWithQuota(recipient string, msg *parser.Message, folder string, quotaLimit int64) error {
	parsed, err := parser.ParseMIMEMessage(msg.RawMessage)
	if err != nil {
		return fmt.Errorf("failed to parse message: %w", err)
	}
	return s.deliverParsed(recipient, msg, parsed, folder, quotaLimit)
}

// DeliverParsedWithQuota is the fan-out entry point used when one message is
// delivered to several mailboxes. The MIME structure is parsed once by the
// caller and shared across all recipients instead of being re-parsed per
// mailbox; every mailbox still gets its own independent transaction.
func (s *Storage) DeliverParsedWithQuota(recipient string, msg *parser.Message,
	parsed *parser.ParsedMessage, folder string, quotaLimit int64,
) error {
	return s.deliverParsed(recipient, msg, parsed, folder, quotaLimit)
}

// deliverParsed is the shared delivery implementation.
//
// The whole delivery runs inside a single transaction on the recipient's
// mailbox database: message rows, headers, parts, the mailbox link and the
// delivery record either all commit or all roll back. Combined with the
// single-connection pool on each mailbox database, this makes the stored
// message count exactly match the number of successful delivery responses,
// even under concurrent inbound mail: there is no window in which a failure
// can leave an orphaned message behind, and two deliveries can never grab the
// same mailbox UID.
func (s *Storage) deliverParsed(recipient string, msg *parser.Message, parsed *parser.ParsedMessage,
	folder string, quotaLimit int64,
) error {
	if !isValidRecipient(recipient) {
		return fmt.Errorf("invalid recipient: %q", recipient)
	}

	// Determine target folder based on spam detection
	targetFolder := determineTargetFolder(msg.Headers, folder)
	if targetFolder == "Spam" && folder != "Spam" {
		log.Printf("Message classified as spam, routing to Spam folder (X-Rspamd-Action: %s, X-Spam-Status: %s)",
			msg.Headers["X-Rspamd-Action"], msg.Headers["X-Spam-Status"])
	}

	sharedDB := s.dbManager.GetSharedDB()

	// Deliver to the recipient's mailbox database (identified by email from IDP)
	targetDB, err := s.dbManager.GetUserDB(recipient)
	if err != nil {
		return fmt.Errorf("failed to get user database: %w", err)
	}

	tx, err := targetDB.Begin()
	if err != nil {
		return fmt.Errorf("failed to begin delivery transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Authoritative quota gate inside the transaction. This is the backstop
	// that closes the check-then-act race: any earlier CheckQuota result is
	// re-validated while this connection holds the single write slot for the
	// mailbox, so a rejection cannot leave partial rows behind.
	if quotaLimit >= 0 {
		var currentUsage int64
		quotaQuery := `
			SELECT COALESCE(SUM(m.size_bytes), 0)
			FROM messages m
			JOIN message_mailbox mm ON m.id = mm.message_id
			JOIN mailboxes mb ON mm.mailbox_id = mb.id
		`
		if err := tx.QueryRow(quotaQuery).Scan(&currentUsage); err != nil {
			return fmt.Errorf("failed to evaluate quota: %w", err)
		}
		if currentUsage+msg.Size > quotaLimit {
			return fmt.Errorf("%w: current=%d, limit=%d, message=%d",
				ErrQuotaExceeded, currentUsage, quotaLimit, msg.Size)
		}
	}

	// Get or create the target mailbox inside the transaction.
	mailboxID, err := db.GetMailboxByNamePerUserTx(tx, targetFolder)
	if err != nil {
		specialUse := ""
		if targetFolder == "Spam" {
			specialUse = "\\Junk"
		}
		mailboxID, err = db.CreateMailboxPerUserTx(tx, targetFolder, specialUse)
		if err != nil {
			return fmt.Errorf("failed to create mailbox: %w", err)
		}
	}

	// Store the message rows. Blob deduplication happens on the shared
	// database; all per-user rows are part of this transaction.
	messageID, err := parser.StoreMessagePerUserTx(sharedDB, tx, parsed, s.s3Storage)
	if err != nil {
		return fmt.Errorf("failed to store message: %w", err)
	}

	internalDate := msg.Date
	if internalDate.IsZero() {
		internalDate = time.Now()
	}

	if err := db.AddMessageToMailboxPerUserTx(tx, messageID, mailboxID, "", internalDate); err != nil {
		return fmt.Errorf("failed to add message to mailbox: %w", err)
	}

	// Record delivery inside the same transaction so the audit trail cannot
	// diverge from the actual mailbox contents.
	if err := db.RecordDeliveryPerUserTx(tx, messageID, recipient, msg.From, "delivered", "250 OK"); err != nil {
		// Delivery tracking failure must not silently desynchronize the
		// transaction: surface it so the caller reports a failure.
		return fmt.Errorf("failed to record delivery: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit delivery: %w", err)
	}
	committed = true

	return nil
}

// DeliverToMultipleRecipients delivers a message to multiple recipients
func (s *Storage) DeliverToMultipleRecipients(recipients []string, msg *parser.Message, folder string) map[string]error {
	results := make(map[string]error)

	for _, recipient := range recipients {
		err := s.DeliverMessage(recipient, msg, folder)
		if err != nil {
			results[recipient] = err
		} else {
			results[recipient] = nil
		}
	}

	return results
}

// CheckUserExists checks if a user exists in the system.
// Since user identity is managed by the IDP, we always return true here.
// Actual validation of credentials is done by the IDP at authentication time.
func (s *Storage) CheckUserExists(username string) (bool, error) {
	return true, nil
}

// GetUserQuota retrieves the current quota usage for a user (by email address)
func (s *Storage) GetUserQuota(email string) (int64, error) {
	userDB, err := s.dbManager.GetUserDB(email)
	if err != nil {
		return 0, fmt.Errorf("failed to get user database: %w", err)
	}

	// Calculate total size of all messages in the per-user DB
	query := `
		SELECT COALESCE(SUM(m.size_bytes), 0)
		FROM messages m
		JOIN message_mailbox mm ON m.id = mm.message_id
		JOIN mailboxes mb ON mm.mailbox_id = mb.id
	`

	var totalSize int64
	err = userDB.QueryRow(query).Scan(&totalSize)
	if err != nil {
		return 0, fmt.Errorf("failed to calculate quota: %w", err)
	}

	return totalSize, nil
}

// CheckQuota checks if a mailbox has enough quota for a message. The argument
// may be either a plain email address or a resolved mailbox identity (for
// example a role mailbox "role_team@example.com.db"); GetUserDB normalizes
// both. It returns ErrQuotaExceeded (wrapped, matchable with errors.Is) when
// the mailbox is genuinely over quota, and a different error when the quota
// itself could not be evaluated.
func (s *Storage) CheckQuota(mailbox string, messageSize int64, quotaLimit int64) error {
	currentUsage, err := s.GetUserQuota(mailbox)
	if err != nil {
		return fmt.Errorf("failed to get quota: %w", err)
	}

	if currentUsage+messageSize > quotaLimit {
		return fmt.Errorf("%w: current=%d, limit=%d, message=%d",
			ErrQuotaExceeded, currentUsage, quotaLimit, messageSize)
	}

	return nil
}

// CheckMailboxQuota is the quota gate used by the LMTP delivery path. It is
// deliberately separate from CheckQuota in name so callers cannot confuse the
// mapped mailbox identity (the actual storage target) with the envelope
// recipient: quota always applies to the mailbox that would receive the
// message, including role/alias mailboxes reached through identity mapping.
func (s *Storage) CheckMailboxQuota(mailboxIdentity string, messageSize int64, quotaLimit int64) error {
	return s.CheckQuota(mailboxIdentity, messageSize, quotaLimit)
}

// GetMessageCount returns the total number of messages for a user (by email address)
func (s *Storage) GetMessageCount(email string) (int, error) {
	userDB, err := s.dbManager.GetUserDB(email)
	if err != nil {
		return 0, fmt.Errorf("failed to get user database: %w", err)
	}

	// Count messages in all mailboxes
	query := `
		SELECT COUNT(DISTINCT mm.message_id)
		FROM message_mailbox mm
		JOIN mailboxes mb ON mm.mailbox_id = mb.id
	`

	var count int
	err = userDB.QueryRow(query).Scan(&count)
	if err != nil {
		return 0, err
	}

	return count, nil
}

// GetMessageCountInFolder returns the number of messages in a specific folder for a user (by email address)
func (s *Storage) GetMessageCountInFolder(email string, folder string) (int, error) {
	userDB, err := s.dbManager.GetUserDB(email)
	if err != nil {
		return 0, fmt.Errorf("failed to get user database: %w", err)
	}

	// Get mailbox ID
	mailboxID, err := db.GetMailboxByNamePerUser(userDB, folder)
	if err != nil {
		return 0, nil // Mailbox doesn't exist
	}

	// Count messages in the mailbox
	count, err := db.GetMessageCountPerUser(userDB, mailboxID)
	if err != nil {
		return 0, err
	}

	return count, nil
}

// CreateUserIfNotExists initializes a user database if it doesn't exist yet.
// Email should be the full email address (from IDP).
func (s *Storage) CreateUserIfNotExists(email string) error {
	// GetUserDB creates the DB and default mailboxes on first access
	_, err := s.dbManager.GetUserDB(email)
	if err != nil {
		return fmt.Errorf("failed to initialize user database: %w", err)
	}
	return nil
}
