package db

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// DBTX is the subset of database/sql execution surface shared by *sql.DB and
// *sql.Tx. Per-user write helpers accept this interface so a whole delivery
// (message row, headers, parts, mailbox link and delivery record) can run inside
// one transaction: either every row lands or none does, which is what keeps the
// stored message count identical to the number of successful LMTP responses.
type DBTX interface {
	Exec(query string, args ...any) (sql.Result, error)
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

// The following per-user helpers are thin DBTX adapters. The existing
// *sql.DB-based functions remain for non-transactional callers; these wrappers
// let the storage layer run the same statements inside a transaction without
// duplicating SQL.

// CreateMessageTx creates a message record using the provided executor.
func CreateMessageTx(ex DBTX, subject, inReplyTo, references string, date time.Time, sizeBytes int64) (int64, error) {
	result, err := ex.Exec(`
		INSERT INTO messages (subject, in_reply_to, references_header, date, size_bytes)
		VALUES (?, ?, ?, ?, ?)
	`, subject, inReplyTo, references, date, sizeBytes)
	if err != nil {
		return 0, err
	}
	return result.LastInsertId()
}

// AddMessageHeaderTx stores a message header using the provided executor.
func AddMessageHeaderTx(ex DBTX, messageID int64, headerName, headerValue string, sequence int) error {
	_, err := ex.Exec(`
		INSERT INTO message_headers (message_id, header_name, header_value, sequence)
		VALUES (?, ?, ?, ?)
	`, messageID, headerName, headerValue, sequence)
	return err
}

// AddAddressTx stores an envelope/header address using the provided executor.
func AddAddressTx(ex DBTX, messageID int64, addressType, name, email string, sequence int) error {
	_, err := ex.Exec(`
		INSERT INTO addresses (message_id, address_type, name, email, sequence)
		VALUES (?, ?, ?, ?, ?)
	`, messageID, addressType, name, email, sequence)
	return err
}

// AddMessagePartTx stores a message part using the provided executor.
func AddMessagePartTx(ex DBTX, messageID int64, partNumber int, parentPartID sql.NullInt64,
	contentType, contentDisposition, contentTransferEncoding, charset, filename, contentID string,
	blobID sql.NullInt64, textContent string, sizeBytes int64,
) (int64, error) {
	result, err := ex.Exec(`
		INSERT INTO message_parts (
			message_id, part_number, parent_part_id, content_type,
			content_disposition, content_transfer_encoding, charset,
			filename, content_id, blob_id, text_content, size_bytes
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, messageID, partNumber, parentPartID, contentType, contentDisposition, contentTransferEncoding,
		charset, filename, contentID, blobID, textContent, sizeBytes)
	if err != nil {
		return 0, err
	}
	return result.LastInsertId()
}

// GetMailboxByNamePerUserTx looks up a mailbox id using the provided executor.
func GetMailboxByNamePerUserTx(ex DBTX, name string) (int64, error) {
	name = normalizeMailboxName(name)

	var id int64
	err := ex.QueryRow("SELECT id FROM mailboxes WHERE name = ?", name).Scan(&id)
	if err == sql.ErrNoRows {
		return 0, fmt.Errorf("mailbox not found")
	}
	return id, err
}

// CreateMailboxPerUserTx creates a mailbox using the provided executor.
func CreateMailboxPerUserTx(ex DBTX, name string, specialUse string) (int64, error) {
	name = normalizeMailboxName(name)
	if name == "" {
		return 0, fmt.Errorf("mailbox name cannot be empty")
	}

	result, err := ex.Exec(`
		INSERT INTO mailboxes (name, uid_validity, uid_next, special_use)
		VALUES (?, ?, ?, ?)
	`, name, time.Now().Unix(), 1, specialUse)
	if err != nil {
		if strings.Contains(err.Error(), "UNIQUE constraint failed") {
			return 0, fmt.Errorf("mailbox already exists")
		}
		return 0, err
	}

	return result.LastInsertId()
}

// IncrementUIDNextPerUserTx reserves the next UID using the provided executor.
// It runs inside the delivery transaction so two concurrent deliveries cannot
// observe the same uid_next: the second caller blocks on the write lock and
// re-reads the committed value.
func IncrementUIDNextPerUserTx(ex DBTX, mailboxID int64) (int64, error) {
	var currentUID int64
	if err := ex.QueryRow("SELECT uid_next FROM mailboxes WHERE id = ?", mailboxID).Scan(&currentUID); err != nil {
		return 0, err
	}

	if _, err := ex.Exec("UPDATE mailboxes SET uid_next = uid_next + 1 WHERE id = ?", mailboxID); err != nil {
		return 0, err
	}
	return currentUID, nil
}

// AddMessageToMailboxPerUserTx links a stored message to a mailbox using the
// provided executor.
func AddMessageToMailboxPerUserTx(ex DBTX, messageID, mailboxID int64, flags string, internalDate time.Time) error {
	uid, err := IncrementUIDNextPerUserTx(ex, mailboxID)
	if err != nil {
		return err
	}

	_, err = ex.Exec(`
		INSERT INTO message_mailbox (message_id, mailbox_id, uid, flags, internal_date)
		VALUES (?, ?, ?, ?, ?)
	`, messageID, mailboxID, uid, flags, internalDate)
	return err
}

// RecordDeliveryPerUserTx records a delivery outcome using the provided executor.
func RecordDeliveryPerUserTx(ex DBTX, messageID int64, recipient, sender, status, smtpResponse string) error {
	_, err := ex.Exec(`
		INSERT INTO deliveries (message_id, recipient, sender, status, delivered_at, smtp_response)
		VALUES (?, ?, ?, ?, ?, ?)
	`, messageID, recipient, sender, status, time.Now(), smtpResponse)
	return err
}
