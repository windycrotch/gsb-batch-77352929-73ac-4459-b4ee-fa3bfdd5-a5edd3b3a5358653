package parser

import (
	"database/sql"
	"fmt"
	"net/mail"

	"raven/internal/blobstorage"
	"raven/internal/db"
)

// storeAddressesTx writes parsed addresses through the given executor (a
// transaction during delivery).
func storeAddressesTx(ex db.DBTX, messageID int64, addressType string, addresses []mail.Address) error {
	for i, addr := range addresses {
		if err := db.AddAddressTx(ex, messageID, addressType, addr.Name, addr.Address, i); err != nil {
			return err
		}
	}
	return nil
}

// StoreMessagePerUserTx stores all per-user rows of a message inside ex, which
// is expected to be an open transaction on the recipient's mailbox database.
// Blob deduplication still happens on the shared database (and optionally S3),
// outside the per-user transaction, because blobs are shared across mailboxes.
//
// Every per-user write either commits together with the mailbox link or is
// rolled back, so a failed delivery can never leave an orphaned message row
// behind. The returned message id is only valid after the caller commits.
func StoreMessagePerUserTx(sharedDB *sql.DB, ex db.DBTX, parsed *ParsedMessage, s3Storage *blobstorage.S3BlobStorage) (int64, error) {
	messageID, err := db.CreateMessageTx(ex, parsed.Subject, parsed.InReplyTo, parsed.References, parsed.Date, parsed.SizeBytes)
	if err != nil {
		return 0, fmt.Errorf("failed to create message: %v", err)
	}
	// Deliberately do NOT write back to parsed.MessageID: one ParsedMessage is
	// shared across every mailbox in a parallel fan-out, and each mailbox gets
	// its own database-specific message id. Mutating the shared object here was
	// a data race; callers track their own messageID from the return value.

	for _, header := range parsed.Headers {
		if err := db.AddMessageHeaderTx(ex, messageID, header.Name, header.Value, header.Sequence); err != nil {
			return 0, fmt.Errorf("failed to store header %s: %v", header.Name, err)
		}
	}

	if err := storeAddressesTx(ex, messageID, "from", parsed.From); err != nil {
		return 0, fmt.Errorf("failed to store from addresses: %v", err)
	}
	if err := storeAddressesTx(ex, messageID, "to", parsed.To); err != nil {
		return 0, fmt.Errorf("failed to store to addresses: %v", err)
	}
	if err := storeAddressesTx(ex, messageID, "cc", parsed.Cc); err != nil {
		return 0, fmt.Errorf("failed to store cc addresses: %v", err)
	}
	if err := storeAddressesTx(ex, messageID, "bcc", parsed.Bcc); err != nil {
		return 0, fmt.Errorf("failed to store bcc addresses: %v", err)
	}

	partIndexToDBID := make(map[int]int64)
	childCountByParent := make(map[int]int)

	for partIdx, part := range parsed.Parts {
		var blobID sql.NullInt64
		// textContent is what gets written to the part row. When the part is
		// large enough to live in the blob store, only the blob reference is
		// persisted and textContent becomes empty. This is a local copy: the
		// shared parsed structure is never mutated, so the same ParsedMessage
		// can fan out to several mailboxes concurrently.
		textContent := part.TextContent

		// Large parts and attachments live in the shared blob store (or S3);
		// only their reference belongs to the per-user transaction.
		if len(part.TextContent) > 1024 || part.Filename != "" {
			var id int64

			if s3Storage != nil && s3Storage.IsEnabled() {
				s3BlobID, s3Err := s3Storage.Store(part.TextContent)
				if s3Err == nil {
					id, err = db.StoreBlobS3WithEncoding(sharedDB, part.TextContent, s3BlobID, part.ContentTransferEncoding)
					if err == nil {
						blobID = sql.NullInt64{Valid: true, Int64: id}
						textContent = ""
					}
				} else {
					id, err = db.StoreBlobWithEncoding(sharedDB, part.TextContent, part.ContentTransferEncoding)
					if err == nil {
						blobID = sql.NullInt64{Valid: true, Int64: id}
						textContent = ""
					}
				}
			} else {
				id, err = db.StoreBlobWithEncoding(sharedDB, part.TextContent, part.ContentTransferEncoding)
				if err == nil {
					blobID = sql.NullInt64{Valid: true, Int64: id}
					textContent = ""
				}
			}
		}

		var parentDBID sql.NullInt64
		parentArrayIdx := -1
		if part.ParentPartID.Valid {
			parentIdx := int(part.ParentPartID.Int64)
			parentArrayIdx = parentIdx
			if parentIdx >= 0 && parentIdx < len(parsed.Parts) {
				if dbID, exists := partIndexToDBID[parentIdx]; exists {
					parentDBID = sql.NullInt64{Valid: true, Int64: dbID}
				}
			}
		}

		childCountByParent[parentArrayIdx]++
		relativePartNumber := childCountByParent[parentArrayIdx]

		partDBID, err := db.AddMessagePartTx(
			ex,
			messageID,
			relativePartNumber,
			parentDBID,
			part.ContentType,
			part.ContentDisposition,
			part.ContentTransferEncoding,
			part.Charset,
			part.Filename,
			part.ContentID,
			blobID,
			textContent,
			part.SizeBytes,
		)
		if err != nil {
			return 0, fmt.Errorf("failed to store message part: %v", err)
		}
		partIndexToDBID[partIdx] = partDBID
	}

	return messageID, nil
}
