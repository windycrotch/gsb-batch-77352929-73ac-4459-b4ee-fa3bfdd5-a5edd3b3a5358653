package storage

import (
	"strings"
	"sync"
	"testing"

	"raven/internal/db"
)

// TestConcurrentDeliveries_SharedBlobDedup delivers the same large message to
// many distinct mailboxes concurrently. Each message's body is large enough to
// be stored as a shared blob, so the workers race on the shared blobs table for
// the identical content hash. Every delivery must still succeed with exactly
// one stored message per mailbox, and the blob row must be deduplicated rather
// than failing on the unique sha256_hash constraint.
func TestConcurrentDeliveries_SharedBlobDedup(t *testing.T) {
	mgr := setupTestDBManager(t)
	stor := NewStorage(mgr)

	const mailboxes = 12
	// Bodies over 1024 bytes take the blob-store path; identical content across
	// mailboxes produces the same SHA256 and therefore the dedup race.
	body := strings.Repeat("Z", 4096)
	msg := buildParserMessage("sender@example.com", []string{"shared@example.com"}, "Shared blob", body)

	var wg sync.WaitGroup
	errs := make(chan error, mailboxes)
	for m := 0; m < mailboxes; m++ {
		mailbox := "blobuser" + string(rune('a'+m)) + "@example.com"
		wg.Add(1)
		go func(mailbox string) {
			defer wg.Done()
			if err := stor.DeliverMessage(mailbox, msg, "INBOX"); err != nil {
				errs <- err
			}
		}(mailbox)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent shared-blob delivery failed: %v", err)
	}

	for m := 0; m < mailboxes; m++ {
		mailbox := "blobuser" + string(rune('a'+m)) + "@example.com"
		count, err := stor.GetMessageCount(mailbox)
		if err != nil {
			t.Fatalf("count %s: %v", mailbox, err)
		}
		if count != 1 {
			t.Errorf("mailbox %s expected 1 message, got %d", mailbox, count)
		}
	}

	// Exactly one logical blob row for the duplicated content.
	var blobRows int
	if err := mgr.GetSharedDB().QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobRows); err != nil {
		t.Fatalf("count blobs: %v", err)
	}
	if blobRows != 1 {
		t.Errorf("expected a single deduplicated blob row, got %d", blobRows)
	}

	var refCount int
	if err := mgr.GetSharedDB().QueryRow("SELECT reference_count FROM blobs").Scan(&refCount); err != nil {
		t.Fatalf("read reference_count: %v", err)
	}
	if refCount != mailboxes {
		t.Errorf("expected reference_count %d, got %d", mailboxes, refCount)
	}
}

// TestStoreBlob_ConcurrentSameContent is a focused, high-contention test of the
// check-then-insert window in the shared blob table: many goroutines store the
// identical content at once, so they all miss the SELECT and race the INSERT on
// the unique sha256_hash column. All calls must return a valid id, the content
// must be stored exactly once, and the reference count must equal the call
// count. Repeated rounds make the race fire reliably when conflict recovery is
// missing.
func TestStoreBlob_ConcurrentSameContent(t *testing.T) {
	mgr := setupTestDBManager(t)
	shared := mgr.GetSharedDB()
	content := strings.Repeat("Q", 2048)

	const goroutines = 40
	const rounds = 5
	for round := 0; round < rounds; round++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, goroutines)
		ids := make(chan int64, goroutines)

		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				id, err := db.StoreBlobWithEncoding(shared, content, "")
				if err != nil {
					errs <- err
					return
				}
				ids <- id
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		close(ids)

		for err := range errs {
			t.Fatalf("round %d: concurrent blob store failed: %v", round, err)
		}

		firstID := int64(-1)
		count := 0
		for id := range ids {
			if firstID == -1 {
				firstID = id
			} else if id != firstID {
				t.Fatalf("round %d: divergent blob ids %d vs %d", round, firstID, id)
			}
			count++
		}
		if count != goroutines {
			t.Fatalf("round %d: expected %d ids, got %d", round, goroutines, count)
		}
	}

	var blobRows int
	if err := shared.QueryRow("SELECT COUNT(*) FROM blobs").Scan(&blobRows); err != nil {
		t.Fatalf("count blobs: %v", err)
	}
	if blobRows != 1 {
		t.Fatalf("expected 1 deduplicated blob row, got %d", blobRows)
	}

	var refCount int
	if err := shared.QueryRow("SELECT reference_count FROM blobs").Scan(&refCount); err != nil {
		t.Fatalf("read reference_count: %v", err)
	}
	if want := goroutines * rounds; refCount != want {
		t.Errorf("expected reference_count %d, got %d", want, refCount)
	}
}
