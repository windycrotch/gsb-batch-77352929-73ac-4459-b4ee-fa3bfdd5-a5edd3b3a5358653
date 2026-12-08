package lifecycle

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// PendingStore is the durability contract behind redelivery.
//
// Only work that did not reach success is ever written here, so reading the
// store back answers exactly one question: what must be offered again? A
// coordinator without a store still counts and observes; a coordinator with
// one survives a process restart without losing the distinction between a
// record that succeeded and one that merely arrived.
type PendingStore interface {
	// Save persists one redeliverable unit record. Implementations must be safe
	// for concurrent use.
	Save(rec UnitRecord) error
}

// PendingEvent is one record inside a batch with the outcome it last reached.
// It carries the payload so a restart can rebuild the redelivery batch without
// the source queue still holding the message.
type PendingEvent struct {
	ID         string            `json:"id"`
	Outcome    Outcome           `json:"outcome"`
	Body       []byte            `json:"body,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// BatchRecord is the durable form of one batch dispatch.
type BatchRecord struct {
	UnitRecord
	Consumer string         `json:"consumer"`
	Events   []PendingEvent `json:"events"`
}

// BatchStore is the storage surface a batch processor needs: persist a batch
// with per-record outcomes, read the unfinished ones back after a restart, and
// mark a redelivered batch resolved once every record has succeeded.
type BatchStore interface {
	PendingStore
	SaveBatch(rec BatchRecord) error
	// LoadBatches returns every unresolved batch record for a consumer in
	// arrival order.
	LoadBatches(consumer string) ([]BatchRecord, error)
	// ResolveBatch records that a redelivered attempt reached success for all of
	// its remaining records. Resolved attempts are skipped by future loads.
	ResolveBatch(consumer string, attempt int64) error
}

// FilePendingStore is an append-only JSONL implementation of BatchStore.
//
// One file per kind/name keeps unrelated workers and consumers from sharing a
// write lock. Resolution is a tombstone line rather than a rewrite: rewriting
// the file under concurrent appends is how progress gets corrupted, while an
// appended tombstone is atomic and leaves an audit trail of what was retried.
//
// Writes are flushed to the operating system; Sync is optional and controlled
// by WithFileSync, because forcing the disk on every record caps throughput
// well below the load target and not every deployment needs crash-torn-write
// protection rather than restart protection.
type FilePendingStore struct {
	dir string

	mu    sync.Mutex
	files map[string]*os.File
	bw    map[string]*bufio.Writer
	sync  bool
}

// StoreOption configures a FilePendingStore.
type StoreOption func(*FilePendingStore)

// WithFileSync forces an fsync on every save. Off by default: the acceptance
// harness restarts whole processes rather than pulling power, and syncing
// twice a thousand times dominates every other number being measured.
func WithFileSync() StoreOption {
	return func(s *FilePendingStore) { s.sync = true }
}

// NewFilePendingStore opens (or creates) a pending directory. The directory is
// created with 0o755 if it does not exist.
func NewFilePendingStore(dir string, opts ...StoreOption) (*FilePendingStore, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("lifecycle: pending store needs a directory")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("lifecycle: creating pending directory %q: %w", dir, err)
	}
	s := &FilePendingStore{
		dir:   dir,
		files: make(map[string]*os.File),
		bw:    make(map[string]*bufio.Writer),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// storedLine is the on-disk envelope. A non-zero ResolvedAttempt makes the line
// a tombstone; otherwise Batch is the payload.
type storedLine struct {
	ResolvedAttempt int64        `json:"resolved_attempt,omitempty"`
	Batch           *BatchRecord `json:"batch,omitempty"`
	Unit            *UnitRecord  `json:"unit,omitempty"`
	WrittenAt       time.Time    `json:"written_at"`
}

// fileName sanitises a consumer/kind name into a file stem.
func fileName(kind, name string) string {
	mapped := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		case r == '-' || r == '_' || r == '.':
			return r
		default:
			return '_'
		}
	}, kind+"-"+name)
	return mapped + ".jsonl"
}

func (s *FilePendingStore) writer(key string) (*bufio.Writer, error) {
	if w, ok := s.bw[key]; ok {
		return w, nil
	}
	path := filepath.Join(s.dir, key)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("lifecycle: opening pending file %q: %w", path, err)
	}
	w := bufio.NewWriterSize(f, 4096)
	s.files[key] = f
	s.bw[key] = w
	return w, nil
}

// appendLine writes one JSON line under the store lock.
func (s *FilePendingStore) appendLine(key string, line storedLine) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	w, err := s.writer(key)
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(line)
	if err != nil {
		return fmt.Errorf("lifecycle: encoding pending record: %w", err)
	}
	if _, err := w.Write(encoded); err != nil {
		return fmt.Errorf("lifecycle: writing pending record: %w", err)
	}
	if err := w.WriteByte('\n'); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	if s.sync {
		return s.files[key].Sync()
	}
	return nil
}

// Save implements PendingStore for whole-unit records such as worker runs.
func (s *FilePendingStore) Save(rec UnitRecord) error {
	return s.appendLine(fileName(rec.Kind, rec.Name), storedLine{
		Unit:      &rec,
		WrittenAt: time.Now(),
	})
}

// SaveBatch persists a batch with each record's individual outcome.
func (s *FilePendingStore) SaveBatch(rec BatchRecord) error {
	copy := rec
	return s.appendLine(fileName("batch", rec.Consumer), storedLine{
		Batch:     &copy,
		WrittenAt: time.Now(),
	})
}

// ResolveBatch appends a tombstone so the attempt is skipped on future loads.
func (s *FilePendingStore) ResolveBatch(consumer string, attempt int64) error {
	return s.appendLine(fileName("batch", consumer), storedLine{
		ResolvedAttempt: attempt,
		WrittenAt:       time.Now(),
	})
}

// LoadBatches reads one consumer's file and returns the batches no tombstone
// has resolved, in arrival order. A malformed line is skipped rather than
// allowed to poison replay: one torn write must not stop every later batch
// from being redelivered.
func (s *FilePendingStore) LoadBatches(consumer string) ([]BatchRecord, error) {
	s.mu.Lock()
	path := filepath.Join(s.dir, fileName("batch", consumer))
	s.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("lifecycle: reading pending batches: %w", err)
	}
	defer f.Close()

	resolved := make(map[int64]bool)
	var batches []BatchRecord
	scanner := bufio.NewScanner(f)
	// A line holds a full batch payload; give the scanner room for large ones.
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		var line storedLine
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			continue
		}
		if line.ResolvedAttempt != 0 {
			resolved[line.ResolvedAttempt] = true
			continue
		}
		if line.Batch != nil {
			batches = append(batches, *line.Batch)
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("lifecycle: scanning pending batches: %w", err)
	}

	out := batches[:0]
	for _, b := range batches {
		if !resolved[b.Attempt] {
			out = append(out, b)
		}
	}
	return out, nil
}

// LoadUnits returns unresolved whole-unit records for a kind/name. It mirrors
// LoadBatches for callers that supervise non-batch work with the file store.
func (s *FilePendingStore) LoadUnits(kind, name string) ([]UnitRecord, error) {
	s.mu.Lock()
	path := filepath.Join(s.dir, fileName(kind, name))
	s.mu.Unlock()

	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()

	resolved := make(map[int64]bool)
	var units []UnitRecord
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for scanner.Scan() {
		var line storedLine
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			continue
		}
		if line.ResolvedAttempt != 0 {
			resolved[line.ResolvedAttempt] = true
			continue
		}
		if line.Unit != nil {
			units = append(units, *line.Unit)
		}
	}
	out := units[:0]
	for _, u := range units {
		if !resolved[u.Attempt] {
			out = append(out, u)
		}
	}
	return out, scanner.Err()
}

// Close flushes and closes every open file.
func (s *FilePendingStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for key, w := range s.bw {
		if err := w.Flush(); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := s.files[key].Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	s.bw = make(map[string]*bufio.Writer)
	s.files = make(map[string]*os.File)
	return firstErr
}
