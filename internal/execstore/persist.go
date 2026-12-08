package execstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// InterruptedError is recorded on executions that were still running when a
// previous process exited without finalizing them (crash or force-kill).
// A clean shutdown always finalizes every record first, so this mainly covers
// snapshots left behind by an abrupt exit — the record still reaches a
// terminal state instead of staying "running" forever.
const InterruptedError = "interrupted: process exited before the task reached a terminal state"

// snapshot is the on-disk representation of the store.
type snapshot struct {
	Version int      `json:"version"`
	Records []Record `json:"records"`
}

const (
	flushInterval = 250 * time.Millisecond
	storeVersion  = 1
)

// persistState is the optional on-disk backing of a Store. Snapshots are
// written by a background coalescing flusher, so request acceptance never
// blocks on disk I/O; Close (and startup conversion) flush synchronously.
type persistState struct {
	path  string
	mu    sync.Mutex
	dirty bool
	stop  chan struct{}
	done  chan struct{}
	once  sync.Once
}

// NewStoreWithPersistence creates a store backed by path. Existing records are
// loaded (oldest first). A record loaded in the running state is finalized as
// failed immediately, because the process that owned it is gone; the file is
// rewritten before returning when that happened, so it never keeps a stale
// "running" entry.
func NewStoreWithPersistence(capacity int, path string) (*Store, error) {
	s := NewStore(capacity)
	ps := &persistState{path: path, stop: make(chan struct{}), done: make(chan struct{})}
	s.persist = ps

	converted, err := s.load(path)
	if err != nil {
		return nil, err
	}
	if converted {
		if err := s.Flush(); err != nil {
			return nil, err
		}
	}

	go ps.flushLoop(s)
	return s, nil
}

// load reads the snapshot at path into the ring buffer. A missing file is not
// an error (first run). It reports whether any running record was converted.
func (s *Store) load(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("read execution store: %w", err)
	}

	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		// A corrupt snapshot must not prevent startup: move it aside and start
		// empty rather than failing the whole server.
		_ = os.Rename(path, path+".corrupt")
		return false, nil
	}

	converted := false
	for _, r := range snap.Records {
		if r.RequestID == "" {
			continue
		}
		if r.Status == StatusRunning {
			finalize(&r, StatusFailed, -1, InterruptedError)
			converted = true
		}
		s.addLoaded(r)
	}
	return converted, nil
}

// addLoaded inserts a loaded record without marking the store dirty.
func (s *Store) addLoaded(r Record) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.index[r.RequestID]; ok {
		return // first occurrence wins; never two records for one request_id
	}
	slot := s.next
	if old := s.records[slot]; old.RequestID != "" {
		delete(s.index, old.RequestID)
	}
	s.records[slot] = r
	s.index[r.RequestID] = slot
	s.next = (s.next + 1) % s.capacity
	if s.next == 0 {
		s.wrapped = true
	}
}

// markDirty records that the snapshot needs rewriting.
func (s *Store) markDirty() {
	if s.persist == nil {
		return
	}
	s.persist.markDirty()
}

func (p *persistState) takeDirty() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	d := p.dirty
	p.dirty = false
	return d
}

func (p *persistState) markDirty() {
	p.mu.Lock()
	p.dirty = true
	p.mu.Unlock()
}

// flushLoop periodically writes dirty snapshots until Close stops it.
func (p *persistState) flushLoop(s *Store) {
	defer close(p.done)
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			if p.takeDirty() {
				if err := s.writeSnapshot(); err != nil {
					p.markDirty() // retry next tick
				}
			}
		case <-p.stop:
			// Final flush is done by Close after the loop has stopped.
			return
		}
	}
}

// Flush writes the current snapshot to disk synchronously.
func (s *Store) Flush() error {
	if s.persist == nil {
		return nil
	}
	s.markDirty()
	return s.writeSnapshot()
}

// Close stops the background flusher and writes a final snapshot. Safe to call
// multiple times; the store stays usable (unpersisted writes are simply no
// longer flushed).
func (s *Store) Close() error {
	if s.persist == nil {
		return nil
	}
	s.persist.once.Do(func() {
		close(s.persist.stop)
	})
	<-s.persist.done
	return s.writeSnapshot()
}

// marshalSnapshot encodes a snapshot as JSON.
func marshalSnapshot(snap snapshot) []byte {
	data, _ := json.Marshal(snap)
	return data
}

// writeSnapshot atomically replaces the snapshot file.
func (s *Store) writeSnapshot() error {
	data, err := json.Marshal(s.snapshot())
	if err != nil {
		return err
	}
	path := s.persist.path
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create execution store dir: %w", err)
		}
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write execution store: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("replace execution store: %w", err)
	}
	return nil
}

// snapshot returns the records in chronological order (oldest first).
func (s *Store) snapshot() snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	count := s.capacity
	if !s.wrapped {
		count = s.next
	}
	recs := make([]Record, 0, count)
	// The oldest slot is just past the newest one when wrapped; otherwise 0.
	start := 0
	if s.wrapped {
		start = s.next
	}
	for i := 0; i < count; i++ {
		slot := (start + i) % s.capacity
		if rec := s.records[slot]; rec.RequestID != "" {
			recs = append(recs, rec)
		}
	}
	return snapshot{Version: storeVersion, Records: recs}
}
