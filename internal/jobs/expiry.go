package jobs

import (
	"context"
	"os"
	"path/filepath"
	"time"

	log "github.com/gogrlx/grlx/v2/internal/log"
)

// StartReaper launches a background goroutine that periodically removes job
// log files older than the given TTL. It checks once per hour. A TTL of 0
// disables expiration entirely. The reaper runs until the process exits; use
// StartReaperCtx to bind its lifetime to a context.
func (s *Store) StartReaper(ttl time.Duration) {
	s.StartReaperCtx(context.Background(), ttl)
}

// StartReaperCtx is like StartReaper but stops the background goroutine when
// ctx is cancelled, allowing a clean shutdown.
func (s *Store) StartReaperCtx(ctx context.Context, ttl time.Duration) {
	if ttl <= 0 {
		log.Notice("job log expiration disabled (ttl <= 0)")
		return
	}
	log.Noticef("job log reaper started: ttl=%s", ttl)
	go func() {
		// Run once immediately on startup, then hourly.
		s.reap(ttl)
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				log.Notice("job log reaper stopped")
				return
			case <-ticker.C:
				s.reap(ttl)
			}
		}
	}()
}

// reap deletes expired job log files and evicts them from the in-memory
// index, so long-running farmers never retain memory for jobs that were
// removed from disk.
func (s *Store) reap(ttl time.Duration) {
	if err := s.ensureIndex(); err != nil {
		log.Errorf("reaper: initializing index: %v", err)
		return
	}

	cutoff := time.Now().Add(-ttl)

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	removed := 0
	for jid, e := range s.index {
		jobFile, _ := s.jobPaths(e)
		info, err := os.Stat(jobFile)
		if err != nil {
			if os.IsNotExist(err) {
				// File vanished out-of-band; drop the stale index entry.
				delete(s.index, jid)
			}
			continue
		}
		if !info.ModTime().Before(cutoff) {
			continue
		}
		if rmErr := os.Remove(jobFile); rmErr != nil && !os.IsNotExist(rmErr) {
			log.Errorf("reaper: removing %s: %v", jobFile, rmErr)
			continue
		}
		// Remove companion metadata and state sidecars if present.
		sproutDir := filepath.Join(s.logDir, e.sproutID)
		if rmErr := os.Remove(filepath.Join(sproutDir, jid+".meta.json")); rmErr != nil && !os.IsNotExist(rmErr) {
			log.Errorf("reaper: removing meta for %s: %v", jid, rmErr)
		}
		if rmErr := os.Remove(stateFileFor(sproutDir, jid)); rmErr != nil && !os.IsNotExist(rmErr) {
			log.Errorf("reaper: removing state for %s: %v", jid, rmErr)
		}
		delete(s.index, jid)
		removed++
		if err := removeDirIfEmpty(sproutDir); err != nil {
			log.Errorf("reaper: cleaning %s: %v", sproutDir, err)
		}
	}
	s.jidLock.reap(s.index)

	if removed > 0 {
		log.Noticef("reaper: removed %d expired job log(s)", removed)
	}
}

// listSproutDirsUnlocked is retained for callers/tests that inspect the raw
// on-disk layout. It lists sprout directories under the log dir without
// touching the index.
func (s *Store) listSproutDirsUnlocked() ([]string, error) {
	if s.logDir == "" {
		return nil, ErrInvalidJobDir
	}

	entries, err := os.ReadDir(s.logDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var sprouts []string
	for _, entry := range entries {
		if entry.IsDir() {
			sprouts = append(sprouts, entry.Name())
		}
	}
	return sprouts, nil
}

// listSproutDirs returns directory names under the job log dir (each is a
// sprout ID), preferring the indexed view and falling back to disk.
func (s *Store) listSproutDirs() ([]string, error) {
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}
	return s.ListSprouts()
}
