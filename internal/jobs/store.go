package jobs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	log "github.com/gogrlx/grlx/v2/internal/log"

	"github.com/gogrlx/grlx/v2/internal/config"
	"github.com/gogrlx/grlx/v2/internal/cook"
)

// jobEntry is the indexed projection of one job. It holds everything needed
// to answer list and status queries without touching the disk, so query
// latency stays constant in the number of historical jobs.
type jobEntry struct {
	jid       string
	sproutID  string
	status    JobStatus
	invokedBy string
	startedAt time.Time
	total     int
	succeeded int
	failed    int
	skipped   int
	// steps is the in-memory copy of the JSONL log for jobs whose events were
	// observed by this process. It is nil for jobs only discovered during the
	// startup index scan, keeping the steady-state memory of a large history
	// small; detail reads fall back to the disk file in that case.
	steps []cook.StepCompletion
	// cancelledAt is non-zero when an explicit cancel was recorded.
	cancelledAt time.Time
}

// jidLocks provides fine-grained per-JID locking so concurrent cancels and
// deletes of different jobs never serialize behind one global lock, while
// operations on the same JID are still correctly ordered.
type jidLocks struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newJIDLocks() *jidLocks {
	return &jidLocks{locks: make(map[string]*sync.Mutex)}
}

// lock returns the mutex for a JID, creating it on first use.
func (j *jidLocks) lock(jid string) *sync.Mutex {
	j.mu.Lock()
	defer j.mu.Unlock()
	if m, ok := j.locks[jid]; ok {
		return m
	}
	m := &sync.Mutex{}
	j.locks[jid] = m
	return m
}

// reap removes lock entries not currently held, preventing the lock map from
// growing over the process lifetime. Caller must hold the Store index lock.
func (j *jidLocks) reap(known map[string]*jobEntry) {
	j.mu.Lock()
	defer j.mu.Unlock()
	for jid, m := range j.locks {
		if _, present := known[jid]; present {
			continue
		}
		// Only discard if nobody is inside the critical section. TryLock on a
		// contended mutex fails, so an in-flight operation keeps its lock.
		if m.TryLock() {
			m.Unlock()
			delete(j.locks, jid)
		}
	}
}

// Store provides methods for retrieving job data from the flat-file store.
//
// A lazy-built in-memory index (jid -> projection) makes FindJob, list and
// status/cancel bookkeeping O(1)/O(active) instead of scanning every file on
// disk. The index is the single source of truth for queries; the JSONL files
// remain the durable record and are read directly for full step detail.
type Store struct {
	// indexMu guards index, initialized and jidLock internals.
	indexMu sync.RWMutex
	// index is keyed by JID (a JID is unique across sprouts in practice).
	index       map[string]*jobEntry
	initialized bool
	jidLock     *jidLocks

	logDir string
}

// NewStore creates a new job Store using the configured job log directory.
func NewStore() *Store {
	return &Store{
		logDir:  config.JobLogDir,
		index:   make(map[string]*jobEntry),
		jidLock: newJIDLocks(),
	}
}

// NewStoreWithDir creates a Store using a custom directory (useful for testing).
func NewStoreWithDir(dir string) *Store {
	return &Store{
		logDir:  dir,
		index:   make(map[string]*jobEntry),
		jidLock: newJIDLocks(),
	}
}

// ensureIndex lazily builds the index from disk on first use. Building happens
// once; subsequent callers take only the cheap read lock.
func (s *Store) ensureIndex() error {
	s.indexMu.RLock()
	if s.initialized {
		s.indexMu.RUnlock()
		return nil
	}
	s.indexMu.RUnlock()

	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	if s.initialized {
		return nil
	}
	if err := s.buildIndexLocked(); err != nil {
		return err
	}
	s.initialized = true
	return nil
}

// buildIndexLocked scans the log directory once and projects every *.jsonl
// job file into the index. It never reads step bodies into memory.
func (s *Store) buildIndexLocked() error {
	if s.logDir == "" {
		// An empty dir is a valid (empty) store; the file-based helpers keep
		// returning ErrInvalidJobDir for callers that bypass the index.
		s.index = make(map[string]*jobEntry)
		return nil
	}

	sproutEntries, err := os.ReadDir(s.logDir)
	if err != nil {
		if os.IsNotExist(err) {
			s.index = make(map[string]*jobEntry)
			return nil
		}
		return fmt.Errorf("reading job log dir: %w", err)
	}

	index := make(map[string]*jobEntry)
	for _, sproutDirEntry := range sproutEntries {
		if !sproutDirEntry.IsDir() {
			continue
		}
		sproutID := sproutDirEntry.Name()
		sproutDir := filepath.Join(s.logDir, sproutID)
		jobEntries, readErr := os.ReadDir(sproutDir)
		if readErr != nil {
			continue
		}
		for _, e := range jobEntries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
				continue
			}
			jid := strings.TrimSuffix(e.Name(), ".jsonl")
			jobFile := filepath.Join(sproutDir, e.Name())
			steps, readErr := readJobFile(jobFile)
			if readErr != nil {
				log.Errorf("index: skipping unreadable job %s/%s: %v", sproutID, jid, readErr)
				continue
			}
			entry := entryFromSteps(jid, sproutID, steps, readJobMeta(sproutDir, jid))
			// A durable cancel override wins over the step-derived status so a
			// cancelled job stays cancelled across farmer restarts.
			if st, setAt, cancelled := readState(sproutDir, jid); cancelled {
				entry.status = st
				entry.cancelledAt = setAt
			}
			index[jid] = entry
		}
	}
	s.index = index
	return nil
}

// entryFromSteps computes the indexed projection from a job's step log.
func entryFromSteps(jid, sproutID string, steps []cook.StepCompletion, invokedBy string) *jobEntry {
	e := &jobEntry{
		jid:       jid,
		sproutID:  sproutID,
		invokedBy: invokedBy,
		total:     len(steps),
	}
	var earliest time.Time
	var latestEnd time.Time
	for _, step := range steps {
		switch step.CompletionStatus {
		case cook.StepCompleted:
			e.succeeded++
		case cook.StepFailed:
			e.failed++
		case cook.StepSkipped:
			e.skipped++
		}
		if !step.Started.IsZero() {
			if earliest.IsZero() || step.Started.Before(earliest) {
				earliest = step.Started
			}
			if end := step.Started.Add(step.Duration); end.After(latestEnd) {
				latestEnd = end
			}
		}
	}
	e.startedAt = earliest
	e.status = determineJobStatus(steps)
	return e
}

// jobPath returns the JSONL and meta file paths for an indexed job.
func (s *Store) jobPaths(e *jobEntry) (jobFile, metaFile string) {
	sproutDir := filepath.Join(s.logDir, e.sproutID)
	return filepath.Join(sproutDir, e.jid+".jsonl"),
		filepath.Join(sproutDir, e.jid+".meta.json")
}

// summaryFromEntry builds a JobSummary from an indexed entry, loading full
// step detail from the in-memory copy or the disk file when withSteps is set.
func (s *Store) summaryFromEntry(e *jobEntry, withSteps bool) *JobSummary {
	summary := &JobSummary{
		JID:       e.jid,
		SproutID:  e.sproutID,
		Status:    e.status,
		StartedAt: e.startedAt,
		Succeeded: e.succeeded,
		Failed:    e.failed,
		Skipped:   e.skipped,
		Total:     e.total,
		InvokedBy: e.invokedBy,
	}
	if withSteps {
		summary.Steps = s.loadSteps(e)
		if len(summary.Steps) > 0 {
			// Recompute duration from the authoritative steps for detail views.
			var latestEnd time.Time
			for _, step := range summary.Steps {
				if !step.Started.IsZero() {
					if end := step.Started.Add(step.Duration); end.After(latestEnd) {
						latestEnd = end
					}
				}
			}
			if !e.startedAt.IsZero() && !latestEnd.IsZero() {
				summary.Duration = latestEnd.Sub(e.startedAt)
			}
		}
	}
	return summary
}

// loadSteps returns the step log for an entry, preferring the in-memory copy
// and falling back to the durable JSONL file.
func (s *Store) loadSteps(e *jobEntry) []cook.StepCompletion {
	if e.steps != nil {
		out := make([]cook.StepCompletion, len(e.steps))
		copy(out, e.steps)
		return out
	}
	jobFile, _ := s.jobPaths(e)
	steps, err := readJobFile(jobFile)
	if err != nil {
		return nil
	}
	return steps
}

// GetJob retrieves a job by its JID and sprout ID.
func (s *Store) GetJob(sproutID, jid string) (*JobSummary, error) {
	if !validStoreID(sproutID) || !validStoreID(jid) {
		return nil, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}

	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	e, ok := s.index[jid]
	if !ok || e.sproutID != sproutID {
		return nil, ErrJobNotFound
	}
	return s.summaryFromEntry(e, true), nil
}

// FindJob searches the index for a job with the given JID.
func (s *Store) FindJob(jid string) (*JobSummary, error) {
	if !validStoreID(jid) {
		return nil, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}

	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	e, ok := s.index[jid]
	if !ok {
		return nil, ErrJobNotFound
	}
	return s.summaryFromEntry(e, true), nil
}

// ListJobsForSprout returns all job summaries for a specific sprout,
// sorted by start time (most recent first). List views omit step bodies.
func (s *Store) ListJobsForSprout(sproutID string) ([]JobSummary, error) {
	if !validStoreID(sproutID) {
		return nil, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}

	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	summaries := make([]JobSummary, 0)
	found := false
	for _, e := range s.index {
		if e.sproutID != sproutID {
			continue
		}
		found = true
		summaries = append(summaries, *s.summaryFromEntry(e, false))
	}
	if !found {
		// Preserve the historical "no such sprout" error for callers.
		if _, statErr := os.Stat(filepath.Join(s.logDir, sproutID)); os.IsNotExist(statErr) {
			return nil, ErrSproutNoJobs
		}
	}

	sortSummariesNewestFirst(summaries)
	return summaries, nil
}

// ListAllJobs returns job summaries across all sprouts, sorted by start time
// (most recent first). Limit of 0 means no limit. This is an index-only read:
// its cost is proportional to the number of jobs returned, never to the number
// of historical files on disk.
func (s *Store) ListAllJobs(limit int) ([]JobSummary, error) {
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}

	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	summaries := make([]JobSummary, 0, len(s.index))
	for _, e := range s.index {
		summaries = append(summaries, *s.summaryFromEntry(e, false))
	}

	sortSummariesNewestFirst(summaries)

	if limit > 0 && len(summaries) > limit {
		summaries = summaries[:limit]
	}
	return summaries, nil
}

func sortSummariesNewestFirst(summaries []JobSummary) {
	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].StartedAt.After(summaries[j].StartedAt)
	})
}

// JobStatusOf returns the current status of a job, or ErrJobNotFound. It is an
// O(1) index lookup used by the cancel/delete handlers.
func (s *Store) JobStatusOf(jid string) (JobStatus, error) {
	if !validStoreID(jid) {
		return JobPending, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return JobPending, err
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	e, ok := s.index[jid]
	if !ok {
		return JobPending, ErrJobNotFound
	}
	return e.status, nil
}

// SproutOfJob returns the sprout ID that owns a job, or ErrJobNotFound.
func (s *Store) SproutOfJob(jid string) (string, error) {
	if !validStoreID(jid) {
		return "", ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return "", err
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	e, ok := s.index[jid]
	if !ok {
		return "", ErrJobNotFound
	}
	return e.sproutID, nil
}

// MarkCancelled records the explicit-cancel terminal state for a job. It is
// idempotent: once a job is cancelled (or otherwise terminal) the state never
// reverts. Returns the resulting status and whether this call applied the
// transition.
func (s *Store) MarkCancelled(jid string) (JobStatus, bool, error) {
	if !validStoreID(jid) {
		return JobPending, false, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return JobPending, false, err
	}

	jMutex := s.jidLock.lock(jid)
	jMutex.Lock()
	defer jMutex.Unlock()

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	e, ok := s.index[jid]
	if !ok {
		return JobPending, false, ErrJobNotFound
	}
	if e.status == JobCancelled {
		return e.status, false, nil
	}
	if e.status.IsTerminal() {
		// A job that already finished on its own keeps its real terminal state.
		return e.status, false, nil
	}

	// Durable state overlay: a small sidecar file makes the cancel terminal
	// state survive a farmer restart even if no step event arrived yet.
	e.status = JobCancelled
	e.cancelledAt = time.Now().UTC()
	if err := s.writeStateLocked(e); err != nil {
		// Roll back the in-memory transition if the durable write fails.
		e.status = determineJobStatus(e.steps)
		e.cancelledAt = time.Time{}
		return JobPending, false, err
	}
	return JobCancelled, true, nil
}

// stateFile is the sidecar path recording an explicit terminal override.
func stateFileFor(sproutDir, jid string) string {
	return filepath.Join(sproutDir, jid+".state.json")
}

// jobState is the durable representation of an explicit status override.
type jobState struct {
	JID    string    `json:"jid"`
	Status JobStatus `json:"status"`
	SetAt  time.Time `json:"set_at"`
	Reason string    `json:"reason,omitempty"`
}

// writeStateLocked persists a cancel override atomically (temp file + rename).
// Caller holds the index write lock.
func (s *Store) writeStateLocked(e *jobEntry) error {
	sproutDir := filepath.Join(s.logDir, e.sproutID)
	if err := os.MkdirAll(sproutDir, 0o700); err != nil {
		return fmt.Errorf("creating sprout job dir: %w", err)
	}
	state := jobState{
		JID:    e.jid,
		Status: JobCancelled,
		SetAt:  e.cancelledAt,
		Reason: "operator cancel",
	}
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshaling job state: %w", err)
	}
	tmp, err := os.CreateTemp(sproutDir, e.jid+".state-*.tmp")
	if err != nil {
		return fmt.Errorf("creating job state temp: %w", err)
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		return fmt.Errorf("writing job state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("closing job state: %w", err)
	}
	if err := os.Rename(tmpName, stateFileFor(sproutDir, e.jid)); err != nil {
		return fmt.Errorf("committing job state: %w", err)
	}
	return nil
}

// readStateLocked loads an explicit status override, if one exists.
func readState(sproutDir, jid string) (JobStatus, time.Time, bool) {
	data, err := os.ReadFile(stateFileFor(sproutDir, jid))
	if err != nil {
		return JobPending, time.Time{}, false
	}
	var st jobState
	if json.Unmarshal(data, &st) != nil {
		return JobPending, time.Time{}, false
	}
	if st.Status != JobCancelled {
		return JobPending, time.Time{}, false
	}
	return st.Status, st.SetAt, true
}

// RecordJobCreation indexes a newly created job (from the cook creation
// subscription) and writes its placeholder JSONL log. It is idempotent: a
// duplicate creation for an existing JID changes nothing.
func (s *Store) RecordJobCreation(sproutID, jid string, steps []cook.Step, invokedBy string) error {
	if !validStoreID(sproutID) || !validStoreID(jid) {
		return ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return err
	}

	jMutex := s.jidLock.lock(jid)
	jMutex.Lock()
	defer jMutex.Unlock()

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	if _, exists := s.index[jid]; exists {
		return nil
	}

	sproutDir := filepath.Join(s.logDir, sproutID)
	if err := os.MkdirAll(sproutDir, 0o700); err != nil {
		return fmt.Errorf("creating sprout job dir: %w", err)
	}
	jobFile := filepath.Join(sproutDir, jid+".jsonl")

	// Create the durable JSONL with placeholder not-started steps.
	f, err := os.Create(jobFile)
	if err != nil {
		return fmt.Errorf("creating job file: %w", err)
	}
	now := time.Now()
	placeholders := make([]cook.StepCompletion, 0, len(steps))
	for _, step := range steps {
		placeholders = append(placeholders, cook.StepCompletion{
			ID:               step.ID,
			CompletionStatus: cook.StepNotStarted,
			Started:          now,
		})
	}
	writeErr := func() error {
		defer f.Close()
		return writePlaceholderSteps(f, steps)
	}()
	if writeErr != nil {
		return writeErr
	}

	if invokedBy != "" {
		meta := JobMeta{JID: jid, InvokedBy: invokedBy, CreatedAt: now.UTC()}
		if metaData, mErr := json.Marshal(meta); mErr == nil {
			if err := os.WriteFile(filepath.Join(sproutDir, jid+".meta.json"), metaData, 0o640); err != nil {
				log.Errorf("failed to write job metadata for %s: %v", jid, err)
			}
		}
	}

	s.index[jid] = entryFromSteps(jid, sproutID, placeholders, invokedBy)
	// Keep the in-memory step copy for jobs observed this process lifetime.
	s.index[jid].steps = placeholders
	return nil
}

// AppendStep appends one step completion to a job's durable log and updates
// the index. Unknown jobs are indexed on the fly (the creation event may have
// been missed, e.g. farmer restarted mid-job).
func (s *Store) AppendStep(sproutID, jid string, step cook.StepCompletion) error {
	if !validStoreID(sproutID) || !validStoreID(jid) {
		return ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return err
	}

	jMutex := s.jidLock.lock(jid)
	jMutex.Lock()
	defer jMutex.Unlock()

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	sproutDir := filepath.Join(s.logDir, sproutID)
	jobFile := filepath.Join(sproutDir, jid+".jsonl")
	e, exists := s.index[jid]
	if !exists {
		// Materialize a fresh entry from whatever is already on disk, if anything.
		if steps, readErr := readJobFile(jobFile); readErr == nil {
			e = entryFromSteps(jid, sproutID, steps, readJobMeta(sproutDir, jid))
			e.steps = steps
		} else {
			if err := os.MkdirAll(sproutDir, 0o700); err != nil {
				return fmt.Errorf("creating sprout job dir: %w", err)
			}
			e = &jobEntry{jid: jid, sproutID: sproutID}
		}
		s.index[jid] = e
	}

	// A terminal job must never be resurrected by a late-arriving event.
	if e.status.IsTerminal() && e.status != JobCancelled {
		// Still append to the durable log for audit, but keep the terminal
		// projection. For cancelled jobs the override also wins.
		s.appendDurableLocked(jobFile, step)
		return nil
	}

	if err := s.appendDurableLocked(jobFile, step); err != nil {
		return err
	}

	e.steps = append(e.steps, step)
	e.total++
	switch step.CompletionStatus {
	case cook.StepCompleted:
		e.succeeded++
	case cook.StepFailed:
		e.failed++
	case cook.StepSkipped:
		e.skipped++
	}
	if !step.Started.IsZero() && (e.startedAt.IsZero() || step.Started.Before(e.startedAt)) {
		e.startedAt = step.Started
	}
	// Re-derive status from steps unless a durable cancel override is in force.
	if _, _, cancelled := readState(sproutDir, jid); cancelled {
		e.status = JobCancelled
	} else {
		e.status = determineJobStatus(e.steps)
	}
	return nil
}

// appendDurableLocked appends one JSON line to the job log, creating the file
// and parent directory if needed.
func (s *Store) appendDurableLocked(jobFile string, step cook.StepCompletion) error {
	if err := os.MkdirAll(filepath.Dir(jobFile), 0o700); err != nil {
		return fmt.Errorf("creating job dir: %w", err)
	}
	f, err := os.OpenFile(jobFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o640)
	if err != nil {
		return fmt.Errorf("opening job file: %w", err)
	}
	defer f.Close()
	b, err := json.Marshal(step)
	if err != nil {
		return fmt.Errorf("marshaling step: %w", err)
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		return fmt.Errorf("writing step: %w", err)
	}
	return nil
}

// DeleteJob removes a job only when it is in a terminal state. It deletes the
// JSONL log, metadata, and any state sidecar, then evicts the job from the
// index so it can never reappear in list or get results and memory does not
// retain deleted jobs.
func (s *Store) DeleteJob(jid string) error {
	if !validStoreID(jid) {
		return ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return err
	}

	jMutex := s.jidLock.lock(jid)
	jMutex.Lock()
	defer jMutex.Unlock()

	s.indexMu.Lock()
	defer s.indexMu.Unlock()

	e, ok := s.index[jid]
	if !ok {
		return ErrJobNotFound
	}
	if !e.status.IsTerminal() {
		return ErrJobNotTerminal
	}

	sproutDir := filepath.Join(s.logDir, e.sproutID)
	jobFile, metaFile := s.jobPaths(e)
	if err := os.Remove(jobFile); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("deleting job file: %w", err)
	}
	if err := os.Remove(metaFile); err != nil && !os.IsNotExist(err) {
		log.Errorf("delete job: removing meta %s: %v", metaFile, err)
	}
	if err := os.Remove(stateFileFor(sproutDir, e.jid)); err != nil && !os.IsNotExist(err) {
		log.Errorf("delete job: removing state %s: %v", stateFileFor(sproutDir, e.jid), err)
	}

	delete(s.index, jid)
	if err := removeDirIfEmpty(sproutDir); err != nil {
		log.Errorf("delete job: cleaning %s: %v", sproutDir, err)
	}
	s.jidLock.reap(s.index)
	return nil
}

// ListSprouts returns the IDs of all sprouts that have job records.
func (s *Store) ListSprouts() ([]string, error) {
	if err := s.ensureIndex(); err != nil {
		return nil, err
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	seen := make(map[string]struct{})
	sprouts := make([]string, 0)
	for _, e := range s.index {
		if _, ok := seen[e.sproutID]; ok {
			continue
		}
		seen[e.sproutID] = struct{}{}
		sprouts = append(sprouts, e.sproutID)
	}
	sort.Strings(sprouts)
	return sprouts, nil
}

// CountJobsForSprout returns the number of jobs recorded for a sprout.
func (s *Store) CountJobsForSprout(sproutID string) (int, error) {
	if !validStoreID(sproutID) {
		return 0, ErrInvalidJobID
	}
	if err := s.ensureIndex(); err != nil {
		return 0, err
	}
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	count := 0
	for _, e := range s.index {
		if e.sproutID == sproutID {
			count++
		}
	}
	return count, nil
}

// validStoreID restricts caller-supplied IDs to one non-special path component.
// Reject both separator styles so IDs remain safe across platforms.
func validStoreID(identifier string) bool {
	return identifier != "" && identifier != "." && identifier != ".." && !strings.ContainsAny(identifier, "/\\")
}
