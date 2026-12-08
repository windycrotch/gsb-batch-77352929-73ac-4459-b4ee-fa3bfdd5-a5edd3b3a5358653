package jobs

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

var (
	ErrJobNotFound   = errors.New("job not found")
	ErrSproutNoJobs  = errors.New("no jobs found for sprout")
	ErrInvalidJobDir = errors.New("invalid job log directory")
	ErrInvalidJobID  = errors.New("invalid job or sprout ID")
	// ErrJobNotTerminal is returned when a delete is attempted against a job
	// that has not yet reached a terminal state. Only terminated jobs may be
	// removed, which prevents deleting a still-running job out from under an
	// in-flight cancel or the step-completion subscription.
	ErrJobNotTerminal = errors.New("job cannot be deleted: not in a terminal state")
)

// JobStatus represents the aggregate status of a job across all its steps.
type JobStatus int

const (
	JobPending   JobStatus = iota // Job created but no steps completed
	JobRunning                    // At least one step in progress
	JobSucceeded                  // All steps completed successfully
	JobFailed                     // At least one step failed
	JobPartial                    // Mix of completed and not-started steps
	JobCancelled                  // Job was stopped by an explicit cancel request
)

func (s JobStatus) String() string {
	switch s {
	case JobPending:
		return "pending"
	case JobRunning:
		return "running"
	case JobSucceeded:
		return "succeeded"
	case JobFailed:
		return "failed"
	case JobPartial:
		return "partial"
	case JobCancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// MarshalJSON implements json.Marshaler for JobStatus.
func (s JobStatus) MarshalJSON() ([]byte, error) {
	return json.Marshal(s.String())
}

// UnmarshalJSON implements json.Unmarshaler for JobStatus.
func (s *JobStatus) UnmarshalJSON(data []byte) error {
	var str string
	if err := json.Unmarshal(data, &str); err != nil {
		return err
	}
	switch str {
	case "pending":
		*s = JobPending
	case "running":
		*s = JobRunning
	case "succeeded":
		*s = JobSucceeded
	case "failed":
		*s = JobFailed
	case "partial":
		*s = JobPartial
	case "cancelled":
		*s = JobCancelled
	default:
		return fmt.Errorf("unknown job status: %s", str)
	}
	return nil
}

// IsTerminal reports whether a job status is terminal. Terminal states, once
// reached, can never revert to an earlier state, and only terminal jobs may be
// deleted. A partial job is terminal because no steps remain in progress.
func (s JobStatus) IsTerminal() bool {
	switch s {
	case JobSucceeded, JobFailed, JobPartial, JobCancelled:
		return true
	default:
		return false
	}
}

// JobSummary provides an overview of a job's execution.
type JobSummary struct {
	JID       string                `json:"jid"`
	SproutID  string                `json:"sprout_id"`
	Status    JobStatus             `json:"status"`
	Steps     []cook.StepCompletion `json:"steps"`
	StartedAt time.Time             `json:"started_at"`
	Duration  time.Duration         `json:"duration"`
	Succeeded int                   `json:"succeeded"`
	Failed    int                   `json:"failed"`
	Skipped   int                   `json:"skipped"`
	Total     int                   `json:"total"`
	InvokedBy string                `json:"invoked_by,omitempty"`
}
