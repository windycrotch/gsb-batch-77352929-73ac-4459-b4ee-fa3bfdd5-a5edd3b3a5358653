package jobs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

// readJobFile reads and parses a JSONL job file into step completions.
func readJobFile(path string) ([]cook.StepCompletion, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var steps []cook.StepCompletion
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var step cook.StepCompletion
		if unmarshalErr := json.Unmarshal([]byte(line), &step); unmarshalErr != nil {
			return nil, fmt.Errorf("parsing step completion: %w", unmarshalErr)
		}
		steps = append(steps, step)
	}
	return steps, nil
}

// readJobMeta reads the optional .meta.json file for a job.
// Returns empty string if the file is missing or unreadable.
func readJobMeta(dir, jid string) string {
	metaFile := filepath.Join(dir, fmt.Sprintf("%s.meta.json", jid))
	data, err := os.ReadFile(metaFile)
	if err != nil {
		return ""
	}
	var meta JobMeta
	if json.Unmarshal(data, &meta) != nil {
		return ""
	}
	return meta.InvokedBy
}

// buildSummary aggregates step completions into a JobSummary. It is used by
// the CLI store and by code paths that build a summary directly from a step
// log without the indexed farmer Store.
func buildSummary(jid, sproutID string, steps []cook.StepCompletion) *JobSummary {
	summary := &JobSummary{
		JID:      jid,
		SproutID: sproutID,
		Steps:    steps,
		Total:    len(steps),
	}

	var earliest time.Time
	var latestEnd time.Time

	for _, step := range steps {
		switch step.CompletionStatus {
		case cook.StepCompleted:
			summary.Succeeded++
		case cook.StepFailed:
			summary.Failed++
		case cook.StepSkipped:
			summary.Skipped++
		}

		if !step.Started.IsZero() {
			if earliest.IsZero() || step.Started.Before(earliest) {
				earliest = step.Started
			}
			end := step.Started.Add(step.Duration)
			if end.After(latestEnd) {
				latestEnd = end
			}
		}
	}

	summary.StartedAt = earliest
	if !earliest.IsZero() && !latestEnd.IsZero() {
		summary.Duration = latestEnd.Sub(earliest)
	}

	summary.Status = determineJobStatus(steps)
	return summary
}

// determineJobStatus computes the aggregate job status from step completions.
func determineJobStatus(steps []cook.StepCompletion) JobStatus {
	if len(steps) == 0 {
		return JobPending
	}

	hasInProgress := false
	hasFailed := false
	hasNotStarted := false
	hasCompleted := false
	hasCancelled := false

	for _, step := range steps {
		switch step.CompletionStatus {
		case cook.StepNotStarted:
			hasNotStarted = true
		case cook.StepInProgress:
			hasInProgress = true
		case cook.StepCompleted, cook.StepSkipped:
			hasCompleted = true
		case cook.StepFailed:
			hasFailed = true
		case cook.StepCancelled:
			hasCancelled = true
		}
	}

	// An explicit cancel marker is terminal and overrides the aggregate.
	if hasCancelled {
		return JobCancelled
	}
	if hasInProgress {
		return JobRunning
	}
	if hasFailed {
		return JobFailed
	}
	if hasNotStarted && hasCompleted {
		return JobPartial
	}
	if hasNotStarted {
		return JobPending
	}
	return JobSucceeded
}
