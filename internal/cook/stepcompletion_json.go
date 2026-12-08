package cook

import (
	"encoding/json"
	"errors"
	"time"
)

// stepCompletionWire is the on-the-wire representation of StepCompletion. The
// native struct carries an error interface, which encoding/json cannot
// round-trip: an error marshals to {} and then fails to unmarshal back into
// the error field. Mapping the error to a plain string keeps NATS messages and
// JSONL logs self-describing and decodable by the farmer and CLI.
//
// The field names and tags mirror StepCompletion exactly so the wire format is
// unchanged for every other field.
type stepCompletionWire struct {
	ID               StepID           `json:"ID"`
	CompletionStatus CompletionStatus `json:"CompletionStatus"`
	ChangesMade      bool             `json:"ChangesMade"`
	Changes          []string         `json:"Changes"`
	Started          time.Time        `json:"started,omitempty"`
	Duration         time.Duration    `json:"duration,omitempty"`
	Error            string           `json:"Error,omitempty"`
}

// MarshalJSON serializes a StepCompletion with the error rendered as a string.
func (s StepCompletion) MarshalJSON() ([]byte, error) {
	w := stepCompletionWire{
		ID:               s.ID,
		CompletionStatus: s.CompletionStatus,
		ChangesMade:      s.ChangesMade,
		Changes:          s.Changes,
		Started:          s.Started,
		Duration:         s.Duration,
	}
	if s.Error != nil {
		w.Error = s.Error.Error()
	}
	return json.Marshal(w)
}

// UnmarshalJSON decodes a StepCompletion, restoring a non-empty error string
// as a value satisfying the error interface.
func (s *StepCompletion) UnmarshalJSON(data []byte) error {
	var w stepCompletionWire
	if err := json.Unmarshal(data, &w); err != nil {
		return err
	}
	s.ID = w.ID
	s.CompletionStatus = w.CompletionStatus
	s.ChangesMade = w.ChangesMade
	s.Changes = w.Changes
	s.Started = w.Started
	s.Duration = w.Duration
	if w.Error != "" {
		s.Error = errors.New(w.Error)
	}
	return nil
}
