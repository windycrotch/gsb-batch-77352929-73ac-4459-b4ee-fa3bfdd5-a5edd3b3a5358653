package task

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/hibiken/asynq"
)

const (
	// TypeExampleTask identifies the example async task.
	TypeExampleTask = "example:run"
)

// ExamplePayload is the payload for the example task.
type ExamplePayload struct {
	Name string `json:"name"`
	// RequestID carries the caller-generated idempotency key, if any. It lets
	// the worker correlate an asynq delivery with its durable TaskRecord.
	RequestID string `json:"request_id,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
}

// Option customizes task construction.
type Option func(*config)

type config struct {
	requestID string
	traceID   string
}

// WithRequestID attaches the idempotency key of a keyed submission.
func WithRequestID(requestID string) Option {
	return func(c *config) {
		c.requestID = strings.TrimSpace(requestID)
	}
}

// WithTraceID attaches the originating request trace ID.
func WithTraceID(traceID string) Option {
	return func(c *config) {
		c.traceID = strings.TrimSpace(traceID)
	}
}

// NewExampleTask creates a new example task for async processing.
//
// Retries are disabled (MaxRetry(0)) on purpose: the durable TaskRecord is the
// source of truth for exactly-once execution. An asynq-level retry could
// otherwise re-run business work after a transient failure, violating the
// single-execution guarantee; task failure is recorded on the record instead.
func NewExampleTask(name string, opts ...Option) (*asynq.Task, error) {
	cfg := config{}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	p := ExamplePayload{Name: name, RequestID: cfg.requestID, TraceID: cfg.traceID}

	payload, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("marshal example payload: %w", err)
	}
	return asynq.NewTask(TypeExampleTask, payload, asynq.MaxRetry(0)), nil
}
