package model

import "time"

// Task lifecycle states. State transitions are strictly one-way:
// queued -> running -> succeeded | failed. Terminal states never regress.
const (
	TaskStateQueued    = "queued"
	TaskStateRunning   = "running"
	TaskStateSucceeded = "succeeded"
	TaskStateFailed    = "failed"
)

// TaskRecord is the durable, queryable record of one async task submission.
// It is the single source of truth for idempotent submission semantics and
// task lifecycle state.
type TaskRecord struct {
	ID uint64 `gorm:"column:id;primaryKey;autoIncrement" json:"id"`

	// RequestID is the caller-generated idempotency key. It is empty for
	// ordinary submissions that did not carry one. The partial unique index
	// only constrains non-empty values, so anonymous tasks never collide.
	RequestID string `gorm:"column:request_id;type:varchar(128);not null;default:'';uniqueIndex:uk_task_records_request_id,where:request_id <> ''" json:"request_id"`

	// Name is the task payload carried by the example task.
	Name string `gorm:"column:name;type:varchar(255);not null" json:"name"`

	// State is the current lifecycle status.
	State string `gorm:"column:state;type:varchar(16);not null;index:idx_task_records_state" json:"state"`

	// Result holds the final task output when the task succeeds.
	Result string `gorm:"column:result;type:text" json:"result,omitempty"`

	// ErrorReason records why a task failed, including shutdown abandonment.
	ErrorReason string `gorm:"column:error_reason;type:text" json:"error_reason,omitempty"`

	// ExpiresAt bounds the idempotency window. It is zero for anonymous tasks.
	ExpiresAt time.Time `gorm:"column:expires_at;type:timestamp;index:idx_task_records_expires_at" json:"expires_at,omitempty"`

	// StartedAt / FinishedAt bracket actual execution.
	StartedAt  *time.Time `gorm:"column:started_at;type:timestamp" json:"started_at,omitempty"`
	FinishedAt *time.Time `gorm:"column:finished_at;type:timestamp" json:"finished_at,omitempty"`

	CreatedAt time.Time `gorm:"column:created_at;type:timestamp;default:CURRENT_TIMESTAMP;not null" json:"created_at"`
	UpdatedAt time.Time `gorm:"column:updated_at;type:timestamp;default:CURRENT_TIMESTAMP;not null" json:"updated_at"`
}

// TableName returns the database table name for TaskRecord.
func (TaskRecord) TableName() string {
	return "task_records"
}

// IsTerminal reports whether the state is a terminal lifecycle state.
func IsTerminalState(state string) bool {
	return state == TaskStateSucceeded || state == TaskStateFailed
}
