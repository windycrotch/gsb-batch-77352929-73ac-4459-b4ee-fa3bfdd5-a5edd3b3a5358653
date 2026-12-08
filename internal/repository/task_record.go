package repository

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	"github.com/arixbit/ginblade/internal/model"
)

// pgUniqueViolation is the PostgreSQL SQLSTATE for unique_violation.
const pgUniqueViolation = "23505"

// ErrDuplicateRequestID is returned when a request ID already has a record,
// i.e. the partial unique index uk_task_records_request_id rejected the insert.
var ErrDuplicateRequestID = errors.New("repository: duplicate task request id")

// ErrTaskNotFound is returned when no task record matches the lookup.
var ErrTaskNotFound = errors.New("repository: task record not found")

// ErrStateTransitionConflict is returned when a conditional state update
// affects no rows because the record already moved to another state.
var ErrStateTransitionConflict = errors.New("repository: task state transition conflict")

// TaskRecordRepository persists task lifecycle records.
type TaskRecordRepository struct {
	db *gorm.DB
}

// NewTaskRecordRepository creates a TaskRecordRepository.
func NewTaskRecordRepository(db *gorm.DB) *TaskRecordRepository {
	return &TaskRecordRepository{db: db}
}

// Create inserts a new task record. A request ID collision from concurrent
// submissions is translated to ErrDuplicateRequestID.
func (r *TaskRecordRepository) Create(ctx context.Context, record *model.TaskRecord) error {
	err := dbFromContext(ctx, r.db).WithContext(ctx).Create(record).Error
	if err != nil && isUniqueViolation(err) {
		return ErrDuplicateRequestID
	}
	return err
}

// GetByRequestID loads the record for a caller-generated request ID.
func (r *TaskRecordRepository) GetByRequestID(ctx context.Context, requestID string) (*model.TaskRecord, error) {
	var record model.TaskRecord
	err := dbFromContext(ctx, r.db).WithContext(ctx).
		Where("request_id = ?", requestID).
		First(&record).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// GetByID loads a record by primary key.
func (r *TaskRecordRepository) GetByID(ctx context.Context, id uint64) (*model.TaskRecord, error) {
	var record model.TaskRecord
	err := dbFromContext(ctx, r.db).WithContext(ctx).First(&record, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrTaskNotFound
	}
	if err != nil {
		return nil, err
	}
	return &record, nil
}

// MarkRunning transitions queued -> running. It only matches a row still in
// the queued state, so terminal or already-running records cannot regress.
func (r *TaskRecordRepository) MarkRunning(ctx context.Context, id uint64, startedAt time.Time) error {
	res := dbFromContext(ctx, r.db).WithContext(ctx).
		Model(&model.TaskRecord{}).
		Where("id = ? AND state = ?", id, model.TaskStateQueued).
		Updates(map[string]any{
			"state":      model.TaskStateRunning,
			"started_at": startedAt,
			"updated_at": startedAt,
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrStateTransitionConflict
	}
	return nil
}

// MarkSucceeded transitions running -> succeeded and stores the result.
func (r *TaskRecordRepository) MarkSucceeded(ctx context.Context, id uint64, result string, finishedAt time.Time) error {
	res := dbFromContext(ctx, r.db).WithContext(ctx).
		Model(&model.TaskRecord{}).
		Where("id = ? AND state = ?", id, model.TaskStateRunning).
		Updates(map[string]any{
			"state":       model.TaskStateSucceeded,
			"result":      result,
			"finished_at": finishedAt,
			"updated_at":  finishedAt,
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrStateTransitionConflict
	}
	return nil
}

// MarkFailed transitions a non-terminal record (queued or running) to failed
// and records the reason. Terminal rows are never touched.
func (r *TaskRecordRepository) MarkFailed(ctx context.Context, id uint64, reason string, finishedAt time.Time) error {
	res := dbFromContext(ctx, r.db).WithContext(ctx).
		Model(&model.TaskRecord{}).
		Where("id = ? AND state IN ?", id, []string{model.TaskStateQueued, model.TaskStateRunning}).
		Updates(map[string]any{
			"state":        model.TaskStateFailed,
			"error_reason": reason,
			"finished_at":  finishedAt,
			"updated_at":   finishedAt,
		})
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected == 0 {
		return ErrStateTransitionConflict
	}
	return nil
}

// FailAllNonTerminal marks every queued/running record as failed with the same
// reason. It is used during shutdown to guarantee that no accepted task stays
// silently queued after the process exits. Returns the number of rows updated.
func (r *TaskRecordRepository) FailAllNonTerminal(ctx context.Context, reason string, at time.Time) (int64, error) {
	res := dbFromContext(ctx, r.db).WithContext(ctx).
		Model(&model.TaskRecord{}).
		Where("state IN ?", []string{model.TaskStateQueued, model.TaskStateRunning}).
		Updates(map[string]any{
			"state":        model.TaskStateFailed,
			"error_reason": reason,
			"finished_at":  at,
			"updated_at":   at,
		})
	if res.Error != nil {
		return 0, res.Error
	}
	return res.RowsAffected, nil
}

// FailRunning marks every running record as failed. It runs at worker startup
// to recover records orphaned by a previous hard crash: an interrupted asynq
// delivery with MaxRetry(0) will not run again, so a stuck "running" record
// must be moved to a terminal failure instead of hanging forever.
func (r *TaskRecordRepository) FailRunning(ctx context.Context, reason string, at time.Time) (int64, error) {
	res := dbFromContext(ctx, r.db).WithContext(ctx).
		Model(&model.TaskRecord{}).
		Where("state = ?", model.TaskStateRunning).
		Updates(map[string]any{
			"state":        model.TaskStateFailed,
			"error_reason": reason,
			"finished_at":  at,
			"updated_at":   at,
		})
	if res.Error != nil {
		return 0, res.Error
	}
	return res.RowsAffected, nil
}

// isUniqueViolation reports whether err is a PostgreSQL unique constraint
// violation, unwrapping driver errors regardless of wrapper type.
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == pgUniqueViolation
	}
	return strings.Contains(err.Error(), "duplicate key")
}
