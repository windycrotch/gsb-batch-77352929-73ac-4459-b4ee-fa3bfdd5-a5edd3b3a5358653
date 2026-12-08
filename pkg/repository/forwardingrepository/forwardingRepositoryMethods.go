// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwardingrepository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/errs"
	"github.com/greenbone/opensight-notification-service/pkg/helper"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/lib/pq"
	"github.com/lib/pq/pqerror"
)

func (r *forwardingRepository) CreateRuleProcessingTask(
	ctx context.Context,
	notificationID string,
	nextExecution time.Time,
) error {
	_, err := r.client.ExecContext(ctx, createRuleProcessingTaskQuery, notificationID, nextExecution)
	if err != nil {
		if isUniqueViolation(err) {
			return forwarding.ErrDuplicateRuleTask
		}
		return fmt.Errorf("could not create rule processing task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) ClaimDueRuleProcessingTasks(
	ctx context.Context,
	now time.Time,
	claimDuration time.Duration,
	limit int,
) ([]forwarding.RuleProcessingTask, error) {
	var rows []ruleProcessingTaskRow
	err := r.client.SelectContext(ctx, &rows, claimDueRuleProcessingTasksQuery, now, now.Add(claimDuration), limit)
	if err != nil {
		return nil, fmt.Errorf("could not claim rule processing tasks: %w", err)
	}
	result := make([]forwarding.RuleProcessingTask, 0, len(rows))
	for _, row := range rows {
		result = append(result, row.toModel())
	}
	return result, nil
}

func (r *forwardingRepository) RescheduleRuleProcessingTask(
	ctx context.Context,
	taskID string,
	attempt int,
	nextExecution time.Time,
) error {
	_, err := r.client.ExecContext(ctx, rescheduleRuleProcessingTaskQuery, taskID, attempt, nextExecution)
	if err != nil {
		return fmt.Errorf("could not reschedule rule processing task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) DeleteRuleProcessingTask(ctx context.Context, taskID string) error {
	_, err := r.client.ExecContext(ctx, deleteRuleProcessingTaskQuery, taskID)
	if err != nil {
		return fmt.Errorf("could not delete rule processing task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) ReleaseRuleProcessingTask(ctx context.Context, taskID string) error {
	_, err := r.client.ExecContext(ctx, releaseRuleProcessingTaskQuery, taskID)
	if err != nil {
		return fmt.Errorf("could not release rule processing task: %w", err)
	}
	return nil
}

// CreateForwardTasks inserts all forward tasks of one rule evaluation in a
// single transaction, so either all of them become durable or none of them do.
// The capacity check and the inserts happen inside the same transaction, which
// makes the queue limit deterministic even under concurrent writers.
func (r *forwardingRepository) CreateForwardTasks(
	ctx context.Context,
	tasks []forwarding.ForwardTask,
	capacity int,
) error {
	if len(tasks) == 0 {
		return nil
	}

	tx, err := r.client.BeginTxx(ctx, nil)
	if err != nil {
		return fmt.Errorf("could not begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var currentCount int
	if err := tx.GetContext(ctx, &currentCount, countUnfinishedForwardTasksQuery); err != nil {
		return fmt.Errorf("could not count unfinished forward tasks: %w", err)
	}
	if currentCount+len(tasks) > capacity {
		return forwarding.ErrForwardQueueFull
	}

	stmt, err := tx.PrepareNamedContext(ctx, insertForwardTaskQuery)
	if err != nil {
		return fmt.Errorf("could not prepare sql statement: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for _, task := range tasks {
		row := forwardTaskInsertRow{
			NotificationID: task.NotificationID,
			ChannelID:      task.Channel.ID,
			ChannelType:    string(task.Channel.Type),
			ChannelName:    task.Channel.Name,
			Recipient:      task.Recipient,
			Attempt:        task.Attempt,
			NextExecution:  task.NextExecution,
		}
		if _, err := stmt.ExecContext(ctx, row); err != nil {
			if isUniqueViolation(err) {
				return forwarding.ErrDuplicateForwardTask
			}
			return fmt.Errorf("could not create forward task: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("could not commit transaction: %w", err)
	}
	return nil
}

func (r *forwardingRepository) ClaimDueForwardTasks(
	ctx context.Context,
	now time.Time,
	claimDuration time.Duration,
	limit int,
) ([]forwarding.ForwardTask, error) {
	var rows []forwardTaskRow
	err := r.client.SelectContext(ctx, &rows, claimDueForwardTasksQuery, now, now.Add(claimDuration), limit)
	if err != nil {
		return nil, fmt.Errorf("could not claim forward tasks: %w", err)
	}
	result := make([]forwarding.ForwardTask, 0, len(rows))
	for _, row := range rows {
		result = append(result, row.toModel())
	}
	return result, nil
}

func (r *forwardingRepository) RescheduleForwardTask(
	ctx context.Context,
	taskID string,
	attempt int,
	nextExecution time.Time,
) error {
	_, err := r.client.ExecContext(ctx, rescheduleForwardTaskQuery, taskID, attempt, nextExecution)
	if err != nil {
		return fmt.Errorf("could not reschedule forward task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) DeleteForwardTask(ctx context.Context, taskID string) error {
	_, err := r.client.ExecContext(ctx, deleteForwardTaskQuery, taskID)
	if err != nil {
		return fmt.Errorf("could not delete forward task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) ReleaseForwardTask(ctx context.Context, taskID string) error {
	_, err := r.client.ExecContext(ctx, releaseForwardTaskQuery, taskID)
	if err != nil {
		return fmt.Errorf("could not release forward task: %w", err)
	}
	return nil
}

func (r *forwardingRepository) CountUnfinishedForwardTasks(ctx context.Context) (int, error) {
	var count int
	if err := r.client.GetContext(ctx, &count, countUnfinishedForwardTasksQuery); err != nil {
		return 0, fmt.Errorf("could not count unfinished forward tasks: %w", err)
	}
	return count, nil
}

func (r *forwardingRepository) GetNotificationByID(ctx context.Context, id string) (models.Notification, error) {
	var row notificationRow
	err := r.client.GetContext(ctx, &row, getNotificationByIDQuery, id)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return models.Notification{}, errs.ErrItemNotFound
		}
		return models.Notification{}, fmt.Errorf("select notification by id failed: %w", err)
	}
	return row.toModel(), nil
}

type forwardTaskInsertRow struct {
	NotificationID string    `db:"notification_id"`
	ChannelID      string    `db:"channel_id"`
	ChannelType    string    `db:"channel_type"`
	ChannelName    string    `db:"channel_name"`
	Recipient      string    `db:"recipient"`
	Attempt        int       `db:"attempt"`
	NextExecution  time.Time `db:"next_execution"`
}

type notificationRow struct {
	Id               string              `db:"id"`
	Origin           string              `db:"origin"`
	OriginClass      string              `db:"origin_class"`
	OriginResourceID *string             `db:"origin_resource_id"`
	Timestamp        string              `db:"timestamp"`
	Title            string              `db:"title"`
	Detail           string              `db:"detail"`
	Level            notifications.Level `db:"level"`
	CustomFields     []byte              `db:"custom_fields"`
}

func (n *notificationRow) toModel() models.Notification {
	notification := models.Notification{
		Id:               n.Id,
		Origin:           n.Origin,
		OriginClass:      n.OriginClass,
		OriginResourceID: helper.SafeDereference(n.OriginResourceID),
		Timestamp:        n.Timestamp,
		Title:            n.Title,
		Detail:           n.Detail,
		Level:            n.Level,
	}
	if len(n.CustomFields) > 0 {
		_ = json.Unmarshal(n.CustomFields, &notification.CustomFields)
	}
	return notification
}

// isUniqueViolation reports whether err is a PostgreSQL integrity constraint
// violation (SQLSTATE class 23), which covers unique and exclusion violations.
func isUniqueViolation(err error) bool {
	var pgErr *pq.Error
	if errors.As(err, &pgErr) {
		return pgErr.Code == pqerror.UniqueViolation || string(pgErr.Code[:2]) == pqUniqueViolationClass
	}
	return false
}
