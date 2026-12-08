// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationrepository

import (
	"context"
	"fmt"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
)

const (
	ruleProcessingTasksTable = "notification_service.rule_processing_tasks"

	createNotificationWithRuleTaskQuery = `
		INSERT INTO ` + notificationsTable + `
			(origin, origin_class, origin_resource_id, timestamp, title, detail, level, custom_fields)
		VALUES
			(:origin, :origin_class, :origin_resource_id, :timestamp, :title, :detail, :level, :custom_fields)
		RETURNING *`

	createRuleTaskForNotificationQuery = `
		INSERT INTO ` + ruleProcessingTasksTable + ` (notification_id, next_execution)
		VALUES ($1, $2)`
)

// CreateNotificationWithRuleTask stores the notification together with its
// rule-evaluation task in a single transaction. On failure nothing is
// persisted, so the caller can safely surface the error to the API client.
func (r *notificationRepository) CreateNotificationWithRuleTask(
	ctx context.Context,
	notificationIn models.Notification,
	nextExecution time.Time,
) (models.Notification, error) {
	var empty models.Notification

	insertRow, err := toNotificationRow(notificationIn)
	if err != nil {
		return empty, fmt.Errorf("invalid argument for inserting notification into database: %w", err)
	}

	tx, err := r.client.BeginTxx(ctx, nil)
	if err != nil {
		return empty, fmt.Errorf("could not begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stmt, err := tx.PrepareNamedContext(ctx, createNotificationWithRuleTaskQuery)
	if err != nil {
		return empty, fmt.Errorf("could not prepare sql statement: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	var row notificationRow
	if err := stmt.QueryRowxContext(ctx, insertRow).StructScan(&row); err != nil {
		return empty, fmt.Errorf("could not insert notification into database: %w", err)
	}

	if _, err := tx.ExecContext(ctx, createRuleTaskForNotificationQuery, row.Id, nextExecution); err != nil {
		return empty, fmt.Errorf("could not create rule processing task: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return empty, fmt.Errorf("could not commit transaction: %w", err)
	}

	notification, err := row.ToNotificationModel()
	if err != nil {
		return empty, fmt.Errorf("failed to transform notification db entry to model: %w", err)
	}
	return notification, nil
}
