// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Package forwardingrepository persists the asynchronous work of the
// notification service: evaluation of alert rules (RuleProcessingTask) and
// the resulting channel deliveries (ForwardTask). Keeping this work in the
// database instead of in-process memory makes it resilient to service
// restarts and gives every notification a definite final state.
package forwardingrepository

import (
	"context"
	"errors"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/jmoiron/sqlx"
)

// Re-export the domain sentinel errors so callers can detect repository
// failures without importing this concrete package.
var (
	ErrForwardQueueFull     = forwarding.ErrForwardQueueFull
	ErrDuplicateForwardTask = forwarding.ErrDuplicateForwardTask
	ErrDuplicateRuleTask    = forwarding.ErrDuplicateRuleTask
)

type ForwardingRepository interface {
	// rule processing tasks
	CreateRuleProcessingTask(ctx context.Context, notificationID string, nextExecution time.Time) error
	ClaimDueRuleProcessingTasks(ctx context.Context, now time.Time, claimDuration time.Duration, limit int) ([]forwarding.RuleProcessingTask, error)
	RescheduleRuleProcessingTask(ctx context.Context, taskID string, attempt int, nextExecution time.Time) error
	DeleteRuleProcessingTask(ctx context.Context, taskID string) error
	ReleaseRuleProcessingTask(ctx context.Context, taskID string) error

	// forward tasks
	// CreateForwardTasks inserts all tasks of one rule evaluation atomically.
	// It returns ErrForwardQueueFull if the unfinished-task capacity would be
	// exceeded and ErrDuplicateForwardTask if a target already has a task.
	CreateForwardTasks(ctx context.Context, tasks []forwarding.ForwardTask, capacity int) error
	ClaimDueForwardTasks(ctx context.Context, now time.Time, claimDuration time.Duration, limit int) ([]forwarding.ForwardTask, error)
	RescheduleForwardTask(ctx context.Context, taskID string, attempt int, nextExecution time.Time) error
	DeleteForwardTask(ctx context.Context, taskID string) error
	ReleaseForwardTask(ctx context.Context, taskID string) error
	CountUnfinishedForwardTasks(ctx context.Context) (int, error)

	// required to render persisted tasks after a restart
	GetNotificationByID(ctx context.Context, id string) (models.Notification, error)
}

type forwardingRepository struct {
	client *sqlx.DB
}

func NewForwardingRepository(db *sqlx.DB) (ForwardingRepository, error) {
	if db == nil {
		return nil, errors.New("nil db reference")
	}
	return &forwardingRepository{client: db}, nil
}
