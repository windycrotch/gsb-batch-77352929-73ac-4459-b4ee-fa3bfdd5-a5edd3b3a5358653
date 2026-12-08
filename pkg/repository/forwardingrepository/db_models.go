// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwardingrepository

import (
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
)

const (
	ruleProcessingTasksTable = "notification_service.rule_processing_tasks"
	forwardTasksTable        = "notification_service.forward_tasks"
	notificationsTable       = "notification_service.notifications"
)

type ruleProcessingTaskRow struct {
	ID             string     `db:"id"`
	NotificationID string     `db:"notification_id"`
	Attempt        int        `db:"attempt"`
	NextExecution  time.Time  `db:"next_execution"`
	ClaimedUntil   *time.Time `db:"claimed_until"`
	CreatedAt      time.Time  `db:"created_at"`
	UpdatedAt      time.Time  `db:"updated_at"`
}

func (r ruleProcessingTaskRow) toModel() forwarding.RuleProcessingTask {
	return forwarding.RuleProcessingTask{
		ID:             r.ID,
		NotificationID: r.NotificationID,
		Attempt:        r.Attempt,
		NextExecution:  r.NextExecution,
		ClaimedUntil:   r.ClaimedUntil,
		CreatedAt:      r.CreatedAt,
		UpdatedAt:      r.UpdatedAt,
	}
}

type forwardTaskRow struct {
	ID             string     `db:"id"`
	NotificationID string     `db:"notification_id"`
	ChannelID      string     `db:"channel_id"`
	ChannelType    string     `db:"channel_type"`
	ChannelName    string     `db:"channel_name"`
	Recipient      string     `db:"recipient"`
	Attempt        int        `db:"attempt"`
	NextExecution  time.Time  `db:"next_execution"`
	ClaimedUntil   *time.Time `db:"claimed_until"`
	CreatedAt      time.Time  `db:"created_at"`
	UpdatedAt      time.Time  `db:"updated_at"`
}

func (r forwardTaskRow) toModel() forwarding.ForwardTask {
	return forwarding.ForwardTask{
		ID:             r.ID,
		NotificationID: r.NotificationID,
		Channel: models.ChannelReference{
			ID:   r.ChannelID,
			Name: r.ChannelName,
			Type: models.ChannelType(r.ChannelType),
		},
		Recipient:     r.Recipient,
		Attempt:       r.Attempt,
		NextExecution: r.NextExecution,
		ClaimedUntil:  r.ClaimedUntil,
		CreatedAt:     r.CreatedAt,
		UpdatedAt:     r.UpdatedAt,
	}
}

// claimDueRuleProcessingTasksQuery atomically marks due tasks as claimed by
// this worker until the claim expires. Rows left in 'claimed' state by a
// crashed process become claimable again once their claim expires, so no work
// is ever stuck forever.
const claimDueRuleProcessingTasksQuery = `
	UPDATE ` + ruleProcessingTasksTable + `
	SET claimed_until = $2,
		updated_at = NOW()
	WHERE id IN (
		SELECT id
		FROM ` + ruleProcessingTasksTable + `
		WHERE next_execution <= $1
		  AND (claimed_until IS NULL OR claimed_until <= $1)
		ORDER BY next_execution
		LIMIT $3
		FOR UPDATE SKIP LOCKED
	)
	RETURNING id, notification_id, attempt, next_execution, claimed_until, created_at, updated_at`
const rescheduleRuleProcessingTaskQuery = `
	UPDATE ` + ruleProcessingTasksTable + `
	SET attempt = $2,
		next_execution = $3,
		claimed_until = NULL,
		updated_at = NOW()
	WHERE id = $1`

const deleteRuleProcessingTaskQuery = `
	DELETE FROM ` + ruleProcessingTasksTable + ` WHERE id = $1`

const releaseRuleProcessingTaskQuery = `
	UPDATE ` + ruleProcessingTasksTable + `
	SET claimed_until = NULL,
		updated_at = NOW()
	WHERE id = $1`

const createRuleProcessingTaskQuery = `
	INSERT INTO ` + ruleProcessingTasksTable + ` (notification_id, next_execution)
	VALUES ($1, $2)`

const claimDueForwardTasksQuery = `
	UPDATE ` + forwardTasksTable + `
	SET claimed_until = $2,
		updated_at = NOW()
	WHERE id IN (
		SELECT id
		FROM ` + forwardTasksTable + `
		WHERE next_execution <= $1
		  AND (claimed_until IS NULL OR claimed_until <= $1)
		ORDER BY next_execution
		LIMIT $3
		FOR UPDATE SKIP LOCKED
	)
	RETURNING id, notification_id, channel_id, channel_type, channel_name, recipient,
	          attempt, next_execution, claimed_until, created_at, updated_at`

const rescheduleForwardTaskQuery = `
	UPDATE ` + forwardTasksTable + `
	SET attempt = $2,
		next_execution = $3,
		claimed_until = NULL,
		updated_at = NOW()
	WHERE id = $1`

const deleteForwardTaskQuery = `
	DELETE FROM ` + forwardTasksTable + ` WHERE id = $1`

const releaseForwardTaskQuery = `
	UPDATE ` + forwardTasksTable + `
	SET claimed_until = NULL,
		updated_at = NOW()
	WHERE id = $1`

const countUnfinishedForwardTasksQuery = `
	SELECT count(*) FROM ` + forwardTasksTable

const insertForwardTaskQuery = `
	INSERT INTO ` + forwardTasksTable + `
		(notification_id, channel_id, channel_type, channel_name, recipient, attempt, next_execution)
	VALUES
		(:notification_id, :channel_id, :channel_type, :channel_name, :recipient, :attempt, :next_execution)`

const getNotificationByIDQuery = `
	SELECT id, origin, origin_class, origin_resource_id, timestamp, title, detail, level, custom_fields
	FROM ` + notificationsTable + `
	WHERE id = $1`

// pqUniqueViolation is the SQLSTATE class 23 code for integrity constraint
// violations, see isUniqueViolation in forwardingRepository.go.
const pqUniqueViolationClass = "23"
