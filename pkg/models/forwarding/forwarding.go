// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwarding

import (
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// ForwardTask is a persistent, retryable delivery of one notification
// to one target channel (and, for mail, one recipient).
// It is stored in the database, so unfinished tasks survive service restarts.
type ForwardTask struct {
	ID             string
	NotificationID string
	Channel        models.ChannelReference
	Recipient      string
	Attempt        int
	NextExecution  time.Time
	ClaimedUntil   *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// RuleProcessingTask represents the pending evaluation of the alert rules
// of one stored notification. Persisting it guarantees that notifications
// created while the service (or the rule store) is unavailable are still
// processed after recovery instead of vanishing.
type RuleProcessingTask struct {
	ID             string
	NotificationID string
	Attempt        int
	NextExecution  time.Time
	ClaimedUntil   *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
