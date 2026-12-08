// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwarding

import "errors"

// ErrForwardQueueFull is returned when the configured capacity of unfinished
// forwarding tasks is exhausted. Callers must turn this into a user-visible
// failure notification instead of silently dropping the work.
var ErrForwardQueueFull = errors.New("forwarding task queue is full")

// ErrDuplicateForwardTask indicates that an unfinished forward task for the
// same notification, channel and recipient already exists. It guarantees that
// a notification is delivered successfully at most once per target.
var ErrDuplicateForwardTask = errors.New("unfinished forward task for this notification and target already exists")

// ErrDuplicateRuleTask indicates that rule evaluation is already pending for
// the given notification.
var ErrDuplicateRuleTask = errors.New("rule processing task for this notification already exists")
