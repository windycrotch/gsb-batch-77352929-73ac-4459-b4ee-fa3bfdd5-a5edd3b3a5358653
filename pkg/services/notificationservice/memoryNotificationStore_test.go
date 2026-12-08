// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
)

var (
	errInjectedStoreFailure      = errors.New("injected store failure")
	errStoreNotificationNotFound = errors.New("notification not found in memory store")
)

// memoryNotificationStore is an in-memory NotificationStore for unit tests.
// It shares its lock and state with the paired memoryTaskStore so that
// CreateNotificationWithRuleTask is atomic, mirroring the database transaction.
type memoryNotificationStore struct {
	state      *sharedState
	failCreate bool
}

func newMemoryNotificationStore(taskStore *memoryTaskStore) *memoryNotificationStore {
	return &memoryNotificationStore{state: taskStore.state}
}

func (s *memoryNotificationStore) ListNotifications(
	_ context.Context, _ query.ResultSelector,
) ([]models.Notification, uint64, error) {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()
	result := make([]models.Notification, 0, len(s.state.notifications))
	for _, n := range s.state.notifications {
		result = append(result, n)
	}
	return result, uint64(len(result)), nil
}

func (s *memoryNotificationStore) CreateNotification(
	_ context.Context, notification models.Notification,
) (models.Notification, error) {
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.failCreate {
		return models.Notification{}, errInjectedStoreFailure
	}
	s.state.idCounter++
	notification.Id = s.notificationIDLocked()
	s.state.notifications[notification.Id] = notification
	return notification, nil
}

func (s *memoryNotificationStore) CreateNotificationWithRuleTask(
	_ context.Context, notification models.Notification, nextExecution time.Time,
) (models.Notification, error) {
	// one lock for notification + rule task, mirroring atomicity of the
	// database transaction
	s.state.mu.Lock()
	defer s.state.mu.Unlock()
	if s.failCreate {
		return models.Notification{}, errInjectedStoreFailure
	}
	s.state.idCounter++
	notification.Id = s.notificationIDLocked()
	s.state.notifications[notification.Id] = notification

	taskID := "rule-task-" + strconv.Itoa(s.state.idCounter)
	s.state.ruleTasks[taskID] = &forwarding.RuleProcessingTask{
		ID:             taskID,
		NotificationID: notification.Id,
		NextExecution:  nextExecution,
	}
	return notification, nil
}

// notificationIDLocked must be called while holding state.mu.
func (s *memoryNotificationStore) notificationIDLocked() string {
	return "memory-notification-" + strconv.Itoa(s.state.idCounter)
}

// failureNotifications returns all stored notifications marked as system
// failure notifications.
func (s *memoryNotificationStore) failureNotifications() []models.Notification {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()
	var result []models.Notification
	for _, n := range s.state.notifications {
		if n.OriginClass == models.OriginClassSystem {
			result = append(result, n)
		}
	}
	return result
}

func (s *memoryNotificationStore) count() int {
	s.state.mu.RLock()
	defer s.state.mu.RUnlock()
	return len(s.state.notifications)
}
