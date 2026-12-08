// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
)

// memoryTaskStore is an in-memory implementation of TaskStore used by the
// service unit tests. It mirrors the persistence semantics of the database
// implementation (claims, reschedules, capacity and duplicate handling) so
// the worker logic can be tested deterministically without Postgres.
//
// All state lives behind a single RWMutex (shared with memoryNotificationStore
// via sharedState), which also serializes the transactional
// "create notification + rule task" path exactly like a database transaction.
type memoryTaskStore struct {
	state *sharedState
}

// sharedState holds every mutable piece of the in-memory stores behind one
// lock, so the test doubles cannot deadlock or race against each other.
type sharedState struct {
	mu            sync.RWMutex
	ruleTasks     map[string]*forwarding.RuleProcessingTask
	forwardTasks  map[string]*forwarding.ForwardTask
	notifications map[string]models.Notification
	idCounter     int
}

func newSharedState() *sharedState {
	return &sharedState{
		ruleTasks:     make(map[string]*forwarding.RuleProcessingTask),
		forwardTasks:  make(map[string]*forwarding.ForwardTask),
		notifications: make(map[string]models.Notification),
	}
}

func newMemoryTaskStore() *memoryTaskStore {
	return &memoryTaskStore{state: newSharedState()}
}

func (m *memoryTaskStore) nextID(prefix string) string {
	m.state.idCounter++
	return prefix + "-" + strconv.Itoa(m.state.idCounter)
}

func (m *memoryTaskStore) addNotification(n models.Notification) {
	m.state.notifications[n.Id] = n
}

func (m *memoryTaskStore) ClaimDueRuleProcessingTasks(
	_ context.Context, now time.Time, claimDuration time.Duration, limit int,
) ([]forwarding.RuleProcessingTask, error) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()

	var result []forwarding.RuleProcessingTask
	for _, task := range m.state.ruleTasks {
		if len(result) >= limit {
			break
		}
		claimable := task.ClaimedUntil == nil || !task.ClaimedUntil.After(now)
		if claimable && !task.NextExecution.After(now) {
			until := now.Add(claimDuration)
			task.ClaimedUntil = &until
			result = append(result, *task)
		}
	}
	return result, nil
}

func (m *memoryTaskStore) RescheduleRuleProcessingTask(
	_ context.Context, taskID string, attempt int, nextExecution time.Time,
) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	task, ok := m.state.ruleTasks[taskID]
	if !ok {
		return nil
	}
	task.Attempt = attempt
	task.NextExecution = nextExecution
	task.ClaimedUntil = nil
	return nil
}

func (m *memoryTaskStore) DeleteRuleProcessingTask(_ context.Context, taskID string) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	delete(m.state.ruleTasks, taskID)
	return nil
}

func (m *memoryTaskStore) ReleaseRuleProcessingTask(_ context.Context, taskID string) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if task, ok := m.state.ruleTasks[taskID]; ok {
		task.ClaimedUntil = nil
	}
	return nil
}

func (m *memoryTaskStore) CreateForwardTasks(
	_ context.Context, tasks []forwarding.ForwardTask, capacity int,
) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()

	if len(m.state.forwardTasks)+len(tasks) > capacity {
		return forwarding.ErrForwardQueueFull
	}
	for _, task := range tasks {
		for _, existing := range m.state.forwardTasks {
			if existing.NotificationID == task.NotificationID &&
				existing.Channel.ID == task.Channel.ID &&
				existing.Channel.Type == task.Channel.Type &&
				existing.Recipient == task.Recipient {
				return forwarding.ErrDuplicateForwardTask
			}
		}
	}
	for _, task := range tasks {
		stored := task
		stored.ID = m.nextID("forward")
		m.state.forwardTasks[stored.ID] = &stored
	}
	return nil
}

func (m *memoryTaskStore) ClaimDueForwardTasks(
	_ context.Context, now time.Time, claimDuration time.Duration, limit int,
) ([]forwarding.ForwardTask, error) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()

	var result []forwarding.ForwardTask
	for _, task := range m.state.forwardTasks {
		if len(result) >= limit {
			break
		}
		claimable := task.ClaimedUntil == nil || !task.ClaimedUntil.After(now)
		if claimable && !task.NextExecution.After(now) {
			until := now.Add(claimDuration)
			task.ClaimedUntil = &until
			result = append(result, *task)
		}
	}
	return result, nil
}

func (m *memoryTaskStore) RescheduleForwardTask(
	_ context.Context, taskID string, attempt int, nextExecution time.Time,
) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	task, ok := m.state.forwardTasks[taskID]
	if !ok {
		return nil
	}
	task.Attempt = attempt
	task.NextExecution = nextExecution
	task.ClaimedUntil = nil
	return nil
}

func (m *memoryTaskStore) DeleteForwardTask(_ context.Context, taskID string) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	delete(m.state.forwardTasks, taskID)
	return nil
}

func (m *memoryTaskStore) ReleaseForwardTask(_ context.Context, taskID string) error {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if task, ok := m.state.forwardTasks[taskID]; ok {
		task.ClaimedUntil = nil
	}
	return nil
}

func (m *memoryTaskStore) GetNotificationByID(
	_ context.Context, id string,
) (models.Notification, error) {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()
	notification, ok := m.state.notifications[id]
	if !ok {
		return models.Notification{}, errStoreNotificationNotFound
	}
	return notification, nil
}

func (m *memoryTaskStore) forwardTaskCount() int {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()
	return len(m.state.forwardTasks)
}

// seedForwardTask inserts a task directly, used to simulate tasks recovered
// after a restart.
func (m *memoryTaskStore) seedForwardTask(task *forwarding.ForwardTask) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.state.forwardTasks[task.ID] = task
}

func (m *memoryTaskStore) ruleTaskCount() int {
	m.state.mu.RLock()
	defer m.state.mu.RUnlock()
	return len(m.state.ruleTasks)
}
