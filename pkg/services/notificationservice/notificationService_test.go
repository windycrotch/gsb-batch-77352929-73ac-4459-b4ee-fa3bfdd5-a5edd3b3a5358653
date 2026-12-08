// SPDX-FileCopyrightText: 2024 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testNotification() models.Notification {
	return models.Notification{
		Origin:      "Test Origin",
		OriginClass: "/serviceID/origin1",
		Timestamp:   "2024-01-01T00:00:00Z",
		Title:       "Test Notification",
		Detail:      "This is a test notification",
		Level:       notifications.LevelInfo,
	}
}

func testService(
	t *testing.T,
	queueCapacity int,
) (*notificationService, *memoryNotificationStore, *memoryTaskStore) {
	t.Helper()
	taskStore := newMemoryTaskStore()
	notificationStore := newMemoryNotificationStore(taskStore)

	ready := make(chan struct{})
	service := newNotificationService(
		notificationStore,
		taskStore,
		nil, // replaced per test via the service fields where needed
		nil,
		nil,
		nil,
		nil,
		queueCapacity,
		ready,
	)
	t.Cleanup(service.cancelForwardRetriesWorker)

	// keep retry scenarios fast while still exercising the real backoff logic
	service.pollInterval = 5 * time.Millisecond
	service.ruleBackoffBase = 5 * time.Millisecond
	service.forwardBackoffBase = 5 * time.Millisecond
	service.claimDuration = time.Hour
	service.maxRetries = 3
	return service, notificationStore, taskStore
}

// markReady releases the workers of a service created by testService. It must
// be called after all collaborator fakes have been installed.
func markReady(service *notificationService) {
	close(service.ready)
}

func newString(value string) *string {
	return &value
}

func Test_NotificationService_CreateNotification_PersistsRuleTask(t *testing.T) {
	notification := testNotification()
	service, store, taskStore := testService(t, 0)
	service.ruleService = &fakeRuleService{}
	markReady(service)

	created, err := service.CreateNotification(context.Background(), notification)
	require.NoError(t, err)
	require.NotEmpty(t, created.Id)

	require.Eventually(t, func() bool { return taskStore.ruleTaskCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, store.count())
}

func Test_NotificationService_CreateNotification_StoreFailure(t *testing.T) {
	notification := testNotification()
	service, store, taskStore := testService(t, 0)
	store.failCreate = true

	_, err := service.CreateNotification(context.Background(), notification)
	require.Error(t, err)

	// nothing must be persisted on failure
	require.Equal(t, 0, store.count())
	require.Equal(t, 0, taskStore.ruleTaskCount())
	require.Equal(t, 0, taskStore.forwardTaskCount())
}

func Test_NotificationService_Forwarding_AllChannelTypes(t *testing.T) {
	// Verifies that notifications can be forwarded to all channel types and
	// that a failure of one target does not block the others.
	notification := testNotification()
	service, _, taskStore := testService(t, 0)

	mattermostChannel := models.NotificationChannel{
		Id: "mattermost-channel-id", ChannelType: models.ChannelTypeMattermost,
		ChannelName: "Mattermost Channel", WebhookUrl: newString("https://mattermost.example.com/webhook"),
	}
	teamsChannel := models.NotificationChannel{
		Id: "teams-channel-id", ChannelType: models.ChannelTypeTeams,
		ChannelName: "Teams Channel", WebhookUrl: newString("https://teams.example.com/webhook"),
	}
	mailChannel := models.NotificationChannel{
		Id: "mail-channel-id", ChannelType: models.ChannelTypeMail, ChannelName: "Mail Channel",
	}

	service.ruleService = &fakeRuleService{actions: []models.Action{
		{Channel: models.ChannelReference{ID: mattermostChannel.Id, Type: mattermostChannel.ChannelType}},
		{Channel: models.ChannelReference{ID: teamsChannel.Id, Type: teamsChannel.ChannelType}},
		{Channel: models.ChannelReference{ID: mailChannel.Id, Type: mailChannel.ChannelType}, Recipient: "a@example.com"},
	}}

	channelService := newFakeChannelService()
	channelService.add(mattermostChannel)
	channelService.add(teamsChannel)
	channelService.add(mailChannel)
	service.channelService = channelService

	mattermostService := &fakeWebhookService{}
	service.mattermost = mattermostService

	// teams fails the first attempt and succeeds on the retry
	teamsService := &fakeWebhookService{failFirst: 1}
	service.teams = teamsService

	mailService := &fakeMailService{}
	service.mailService = mailService
	markReady(service)

	_, err := service.CreateNotification(context.Background(), notification)
	require.NoError(t, err)

	// eventually all tasks are delivered and both task tables are empty
	require.Eventually(t, func() bool {
		return taskStore.forwardTaskCount() == 0 && taskStore.ruleTaskCount() == 0
	}, 2*time.Second, 10*time.Millisecond)
	// three initial channel resolutions plus one re-resolution for the retried teams task
	assert.Equal(t, int32(4), channelService.fetches.Load(), "every delivery attempt resolves its target channel")
	assert.Equal(t, int32(1), mattermostService.sends.Load())
	assert.Equal(t, int32(2), teamsService.sends.Load(), "teams must be retried after the initial failure")
	assert.Equal(t, int32(1), mailService.sends.Load())
	assert.Equal(t, []string{"a@example.com"}, mailService.recipientList())
}

func Test_NotificationService_RetriesExhausted_CreatesFailureNotification(t *testing.T) {
	notification := testNotification()
	service, store, taskStore := testService(t, 0)

	teamsChannel := models.NotificationChannel{
		Id: "teams-channel-id", ChannelType: models.ChannelTypeTeams,
		ChannelName: "Teams Channel", WebhookUrl: newString("https://teams.example.com/webhook"),
	}
	service.ruleService = &fakeRuleService{actions: []models.Action{{
		Channel: models.ChannelReference{ID: teamsChannel.Id, Name: teamsChannel.ChannelName, Type: teamsChannel.ChannelType},
	}}}

	channelService := newFakeChannelService()
	channelService.add(teamsChannel)
	service.channelService = channelService

	// every send fails
	teamsService := &fakeWebhookService{failFirst: int32(service.maxRetries + 1)}
	service.teams = teamsService
	markReady(service)

	_, err := service.CreateNotification(context.Background(), notification)
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		return taskStore.forwardTaskCount() == 0 && len(store.failureNotifications()) == 1
	}, 2*time.Second, 10*time.Millisecond)

	// initial attempt + maxRetries further attempts
	assert.Equal(t, int32(service.maxRetries+1), teamsService.sends.Load())

	failure := store.failureNotifications()[0]
	assert.Equal(t, "Failed to forward notification \"Test Notification\"", failure.Title)
	assert.Equal(t, notifications.LevelError, failure.Level)
	assert.Equal(t, models.OriginClassSystem, failure.OriginClass, "failure notification must not trigger rules")
}

func Test_NotificationService_QueueFull_CreatesFailureNotification(t *testing.T) {
	notification := testNotification()
	const capacity = 2
	service, store, taskStore := testService(t, capacity)

	teamsChannel := models.NotificationChannel{
		Id: "teams-channel-id", ChannelType: models.ChannelTypeTeams,
		ChannelName: "Teams Channel", WebhookUrl: newString("https://teams.example.com/webhook"),
	}
	actions := make([]models.Action, capacity+1)
	for i := range actions {
		actions[i] = models.Action{
			Channel: models.ChannelReference{
				ID:   teamsChannel.Id,
				Type: teamsChannel.ChannelType,
			},
			Recipient: "recipient-" + string(rune('a'+i)),
		}
	}
	service.ruleService = &fakeRuleService{actions: actions}
	markReady(service)

	// no channel/send collaborators: the tasks must be rejected before any send
	_, err := service.CreateNotification(context.Background(), notification)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return len(store.failureNotifications()) == 1 }, 2*time.Second, 10*time.Millisecond)
	assert.Equal(t, 0, taskStore.forwardTaskCount(), "rejected tasks must not remain in the table")
	assert.Equal(t, 0, taskStore.ruleTaskCount(), "the rule task reaches its terminal state")
}

func Test_NotificationService_DuplicateTarget_AtMostOnce(t *testing.T) {
	service, _, taskStore := testService(t, 0)

	channel := models.ChannelReference{ID: "channel-id", Name: "Channel", Type: models.ChannelTypeTeams}

	// simulate two rule evaluations targeting the same notification/channel
	tasks := []forwarding.ForwardTask{{
		NotificationID: "notification-1",
		Channel:        channel,
		NextExecution:  time.Now(),
	}}
	require.NoError(t, taskStore.CreateForwardTasks(context.Background(), tasks, service.queueCapacity))
	err := taskStore.CreateForwardTasks(context.Background(), tasks, service.queueCapacity)
	require.ErrorIs(t, err, forwarding.ErrDuplicateForwardTask)

	// the service must skip duplicates and finish without an extra task
	require.NoError(t, service.enqueueForwardTasks(
		context.Background(),
		models.Notification{Id: "notification-1"},
		[]models.Action{{Channel: channel}},
	))
	assert.Equal(t, 1, taskStore.forwardTaskCount())
}

func Test_NotificationService_BackoffSchedule_Preserved(t *testing.T) {
	taskStore := newMemoryTaskStore()
	store := newMemoryNotificationStore(taskStore)

	// a task that was scheduled for the future, as it would be after a restart
	future := time.Now().Add(time.Hour)
	taskStore.seedForwardTask(&forwarding.ForwardTask{
		ID:             "stuck-task",
		NotificationID: "notification-1",
		Channel:        models.ChannelReference{ID: "c", Type: models.ChannelTypeTeams},
		Attempt:        3,
		NextExecution:  future,
	})

	service := NewNotificationService(store, taskStore, nil, nil, nil, nil, nil, 0).(*notificationService)
	t.Cleanup(service.cancelForwardRetriesWorker)

	// an immediate poll must not pick up a task whose backoff has not elapsed
	claimed, err := taskStore.ClaimDueForwardTasks(context.Background(), time.Now(), workerClaimDuration, workerBatchSize)
	require.NoError(t, err)
	assert.Empty(t, claimed)
	assert.Equal(t, 1, taskStore.forwardTaskCount())
}

func Test_NotificationService_RuleProcessingRetried_OnFailure(t *testing.T) {
	notification := testNotification()
	service, store, taskStore := testService(t, 0)

	// rule evaluation fails once, then succeeds without actions
	ruleService := &fakeRuleService{failFirst: 1}
	service.ruleService = ruleService
	markReady(service)

	_, err := service.CreateNotification(context.Background(), notification)
	require.NoError(t, err)

	require.Eventually(t, func() bool { return taskStore.ruleTaskCount() == 0 }, 2*time.Second, 10*time.Millisecond)
	assert.Empty(t, store.failureNotifications(), "recovered rule processing must not produce a failure notification")
	assert.GreaterOrEqual(t, ruleService.calls.Load(), int32(2))
}

// Test_NotificationService_WorkersStopCleanly verifies the graceful shutdown
// contract used by the process signal handler.
func Test_NotificationService_WorkersStopCleanly(t *testing.T) {
	taskStore := newMemoryTaskStore()
	store := newMemoryNotificationStore(taskStore)
	service := NewNotificationService(store, taskStore, nil, nil, nil, nil, nil, 0).(*notificationService)

	done := make(chan struct{})
	go func() {
		service.cancelForwardRetriesWorker()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not stop within timeout")
	}
}

// Test_NotificationService_ConcurrentCreate is a concurrency smoke test for
// the persistence path under parallel load.
func Test_NotificationService_ConcurrentCreate(t *testing.T) {
	notification := testNotification()
	service, store, taskStore := testService(t, 0)
	service.ruleService = &fakeRuleService{}
	markReady(service)

	const count = 20
	var wg sync.WaitGroup
	for range count {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := service.CreateNotification(context.Background(), notification)
			assert.NoError(t, err)
		}()
	}
	wg.Wait()

	require.Eventually(t, func() bool {
		return taskStore.ruleTaskCount() == 0 && store.count() == count
	}, 2*time.Second, 10*time.Millisecond)
}
