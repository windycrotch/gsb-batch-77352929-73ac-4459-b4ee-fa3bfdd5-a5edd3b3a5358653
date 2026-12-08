// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-golang-libraries/pkg/query/paging"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/greenbone/opensight-notification-service/pkg/repository/forwardingrepository"
	"github.com/greenbone/opensight-notification-service/pkg/repository/notificationrepository"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func listAllSelector() query.ResultSelector {
	return query.ResultSelector{Paging: &paging.Request{PageSize: 1000}}
}

// newDBBackedService wires the real repositories to the service with
// goroutine-safe fake senders. Returns the service, its task repository and a
// channel that can be closed to release the workers.
func newDBBackedService(
	t *testing.T,
	teams *fakeWebhookService,
) (NotificationService, forwardingrepository.ForwardingRepository, notificationrepository.NotificationRepository) {
	t.Helper()
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	forwardingRepo, err := forwardingrepository.NewForwardingRepository(db)
	require.NoError(t, err)

	ready := make(chan struct{})
	close(ready)
	service := newNotificationService(
		notificationRepo, forwardingRepo,
		&fakeRuleService{},
		newFakeChannelService(),
		nil,
		nil,
		teams,
		1000,
		ready,
	)
	return service, forwardingRepo, notificationRepo
}

// TestService_Restart_ResumesPendingTasks proves the core durability
// requirement: a forward task persisted by one process instance is picked up
// and completed by a later instance, and each target is delivered at most once.
func TestService_Restart_ResumesPendingTasks(t *testing.T) {
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	forwardingRepo, err := forwardingrepository.NewForwardingRepository(db)
	require.NoError(t, err)
	ctx := context.Background()

	notification, err := notificationRepo.CreateNotification(ctx, models.Notification{
		Origin:      "test",
		OriginClass: "vi/test",
		Timestamp:   "2026-01-01T00:00:00Z",
		Title:       "Restart Notification",
		Detail:      "detail",
		Level:       notifications.LevelInfo,
	})
	require.NoError(t, err)

	channel := models.ChannelReference{ID: notification.Id, Name: "Teams", Type: models.ChannelTypeTeams}
	task := forwarding.ForwardTask{
		NotificationID: notification.Id,
		Channel:        channel,
		NextExecution:  time.Now(),
	}
	require.NoError(t, forwardingRepo.CreateForwardTasks(ctx, []forwarding.ForwardTask{task}, 1000))

	channelRow := models.NotificationChannel{
		Id: channel.ID, ChannelType: models.ChannelTypeTeams,
		ChannelName: channel.Name, WebhookUrl: newString("https://teams.example.com"),
	}

	// instance 1: sender always fails, so the task stays pending with backoff
	failingTeams := &fakeWebhookService{failFirst: 100}
	failingChannels := newFakeChannelService()
	failingChannels.add(channelRow)
	ready1 := make(chan struct{})
	svc1 := newNotificationService(
		notificationRepo, forwardingRepo, &fakeRuleService{}, failingChannels,
		nil, nil, failingTeams, 1000, ready1,
	)
	svc1.forwardBackoffBase = 10 * time.Millisecond
	svc1.pollInterval = 5 * time.Millisecond
	// short lease so the row becomes reclaimable quickly in this accelerated
	// test; production uses the multi-minute workerClaimDuration
	svc1.claimDuration = 50 * time.Millisecond
	close(ready1)

	require.Eventually(t, func() bool { return failingTeams.sends.Load() >= 1 }, 2*time.Second, 5*time.Millisecond)
	// "restart": shut the first instance down while the task remains durable
	require.NoError(t, svc1.Shutdown(ctx))

	unfinished, err := forwardingRepo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, unfinished, "the failed task must survive the restart in the database")

	// instance 2 starts against the same database and completes the delivery
	succeedingTeams := &fakeWebhookService{}
	succeedingChannels := newFakeChannelService()
	succeedingChannels.add(channelRow)
	ready2 := make(chan struct{})
	svc2 := newNotificationService(
		notificationRepo, forwardingRepo, &fakeRuleService{}, succeedingChannels,
		nil, nil, succeedingTeams, 1000, ready2,
	)
	svc2.pollInterval = 5 * time.Millisecond
	svc2.claimDuration = 50 * time.Millisecond
	close(ready2)
	t.Cleanup(svc2.cancelForwardRetriesWorker)

	require.Eventually(t, func() bool {
		count, countErr := forwardingRepo.CountUnfinishedForwardTasks(ctx)
		return countErr == nil && count == 0
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, int32(1), succeedingTeams.sends.Load(), "the restarted instance delivers exactly once")
}

// TestService_BackoffRespectedAfterRestart verifies a task whose backoff has
// not elapsed is not sent immediately when a new instance starts.
func TestService_BackoffRespectedAfterRestart(t *testing.T) {
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	service, forwardingRepo, notificationRepo := newDBBackedService(t, &fakeWebhookService{})
	t.Cleanup(service.(*notificationService).cancelForwardRetriesWorker)
	ctx := context.Background()

	notification, err := notificationRepo.CreateNotification(ctx, models.Notification{
		Origin: "test", OriginClass: "vi/test", Timestamp: "2026-01-01T00:00:00Z",
		Title: "Future Task", Detail: "detail", Level: notifications.LevelInfo,
	})
	require.NoError(t, err)

	task := forwarding.ForwardTask{
		NotificationID: notification.Id,
		Channel:        models.ChannelReference{ID: notification.Id, Name: "Teams", Type: models.ChannelTypeTeams},
		Attempt:        2,
		NextExecution:  time.Now().Add(time.Hour), // backoff still pending
	}
	require.NoError(t, forwardingRepo.CreateForwardTasks(ctx, []forwarding.ForwardTask{task}, 1000))

	// give the worker time to poll; nothing due means the row must remain
	time.Sleep(200 * time.Millisecond)
	count, err := forwardingRepo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)

	// move next_execution into the past to simulate the backoff elapsing, then
	// confirm processing resumes with the preserved attempt count
	claimed, err := forwardingRepo.ClaimDueForwardTasks(ctx, time.Now().Add(2*time.Hour), time.Minute, 10)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Equal(t, 2, claimed[0].Attempt, "the retry rhythm is preserved across restarts")
}

// TestService_PersistentFailure_CreatesUserVisibleNotification exercises the
// full path from a stored notification through rule processing to an
// exhausted forward task and the resulting failure notification, all against
// real Postgres.
func TestService_PersistentFailure_CreatesUserVisibleNotification(t *testing.T) {
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	forwardingRepo, err := forwardingrepository.NewForwardingRepository(db)
	require.NoError(t, err)
	ctx := context.Background()

	channelID := "11111111-1111-1111-1111-111111111111"
	teamsChannel := models.NotificationChannel{
		Id: channelID, ChannelType: models.ChannelTypeTeams,
		ChannelName: "Broken Teams", WebhookUrl: newString("https://broken.example.com"),
	}
	channelService := newFakeChannelService()
	channelService.add(teamsChannel)

	// every send fails; keep the backoff short
	teams := &fakeWebhookService{failFirst: 100}
	ready := make(chan struct{})
	service := newNotificationService(
		notificationRepo, forwardingRepo,
		&fakeRuleService{actions: []models.Action{{
			Channel: models.ChannelReference{ID: channelID, Name: teamsChannel.ChannelName, Type: models.ChannelTypeTeams},
		}}},
		channelService,
		nil, nil, teams, 1000, ready,
	)
	service.pollInterval = 5 * time.Millisecond
	service.ruleBackoffBase = 5 * time.Millisecond
	service.forwardBackoffBase = 5 * time.Millisecond
	service.maxRetries = 2
	t.Cleanup(service.cancelForwardRetriesWorker)
	close(ready)

	original, err := service.CreateNotification(ctx, models.Notification{
		Origin: "test", OriginClass: "vi/test", Timestamp: "2026-01-01T00:00:00Z",
		Title: "Will Fail", Detail: "detail", Level: notifications.LevelWarning,
	})
	require.NoError(t, err)

	// wait until the forward task is gone (exhausted) and a failure notification exists
	require.Eventually(t, func() bool {
		forwardCount, _ := forwardingRepo.CountUnfinishedForwardTasks(ctx)
		if forwardCount != 0 {
			return false
		}
		list, _, listErr := notificationRepo.ListNotifications(ctx, listAllSelector())
		if listErr != nil {
			return false
		}
		return len(list) == 2
	}, 5*time.Second, 10*time.Millisecond)

	list, _, err := notificationRepo.ListNotifications(ctx, listAllSelector())
	require.NoError(t, err)
	var failure models.Notification
	for _, n := range list {
		if n.Id != original.Id {
			failure = n
		}
	}
	assert.Equal(t, notifications.LevelError, failure.Level)
	assert.Equal(t, models.OriginClassSystem, failure.OriginClass,
		"failure notifications must be marked so they never trigger rule forwarding")
	assert.Contains(t, failure.Title, "Failed to forward notification")
	assert.Equal(t, int32(service.maxRetries+1), teams.sends.Load())
}
