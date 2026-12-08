// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwardingrepository

import (
	"context"
	"testing"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/greenbone/opensight-notification-service/pkg/repository/notificationrepository"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func seedNotification(t *testing.T, repo notificationrepository.NotificationRepository) models.Notification {
	t.Helper()
	created, err := repo.CreateNotification(context.Background(), models.Notification{
		Origin:      "test",
		OriginClass: "vi/test",
		Timestamp:   "2026-01-01T00:00:00Z",
		Title:       "Test Notification",
		Detail:      "detail",
		Level:       "info",
	})
	require.NoError(t, err)
	return created
}

func TestForwardingRepository_RuleTaskLifecycle(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	repo, err := NewForwardingRepository(db)
	require.NoError(t, err)

	notification := seedNotification(t, notificationRepo)
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, repo.CreateRuleProcessingTask(ctx, notification.Id, now))

	// duplicate rule task for the same notification is rejected
	require.ErrorIs(t, repo.CreateRuleProcessingTask(ctx, notification.Id, now), forwarding.ErrDuplicateRuleTask)

	// a future-dated task is not claimable yet
	future := now.Add(time.Hour)
	other := seedNotification(t, notificationRepo)
	require.NoError(t, repo.CreateRuleProcessingTask(ctx, other.Id, future))

	claimed, err := repo.ClaimDueRuleProcessingTasks(ctx, now, time.Minute, 100)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Equal(t, notification.Id, claimed[0].NotificationID)
	require.NotNil(t, claimed[0].ClaimedUntil)

	// the claimed row cannot be claimed again immediately
	again, err := repo.ClaimDueRuleProcessingTasks(ctx, now, time.Minute, 100)
	require.NoError(t, err)
	assert.Empty(t, again)

	// reschedule unclaims and retries later
	require.NoError(t, repo.RescheduleRuleProcessingTask(ctx, claimed[0].ID, 1, now.Add(2*time.Hour)))
	stillNone, err := repo.ClaimDueRuleProcessingTasks(ctx, now, time.Minute, 100)
	require.NoError(t, err)
	assert.Empty(t, stillNone)

	// release makes it claimable regardless of next_execution once the date is due
	require.NoError(t, repo.ReleaseRuleProcessingTask(ctx, claimed[0].ID))
	// it is still future dated, so not due
	noneYet, err := repo.ClaimDueRuleProcessingTasks(ctx, now, time.Minute, 100)
	require.NoError(t, err)
	assert.Empty(t, noneYet)

	// after completion the row is deleted, keeping the table bounded
	require.NoError(t, repo.DeleteRuleProcessingTask(ctx, claimed[0].ID))
	// deleting an already absent row is idempotent
	require.NoError(t, repo.DeleteRuleProcessingTask(ctx, claimed[0].ID))
}

func TestForwardingRepository_ForwardTaskLifecycleAndCapacity(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	repo, err := NewForwardingRepository(db)
	require.NoError(t, err)

	notification := seedNotification(t, notificationRepo)
	ctx := context.Background()
	now := time.Now()

	channel := models.ChannelReference{ID: notification.Id /* reuse a valid uuid */, Name: "Channel", Type: models.ChannelTypeTeams}

	tasks := []forwarding.ForwardTask{
		{NotificationID: notification.Id, Channel: channel, Recipient: "a@example.com", NextExecution: now},
		{NotificationID: notification.Id, Channel: channel, Recipient: "b@example.com", NextExecution: now},
	}
	require.NoError(t, repo.CreateForwardTasks(ctx, tasks, 10))

	// capacity is enforced: only room for none more
	extra := []forwarding.ForwardTask{{
		NotificationID: notification.Id,
		Channel:        channel,
		Recipient:      "c@example.com",
		NextExecution:  now,
	}}
	require.ErrorIs(t, repo.CreateForwardTasks(ctx, extra, 2), forwarding.ErrForwardQueueFull)

	count, err := repo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, count)

	// duplicate target is rejected, guaranteeing at-most-once delivery
	dup := []forwarding.ForwardTask{{
		NotificationID: notification.Id,
		Channel:        channel,
		Recipient:      "a@example.com",
		NextExecution:  now,
	}}
	require.ErrorIs(t, repo.CreateForwardTasks(ctx, dup, 10), forwarding.ErrDuplicateForwardTask)

	// claim both due tasks
	claimed, err := repo.ClaimDueForwardTasks(ctx, now, time.Minute, 100)
	require.NoError(t, err)
	require.Len(t, claimed, 2)

	// one succeeds and is deleted; the other fails and is rescheduled with backoff
	require.NoError(t, repo.DeleteForwardTask(ctx, claimed[0].ID))
	nextTry := now.Add(time.Minute)
	require.NoError(t, repo.RescheduleForwardTask(ctx, claimed[1].ID, 1, nextTry))

	// no due tasks now: the remaining one waits for its backoff
	due, err := repo.ClaimDueForwardTasks(ctx, now.Add(time.Second), time.Minute, 100)
	require.NoError(t, err)
	assert.Empty(t, due)

	// once the backoff elapsed it becomes claimable again with preserved attempt
	dueLater, err := repo.ClaimDueForwardTasks(ctx, nextTry.Add(time.Second), time.Minute, 100)
	require.NoError(t, err)
	require.Len(t, dueLater, 1)
	assert.Equal(t, 1, dueLater[0].Attempt)
	assert.Equal(t, claimed[1].ID, dueLater[0].ID)

	// finished tasks are removed so the table cannot grow without bound
	require.NoError(t, repo.DeleteForwardTask(ctx, dueLater[0].ID))
	count, err = repo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	assert.Equal(t, 0, count)
}

func TestForwardingRepository_ClaimExpiryRecoversStuckTasks(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	repo, err := NewForwardingRepository(db)
	require.NoError(t, err)

	notification := seedNotification(t, notificationRepo)
	ctx := context.Background()
	start := time.Now()

	task := forwarding.ForwardTask{
		NotificationID: notification.Id,
		Channel:        models.ChannelReference{ID: notification.Id, Name: "Channel", Type: models.ChannelTypeMattermost},
		NextExecution:  start,
	}
	require.NoError(t, repo.CreateForwardTasks(ctx, []forwarding.ForwardTask{task}, 10))

	// claim with a short lease, simulating a worker that then crashes
	first, err := repo.ClaimDueForwardTasks(ctx, start, time.Minute, 100)
	require.NoError(t, err)
	require.Len(t, first, 1)

	// immediately after claiming it is locked
	locked, err := repo.ClaimDueForwardTasks(ctx, start.Add(time.Second), time.Minute, 100)
	require.NoError(t, err)
	assert.Empty(t, locked)

	// after the lease expires another worker can claim it: no work is ever stuck
	recovered, err := repo.ClaimDueForwardTasks(ctx, start.Add(2*time.Minute), time.Minute, 100)
	require.NoError(t, err)
	require.Len(t, recovered, 1)
	assert.Equal(t, first[0].ID, recovered[0].ID)
}

func TestForwardingRepository_GetNotificationByID(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("database integration test skipped in short mode")
	}
	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	repo, err := NewForwardingRepository(db)
	require.NoError(t, err)

	notification := seedNotification(t, notificationRepo)

	loaded, err := repo.GetNotificationByID(context.Background(), notification.Id)
	require.NoError(t, err)
	assert.Equal(t, notification, loaded)

	_, err = repo.GetNotificationByID(context.Background(), "00000000-0000-0000-0000-000000000000")
	require.Error(t, err)
}
