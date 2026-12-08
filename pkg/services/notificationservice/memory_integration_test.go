// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/greenbone/opensight-notification-service/pkg/repository/forwardingrepository"
	"github.com/greenbone/opensight-notification-service/pkg/repository/notificationrepository"
	"github.com/stretchr/testify/require"
)

// seedBacklog inserts count pending forward tasks for the given notification,
// all scheduled in the future so the worker does not send them.
func seedBacklog(
	ctx context.Context,
	repo forwardingrepository.ForwardingRepository,
	notificationID string,
	count int,
) error {
	tasks := make([]forwarding.ForwardTask, 0, count)
	for i := range count {
		tasks = append(tasks, forwarding.ForwardTask{
			NotificationID: notificationID,
			Channel: models.ChannelReference{
				ID:   notificationID,
				Name: fmt.Sprintf("channel-%d", i%50),
				Type: models.ChannelTypeTeams,
			},
			Recipient:     fmt.Sprintf("recipient-%d@example.com", i),
			Attempt:       i % 10,
			NextExecution: time.Now().Add(time.Hour),
		})
	}
	return repo.CreateForwardTasks(ctx, tasks, count+100)
}

// TestService_MemoryBounded_UnderBacklog verifies that a large backlog of
// pending forward tasks lives in the database rather than in process memory:
// the resident heap must not grow proportionally to the backlog size. This
// supports the requirement of at most 64MB additional memory under 500
// pending tasks (the worker only ever holds workerBatchSize rows at a time).
func TestService_MemoryBounded_UnderBacklog(t *testing.T) {
	if testing.Short() {
		t.Skip("memory test skipped in short mode")
	}

	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	forwardingRepo, err := forwardingrepository.NewForwardingRepository(db)
	require.NoError(t, err)
	ctx := context.Background()

	// baseline: a fully wired, idle service. The webhook always fails, but the
	// seeded tasks are future-dated so no delivery is actually attempted.
	ready := make(chan struct{})
	service := newNotificationService(
		notificationRepo, forwardingRepo, &fakeRuleService{}, newFakeChannelService(),
		nil, nil, &fakeWebhookService{failFirst: 1_000_000}, 100000, ready,
	)
	service.pollInterval = 50 * time.Millisecond
	t.Cleanup(service.cancelForwardRetriesWorker)
	close(ready)

	measureHeap := func() uint64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc
	}

	// let the service settle and measure the idle baseline
	time.Sleep(100 * time.Millisecond)
	baseline := measureHeap()

	owner, err := notificationRepo.CreateNotification(ctx, models.Notification{
		Origin: "mem", OriginClass: "vi/mem", Timestamp: "2026-01-01T00:00:00Z",
		Title: "backlog", Detail: "detail", Level: notifications.LevelInfo,
	})
	require.NoError(t, err)

	const backlog = 500
	require.NoError(t, seedBacklog(ctx, forwardingRepo, owner.Id, backlog))

	count, err := forwardingRepo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	require.Equal(t, backlog, count)

	// let worker claims settle; all tasks are future-dated so none are sent
	time.Sleep(150 * time.Millisecond)
	underLoad := measureHeap()

	growth := int64(underLoad) - int64(baseline)
	t.Logf("heap baseline=%dKB under-backlog=%dKB growth=%dKB",
		baseline/1024, underLoad/1024, growth/1024)

	// 64MB headroom; a backlog held entirely in Go heap would far exceed this
	require.Less(t, growth, int64(64*1024*1024),
		"resident memory growth under a 500-task backlog must stay below 64MB")
}
