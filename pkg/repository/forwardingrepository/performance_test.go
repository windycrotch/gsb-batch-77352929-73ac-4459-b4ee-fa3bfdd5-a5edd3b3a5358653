// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package forwardingrepository

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/notifications"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/models/forwarding"
	"github.com/greenbone/opensight-notification-service/pkg/pgtesting"
	"github.com/greenbone/opensight-notification-service/pkg/repository/notificationrepository"
	"github.com/stretchr/testify/require"
)

// TestForwardingRepository_Performance_CreateNotificationP95 measures the
// notification creation endpoint's persistence path (notification + rule task
// in one transaction) while the forward task table already holds the 500
// pending tasks from the stated load scenario.
func TestForwardingRepository_Performance_CreateNotificationP95(t *testing.T) {
	if testing.Short() {
		t.Skip("performance test skipped in short mode")
	}

	db := pgtesting.NewDB(t)
	notificationRepo, err := notificationrepository.NewNotificationRepository(db)
	require.NoError(t, err)
	forwardingRepo, err := NewForwardingRepository(db)
	require.NoError(t, err)
	ctx := context.Background()

	// seed a notification that owns the backlog of pending forward tasks
	owner, err := notificationRepo.CreateNotification(ctx, models.Notification{
		Origin: "test", OriginClass: "vi/test", Timestamp: "2026-01-01T00:00:00Z",
		Title: "backlog owner", Detail: "detail", Level: notifications.LevelInfo,
	})
	require.NoError(t, err)

	// pre-fill 500 pending forward tasks, spread across channels/recipients so
	// the unique index is exercised as well
	backlog := make([]forwarding.ForwardTask, 0, 500)
	for i := range 500 {
		backlog = append(backlog, forwarding.ForwardTask{
			NotificationID: owner.Id,
			Channel: models.ChannelReference{
				ID:   owner.Id,
				Name: fmt.Sprintf("channel-%d", i%50),
				Type: models.ChannelTypeTeams,
			},
			Recipient:     fmt.Sprintf("recipient-%d@example.com", i),
			Attempt:       i % 10,
			NextExecution: time.Now().Add(time.Hour), // all pending, none due
		})
	}
	require.NoError(t, forwardingRepo.CreateForwardTasks(ctx, backlog, 100000))

	count, err := forwardingRepo.CountUnfinishedForwardTasks(ctx)
	require.NoError(t, err)
	require.Equal(t, 500, count)

	// measure the request path: a notification plus its rule task in one tx
	const requests = 500
	durations := make([]time.Duration, 0, requests)
	for range requests {
		start := time.Now()
		_, err := notificationRepo.CreateNotificationWithRuleTask(ctx, models.Notification{
			Origin: "perf", OriginClass: "vi/perf", Timestamp: "2026-01-01T00:00:00Z",
			Title: "perf notification", Detail: "detail", Level: notifications.LevelInfo,
		}, time.Now())
		elapsed := time.Since(start)
		require.NoError(t, err)
		durations = append(durations, elapsed)
	}

	var sum time.Duration
	var max time.Duration
	for _, d := range durations {
		sum += d
		if d > max {
			max = d
		}
	}
	// simple percentile over an unsorted slice is unnecessary for p95 bound:
	// sort first
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(len(durations))*0.95)]
	avg := sum / time.Duration(len(durations))

	t.Logf("CreateNotificationWithRuleTask under 500 pending tasks: avg=%s p95=%s max=%s", avg, p95, max)
	require.Less(t, p95, 200*time.Millisecond, "P95 must stay below 200ms")
}
