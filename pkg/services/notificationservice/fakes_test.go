// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// fakeChannelService is a goroutine-safe stand-in for the notification
// channel service. Testify mocks rely on a shared registry that is not safe
// under the service's concurrent worker goroutines, so worker tests use these
// small hand-written fakes instead.
type fakeChannelService struct {
	mu       sync.Mutex
	channels map[string]models.NotificationChannel
	fetches  atomic.Int32
	failWith error
}

func newFakeChannelService() *fakeChannelService {
	return &fakeChannelService{channels: make(map[string]models.NotificationChannel)}
}

func (f *fakeChannelService) add(channel models.NotificationChannel) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.channels[channel.Id] = channel
}

func (f *fakeChannelService) GetNotificationChannelByIdAndType(
	_ context.Context, id string, _ models.ChannelType,
) (models.NotificationChannel, error) {
	f.fetches.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failWith != nil {
		return models.NotificationChannel{}, f.failWith
	}
	channel, ok := f.channels[id]
	if !ok {
		return models.NotificationChannel{}, errStoreNotificationNotFound
	}
	return channel, nil
}

// fakeWebhookService records how often a message was "sent" and fails the
// first failFirst attempts (per instance), then succeeds.
type fakeWebhookService struct {
	sends     atomic.Int32
	failFirst int32
	lastURL   atomic.Value
}

func (f *fakeWebhookService) SendMessage(webhookURL string, _ string) error {
	f.lastURL.Store(webhookURL)
	// fail the first failFirst attempts (counter is 0-based before increment)
	if f.sends.Add(1)-1 < f.failFirst {
		return errInjectedStoreFailure
	}
	return nil
}

// fakeMailService records sent mails and can fail the first failFirst attempts.
type fakeMailService struct {
	mu         sync.Mutex
	sends      atomic.Int32
	failFirst  int32
	recipients []string
}

func (f *fakeMailService) SendMail(
	_ context.Context, _ models.NotificationChannel, recipient, _, _ string,
) error {
	f.mu.Lock()
	f.recipients = append(f.recipients, recipient)
	f.mu.Unlock()
	if f.sends.Add(1)-1 < f.failFirst {
		return errInjectedStoreFailure
	}
	return nil
}

func (f *fakeMailService) recipientList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := make([]string, len(f.recipients))
	copy(result, f.recipients)
	return result
}

// fakeRuleService returns fixed actions, or an error for the first failFirst
// invocations.
type fakeRuleService struct {
	mu        sync.Mutex
	actions   []models.Action
	failFirst int32
	calls     atomic.Int32
}

func (f *fakeRuleService) ProcessRules(_ context.Context, _ models.Notification) ([]models.Action, error) {
	if f.calls.Add(1)-1 < f.failFirst {
		return nil, errInjectedStoreFailure
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.actions, nil
}
