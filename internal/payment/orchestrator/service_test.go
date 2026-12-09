package orchestrator

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	channelconfig "gorixpay/internal/channel/config"
	channelrouter "gorixpay/internal/channel/router"
	identitymodel "gorixpay/internal/identity/model"
	paymentmodel "gorixpay/internal/payment/model"
	paymentservice "gorixpay/internal/payment/service"
	"gorixpay/internal/platform/config"
	"gorixpay/internal/platform/database"
	"gorixpay/internal/platform/secret"
	pluginpayment "gorixpay/internal/plugin/payment"

	"gorm.io/gorm"
)

type actionPlugin struct {
	action pluginpayment.Action
	err    error
}

type blockingPlugin struct {
	calls   atomic.Int32
	started chan struct{}
	release chan struct{}
}

type configurationPlugin struct {
	configuration map[string]string
}

func (plugin *configurationPlugin) Metadata() pluginpayment.Metadata {
	return pluginpayment.Metadata{Code: "mock", Name: "mock", Capabilities: []pluginpayment.Capability{pluginpayment.CapabilityPayment}}
}

func (plugin *configurationPlugin) CreatePayment(_ context.Context, request pluginpayment.CreateRequest) (pluginpayment.Action, error) {
	plugin.configuration = request.Configuration
	return pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}, nil
}

func (plugin *blockingPlugin) Metadata() pluginpayment.Metadata {
	return pluginpayment.Metadata{Code: "mock", Name: "mock", Capabilities: []pluginpayment.Capability{pluginpayment.CapabilityPayment}}
}

func (plugin *blockingPlugin) CreatePayment(context.Context, pluginpayment.CreateRequest) (pluginpayment.Action, error) {
	plugin.calls.Add(1)
	select {
	case plugin.started <- struct{}{}:
	default:
	}
	<-plugin.release
	return pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}, nil
}

func (plugin actionPlugin) Metadata() pluginpayment.Metadata {
	return pluginpayment.Metadata{Code: "mock", Name: "mock", Capabilities: []pluginpayment.Capability{pluginpayment.CapabilityPayment}}
}

func (plugin actionPlugin) CreatePayment(context.Context, pluginpayment.CreateRequest) (pluginpayment.Action, error) {
	return plugin.action, plugin.err
}

func TestStartSelectsChannelRecordsAttemptAndTransitionsOrder(t *testing.T) {
	db, order := setup(t, "orchestrator-success")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{action: pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}}); err != nil {
		t.Fatal(err)
	}
	router := channelrouter.New(db, registry, func(int) (int, error) { return 0, nil })
	result, err := New(db, router, time.Now).Start(context.Background(), order.TradeNo)
	if err != nil || result.Action.Type != pluginpayment.ActionQRCode || result.Channel.ID != "channel-1" {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	var updated paymentmodel.Order
	if err := db.First(&updated, "id = ?", order.ID).Error; err != nil || updated.Status != paymentmodel.StatusProcessing {
		t.Fatalf("updated=%+v err=%v", updated, err)
	}
	var attempt paymentmodel.Attempt
	if err := db.First(&attempt, "order_id = ?", order.ID).Error; err != nil || attempt.Status != paymentmodel.AttemptSucceeded {
		t.Fatalf("attempt=%+v err=%v", attempt, err)
	}
}

func TestStartRecordsPluginFailureWithoutClosingOrder(t *testing.T) {
	db, order := setup(t, "orchestrator-failure")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{err: errors.New("upstream unavailable")}); err != nil {
		t.Fatal(err)
	}
	_, err := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now).Start(context.Background(), order.TradeNo)
	if err == nil {
		t.Fatal("plugin failure accepted")
	}
	var updated paymentmodel.Order
	if err := db.First(&updated, "id = ?", order.ID).Error; err != nil || updated.Status != paymentmodel.StatusPending {
		t.Fatalf("updated=%+v err=%v", updated, err)
	}
	var attempt paymentmodel.Attempt
	if err := db.First(&attempt, "order_id = ?", order.ID).Error; err != nil || attempt.Status != paymentmodel.AttemptFailed || attempt.ErrorMessage == nil {
		t.Fatalf("attempt=%+v err=%v", attempt, err)
	}
}

func TestStartClaimsOrderBeforeCallingPlugin(t *testing.T) {
	db, order := setup(t, "orchestrator-concurrent")
	plugin := &blockingPlugin{started: make(chan struct{}, 1), release: make(chan struct{})}
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(plugin); err != nil {
		t.Fatal(err)
	}
	service := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now)
	firstDone := make(chan error, 1)
	go func() {
		_, err := service.Start(context.Background(), order.TradeNo)
		firstDone <- err
	}()
	select {
	case <-plugin.started:
	case <-time.After(time.Second):
		t.Fatal("first plugin call did not start")
	}
	secondDone := make(chan error, 1)
	go func() {
		_, err := service.Start(context.Background(), order.TradeNo)
		secondDone <- err
	}()
	time.Sleep(20 * time.Millisecond)
	close(plugin.release)
	if firstErr := <-firstDone; firstErr != nil {
		t.Fatal(firstErr)
	}
	secondErr := <-secondDone
	if !errors.Is(secondErr, ErrOrderNotStartable) {
		t.Fatalf("second error=%v", secondErr)
	}
	if plugin.calls.Load() != 1 {
		t.Fatalf("plugin calls=%d", plugin.calls.Load())
	}
}

func TestStartDecryptsSelectedChannelConfiguration(t *testing.T) {
	db, order := setup(t, "orchestrator-config")
	cipher, err := secret.NewCipher([]byte("01234567890123456789012345678901"), "v1")
	if err != nil {
		t.Fatal(err)
	}
	configs := channelconfig.NewService(cipher)
	encrypted, err := configs.Encrypt("channel-1", channelconfig.Config{APIURL: "https://upstream.example", PID: "1001", Key: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&channelrouter.Channel{}).Where("id = ?", "channel-1").Update("config_encrypted", encrypted).Error; err != nil {
		t.Fatal(err)
	}
	plugin := &configurationPlugin{}
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(plugin); err != nil {
		t.Fatal(err)
	}
	_, err = NewConfigured(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now, configs, "https://gorix.example").Start(context.Background(), order.TradeNo)
	if err != nil {
		t.Fatal(err)
	}
	if plugin.configuration["api_url"] != "https://upstream.example" || plugin.configuration["pid"] != "1001" || plugin.configuration["key"] != "secret" {
		t.Fatalf("configuration=%v", plugin.configuration)
	}
}

func setup(t *testing.T, name string) (*gorm.DB, paymentmodel.Order) {
	t.Helper()
	db, _, err := database.Open(context.Background(), config.DatabaseConfig{Driver: "sqlite", DSN: "file:" + name + "?mode=memory&cache=shared"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&identitymodel.Merchant{}, &paymentmodel.Order{}, &paymentmodel.Attempt{}, &channelrouter.Channel{}); err != nil {
		t.Fatal(err)
	}
	merchant := identitymodel.Merchant{ID: "merchant-1", DisplayName: "merchant", Status: identitymodel.StatusActive}
	if err := db.Create(&merchant).Error; err != nil {
		t.Fatal(err)
	}
	order, _, err := paymentservice.New(db, time.Now).Create(context.Background(), paymentservice.CreateCommand{
		MerchantID: merchant.ID, OutTradeNo: "ORDER-1", PaymentType: "alipay", Name: "test", Amount: 100,
		NotifyURL: "https://merchant.example/notify", ReturnURL: "https://merchant.example/return", ClientIP: "127.0.0.1",
	})
	if err != nil {
		t.Fatal(err)
	}
	channel := channelrouter.Channel{ID: "channel-1", Name: "mock", PluginCode: "mock", PaymentType: "alipay", Priority: 1, Weight: 100, Status: channelrouter.StatusActive}
	if err := db.Create(&channel).Error; err != nil {
		t.Fatal(err)
	}
	return db, order
}

func TestStartRejectsExpiredOrderBeforeClaim(t *testing.T) {
	db, order := setup(t, "orchestrator-expired")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{action: pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}}); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", order.ID).
		Update("expires_at", now.Add(-time.Minute)).Error; err != nil {
		t.Fatal(err)
	}
	service := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), func() time.Time { return now })
	if _, err := service.Start(context.Background(), order.TradeNo); !errors.Is(err, ErrOrderExpired) {
		t.Fatalf("expired start err=%v", err)
	}
	var updated paymentmodel.Order
	if err := db.First(&updated, "id = ?", order.ID).Error; err != nil || updated.Status != paymentmodel.StatusPending {
		t.Fatalf("order mutated on expired start: %+v err=%v", updated, err)
	}
	var attempts int64
	if err := db.Model(&paymentmodel.Attempt{}).Where("order_id = ?", order.ID).Count(&attempts).Error; err != nil || attempts != 0 {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
}

func TestStartAllowsNeverExpiringOrder(t *testing.T) {
	db, order := setup(t, "orchestrator-never-expire")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{action: pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}}); err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", order.ID).Update("expires_at", time.Time{}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now).Start(context.Background(), order.TradeNo); err != nil {
		t.Fatalf("never-expiring start err=%v", err)
	}
}

func TestStartReleasesAbandonedClaim(t *testing.T) {
	db, order := setup(t, "orchestrator-abandoned")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{action: pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}}); err != nil {
		t.Fatal(err)
	}
	// 模拟一次死在 claim 和通道调用之间的拉起：order=processing，只留一条陈旧的
	// creating 尝试，没有 succeeded 尝试可回放——这正是「买家点进去无法支付」的现场。
	channelID := "channel-1"
	stale := paymentmodel.Attempt{
		ID: "attempt-stale", OrderID: order.ID, ChannelID: &channelID, AttemptNo: 1,
		Status:    paymentmodel.AttemptCreating,
		CreatedAt: time.Now().UTC().Add(-10 * time.Minute), UpdatedAt: time.Now().UTC().Add(-10 * time.Minute),
	}
	if err := db.Create(&stale).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", order.ID).Update("status", paymentmodel.StatusProcessing).Error; err != nil {
		t.Fatal(err)
	}
	result, err := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now).Start(context.Background(), order.TradeNo)
	if err != nil || result.Action.Type != pluginpayment.ActionQRCode {
		t.Fatalf("abandoned claim start result=%+v err=%v", result, err)
	}
	var released paymentmodel.Attempt
	if err := db.First(&released, "id = ?", "attempt-stale").Error; err != nil || released.Status != paymentmodel.AttemptFailed || released.ErrorMessage == nil {
		t.Fatalf("stale attempt not closed: %+v err=%v", released, err)
	}
	var attempts int64
	if err := db.Model(&paymentmodel.Attempt{}).Where("order_id = ? AND status = ?", order.ID, paymentmodel.AttemptSucceeded).Count(&attempts).Error; err != nil || attempts != 1 {
		t.Fatalf("succeeded attempts=%d err=%v", attempts, err)
	}
}

func TestStartRefusesFreshClaimFromAnotherRequest(t *testing.T) {
	db, order := setup(t, "orchestrator-fresh-claim")
	plugin := &blockingPlugin{started: make(chan struct{}, 1), release: make(chan struct{})}
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(plugin); err != nil {
		t.Fatal(err)
	}
	service := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now)
	firstDone := make(chan error, 1)
	go func() {
		_, err := service.Start(context.Background(), order.TradeNo)
		firstDone <- err
	}()
	select {
	case <-plugin.started:
	case <-time.After(time.Second):
		t.Fatal("first plugin call did not start")
	}
	// 第二次拉起发生在第一次仍持有 claim 的窗口内：必须是明确的不可发起，
	// 不能因为「creating 尝试看起来旧」被放行。
	if _, err := service.Start(context.Background(), order.TradeNo); !errors.Is(err, ErrOrderNotStartable) {
		t.Fatalf("concurrent fresh claim err=%v", err)
	}
	close(plugin.release)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if plugin.calls.Load() != 1 {
		t.Fatalf("plugin calls=%d", plugin.calls.Load())
	}
}

func TestConcurrentStartClaimsExactlyOnce(t *testing.T) {
	db, order := setup(t, "orchestrator-concurrent-50")
	registry := pluginpayment.NewRegistry()
	if err := registry.Register(actionPlugin{action: pluginpayment.Action{Type: pluginpayment.ActionQRCode, URL: "https://pay.example/code"}}); err != nil {
		t.Fatal(err)
	}
	service := New(db, channelrouter.New(db, registry, func(int) (int, error) { return 0, nil }), time.Now)
	const workers = 50
	succeeded := make([]bool, workers)
	var wg sync.WaitGroup
	start := time.Now()
	for index := 0; index < workers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, err := service.Start(context.Background(), order.TradeNo)
			succeeded[index] = err == nil
		}(index)
	}
	wg.Wait()
	successes := 0
	for _, ok := range succeeded {
		if ok {
			successes++
		}
	}
	if successes > 1 {
		t.Fatalf("50 concurrent starts produced %d winners, want at most 1", successes)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("50 concurrent starts took %v", elapsed)
	}
	var attempts int64
	if err := db.Model(&paymentmodel.Attempt{}).Count(&attempts).Error; err != nil || attempts != 1 {
		t.Fatalf("attempts=%d err=%v", attempts, err)
	}
}
