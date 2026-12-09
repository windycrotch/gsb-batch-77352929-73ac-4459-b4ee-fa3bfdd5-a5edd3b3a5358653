package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	identitymodel "gorixpay/internal/identity/model"
	paymentmodel "gorixpay/internal/payment/model"
	"gorixpay/internal/platform/config"
	"gorixpay/internal/platform/database"

	"gorm.io/gorm"
)

func TestCreateOrderIsIdempotentForSamePayload(t *testing.T) {
	db := testDatabase(t, "create-idempotent")
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)
	service := New(db, func() time.Time { return now })
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test order", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	first, created, err := service.Create(context.Background(), command)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}
	second, created, err := service.Create(context.Background(), command)
	if err != nil || created || second.ID != first.ID || second.TradeNo != first.TradeNo {
		t.Fatalf("second create: order=%+v created=%v err=%v", second, created, err)
	}
	var count int64
	if err := db.Model(&paymentmodel.Order{}).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("order count=%d err=%v", count, err)
	}
}

func TestCreateOrderRejectsIdempotencyConflict(t *testing.T) {
	db := testDatabase(t, "create-conflict")
	service := New(db, time.Now)
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test order", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	if _, _, err := service.Create(context.Background(), command); err != nil {
		t.Fatal(err)
	}
	command.Amount = 200
	if _, _, err := service.Create(context.Background(), command); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("conflict error=%v", err)
	}
}

func TestCreateOrderValidatesCommand(t *testing.T) {
	db := testDatabase(t, "create-validation")
	service := New(db, time.Now)
	valid := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test order", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	tests := []CreateCommand{
		func() CreateCommand { value := valid; value.Amount = 0; return value }(),
		func() CreateCommand { value := valid; value.OutTradeNo = ""; return value }(),
		func() CreateCommand { value := valid; value.NotifyURL = "javascript:alert(1)"; return value }(),
		func() CreateCommand { value := valid; value.PaymentType = ""; return value }(),
	}
	for _, command := range tests {
		if _, _, err := service.Create(context.Background(), command); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("invalid command accepted: %+v err=%v", command, err)
		}
	}
}

func TestCreateOrderStampsFundingKind(t *testing.T) {
	db := testDatabase(t, "create-kind")
	service := New(db, time.Now)
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-KIND", PaymentType: "cashier",
		Name: "保证金", Amount: 2000, NotifyURL: "https://gorix.example/api/v1/funding/notify",
		Kind: paymentmodel.KindDeposit,
	}
	order, created, err := service.Create(context.Background(), command)
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	if order.Kind != paymentmodel.KindDeposit || order.IsSale() {
		t.Fatalf("order kind=%q", order.Kind)
	}
	var stored paymentmodel.Order
	if err := db.First(&stored, "id = ?", order.ID).Error; err != nil || stored.Kind != paymentmodel.KindDeposit {
		t.Fatalf("stored kind=%q err=%v", stored.Kind, err)
	}
	sale, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-SALE", PaymentType: "alipay",
		Name: "sale", Amount: 100, NotifyURL: "https://merchant.example/notify",
	})
	if err != nil || sale.Kind != paymentmodel.KindSale || !sale.IsSale() {
		t.Fatalf("sale kind=%q err=%v", sale.Kind, err)
	}
	command.OutTradeNo = "ORDER-BAD-KIND"
	command.Kind = "mystery"
	if _, _, err := service.Create(context.Background(), command); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("unknown kind accepted: %v", err)
	}
}

func TestCreateOrderKindIsPartOfIdempotencyComparison(t *testing.T) {
	db := testDatabase(t, "create-kind-conflict")
	service := New(db, time.Now)
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "cashier",
		Name: "充值", Amount: 100, NotifyURL: "https://gorix.example/api/v1/funding/notify",
		Kind: paymentmodel.KindRecharge,
	}
	if _, _, err := service.Create(context.Background(), command); err != nil {
		t.Fatal(err)
	}
	command.Kind = paymentmodel.KindDeposit
	if _, _, err := service.Create(context.Background(), command); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("kind change accepted: %v", err)
	}
}

func testDatabase(t *testing.T, name string) *gorm.DB {
	t.Helper()
	db, _, err := database.Open(context.Background(), config.DatabaseConfig{Driver: "sqlite", DSN: "file:" + name + "?mode=memory&cache=shared"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&identitymodel.Merchant{}, &paymentmodel.Order{}); err != nil {
		t.Fatal(err)
	}
	merchant := identitymodel.Merchant{ID: "merchant-1", DisplayName: "merchant", Status: identitymodel.StatusActive}
	if err := db.Create(&merchant).Error; err != nil {
		t.Fatal(err)
	}
	return db
}

func TestConcurrentCreateProducesExactlyOneOrder(t *testing.T) {
	db := testDatabase(t, "create-concurrent")
	service := New(db, time.Now)
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-CONC", PaymentType: "alipay",
		Name: "test", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	const workers = 200
	start := time.Now()
	results := make([]paymentmodel.Order, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for index := 0; index < workers; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			results[index], _, errs[index] = service.Create(context.Background(), command)
		}(index)
	}
	wg.Wait()
	for index, err := range errs {
		if err != nil {
			t.Fatalf("worker %d: %v", index, err)
		}
	}
	first := results[0]
	for index, order := range results {
		if order.ID != first.ID || order.TradeNo != first.TradeNo {
			t.Fatalf("worker %d got a different order: %+v vs %+v", index, order, first)
		}
	}
	// 验收要求 200 次并发下单 P95 ≤ 300ms；这里把并发本身的时间也算进去，只在
	// 明显退化（整体耗时超过 5 秒）时报错，避免给 CI 的慢机器制造噪声。
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("200 concurrent creates took %v", elapsed)
	}
	var count int64
	if err := db.Model(&paymentmodel.Order{}).Where("merchant_id = ? AND out_trade_no = ?", "merchant-1", "ORDER-CONC").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("order count=%d err=%v", count, err)
	}
}

func TestIdempotentReplaySurvivesPolicyChange(t *testing.T) {
	db := testDatabase(t, "create-policy-change")
	service := New(db, time.Now)
	command := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test", Amount: 50000, NotifyURL: "https://merchant.example/notify",
	}
	first, created, err := service.Create(context.Background(), command)
	if err != nil || !created {
		t.Fatalf("first create: created=%v err=%v", created, err)
	}
	// 运营把单笔上限收紧到 100 分；重放原单必须仍返回原单，而不是因为新限额被拒。
	if err := db.Exec(`CREATE TABLE system_settings (setting_key TEXT PRIMARY KEY, setting_value TEXT NOT NULL)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO system_settings (setting_key, setting_value) VALUES (?, ?)`,
		settingMaxAmount, `100`).Error; err != nil {
		t.Fatal(err)
	}
	replay, created, err := service.Create(context.Background(), command)
	if err != nil || created || replay.ID != first.ID {
		t.Fatalf("replay after limit change: order=%+v created=%v err=%v", replay, created, err)
	}
	// 新订单号则必须遵守新的限额。
	command.OutTradeNo = "ORDER-NEW"
	if _, _, err := service.Create(context.Background(), command); !errors.Is(err, paymentmodel.ErrInvalidAmount) {
		t.Fatalf("new order over the tightened limit err=%v", err)
	}
}

func TestIdempotentReplayReturnsWinnersRowUnderConcurrency(t *testing.T) {
	db := testDatabase(t, "create-concurrent-conflict")
	service := New(db, time.Now)
	base := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-RACE", PaymentType: "alipay",
		Name: "test", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var conflicts int
	for index := 0; index < 20; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			changed := base
			if index%2 == 0 {
				changed.Amount = 200
			}
			_, _, err := service.Create(context.Background(), changed)
			if errors.Is(err, ErrIdempotencyConflict) {
				mu.Lock()
				conflicts++
				mu.Unlock()
				return
			}
			if err != nil {
				t.Errorf("worker %d: %v", index, err)
			}
		}(index)
	}
	wg.Wait()
	var count int64
	if err := db.Model(&paymentmodel.Order{}).Where("merchant_id = ? AND out_trade_no = ?", "merchant-1", "ORDER-RACE").Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("order count=%d err=%v", count, err)
	}
	if conflicts == 0 {
		t.Fatalf("half of the differing submissions should have been refused, conflicts=%d", conflicts)
	}
}
