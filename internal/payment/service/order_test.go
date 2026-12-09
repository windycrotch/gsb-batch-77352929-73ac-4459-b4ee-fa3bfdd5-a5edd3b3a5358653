package service

import (
	"context"
	"errors"
	"testing"
	"time"

	paymentmodel "gorixpay/internal/payment/model"
)

func TestFindOrderEnforcesMerchantOwnership(t *testing.T) {
	db := testDatabase(t, "find-order")
	service := New(db, time.Now)
	created, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test", Amount: 100, NotifyURL: "https://merchant.example/notify",
	})
	if err != nil {
		t.Fatal(err)
	}
	found, err := service.Find(context.Background(), "merchant-1", created.TradeNo, "")
	if err != nil || found.ID != created.ID {
		t.Fatalf("find by trade no: %+v err=%v", found, err)
	}
	found, err = service.Find(context.Background(), "merchant-1", "", created.OutTradeNo)
	if err != nil || found.ID != created.ID {
		t.Fatalf("find by out trade no: %+v err=%v", found, err)
	}
	if _, err := service.Find(context.Background(), "merchant-2", created.TradeNo, ""); !errors.Is(err, ErrOrderNotFound) {
		t.Fatalf("cross merchant find error=%v", err)
	}
	if _, err := service.Find(context.Background(), "merchant-1", "", ""); !errors.Is(err, ErrInvalidQuery) {
		t.Fatalf("empty find error=%v", err)
	}
}

func TestCloseOrderIsIdempotentAndRejectsPaidOrder(t *testing.T) {
	db := testDatabase(t, "close-order")
	service := New(db, time.Now)
	created, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test", Amount: 100, NotifyURL: "https://merchant.example/notify",
	})
	if err != nil {
		t.Fatal(err)
	}
	closed, changed, err := service.Close(context.Background(), "merchant-1", created.TradeNo, "")
	if err != nil || !changed || closed.Status != paymentmodel.StatusClosed {
		t.Fatalf("close: %+v changed=%v err=%v", closed, changed, err)
	}
	closed, changed, err = service.Close(context.Background(), "merchant-1", created.TradeNo, "")
	if err != nil || changed || closed.Status != paymentmodel.StatusClosed {
		t.Fatalf("repeat close: %+v changed=%v err=%v", closed, changed, err)
	}

	paid, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-2", PaymentType: "alipay",
		Name: "paid", Amount: 100, NotifyURL: "https://merchant.example/notify",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", paid.ID).Update("status", paymentmodel.StatusPaid).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := service.Close(context.Background(), "merchant-1", paid.TradeNo, ""); !errors.Is(err, ErrOrderNotClosable) {
		t.Fatalf("paid close error=%v", err)
	}
}

func TestFindPublicOnlyReturnsOrderSafeFields(t *testing.T) {
	db := testDatabase(t, "public-order")
	service := New(db, time.Now)
	created, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-1", PaymentType: "alipay",
		Name: "test", Amount: 100, NotifyURL: "https://private.example/notify", Attach: "private",
	})
	if err != nil {
		t.Fatal(err)
	}
	public, err := service.FindPublic(context.Background(), created.TradeNo)
	if err != nil || public.TradeNo != created.TradeNo || public.Name != "test" || public.Amount != 100 {
		t.Fatalf("public order: %+v err=%v", public, err)
	}
}

func TestFindPublicReportsExpiredOrderAsNotPayable(t *testing.T) {
	db := testDatabase(t, "public-order-expiry")
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	service := New(db, func() time.Time { return now })
	required := CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-EXP", PaymentType: "alipay",
		Name: "expired", Amount: 100, NotifyURL: "https://merchant.example/notify",
	}
	created, _, err := service.Create(context.Background(), required)
	if err != nil {
		t.Fatal(err)
	}
	// 订单自己的到期时间已过：查询接口必须呈现「不可支付」，而不是 pending。
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", created.ID).
		Update("expires_at", now.Add(-time.Minute)).Error; err != nil {
		t.Fatal(err)
	}
	public, err := service.FindPublic(context.Background(), created.TradeNo)
	if err != nil || public.Status != paymentmodel.StatusExpired {
		t.Fatalf("expired public order: %+v err=%v", public, err)
	}

	// 有效期设为 0（ExpiresAt 零值）表示不过期，即使时间流逝也仍是 pending。
	open, _, err := service.Create(context.Background(), CreateCommand{
		MerchantID: "merchant-1", OutTradeNo: "ORDER-NO-EXP", PaymentType: "alipay",
		Name: "never", Amount: 100, NotifyURL: "https://merchant.example/notify",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&paymentmodel.Order{}).Where("id = ?", open.ID).Update("expires_at", time.Time{}).Error; err != nil {
		t.Fatal(err)
	}
	late := New(db, func() time.Time { return now.Add(10 * time.Hour) })
	public, err = late.FindPublic(context.Background(), open.TradeNo)
	if err != nil || public.Status != paymentmodel.StatusPending {
		t.Fatalf("non-expiring order reported as %q err=%v", public.Status, err)
	}
}
