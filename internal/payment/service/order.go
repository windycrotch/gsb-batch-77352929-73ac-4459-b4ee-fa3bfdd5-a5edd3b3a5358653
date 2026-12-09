package service

import (
	"context"
	"errors"
	"time"

	paymentmodel "gorixpay/internal/payment/model"

	"gorm.io/gorm"
)

var (
	ErrOrderNotFound    = errors.New("order not found")
	ErrInvalidQuery     = errors.New("trade_no or out_trade_no is required")
	ErrOrderNotClosable = errors.New("order cannot be closed")
)

// PublicOrder carries what the cashier may show a stranger: no merchant identity,
// no notification address, no attach. Exactly the fields the public cashier
// endpoint exposes.
type PublicOrder struct {
	TradeNo     string
	Name        string
	Amount      int64
	Currency    string
	PaymentType string
	Status      paymentmodel.Status
	Kind        paymentmodel.Kind
	ReturnURL   *string
	ExpiresAt   time.Time
	CreatedAt   time.Time
}

func (service *Service) Find(ctx context.Context, merchantID, tradeNo, outTradeNo string) (paymentmodel.Order, error) {
	if merchantID == "" || (tradeNo == "" && outTradeNo == "") {
		return paymentmodel.Order{}, ErrInvalidQuery
	}
	query := service.db.WithContext(ctx).Where("merchant_id = ?", merchantID)
	if tradeNo != "" {
		query = query.Where("trade_no = ?", tradeNo)
	} else {
		query = query.Where("out_trade_no = ?", outTradeNo)
	}
	var found paymentmodel.Order
	if err := query.First(&found).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return paymentmodel.Order{}, ErrOrderNotFound
		}
		return paymentmodel.Order{}, err
	}
	return found, nil
}

func (service *Service) Close(ctx context.Context, merchantID, tradeNo, outTradeNo string) (paymentmodel.Order, bool, error) {
	found, err := service.Find(ctx, merchantID, tradeNo, outTradeNo)
	if err != nil {
		return paymentmodel.Order{}, false, err
	}
	if found.Status == paymentmodel.StatusClosed {
		return found, false, nil
	}
	if found.Status != paymentmodel.StatusPending && found.Status != paymentmodel.StatusProcessing {
		return paymentmodel.Order{}, false, ErrOrderNotClosable
	}
	now := service.now().UTC()
	result := service.db.WithContext(ctx).Model(&paymentmodel.Order{}).
		Where("id = ? AND status IN ?", found.ID, []paymentmodel.Status{paymentmodel.StatusPending, paymentmodel.StatusProcessing}).
		Updates(map[string]any{"status": paymentmodel.StatusClosed, "updated_at": now})
	if result.Error != nil {
		return paymentmodel.Order{}, false, result.Error
	}
	if result.RowsAffected == 0 {
		latest, err := service.Find(ctx, merchantID, tradeNo, outTradeNo)
		if err != nil {
			return paymentmodel.Order{}, false, err
		}
		if latest.Status == paymentmodel.StatusClosed {
			return latest, false, nil
		}
		return paymentmodel.Order{}, false, ErrOrderNotClosable
	}
	found.Status = paymentmodel.StatusClosed
	found.UpdatedAt = now
	return found, true, nil
}

// FindPublic returns the cashier-safe view. An expired order that is still
// pending/processing is reported as StatusExpired so the cashier and its status
// polling agree with the start endpoint instead of showing a payable order that
// every start attempt will refuse. 到期时间以订单自己的 expires_at 为准；零值
// 表示不过期。已支付/已关闭/失败的单子保持原状态（过期对它们没有意义）。
func (service *Service) FindPublic(ctx context.Context, tradeNo string) (PublicOrder, error) {
	if tradeNo == "" {
		return PublicOrder{}, ErrInvalidQuery
	}
	var found paymentmodel.Order
	if err := service.db.WithContext(ctx).Where("trade_no = ?", tradeNo).First(&found).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return PublicOrder{}, ErrOrderNotFound
		}
		return PublicOrder{}, err
	}
	status := found.Status
	if status == paymentmodel.StatusPending || status == paymentmodel.StatusProcessing {
		if found.Expired(service.now().UTC()) {
			status = paymentmodel.StatusExpired
		}
	}
	return PublicOrder{
		TradeNo: found.TradeNo, Name: found.Name, Amount: found.Amount, Currency: found.Currency,
		PaymentType: found.PaymentType, Status: status, Kind: found.Kind,
		ReturnURL: found.ReturnURL, ExpiresAt: found.ExpiresAt, CreatedAt: found.CreatedAt,
	}, nil
}
