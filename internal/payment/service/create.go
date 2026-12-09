package service

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strconv"
	"strings"
	"time"

	paymentmodel "gorixpay/internal/payment/model"
	"gorixpay/internal/platform/netguard"
	"gorixpay/internal/settings"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

const (
	// defaultOrderTTL is how long an order stays payable when the console has not
	// configured payment.order_ttl_minutes. 上游 Epay 的订单超时也是运营可配的
	// 清理周期（默认 30 分钟）。
	defaultOrderTTL = 30 * time.Minute
	// settingOrderTTL is the system_settings key holding that window in minutes.
	// 0 means "never expires".
	settingOrderTTL = "payment.order_expiry_minutes"
	// 单笔金额上下限（分），0/缺失沿用模型默认。
	settingMinAmount = "payment.min_amount_cents"
	settingMaxAmount = "payment.max_amount_cents"
)

// orderExpiry is when the order stops being payable.
//
// 以前这里硬编码 5 分钟：买家选通道、跳 App、输密码，稍微慢一点收银台就回
// 「订单已过期」，是真实的掉单来源。现在读设置，缺失或非法用 30 分钟，0 表示不过期。
func (service *Service) orderExpiry(ctx context.Context, now time.Time) time.Time {
	ttl := defaultOrderTTL
	if service.db != nil {
		var raw string
		err := service.db.WithContext(ctx).Table("system_settings").
			Select("setting_value").Where("setting_key = ?", settingOrderTTL).Limit(1).Scan(&raw).Error
		if err == nil {
			trimmed := strings.TrimSpace(raw)
			var decoded string
			if json.Unmarshal([]byte(trimmed), &decoded) == nil {
				trimmed = strings.TrimSpace(decoded)
			}
			if minutes, parseErr := strconv.Atoi(trimmed); parseErr == nil && minutes >= 0 {
				ttl = time.Duration(minutes) * time.Minute
			}
		}
	}
	if ttl <= 0 {
		return time.Time{}
	}
	return now.Add(ttl)
}

var (
	ErrInvalidCommand      = errors.New("invalid create order command")
	ErrIdempotencyConflict = errors.New("order idempotency conflict")
)

// Rejection is a business policy refusal (certification, domain whitelist, risk
// control, deposit). Handlers surface its Reason to the merchant instead of the
// generic invalid-command message.
type Rejection struct {
	Reason string
}

func (rejection Rejection) Error() string {
	if rejection.Reason == "" {
		return "order rejected"
	}
	return rejection.Reason
}

// Guard is a pre-create policy check. Guards run after command validation and
// before any order row is written, so a rejection leaves no side effects.
type Guard interface {
	Check(ctx context.Context, command CreateCommand) error
}

type CreateCommand struct {
	MerchantID  string
	OutTradeNo  string
	PaymentType string
	Name        string
	Amount      int64
	NotifyURL   string
	ReturnURL   string
	ClientIP    string
	Attach      string
	// Buyer is the payer identity forwarded to the channel (sub_openid for
	// JSAPI). Upstream persists it as pre_order.buyer.
	Buyer string
	// Kind marks account-funding orders (recharge/deposit). Empty means a
	// normal merchant sale, so every existing caller keeps its behaviour.
	Kind paymentmodel.Kind
	// Version is the protocol generation that created the order (0 = legacy V1,
	// 1 = V2 API). It decides the merchant notification format.
	Version int
}

type Service struct {
	db     *gorm.DB
	now    func() time.Time
	guards []Guard
	// settings reads the operator's per-order amount limits.
	settings *settings.Reader
}

func New(db *gorm.DB, now func() time.Time) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{db: db, now: now, settings: settings.NewReader(db)}
}

// WithGuards returns a copy of the service with the given policy guards. The
// original service keeps its own guard list.
func (service *Service) WithGuards(guards ...Guard) *Service {
	copied := *service
	copied.guards = append([]Guard{}, guards...)
	return &copied
}

func (service *Service) Create(ctx context.Context, command CreateCommand) (paymentmodel.Order, bool, error) {
	// 先把 notify_url / return_url 补全成完整的 http(s) 地址再校验：商户经常在
	// 「通知地址」里只填主机或 IP（189.105.117.47/notify），那不是 URL，落库之后
	// 通知也发不出去。SSRF 判断仍交给 URLGuard，它带着 AllowPrivate 语义和分因提示。
	command, _ = normalizeCallbackURLs(command)
	if err := validateCommand(command); err != nil {
		return paymentmodel.Order{}, false, err
	}
	// 幂等判断必须先于金额上下限、风控/认证 guard 等策略检查：同一个商户订单号
	// 的重复提交是「重放」，不是新订单。运营事后收紧了单笔限额或某商户事后才被
	// 要求实名，都不该让商户拿不到自己几分钟前创建的那张单——那样收银台会拿到
	// 一个错误，而库里其实躺着可支付的订单。内容不一致仍按冲突拒绝。
	var existing paymentmodel.Order
	err := service.db.WithContext(ctx).
		Where("merchant_id = ? AND out_trade_no = ?", command.MerchantID, command.OutTradeNo).
		First(&existing).Error
	if err == nil {
		return existing, false, compareCommand(existing, command)
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return paymentmodel.Order{}, false, err
	}
	// 平台侧单笔金额上下限（payment.min_amount_cents / max_amount_cents）。
	if err := service.amountWithinLimits(ctx, command.Amount); err != nil {
		return paymentmodel.Order{}, false, err
	}
	for _, guard := range service.guards {
		if guard == nil {
			continue
		}
		if err := guard.Check(ctx, command); err != nil {
			return paymentmodel.Order{}, false, err
		}
	}
	now := service.now().UTC()
	created := paymentmodel.Order{
		ID:          uuid.NewString(),
		MerchantID:  command.MerchantID,
		OutTradeNo:  command.OutTradeNo,
		PaymentType: command.PaymentType,
		Name:        command.Name,
		Amount:      command.Amount,
		Currency:    "CNY",
		Status:      paymentmodel.StatusPending,
		Kind:        normalizeKind(command.Kind),
		Version:     command.Version,
		NotifyURL:   command.NotifyURL,
		ReturnURL:   optional(command.ReturnURL),
		ClientIP:    optional(command.ClientIP),
		Buyer:       optional(command.Buyer),
		Attach:      optional(command.Attach),
		ExpiresAt:   service.orderExpiry(ctx, now),
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	inserted, err := service.insert(ctx, &created, command)
	if err != nil {
		return paymentmodel.Order{}, false, err
	}
	if inserted {
		return created, true, nil
	}
	// 并发插入时另一个请求先落库：返回它创建的那一单，而不是报一个调用方无法
	// 理解的唯一约束错误。这是「重复提交返回原单」的落点；内容不一致照样拒绝。
	return created, false, compareCommand(created, command)
}

// tradeNoAttempts bounds how many trade numbers one create tries before giving
// up. A collision is astronomically unlikely (the number carries a 5-digit
// random suffix inside the current second), but on a big second with heavy
// traffic it is possible, and a failed insert must not fail a merchant order.
const tradeNoAttempts = 5

// insert writes the order, retrying a *trade_no* collision (two orders minted
// the same number) and translating a *(merchant_id, out_trade_no)* collision
// into "another request created the order first". It answers (true, nil) when
// this call created the row and (false, nil) when it lost the race, in which
// case `created` is replaced with the winning row.
//
// The distinction matters: a trade_no collision must be retried (nothing
// happened yet), while a merchant/out_trade_no collision must be replayed
// (the request is a duplicate). The previous version only checked "is there a
// row with this merchant id and out_trade_no now?" and returned whatever it
// found, so a transient trade_no clash could be misreported as a replay, and
// the loser could hand back a `created` row instead of the row actually stored.
func (service *Service) insert(ctx context.Context, created *paymentmodel.Order, command CreateCommand) (bool, error) {
	lookup := func() (*paymentmodel.Order, error) {
		var existing paymentmodel.Order
		err := service.db.WithContext(ctx).
			Where("merchant_id = ? AND out_trade_no = ?", command.MerchantID, command.OutTradeNo).
			First(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		return &existing, nil
	}
	for attempt := 0; attempt < tradeNoAttempts; attempt++ {
		tradeNo, err := generateTradeNo(service.now().UTC())
		if err != nil {
			return false, err
		}
		created.TradeNo = tradeNo
		err = service.db.WithContext(ctx).Create(created).Error
		if err == nil {
			return true, nil
		}
		existing, lookupErr := lookup()
		if lookupErr != nil {
			return false, lookupErr
		}
		if existing != nil {
			// 同一商户订单号的并发重复：把库里那一单当作「原单」交回调用方。
			*created = *existing
			return false, nil
		}
		// 没有原单，说明失败来自 trade_no 唯一约束（或瞬时写冲突），换一个号再试。
	}
	return false, errors.New("could not allocate a unique trade number")
}

func validateCommand(command CreateCommand) error {
	if strings.TrimSpace(command.MerchantID) == "" || strings.TrimSpace(command.OutTradeNo) == "" ||
		len(command.OutTradeNo) > 64 || strings.TrimSpace(command.PaymentType) == "" ||
		strings.TrimSpace(command.Name) == "" || len(command.Name) > 255 || paymentmodel.ValidateAmount(command.Amount) != nil ||
		!validHTTPURL(command.NotifyURL) || (command.ReturnURL != "" && !validHTTPURL(command.ReturnURL)) ||
		!validKind(command.Kind) {
		return ErrInvalidCommand
	}
	return nil
}

// normalizeCallbackURLs fills in a missing scheme on notify_url / return_url so
// the stored value is always a complete http(s) URL. It deliberately does not
// apply the SSRF rules: URLGuard does that, with the AllowPrivate switch and the
// merchant-facing messages it owns. An empty return_url stays empty.
func normalizeCallbackURLs(command CreateCommand) (CreateCommand, error) {
	command.NotifyURL = netguard.FillCallbackScheme(command.NotifyURL)
	if strings.TrimSpace(command.ReturnURL) != "" {
		command.ReturnURL = netguard.FillCallbackScheme(command.ReturnURL)
	} else {
		command.ReturnURL = ""
	}
	return command, nil
}

// amountWithinLimits applies the operator's per-order floor and ceiling
// (payment.min_amount_cents / payment.max_amount_cents). Both default to the
// model bounds, so behaviour is unchanged until the console narrows them.
func (service *Service) amountWithinLimits(ctx context.Context, amount int64) error {
	if paymentmodel.ValidateAmount(amount) != nil {
		return paymentmodel.ErrInvalidAmount
	}
	minimum := int64(service.settings.Int(ctx, settingMinAmount, 1))
	maximum := int64(service.settings.Int(ctx, settingMaxAmount, int(paymentmodel.MaxAmount)))
	if minimum > 0 && amount < minimum {
		return paymentmodel.ErrInvalidAmount
	}
	if maximum > 0 && amount > maximum {
		return paymentmodel.ErrInvalidAmount
	}
	return nil
}

func validKind(kind paymentmodel.Kind) bool {
	switch kind {
	case "", paymentmodel.KindSale, paymentmodel.KindRecharge, paymentmodel.KindDeposit:
		return true
	default:
		return false
	}
}

func normalizeKind(kind paymentmodel.Kind) paymentmodel.Kind {
	if kind == "" {
		return paymentmodel.KindSale
	}
	return kind
}

func validHTTPURL(value string) bool {
	parsed, err := url.ParseRequestURI(value)
	return err == nil && parsed.Host != "" && (parsed.Scheme == "http" || parsed.Scheme == "https")
}

func compareCommand(order paymentmodel.Order, command CreateCommand) error {
	if order.PaymentType != command.PaymentType || order.Name != command.Name || order.Amount != command.Amount ||
		normalizeKind(order.Kind) != normalizeKind(command.Kind) ||
		order.NotifyURL != command.NotifyURL || stringValue(order.ReturnURL) != command.ReturnURL ||
		stringValue(order.ClientIP) != command.ClientIP || stringValue(order.Attach) != command.Attach {
		return ErrIdempotencyConflict
	}
	return nil
}

func generateTradeNo(now time.Time) (string, error) {
	random, err := rand.Int(rand.Reader, big.NewInt(100000))
	if err != nil {
		return "", err
	}
	return now.Format("20060102150405") + fmt.Sprintf("%05d", random.Int64()), nil
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
