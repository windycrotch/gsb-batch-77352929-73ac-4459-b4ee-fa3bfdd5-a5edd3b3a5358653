package orchestrator

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	channelconfig "gorixpay/internal/channel/config"
	channelrouter "gorixpay/internal/channel/router"
	paymentmodel "gorixpay/internal/payment/model"
	pluginpayment "gorixpay/internal/plugin/payment"

	"github.com/google/uuid"
	"gorm.io/gorm"
)

var (
	ErrOrderNotFound     = errors.New("payment order not found")
	ErrOrderNotStartable = errors.New("payment order cannot be started")
	// ErrOrderExpired says the order is past its own expires_at. It is a distinct
	// error so the protocol layers can answer「订单已过期」instead of a generic
	// channel failure, and so the cashier can render it as 410.
	ErrOrderExpired = errors.New("payment order has expired")
)

type Result struct {
	Order   paymentmodel.Order
	Channel channelrouter.Channel
	Action  pluginpayment.Action
}

type Service struct {
	db        *gorm.DB
	router    *channelrouter.Router
	now       func() time.Time
	configs   *channelconfig.Service
	publicURL string
}

func New(db *gorm.DB, router *channelrouter.Router, now func() time.Time) *Service {
	return NewConfigured(db, router, now, nil, "")
}

func NewConfigured(db *gorm.DB, router *channelrouter.Router, now func() time.Time, configs *channelconfig.Service, publicURL string) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{db: db, router: router, now: now, configs: configs, publicURL: strings.TrimRight(publicURL, "/")}
}

func (service *Service) Start(ctx context.Context, tradeNo string) (Result, error) {
	return service.StartWithOptions(ctx, tradeNo, StartOptions{})
}

// StartOptions carries the per-request payment hints the V1/V2 entrypoints accept
// and upstream keeps in the request scope while it starts the channel
// (Epay/includes/lib/api/Pay.php:296-310): the payment method
// (web/jump/jsapi/scan), the device class, and the jsapi/scan parameters.
type StartOptions struct {
	Method    string
	Device    string
	SubOpenID string
	SubAppID  string
	AuthCode  string
	IsApplet  bool
}

// StartWithOptions starts (or resumes) a payment with request hints. Start keeps
// the old signature so every existing caller behaves the same.
//
// 并发拉起的语义是「一次成功占用」：pending → processing 的 CAS 只在 claim
// 里做一次，赢的一方调用通道，输的一方立刻得到 ErrOrderNotStartable，而不是
// 悄悄也返回一个 action。收银台/通道页在 processing 且有已存 action 时回放，
// 否则才走这里。
func (service *Service) StartWithOptions(ctx context.Context, tradeNo string, options StartOptions) (Result, error) {
	var order paymentmodel.Order
	if err := service.db.WithContext(ctx).Where("trade_no = ?", tradeNo).First(&order).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return Result{}, ErrOrderNotFound
		}
		return Result{}, err
	}
	if order.Terminal() {
		return Result{}, ErrOrderNotStartable
	}
	// 过期以订单自己保存的到期时间为准；运营把有效期设为 0 时 ExpiresAt 是零值，
	// 永远不算过期。过期单不再选通道、不再改状态，直接拒绝。
	if order.Expired(service.now().UTC()) {
		return Result{}, ErrOrderExpired
	}
	if order.Status != paymentmodel.StatusPending {
		// A processing order whose claim died (process crash, plugin panic, or a
		// rollback that did not stick) used to stay stuck forever: the cashier
		// had no stored action to replay, and the orchestrator refused to start
		// it again. releaseAbandoned turns that dead claim into a failed attempt
		// and a pending order, then lets the caller retry the claim below.
		if order.Status == paymentmodel.StatusProcessing {
			released, err := service.releaseAbandoned(ctx, order.ID)
			if err != nil {
				return Result{}, err
			}
			if !released {
				return Result{}, ErrOrderNotStartable
			}
			order.Status = paymentmodel.StatusPending
		} else {
			return Result{}, ErrOrderNotStartable
		}
	}
	channel, plugin, err := service.router.Select(ctx, order.PaymentType)
	if err != nil {
		return Result{}, err
	}
	configuration := make(map[string]string)
	if service.configs != nil {
		decoded, err := service.configs.Decrypt(channel.ID, channel.ConfigEncrypted)
		if err != nil {
			return Result{}, err
		}
		// api_url/pid/key stay available for epay-style plugins; Extra carries the
		// plugin-specific settings and overrides a same-named legacy key.
		configuration = decoded.Values()
	}
	attempt, err := service.claim(ctx, order.ID, channel.ID)
	if err != nil {
		return Result{}, err
	}
	notifyURL := order.NotifyURL
	if service.publicURL != "" {
		notifyURL = service.publicURL + "/api/v1/payment/callback/" + channel.PluginCode + "/" + channel.ID
	}
	action, pluginErr := plugin.CreatePayment(ctx, pluginpayment.CreateRequest{
		TradeNo:       order.TradeNo,
		Amount:        order.Amount,
		Currency:      order.Currency,
		Description:   order.Name,
		PaymentType:   order.PaymentType,
		NotifyURL:     notifyURL,
		ReturnURL:     stringValue(order.ReturnURL),
		ClientIP:      stringValue(order.ClientIP),
		Method:        strings.ToLower(strings.TrimSpace(options.Method)),
		Configuration: configuration,
		Extra:         requestExtra(service.publicURL, order, options),
	})
	if pluginErr == nil {
		pluginErr = action.Validate()
	}
	if pluginErr != nil {
		// 发起支付失败必须让订单回到可再次支付的状态，并留下可追溯的失败尝试。
		// 用一条 UPDATE ... WHERE status = processing AND id = ? 同时标记尝试和
		// 回滚订单，避免「订单已经被人支付/关闭」时把已终结的单子改回 pending。
		message := pluginErr.Error()
		now := service.now().UTC()
		updateErr := service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			if err := tx.Model(&paymentmodel.Attempt{}).
				Where("id = ? AND status = ?", attempt.ID, paymentmodel.AttemptCreating).
				Updates(map[string]any{"status": paymentmodel.AttemptFailed, "error_message": message, "updated_at": now}).Error; err != nil {
				return err
			}
			return tx.Model(&paymentmodel.Order{}).
				Where("id = ? AND status = ?", order.ID, paymentmodel.StatusProcessing).
				Updates(map[string]any{"status": paymentmodel.StatusPending, "updated_at": now}).Error
		})
		if updateErr != nil {
			return Result{}, updateErr
		}
		return Result{}, pluginErr
	}
	now := service.now().UTC()
	err = service.db.WithContext(ctx).Model(&paymentmodel.Attempt{}).
		Where("id = ? AND status = ?", attempt.ID, paymentmodel.AttemptCreating).
		Updates(map[string]any{
			"status":         paymentmodel.AttemptSucceeded,
			"action_type":    string(action.Type),
			"action_payload": encodeAction(action),
			"updated_at":     now,
		}).Error
	if err != nil {
		return Result{}, err
	}
	order.Status = paymentmodel.StatusProcessing
	order.UpdatedAt = now
	return Result{Order: order, Channel: channel, Action: action}, nil
}

// claimAttempts bounds the retries of claim when two add-attempt inserts collide
// on (order_id, attempt_no). The order CAS already serializes starts for one
// order, so a collision means a concurrent release/claim pair on another worker;
// retrying picks the next number instead of failing the merchant request.
const claimAttempts = 5

// claim is the single point that may move an order pending → processing. It is
// a conditional UPDATE (status = pending), so any number of concurrent starts
// produce exactly one winner; everyone else gets ErrOrderNotStartable and no
// attempted channel call. The attempt row records the channel and time.
func (service *Service) claim(ctx context.Context, orderID, channelID string) (paymentmodel.Attempt, error) {
	var attempt paymentmodel.Attempt
	for try := 0; try < claimAttempts; try++ {
		err := service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			now := service.now().UTC()
			result := tx.Model(&paymentmodel.Order{}).
				Where("id = ? AND status = ?", orderID, paymentmodel.StatusPending).
				Updates(map[string]any{"status": paymentmodel.StatusProcessing, "updated_at": now})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 1 {
				return ErrOrderNotStartable
			}
			var highest int
			if err := tx.Model(&paymentmodel.Attempt{}).Where("order_id = ?", orderID).
				Select("COALESCE(MAX(attempt_no), 0)").Scan(&highest).Error; err != nil {
				return err
			}
			attempt = paymentmodel.Attempt{
				ID: uuid.NewString(), OrderID: orderID, ChannelID: &channelID, AttemptNo: highest + 1,
				Status: paymentmodel.AttemptCreating, CreatedAt: now, UpdatedAt: now,
			}
			return tx.Create(&attempt).Error
		})
		if err == nil {
			return attempt, nil
		}
		if errors.Is(err, ErrOrderNotStartable) {
			return paymentmodel.Attempt{}, err
		}
		// A failed attempt insert must not leave the order claimed: roll the
		// status back before retrying, otherwise a transient error strands the
		// order in processing (the very state releaseAbandoned has to clean up).
		// Rolling back means a concurrent start can now win the next CAS, so if
		// this call loses the rollback it stops instead of fighting for a number
		// that no longer belongs to it.
		rolledBack := service.db.WithContext(ctx).Model(&paymentmodel.Order{}).
			Where("id = ? AND status = ?", orderID, paymentmodel.StatusProcessing).
			Updates(map[string]any{"status": paymentmodel.StatusPending, "updated_at": service.now().UTC()})
		if rolledBack.Error != nil || rolledBack.RowsAffected == 0 {
			return paymentmodel.Attempt{}, ErrOrderNotStartable
		}
	}
	return paymentmodel.Attempt{}, ErrOrderNotStartable
}

// abandonedClaimAfter is how long a `creating` attempt may sit before a later
// start treats it as dead. A live channel call is bounded by the plugin's HTTP
// timeout (seconds, tens of seconds at most), so anything older than this is a
// claim whose goroutine died (process restart, panic) and can never finish.
const abandonedClaimAfter = 2 * time.Minute

// releaseAbandoned turns a stale `creating` attempt — and the `processing`
// order it is holding — back into a failed attempt plus a pending order.
//
// Without it a crash between claim and the plugin response leaves the order
// `processing` forever: no stored action exists, so the cashier has nothing to
// replay, and the orchestrator refused to start it again — the buyer clicks in
// and can never pay. The update is a CAS on the attempt (status creating) so two
// concurrent rescuers cannot both reset the order, and it only touches an order
// that is still `processing`, so a payment that landed in between is never
// dragged back to pending.
func (service *Service) releaseAbandoned(ctx context.Context, orderID string) (bool, error) {
	var attempt paymentmodel.Attempt
	err := service.db.WithContext(ctx).
		Where("order_id = ? AND status = ?", orderID, paymentmodel.AttemptCreating).
		Order("attempt_no DESC").First(&attempt).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			// `processing` with no creating attempt: either the payment succeeded
			// (there is a succeeded attempt to replay) or there is nothing to undo.
			return false, nil
		}
		return false, err
	}
	if service.now().UTC().Sub(attempt.CreatedAt) < abandonedClaimAfter {
		return false, nil
	}
	now := service.now().UTC()
	released := false
	err = service.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&paymentmodel.Attempt{}).
			Where("id = ? AND status = ?", attempt.ID, paymentmodel.AttemptCreating).
			Updates(map[string]any{
				"status":        paymentmodel.AttemptFailed,
				"error_message": "发起支付未完成（进程中断），已释放订单",
				"updated_at":    now,
			})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return nil
		}
		order := tx.Model(&paymentmodel.Order{}).
			Where("id = ? AND status = ?", orderID, paymentmodel.StatusProcessing).
			Updates(map[string]any{"status": paymentmodel.StatusPending, "updated_at": now})
		if order.Error != nil {
			return order.Error
		}
		released = order.RowsAffected == 1
		return nil
	})
	return released, err
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// encodeAction serializes the plugin action so the cashier can replay a started
// payment without calling the upstream channel again. A non-serializable action
// degrades to an empty payload instead of failing an otherwise valid payment.
func encodeAction(action pluginpayment.Action) string {
	encoded, err := json.Marshal(action)
	if err != nil {
		return ""
	}
	return string(encoded)
}

// requestExtra merges the request hints into the plugin Extra map. Empty values
// stay out so a plugin can tell "not supplied" from "supplied empty", and the
// buyer falls back to the persisted order field for cashier-started payments.
func requestExtra(siteURL string, order paymentmodel.Order, options StartOptions) map[string]string {
	extra := map[string]string{"site_url": siteURL}
	set := func(key, value string) {
		if strings.TrimSpace(value) != "" {
			extra[key] = value
		}
	}
	set("device", strings.ToLower(strings.TrimSpace(options.Device)))
	set("method", strings.ToLower(strings.TrimSpace(options.Method)))
	buyer := options.SubOpenID
	if strings.TrimSpace(buyer) == "" {
		buyer = stringValue(order.Buyer)
	}
	set("sub_openid", buyer)
	set("sub_appid", options.SubAppID)
	set("auth_code", options.AuthCode)
	if options.IsApplet {
		extra["is_applet"] = "1"
	}
	return extra
}
