package app

import (
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"gorixpay/internal/compat/epay/signing"
	paymentmodel "gorixpay/internal/payment/model"
)

// acceptanceMerchant registers a merchant, rotates its MD5 key, and hands back
// the identifiers the protocol layer signs with. It reuses the same bootstrap
// sequence as TestEndToEndSandboxPaymentAndEpayProtocols so the acceptance test
// runs against the real wiring (router, credentials, orchestrator, callbacks).
func acceptanceMerchant(t *testing.T, client *e2eClient, application *App, identifier string) (merchantID string, pid int64, key string) {
	t.Helper()
	status, register := client.json(http.MethodPost, "/api/v1/auth/register", map[string]string{
		"identifier": identifier, "password": "accept-pass-123",
	})
	if status != http.StatusCreated {
		t.Fatalf("%s register = %d %v", identifier, status, register)
	}
	block, ok := register["merchant"].(map[string]any)
	if !ok {
		t.Fatalf("%s merchant block missing: %v", identifier, register)
	}
	merchantID = jsonString(t, block["id"])
	pid = jsonInt(t, block["legacy_uid"])
	token := jsonString(t, register["token"])
	client.token = token
	status, rotated := client.json(http.MethodPost, "/api/v1/merchant/credentials/md5/rotate", nil)
	if status != http.StatusCreated {
		t.Fatalf("%s rotate md5 = %d %v", identifier, status, rotated)
	}
	key = jsonString(t, rotated["secret"])
	if merchantID == "" || pid <= 0 || key == "" {
		t.Fatalf("%s merchant identity incomplete: id=%q pid=%d key=%q", identifier, merchantID, pid, key)
	}
	client.token = ""
	return merchantID, pid, key
}

// signedOrderForm is the V1 mapi.php parameter set with a valid MD5 signature.
func signedOrderForm(key, outTradeNo string, pid int64) url.Values {
	form := url.Values{
		"pid": {fmt.Sprint(pid)}, "type": {"alipay"}, "out_trade_no": {outTradeNo},
		"notify_url": {"https://merchant.example/notify"}, "return_url": {"https://merchant.example/return"},
		"name": {"acceptance order"}, "money": {"10.00"}, "clientip": {"127.0.0.1"}, "sign_type": {"MD5"},
	}
	params := make(map[string]any, len(form))
	for name := range form {
		params[name] = form.Get(name)
	}
	form.Set("sign", signing.SignMD5(params, key))
	return form
}

func percentile95(durations []time.Duration) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(a, b int) bool { return sorted[a] < sorted[b] })
	if len(sorted) == 0 {
		return 0
	}
	index := int(float64(len(sorted))*0.95) - 1
	if index < 0 {
		index = 0
	}
	return sorted[index]
}

// TestAcceptanceDuplicateSubmissionAndConcurrency is the acceptance harness for
// the 同一商户订单号 problem: 200 concurrent mapi.php submissions must all be
// answered well within the P95 budget and leave exactly one order; 50 concurrent
// cashier starts must produce at most one successful occupancy within their
// budget.
func TestAcceptanceDuplicateSubmissionAndConcurrency(t *testing.T) {
	if testing.Short() {
		t.Skip("acceptance harness runs the full HTTP stack; skipped in -short")
	}
	client, application := newE2EApplicationNamed(t, "acceptance-duplicate")
	_, pid, key := acceptanceMerchant(t, client, application, "accept-a@example.com")

	form := signedOrderForm(key, "ACC-DUP-1", pid)
	const submissions = 200
	durations := make([]time.Duration, submissions)
	responses := make([]map[string]any, submissions)
	var wg sync.WaitGroup
	start := time.Now()
	for index := 0; index < submissions; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			sentAt := time.Now()
			_, body := client.form("/mapi.php", form)
			durations[index] = time.Since(sentAt)
			responses[index] = body
		}(index)
	}
	wg.Wait()
	elapsed := time.Since(start)
	p95 := percentile95(durations)
	t.Logf("200 concurrent mapi.php submissions: elapsed=%v p95=%v race=%v", elapsed, p95, raceEnabled)
	if !raceEnabled && p95 > 300*time.Millisecond {
		t.Fatalf("P95 for duplicate submissions is %v, want ≤ 300ms", p95)
	}
	tradeNo := ""
	accepted := 0
	for index, body := range responses {
		candidate := jsonString(t, body["trade_no"])
		if jsonInt(t, body["code"]) == 1 && candidate != "" {
			accepted++
			if candidate != tradeNo && tradeNo != "" {
				t.Fatalf("submission %d returned a second trade_no %q (first %q): %v", index, candidate, tradeNo, body)
			}
			tradeNo = candidate
			continue
		}
		// 输掉并发的请求可能落在「通道调用还没写入 action」的毫秒窗口里，得到
		// 明确的「正在支付中」而不是一个可支付链接。这是允许的结果；静默返回
		// 一个第二笔可支付记录才是不允许的。
		if msg, _ := body["msg"].(string); !strings.Contains(msg, "支付中") {
			t.Fatalf("submission %d was refused unexpectedly: %v", index, body)
		}
	}
	if tradeNo == "" {
		t.Fatalf("no trade_no in any submission")
	}
	if accepted < 1 {
		t.Fatalf("no submission was accepted")
	}
	var orderCount int64
	if err := application.DB().Model(&paymentmodel.Order{}).
		Where("out_trade_no = ?", "ACC-DUP-1").Count(&orderCount).Error; err != nil {
		t.Fatal(err)
	}
	if orderCount != 1 {
		t.Fatalf("out_trade_no ACC-DUP-1 has %d orders, want exactly 1", orderCount)
	}

	// 50 concurrent cashier starts for the same order: only one may occupy it.
	const starts = 50
	startDurations := make([]time.Duration, starts)
	codes := make([]int, starts)
	var startWG sync.WaitGroup
	startAt := time.Now()
	for index := 0; index < starts; index++ {
		startWG.Add(1)
		go func(index int) {
			defer startWG.Done()
			sentAt := time.Now()
			code, _ := client.json(http.MethodPost, "/api/v1/cashier/orders/"+tradeNo+"/start", nil)
			startDurations[index] = time.Since(sentAt)
			codes[index] = code
		}(index)
	}
	startWG.Wait()
	startP95 := percentile95(startDurations)
	t.Logf("50 concurrent cashier starts: elapsed=%v p95=%v", time.Since(startAt), startP95)
	if !raceEnabled && startP95 > 200*time.Millisecond {
		t.Fatalf("P95 for concurrent starts is %v, want ≤ 200ms", startP95)
	}
	var succeeded int
	for _, code := range codes {
		if code == http.StatusOK {
			succeeded++
		}
	}
	if succeeded > 1 {
		t.Fatalf("%d concurrent starts succeeded, want at most 1", succeeded)
	}
	var attempts int64
	if err := application.DB().Model(&paymentmodel.Attempt{}).
		Where("order_id = (SELECT id FROM payment_orders WHERE trade_no = ?)", tradeNo).Count(&attempts).Error; err != nil {
		t.Fatal(err)
	}
	if attempts > 1 {
		t.Fatalf("%d attempts recorded for one order, want at most 1", attempts)
	}
}

// TestAcceptanceExpiredOrderIsNotPayable drives an order past its own expiry and
// checks the three surfaces agree: the cashier refuses to start it, the public
// order view reports it as not payable, and a channel callback for it is refused
// without booking a ledger entry or an outbox notification.
func TestAcceptanceExpiredOrderIsNotPayable(t *testing.T) {
	if testing.Short() {
		t.Skip("acceptance harness runs the full HTTP stack; skipped in -short")
	}
	client, application := newE2EApplicationNamed(t, "acceptance-expired")
	merchantID, pid, key := acceptanceMerchant(t, client, application, "accept-b@example.com")
	_ = merchantID

	form := signedOrderForm(key, "ACC-EXPIRED-1", pid)
	_, body := client.form("/mapi.php", form)
	if jsonInt(t, body["code"]) != 1 {
		t.Fatalf("create expired candidate: %v", body)
	}
	tradeNo := jsonString(t, body["trade_no"])

	// Push the order past its own expires_at, exactly the way a shortened
	// 有效期 leaves an in-flight order: the row keeps its status, only the
	// stored deadline moves into the past.
	if err := application.DB().Model(&paymentmodel.Order{}).
		Where("trade_no = ?", tradeNo).
		Update("expires_at", time.Now().UTC().Add(-time.Minute)).Error; err != nil {
		t.Fatal(err)
	}

	// 1. Cashier start refuses with 410 (or a plain 409 for a paid state, but
	// here it is pending, so it must be the expiry answer).
	code, startBody := client.json(http.MethodPost, "/api/v1/cashier/orders/"+tradeNo+"/start", nil)
	if code != http.StatusGone || startBody["code"] != "order_expired" {
		t.Fatalf("expired cashier start = %d %v", code, startBody)
	}

	// 2. Public order view reports expired, not pending.
	code, orderView := client.json(http.MethodGet, "/api/v1/cashier/orders/"+tradeNo, nil)
	if code != http.StatusOK || orderView["status"] != string(paymentmodel.StatusExpired) {
		t.Fatalf("expired order view = %d %v", code, orderView)
	}

	// 3. A callback for the expired order must not be booked. The sandbox
	// completion queue is the in-process equivalent of a channel callback.
	code, completeBody := client.json(http.MethodPost, "/api/v1/sandbox/orders/"+tradeNo+"/complete", nil)
	if code != http.StatusConflict {
		t.Fatalf("expired sandbox completion = %d %v", code, completeBody)
	}
	var stored paymentmodel.Order
	if err := application.DB().First(&stored, "trade_no = ?", tradeNo).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Status != paymentmodel.StatusPending || stored.PaidAt != nil {
		t.Fatalf("expired order was mutated: status=%s paid_at=%v", stored.Status, stored.PaidAt)
	}
	if stored.ExpiresAt.IsZero() {
		t.Fatal("expiry was cleared unexpectedly")
	}

	// 4. No ledger entries or merchant notifications were produced: the expired
	// callback must not have reached the settlement path at all.
	var transactions int64
	if err := application.DB().Table("ledger_transactions").
		Where("reference_id = ?", stored.ID).Count(&transactions).Error; err != nil {
		t.Fatal(err)
	}
	if transactions != 0 {
		t.Fatalf("%d ledger transactions booked for an expired order", transactions)
	}
	var notifications int64
	if err := application.DB().Table("outbox_messages").
		Where("aggregate_id = ?", stored.ID).Count(&notifications).Error; err != nil {
		t.Fatal(err)
	}
	if notifications != 0 {
		t.Fatalf("%d merchant notifications queued for an expired order", notifications)
	}
}
