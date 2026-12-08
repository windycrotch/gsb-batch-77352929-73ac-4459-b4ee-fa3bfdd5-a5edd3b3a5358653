package internal

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/rasadov/EcommerceAPI/payment/config"
	"github.com/rasadov/EcommerceAPI/settlement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// signWebhookBody reproduces the provider signature checked by
// dodoClient.verifyWebhookSignature (HMAC-SHA256 hex over the raw body with
// the configured webhook secret).
func signWebhookBody(t *testing.T, secret string, body []byte) string {
	t.Helper()
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

func signedWebhookPayload(t *testing.T, eventType, paymentID string, orderID uint64) ([]byte, string) {
	t.Helper()
	payload := map[string]any{
		"type": eventType,
		"data": map[string]any{
			"payment_id":     paymentID,
			"status":         "succeeded",
			"total_amount":   1000,
			"settled_amount": 1000,
			"currency":       "USD",
			"customer": map[string]any{
				"customer_id": "cust-http-1",
				"email":       "buyer@example.com",
				"name":        "Buyer",
			},
			"metadata": map[string]any{
				"order_id": orderID,
				"user_id":  42,
			},
		},
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	return body, signWebhookBody(t, config.DodoWebhookSecret, body)
}

// TestWebhookHTTPEntry drives the REAL HTTP entrypoint (WebhookServer over
// httptest) with a real HMAC-verifying dodo client, the real paymentService
// parsing path and the wired CallbackPipeline. It proves the acceptance
// scenarios pass through the production entry protocol rather than only
// through in-process doubles (anti-shortcut guard G2).
func TestWebhookHTTPEntry(t *testing.T) {
	oldSecret := config.DodoWebhookSecret
	config.DodoWebhookSecret = "unit-test-webhook-secret"
	t.Cleanup(func() { config.DodoWebhookSecret = oldSecret })

	repo := &fakeTxRepository{}
	orders := settlement.NewMemoryOrderStore()
	orders.PutOrder(8001, settlement.StatusPending)
	pusher := settlement.NewMemoryOrderPusher(orders)
	pipe := NewCallbackPipelineWithPusher(repo, pusher, fastTimingOptions()...)
	t.Cleanup(func() { _ = pipe.Close() })

	// Real payment service with the real Dodo client (network unused by
	// HandleWebhook; only HMAC verification + JSON parsing run).
	dodoClient := NewDodoClient("", false)
	svc := NewPaymentService(dodoClient, repo)

	ws := &WebhookServer{
		service:     svc,
		orderClient: nil, // pipeline owns order delivery in this test
		pipeline:    pipe,
	}

	post := func(body []byte, signature string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/webhook/payment", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("webhook-signature", signature)
		rec := httptest.NewRecorder()
		ws.HandlePaymentWebhook(rec, req)
		return rec
	}

	// --- First delivery of a successful payment: effective, 200 + ack JSON.
	body, sig := signedWebhookPayload(t, "payment.succeeded", "pay-http-1", 8001)
	rec := post(body, sig)
	require.Equal(t, http.StatusOK, rec.Code, "first callback should be acknowledged: %s", rec.Body.String())
	assert.Contains(t, rec.Header().Get("Content-Type"), "application/json")

	var ack1 CallbackHTTPResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &ack1))
	assert.Equal(t, "OK", ack1.Code)
	assert.Equal(t, "pay:pay-http-1", ack1.Key)
	assert.Equal(t, uint64(8001), ack1.OrderID)
	assert.Equal(t, "Success", ack1.Status)
	assert.True(t, ack1.Effective)
	assert.False(t, ack1.Duplicate)

	// --- Two repeated deliveries with the same signed body: same result.
	for i := 0; i < 2; i++ {
		rec = post(body, sig)
		require.Equal(t, http.StatusOK, rec.Code)
		var ack CallbackHTTPResponse
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &ack))
		assert.True(t, ack.Duplicate, "repeat #%d must be idempotent", i+1)
		assert.False(t, ack.Effective)
		assert.Equal(t, "Success", ack.Status, "duplicate returns first status")
		assert.Equal(t, "pay:pay-http-1", ack.Key)
	}

	require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 5*time.Second))
	assert.Equal(t, 1, repo.transactionCount(), "HTTP duplicates must not create extra transaction rows")
	st, ok := orders.StatusOf(8001)
	require.True(t, ok)
	assert.Equal(t, settlement.StatusSuccess, st)
	assert.Equal(t, 1, orders.TransitionCount(8001))

	// --- Invalid signature is rejected at the entry and never reaches pipeline.
	badBody, _ := signedWebhookPayload(t, "payment.succeeded", "pay-http-bad", 8002)
	rec = post(badBody, "deadbeef")
	assert.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Equal(t, 1, repo.transactionCount(), "rejected callback must not be recorded")

	// --- Early callback over HTTP for an order that does not exist yet.
	earlyBody, earlySig := signedWebhookPayload(t, "payment.succeeded", "pay-http-early", 8002)
	rec = post(earlyBody, earlySig)
	require.Equal(t, http.StatusOK, rec.Code)
	var earlyAck CallbackHTTPResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &earlyAck))
	assert.True(t, earlyAck.Effective)

	waitFor(t, 2*time.Second, 5*time.Millisecond, "http early pending", func() bool {
		return pipe.Ingress().Pending().Len() == 1
	})
	orders.PutOrder(8002, settlement.StatusPending)
	require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 5*time.Second))

	st2, ok := orders.StatusOf(8002)
	require.True(t, ok)
	assert.Equal(t, settlement.StatusSuccess, st2, "HTTP early callback must be attached after order appears")
	assert.Equal(t, 2, repo.transactionCount())

	// --- A failed callback over HTTP drives a separate order to Failed.
	failBody, failSig := signedWebhookPayload(t, "payment.failed", "pay-http-fail", 8003)
	orders.PutOrder(8003, settlement.StatusPending)
	rec = post(failBody, failSig)
	require.Equal(t, http.StatusOK, rec.Code)
	var failAck CallbackHTTPResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &failAck))
	assert.Equal(t, "Failed", failAck.Status)
	require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 5*time.Second))
	st3, _ := orders.StatusOf(8003)
	assert.Equal(t, settlement.StatusFailed, st3)
}
