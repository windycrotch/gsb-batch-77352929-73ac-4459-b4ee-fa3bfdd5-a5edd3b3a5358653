package internal

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"time"

	order "github.com/rasadov/EcommerceAPI/order/client"
	"github.com/rasadov/EcommerceAPI/settlement"
)

// WebhookServer serves payment-provider callbacks. When Pipeline is wired
// (production and the local acceptance sample) every callback goes through the
// idempotent convergence pipeline: one effective ledger entry per payment,
// stable duplicate response, bounded wait-and-attach and recoverable order
// delivery. When Pipeline is nil the original direct path is retained.
type WebhookServer struct {
	service     Service
	orderClient *order.Client
	pipeline    *CallbackPipeline
}

// CallbackHTTPResponse is the stable body returned to the payment platform.
// Repeated deliveries of the same payment receive the same status as the first
// effective delivery; the flags let the caller observe idempotency.
type CallbackHTTPResponse struct {
	Code      string `json:"code"`
	Key       string `json:"key"`
	OrderID   uint64 `json:"order_id"`
	Status    string `json:"status"`
	Effective bool   `json:"effective"`
	Duplicate bool   `json:"duplicate"`
	Conflict  bool   `json:"conflict"`
}

// HandlePaymentWebhook is the HTTP entrypoint for provider callbacks.
func (s *WebhookServer) HandlePaymentWebhook(w http.ResponseWriter, r *http.Request) {
	if s.pipeline != nil {
		s.handleIdempotentWebhook(w, r)
		return
	}
	s.handleLegacyWebhook(w, r)
}

// handleLegacyWebhook preserves the original behaviour for deployments that
// have not wired the convergence pipeline.
func (s *WebhookServer) handleLegacyWebhook(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	transaction, err := s.service.HandlePaymentWebhook(ctx, w, r)
	if err != nil {
		log.Println(err.Error())
		return
	}

	if s.orderClient != nil {
		err = s.orderClient.UpdateOrderStatus(ctx, transaction.OrderId, transaction.Status)
		if err != nil {
			log.Println(err.Error())
		}
	}
}

// handleIdempotentWebhook verifies/parses the callback and hands the
// transaction to the convergence pipeline. The pipeline's Handle call is
// fast and non-blocking with respect to order delivery; failures here return
// 5xx so the provider retries, and retries are safe due to idempotency.
func (s *WebhookServer) handleIdempotentWebhook(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	transaction, err := s.service.ParsePaymentWebhook(ctx, w, r)
	if err != nil {
		// The parser has already written an appropriate HTTP error for
		// malformed method/body/signature/JSON; just record it.
		log.Printf("payment webhook rejected: %v", err)
		return
	}

	ack, err := s.pipeline.HandleTransaction(ctx, transaction)
	if err != nil {
		log.Printf("payment callback convergence failed key=%s order=%d: %v",
			CallbackKey(transaction), transaction.OrderId, err)
		http.Error(w, "callback processing failed", http.StatusInternalServerError)
		return
	}

	writeCallbackAck(w, http.StatusOK, ack)
}

func writeCallbackAck(w http.ResponseWriter, status int, ack settlement.Ack) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(CallbackHTTPResponse{
		Code:      "OK",
		Key:       ack.Key,
		OrderID:   ack.OrderID,
		Status:    string(ack.Status),
		Effective: ack.Effective,
		Duplicate: ack.Duplicate,
		Conflict:  ack.Conflict,
	})
}
