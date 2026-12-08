package internal

import (
	"context"
	"fmt"

	order "github.com/rasadov/EcommerceAPI/order/client"
	"github.com/rasadov/EcommerceAPI/payment/models"
	"github.com/rasadov/EcommerceAPI/settlement"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CallbackPipeline is the payment-service entry point for the convergent
// callback flow. It adapts the transport-agnostic settlement kernel to the
// existing payment transaction model, the GORM transaction repository and
// the gRPC order client.
//
// It is the production replacement for the old "parse -> blind insert ->
// best-effort synchronous order call" webhook path:
//
//   - CallbackKey gives every provider payment a stable idempotency identity;
//   - the kernel ledger coalesces concurrent/duplicate deliveries and the
//     repository sink writes the effective transaction row exactly once;
//   - every effective callback is queued in the outbox and delivered to the
//     order service with backoff, bounded wait-and-attach for early callbacks
//     and automatic catch-up after downstream outages.
type CallbackPipeline struct {
	ingress *settlement.Ingress
}

// CallbackKey returns the stable idempotency key for a parsed transaction.
// The provider payment id is the natural identity of one payment; callers
// may also construct keys directly with settlement.Callback.Key.
func CallbackKey(tx *models.Transaction) string {
	if tx == nil {
		return ""
	}
	if tx.PaymentId != "" {
		return "pay:" + tx.PaymentId
	}
	return fmt.Sprintf("order:%d:status:%s", tx.OrderId, tx.Status)
}

// CallbackFromTransaction maps the persisted-domain transaction to a kernel
// callback, normalising the provider status to the canonical state machine.
func CallbackFromTransaction(tx *models.Transaction) (settlement.Callback, error) {
	if tx == nil {
		return settlement.Callback{}, fmt.Errorf("callback transaction is nil")
	}
	canonical, ok := settlement.NormalizeStatus(tx.Status)
	if !ok {
		return settlement.Callback{}, fmt.Errorf("unrecognised payment status %q for payment %s", tx.Status, tx.PaymentId)
	}
	return settlement.Callback{
		Key:          CallbackKey(tx),
		OrderID:      tx.OrderId,
		PaymentID:    tx.PaymentId,
		UserID:       tx.UserId,
		CustomerID:   tx.CustomerId,
		TotalPrice:   tx.TotalPrice,
		SettledPrice: tx.SettledPrice,
		Currency:     tx.Currency,
		Status:       canonical,
		RawStatus:    tx.Status,
	}, nil
}

// NewCallbackPipeline builds the production pipeline backed by the existing
// transaction Repository and the order gRPC client. Timing uses the
// production defaults of the kernel (fast enough for the latency budget while
// keeping retry/attach intervals gentle).
func NewCallbackPipeline(repo Repository, orderClient *order.Client, opts ...settlement.Option) *CallbackPipeline {
	var pusher settlement.OrderPusher = NewGRPCOrderPusher(orderClient)
	return NewCallbackPipelineWithPusher(repo, pusher, opts...)
}

// NewCallbackPipelineWithPusher builds a pipeline with an explicit order
// pusher. It is used by tests and the local sample to inject in-process or
// flaky order endpoints while still going through the same kernel and the
// same repository record adapter.
func NewCallbackPipelineWithPusher(repo Repository, pusher settlement.OrderPusher, opts ...settlement.Option) *CallbackPipeline {
	var records settlement.RecordStore
	if repo != nil {
		records = &repositoryRecordSink{repo: repo}
	}
	ing := settlement.NewIngress(records, pusher, opts...)
	return &CallbackPipeline{ingress: ing}
}

// HandleTransaction runs one parsed webhook transaction through the pipeline
// and returns the stable acknowledgement (equal for every repeated delivery of
// the same payment).
func (p *CallbackPipeline) HandleTransaction(ctx context.Context, tx *models.Transaction) (settlement.Ack, error) {
	cb, err := CallbackFromTransaction(tx)
	if err != nil {
		return settlement.Ack{}, err
	}
	return p.ingress.Handle(ctx, cb)
}

// Ingress exposes the underlying kernel for metrics/inspection in tests and
// operational endpoints.
func (p *CallbackPipeline) Ingress() *settlement.Ingress { return p.ingress }

// Close stops the background delivery loop.
func (p *CallbackPipeline) Close() error {
	if p == nil || p.ingress == nil {
		return nil
	}
	return p.ingress.Close()
}

// repositoryRecordSink adapts the payment GORM Repository to the kernel
// RecordStore. The kernel's per-key ledger guarantees PutEffective is invoked
// at most once per key inside one instance, so RegisterTransaction (a plain
// insert of the transaction row) produces exactly one effective transaction
// record per payment.
type repositoryRecordSink struct {
	repo Repository
}

func (s *repositoryRecordSink) PutEffective(ctx context.Context, rec *settlement.Record) (bool, error) {
	tx := &models.Transaction{
		OrderId:      rec.OrderID,
		UserId:       rec.UserID,
		CustomerId:   rec.CustomerID,
		PaymentId:    rec.PaymentID,
		TotalPrice:   rec.TotalPrice,
		SettledPrice: rec.SettledPrice,
		Currency:     rec.Currency,
		Status:       string(rec.Status),
	}
	if err := s.repo.RegisterTransaction(ctx, tx); err != nil {
		return false, err
	}
	return true, nil
}

func (s *repositoryRecordSink) Get(ctx context.Context, key string) (*settlement.Record, error) {
	// The production repository has no key lookup; the kernel only consults
	// Get after a non-created PutEffective, which this sink never returns.
	return nil, settlement.ErrRecordNotFound
}

func (s *repositoryRecordSink) Count(ctx context.Context) (int, error) {
	// Not used by the delivery path; accounting counters live in the kernel
	// metrics and the transactions table is the system of record.
	return 0, nil
}

// GRPCOrderPusher delivers canonical status updates to the order service over
// the existing gRPC contract. It translates gRPC status codes into the
// kernel's classification sentinels so the dispatcher can park early
// callbacks (NotFound) and retry transient outages (Unavailable/Deadline).
type GRPCOrderPusher struct {
	client *order.Client
}

// NewGRPCOrderPusher wraps an order gRPC client.
func NewGRPCOrderPusher(client *order.Client) *GRPCOrderPusher {
	return &GRPCOrderPusher{client: client}
}

// PushOrderStatus implements settlement.OrderPusher.
func (p *GRPCOrderPusher) PushOrderStatus(ctx context.Context, cb settlement.Callback) error {
	if p.client == nil {
		return fmt.Errorf("%w: order gRPC client is nil", settlement.ErrDownstreamUnavailable)
	}
	err := p.client.UpdateOrderStatus(ctx, cb.OrderID, string(cb.Status))
	if err == nil {
		return nil
	}
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%w: %v", settlement.ErrDownstreamUnavailable, err)
	}
	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: order_id=%d: %s", settlement.ErrOrderNotFound, cb.OrderID, st.Message())
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return fmt.Errorf("%w: grpc=%s: %s", settlement.ErrDownstreamUnavailable, st.Code(), st.Message())
	default:
		// Any other failure (including a guarded terminal conflict surfaced as
		// an error by an older order server) is retried with backoff; the
		// receiver-side guard makes retries safe.
		return fmt.Errorf("%w: grpc=%s: %s", settlement.ErrDownstreamUnavailable, st.Code(), st.Message())
	}
}
