package delivery

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestClaimGuardDoesNotRedeliverExhaustedResetDelivery simulates the
// reclaim/replay convergence edge: an expired processing delivery whose
// attempt budget is exhausted is reset to pending by a recovery path
// (the token-fenced reconciler reset). The next claim must terminal-fail
// it WITHOUT sending another HTTP request, leaving attempts at
// max_attempts (monotonic) and the parent aggregator consistent.
func TestClaimGuardDoesNotRedeliverExhaustedResetDelivery(t *testing.T) {
	db := newWorkerIntegrationDB(t)

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	eventID := insertWorkerIntegrationEvent(t, db.events)
	endpointID := insertWorkerIntegrationEndpoint(t, db.endpoints, server.URL, "", 3)
	deliveryID := insertWorkerIntegrationDelivery(t, db.deliveries, eventID, endpointID, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Simulate a recovery reset of an exhausted lease: status pending,
	// attempts already at max, lease fields cleared.
	if _, err := db.deliveries.UpdateOne(ctx,
		bson.M{"_id": deliveryID},
		bson.M{"$set": bson.M{
			"status":       StatusPending,
			"attempts":     3,
			"max_attempts": 3,
			"updated_at":   time.Now().UTC(),
		},
			"$unset": bson.M{"lease_until": "", "lease_token": "", "next_attempt_at": ""},
		},
	); err != nil {
		t.Fatalf("prepare exhausted reset delivery: %v", err)
	}

	worker := newIntegrationWorker(db, time.Second)
	err := worker.processOne(context.Background())
	if err == nil {
		t.Fatal("processOne should return mongo.ErrNoDocuments after terminal guard")
	}

	if got := requests.Load(); got != 0 {
		t.Errorf("receiver saw %d requests; exhausted delivery must not be sent again", got)
	}

	state := readWorkerDeliveryState(t, db.deliveries, deliveryID)
	if state.Status != StatusFailed {
		t.Errorf("status = %q; want failed", state.Status)
	}
	if state.Attempts != 3 {
		t.Errorf("attempts = %d; want 3 (must stay at max, not 4)", state.Attempts)
	}
	if state.MaxAttempts != 3 {
		t.Errorf("max_attempts = %d; want 3", state.MaxAttempts)
	}
	if state.LeaseToken != "" || state.LeaseUntil != nil {
		t.Errorf("lease must be cleared after terminal guard write: token=%q until=%v",
			state.LeaseToken, state.LeaseUntil)
	}

	// The parent event must have been aggregated to failed as well.
	var event struct {
		DeliveryStatus string `bson:"delivery_status"`
	}
	if err := db.events.FindOne(ctx, bson.M{"_id": eventID}).Decode(&event); err != nil {
		t.Fatalf("read event: %v", err)
	}
	if event.DeliveryStatus != "failed" {
		t.Errorf("parent delivery_status = %q; want failed", event.DeliveryStatus)
	}
}

// TestClaimGuardAllowsFinalAttemptBelowBudget ensures the guard does not
// block the legitimate last attempt (attempts == max-1).
func TestClaimGuardAllowsFinalAttemptBelowBudget(t *testing.T) {
	db := newWorkerIntegrationDB(t)

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	eventID := insertWorkerIntegrationEvent(t, db.events)
	endpointID := insertWorkerIntegrationEndpoint(t, db.endpoints, server.URL, "", 3)
	deliveryID := insertWorkerIntegrationDelivery(t, db.deliveries, eventID, endpointID, 3)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := db.deliveries.UpdateOne(ctx,
		bson.M{"_id": deliveryID},
		bson.M{"$set": bson.M{"attempts": 2}},
	); err != nil {
		t.Fatalf("set attempts=2: %v", err)
	}

	worker := newIntegrationWorker(db, time.Second)
	if err := worker.processOne(context.Background()); err != nil {
		t.Fatalf("final attempt (2<3) should proceed: %v", err)
	}
	if got := requests.Load(); got != 1 {
		t.Errorf("receiver saw %d requests; want 1", got)
	}
	state := readWorkerDeliveryState(t, db.deliveries, deliveryID)
	if state.Status != StatusDelivered {
		t.Errorf("status = %q; want delivered", state.Status)
	}
}
