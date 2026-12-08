package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rajputomsingh/relay/internal/lifecycle"
	"github.com/rajputomsingh/relay/internal/tenant"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// serveReplayFor posts a replay request for an arbitrary event ID through
// a registered mux with the standard test tenant context.
func serveReplayFor(
	t *testing.T,
	mux http.Handler,
	eventID bson.ObjectID,
) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(
		http.MethodPost,
		"/v1/events/"+eventID.Hex()+"/replay",
		nil,
	)
	req.Header.Set("Authorization", "Bearer "+testAPIKey)
	req = req.WithContext(tenant.WithTenant(
		req.Context(),
		tenant.TenantID(testTenantID),
	))

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

// TestReplay100ConcurrentEventsConverge mirrors acceptance A5/A1 at the
// handler+Mongo level: 100 failed events are replayed concurrently.
// Every request must be accepted, the whole burst must finish well inside
// 5s, each event must end with exactly one replay cycle and a released
// claim, and each child delivery must be requeued with cycle 1 and
// attempts reset.
func TestReplay100ConcurrentEventsConverge(t *testing.T) {
	_, db := connectTestDB(t, "relay_replay_100_concurrent")
	ctx := context.Background()

	events := db.Collection("events")
	deliveries := db.Collection("deliveries")
	attempts := db.Collection("delivery_attempts")
	aggregator := lifecycle.NewAggregator(events, deliveries)
	handler := NewEventsHandler(events, deliveries, nil, aggregator)

	mux := http.NewServeMux()
	handler.Register(mux)

	const eventCount = 100
	sharedEndpoint := bson.NewObjectID()
	now := time.Now().UTC()
	eventIDs := make([]bson.ObjectID, eventCount)

	for i := 0; i < eventCount; i++ {
		eventID := bson.NewObjectID()
		eventIDs[i] = eventID

		if _, err := events.InsertOne(ctx, bson.M{
			"_id":                   eventID,
			"tenant_id":             testTenantID,
			"source":                "burst-test",
			"event_type":            "test.burst",
			"data":                  bson.M{"i": i},
			"idempotency_key":       "burst-replay-" + eventID.Hex(),
			"received_at":           now,
			"status":                "accepted",
			"delivery_status":       lifecycle.StatusFailed,
			"fanout_status":         "completed",
			"fanout_expected_count": 1,
			"fanout_completed_at":   now,
		}); err != nil {
			t.Fatalf("seed event %d: %v", i, err)
		}

		if _, err := deliveries.InsertOne(ctx, bson.M{
			"_id":          bson.NewObjectID(),
			"tenant_id":    testTenantID,
			"event_id":     eventID,
			"endpoint_id":  sharedEndpoint,
			"status":       "failed",
			"attempts":     3,
			"max_attempts": 3,
			"failed_at":    now,
			"last_error":   "prior failure",
			"created_at":   now,
			"updated_at":   now,
		}); err != nil {
			t.Fatalf("seed delivery %d: %v", i, err)
		}
	}

	type result struct {
		code     int
		duration time.Duration
		cycle    int
		requeued int64
	}

	results := make([]result, eventCount)
	start := make(chan struct{})
	var wg sync.WaitGroup

	burstStart := time.Now()
	for i := 0; i < eventCount; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			reqStart := time.Now()
			rec := serveReplayFor(t, mux, eventIDs[i])
			results[i] = result{
				code:     rec.Code,
				duration: time.Since(reqStart),
			}
			if rec.Code == http.StatusAccepted {
				var body map[string]any
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err == nil {
					if c, ok := body["replay_cycle"].(float64); ok {
						results[i].cycle = int(c)
					}
					if n, ok := body["deliveries_requeued"].(float64); ok {
						results[i].requeued = int64(n)
					}
				}
			}
		}(i)
	}

	close(start)
	wg.Wait()
	wall := time.Since(burstStart)

	if wall > 5*time.Second {
		t.Fatalf("100 concurrent replays took %v; budget is 5s", wall)
	}
	t.Logf("100 concurrent replays wall=%v", wall)

	// P95 of per-request handler time, reported for visibility.
	durations := make([]time.Duration, 0, eventCount)
	accepted := 0
	for i, r := range results {
		if r.code != http.StatusAccepted {
			t.Errorf("event %d (%s): replay status = %d, want 202",
				i, eventIDs[i].Hex(), r.code)
			continue
		}
		accepted++
		durations = append(durations, r.duration)
		if r.cycle != 1 {
			t.Errorf("event %d: response replay_cycle = %d, want 1", i, r.cycle)
		}
		if r.requeued != 1 {
			t.Errorf("event %d: deliveries_requeued = %d, want 1", i, r.requeued)
		}
	}
	if accepted != eventCount {
		t.Fatalf("accepted = %d, want %d", accepted, eventCount)
	}

	sortDurations(durations)
	p95 := durations[len(durations)*95/100]
	t.Logf("per-request replay latency: p50=%v p95=%v max=%v",
		durations[len(durations)/2], p95, durations[len(durations)-1])
	if p95 > time.Second {
		t.Errorf("handler P95 = %v; Go-level guard bound is 1s (strict 300ms is enforced against the built server)", p95)
	}

	// Every parent must have exactly one cycle and no lingering claim.
	for i, eventID := range eventIDs {
		var parent bson.M
		if err := events.FindOne(ctx, bson.M{"_id": eventID}).Decode(&parent); err != nil {
			t.Fatalf("read parent %d: %v", i, err)
		}
		if got, _ := parent["replay_count"].(int32); got != 1 {
			t.Errorf("event %d: replay_count = %v, want 1", i, parent["replay_count"])
		}
		if _, present := parent["replay_in_flight"]; present {
			t.Errorf("event %d: replay_in_flight not released: %v", i, parent["replay_in_flight"])
		}
		if _, present := parent["replay_claim_token"]; present {
			t.Errorf("event %d: replay_claim_token not released", i)
		}
	}

	// Every child must be pending, reset, and stamped with cycle 1.
	pendingCycle1, err := deliveries.CountDocuments(ctx, bson.M{
		"event_id":     bson.M{"$in": eventIDs},
		"tenant_id":    testTenantID,
		"status":       "pending",
		"attempts":     int32(0),
		"replay_cycle": int32(1),
	})
	if err != nil {
		t.Fatalf("count requeued children: %v", err)
	}
	if pendingCycle1 != eventCount {
		t.Errorf("requeued cycle-1 children = %d, want %d", pendingCycle1, eventCount)
	}

	// No attempt documents are created by the replay handler itself.
	attemptCount, err := attempts.CountDocuments(ctx, bson.M{"event_id": bson.M{"$in": eventIDs}})
	if err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attemptCount != 0 {
		t.Errorf("replay must not write attempt records; found %d", attemptCount)
	}
}

// sortDurations sorts durations ascending (small insertion sort is enough
// for 100 elements and avoids importing sort in the test body).
func sortDurations(ds []time.Duration) {
	for i := 1; i < len(ds); i++ {
		for j := i; j > 0 && ds[j-1] > ds[j]; j-- {
			ds[j-1], ds[j] = ds[j], ds[j-1]
		}
	}
}

// TestReplayFreshTokenClaimRejects verifies that a fresh claim carrying
// the new token field is rejected with 409 and leaves the event failed.
func TestReplayFreshTokenClaimRejects(t *testing.T) {
	f := newReplayFixture(t, "relay_replay_fresh_token_claim", 1, 1)
	ctx := context.Background()

	if _, err := f.events.UpdateOne(ctx,
		bson.M{"_id": f.eventID},
		bson.M{"$set": bson.M{
			"replay_in_flight":   true,
			"replay_claimed_at":  time.Now().UTC().Add(-5 * time.Second),
			"replay_claim_token": "active-generation-token",
			"replay_count":       int32(3),
		}},
	); err != nil {
		t.Fatalf("seed fresh token claim: %v", err)
	}

	rec := f.serveReplay(t)
	if rec.Code != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", rec.Code, rec.Body.String())
	}

	var parent bson.M
	if err := f.events.FindOne(ctx, bson.M{"_id": f.eventID}).Decode(&parent); err != nil {
		t.Fatalf("read parent: %v", err)
	}
	if got, _ := parent["replay_count"].(int32); got != 3 {
		t.Errorf("replay_count = %v, want 3 (rejected request must not increment)", got)
	}
	if got, _ := parent["replay_claim_token"].(string); got != "active-generation-token" {
		t.Errorf("claim token = %q, want active-generation-token (must be untouched)", got)
	}
	if got, _ := parent["delivery_status"].(string); got != lifecycle.StatusFailed {
		t.Errorf("delivery_status = %q, want failed", got)
	}
}
