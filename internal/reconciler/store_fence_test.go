package reconciler

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// TestReleaseStaleReplayClaimsStore verifies the reconciler store's
// background replay-claim reaper is age-bounded and clears the token.
func TestReleaseStaleReplayClaimsStore(t *testing.T) {
	db := newReconcilerTestDB(t, "relay_reconciler_replay_claims")
	ctx := context.Background()
	eventsCol := db.Collection("events")

	now := time.Now().UTC()
	freshID := bson.NewObjectID()
	oldID := bson.NewObjectID()

	for _, seed := range []struct {
		id        bson.ObjectID
		claimedAt time.Time
		token     string
	}{
		{freshID, now.Add(-5 * time.Second), "fresh-token"},
		{oldID, now.Add(-2 * time.Minute), "old-token"},
	} {
		if _, err := eventsCol.InsertOne(ctx, bson.M{
			"_id":                seed.id,
			"tenant_id":          reconcilerTestTenant,
			"delivery_status":    "failed",
			"replay_in_flight":   true,
			"replay_claimed_at":  seed.claimedAt,
			"replay_claim_token": seed.token,
		}); err != nil {
			t.Fatalf("seed event: %v", err)
		}
	}

	store := NewStore(db)
	released, err := store.ReleaseStaleReplayClaims(ctx, now, 30*time.Second)
	if err != nil {
		t.Fatalf("ReleaseStaleReplayClaims: %v", err)
	}
	if released != 1 {
		t.Fatalf("released = %d, want 1", released)
	}

	var fresh bson.M
	if err := eventsCol.FindOne(ctx, bson.M{"_id": freshID}).Decode(&fresh); err != nil {
		t.Fatalf("read fresh: %v", err)
	}
	if fresh["replay_claim_token"] != "fresh-token" {
		t.Errorf("fresh claim must survive, token=%v", fresh["replay_claim_token"])
	}

	var old bson.M
	if err := eventsCol.FindOne(ctx, bson.M{"_id": oldID}).Decode(&old); err != nil {
		t.Fatalf("read old: %v", err)
	}
	if _, present := old["replay_in_flight"]; present {
		t.Error("old claim should be cleared")
	}
	if _, present := old["replay_claim_token"]; present {
		t.Error("old claim token should be cleared")
	}
}

// TestResetExpiredLeasesConcurrentCallsExactlyOnce verifies that many
// concurrent fenced resets of the same expired lease result in exactly
// one reset: the first generation's CAS wins and the rest miss the
// scanned token / status guard.
func TestResetExpiredLeasesConcurrentCallsExactlyOnce(t *testing.T) {
	db := newReconcilerTestDB(t, "relay_reconciler_reset_concurrent")
	ctx := context.Background()
	deliveriesCol := db.Collection("deliveries")

	deliveryID := bson.NewObjectID()
	now := time.Now().UTC()
	if _, err := deliveriesCol.InsertOne(ctx, bson.M{
		"_id":         deliveryID,
		"tenant_id":   reconcilerTestTenant,
		"status":      "processing",
		"lease_until": now.Add(-time.Minute),
		"lease_token": "old-token",
		"attempts":    1,
	}); err != nil {
		t.Fatalf("seed delivery: %v", err)
	}

	store := NewStore(db)
	const callers = 8
	var wg sync.WaitGroup
	var totalModified atomic.Int64
	errs := make(chan error, callers)

	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			modified, err := store.ResetExpiredLeases(ctx, now)
			if err != nil {
				errs <- err
				return
			}
			totalModified.Add(modified)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent ResetExpiredLeases error: %v", err)
	}

	if got := totalModified.Load(); got != 1 {
		t.Errorf("total modified across %d concurrent calls = %d, want exactly 1", callers, got)
	}

	var doc bson.M
	if err := deliveriesCol.FindOne(ctx, bson.M{"_id": deliveryID}).Decode(&doc); err != nil {
		t.Fatalf("read delivery: %v", err)
	}
	if doc["status"] != "pending" {
		t.Errorf("status = %v, want pending", doc["status"])
	}
	if _, present := doc["lease_token"]; present {
		t.Error("lease_token should be unset")
	}
}

// TestResetExpiredLeasesConcurrentWithClaimStress hammers the fenced
// reclaimer against simulated new-lease takeovers. The invariant under
// test: the reclaimer never errors and every document ends in a coherent
// lease state (pending has no lease; processing has a fresh token and a
// future lease).
func TestResetExpiredLeasesConcurrentWithClaimStress(t *testing.T) {
	db := newReconcilerTestDB(t, "relay_reconciler_fence_stress")
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	deliveriesCol := db.Collection("deliveries")
	const docs = 24
	now := time.Now().UTC()

	for i := 0; i < docs; i++ {
		if _, err := deliveriesCol.InsertOne(ctx, bson.M{
			"_id":          bson.NewObjectID(),
			"tenant_id":    reconcilerTestTenant,
			"event_id":     bson.NewObjectID(),
			"endpoint_id":  bson.NewObjectID(),
			"status":       "processing",
			"lease_until":  now.Add(-time.Minute),
			"lease_token":  fmt.Sprintf("old-token-%d", i),
			"attempts":     1,
			"max_attempts": 3,
		}); err != nil {
			t.Fatalf("seed delivery %d: %v", i, err)
		}
	}

	store := NewStore(db)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var resetCalls, claimCalls atomic.Int64
	var unexpectedErrors atomic.Int64

	// Reclaimers: repeatedly run the fenced reset with a moving clock.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := store.ResetExpiredLeases(ctx, time.Now().UTC()); err != nil {
					unexpectedErrors.Add(1)
					t.Errorf("ResetExpiredLeases: %v", err)
					return
				}
				resetCalls.Add(1)
			}
		}()
	}

	// New-lease takeovers: atomically claim expired processing docs with
	// a fresh token and a future lease, mirroring delivery.Worker.claim.
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				claimCtx, claimCancel := context.WithTimeout(ctx, 2*time.Second)
				claimNow := time.Now().UTC()
				token := bson.NewObjectID().Hex()
				single := deliveriesCol.FindOneAndUpdate(
					claimCtx,
					bson.M{
						"tenant_id":   reconcilerTestTenant,
						"status":      "processing",
						"lease_until": bson.M{"$lte": claimNow},
					},
					bson.M{"$set": bson.M{
						"status":      "processing",
						"lease_until": claimNow.Add(30 * time.Second),
						"lease_token": token,
						"updated_at":  claimNow,
					}},
				)
				var claimed bson.M
				decodeErr := single.Decode(&claimed)
				claimCancel()
				if decodeErr == nil {
					claimCalls.Add(1)
				}
			}
		}()
	}

	time.Sleep(2 * time.Second)
	close(stop)
	wg.Wait()

	if unexpectedErrors.Load() != 0 {
		t.Fatalf("reclaimer reported %d errors", unexpectedErrors.Load())
	}
	t.Logf("stress: reset calls=%d claim calls=%d", resetCalls.Load(), claimCalls.Load())

	// Drain any remaining expired leases with a final fenced pass.
	if _, err := store.ResetExpiredLeases(ctx, time.Now().UTC()); err != nil {
		t.Fatalf("final reset pass: %v", err)
	}

	cursor, err := deliveriesCol.Find(ctx, bson.M{"tenant_id": reconcilerTestTenant})
	if err != nil {
		t.Fatalf("scan deliveries: %v", err)
	}
	defer cursor.Close(ctx)

	checked := 0
	for cursor.Next(ctx) {
		var d struct {
			Status     string     `bson:"status"`
			LeaseToken string     `bson:"lease_token"`
			LeaseUntil *time.Time `bson:"lease_until"`
		}
		if err := cursor.Decode(&d); err != nil {
			t.Fatalf("decode delivery: %v", err)
		}
		checked++
		switch d.Status {
		case "pending":
			if d.LeaseToken != "" || d.LeaseUntil != nil {
				t.Errorf("pending doc still carries lease: token=%q until=%v",
					d.LeaseToken, d.LeaseUntil)
			}
		case "processing":
			if d.LeaseToken == "" {
				t.Error("processing doc has empty lease_token")
			}
			if d.LeaseUntil == nil || !d.LeaseUntil.After(time.Now().Add(-time.Second)) {
				t.Errorf("processing doc lease not future: %v", d.LeaseUntil)
			}
		default:
			t.Errorf("unexpected final status %q", d.Status)
		}
	}
	if checked != docs {
		t.Errorf("checked %d docs, want %d", checked, docs)
	}
}
