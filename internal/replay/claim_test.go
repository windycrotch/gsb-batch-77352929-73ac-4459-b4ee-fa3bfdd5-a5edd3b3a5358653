package replay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/rajputomsingh/relay/internal/lifecycle"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

const replayTestTenant = "replay-pkg-test-tenant"

type replayTestDB struct {
	client *mongo.Client
	db     *mongo.Database
	events *mongo.Collection
}

func newReplayTestDB(t *testing.T) replayTestDB {
	t.Helper()

	uri := os.Getenv("MONGODB_TEST_URI")
	if uri == "" {
		t.Skip("MONGODB_TEST_URI not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(options.Client().
		ApplyURI(uri).
		SetAppName("relay-replay-pkg-tests").
		SetServerSelectionTimeout(5 * time.Second))
	if err != nil {
		t.Fatalf("connect mongo: %v", err)
	}
	if err := client.Ping(ctx, readpref.Primary()); err != nil {
		_ = client.Disconnect(ctx)
		t.Fatalf("ping mongo: %v", err)
	}

	db := client.Database(fmt.Sprintf("rpt_%x", time.Now().UnixNano()))

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(
			context.Background(), 10*time.Second,
		)
		defer cleanupCancel()
		_ = db.Drop(cleanupCtx)
		_ = client.Disconnect(cleanupCtx)
	})

	return replayTestDB{
		client: client,
		db:     db,
		events: db.Collection("events"),
	}
}

func seedFailedEvent(t *testing.T, events *mongo.Collection) bson.ObjectID {
	t.Helper()

	id := bson.NewObjectID()
	now := time.Now().UTC()
	_, err := events.InsertOne(context.Background(), bson.M{
		"_id":             id,
		"tenant_id":       replayTestTenant,
		"source":          "replay-pkg-test",
		"event_type":      "test.replay",
		"idempotency_key": "replay-pkg-" + id.Hex(),
		"received_at":     now,
		"status":          "accepted",
		"delivery_status": lifecycle.StatusFailed,
		"fanout_status":   "completed",
	})
	if err != nil {
		t.Fatalf("seed failed event: %v", err)
	}
	return id
}

func readEvent(t *testing.T, events *mongo.Collection, id bson.ObjectID) bson.M {
	t.Helper()
	var doc bson.M
	if err := events.FindOne(context.Background(), bson.M{"_id": id}).Decode(&doc); err != nil {
		t.Fatalf("read event %s: %v", id.Hex(), err)
	}
	return doc
}

// TestClaimAcquiresAndIncrementsCycle verifies the happy-path claim
// writes a token, marks the event in flight, and bumps replay_count.
func TestClaimAcquiresAndIncrementsCycle(t *testing.T) {
	db := newReplayTestDB(t)
	ctx := context.Background()
	eventID := seedFailedEvent(t, db.events)

	mgr := NewManager(db.events)
	claim, err := mgr.Claim(ctx, replayTestTenant, eventID)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claim.Token == "" {
		t.Fatal("claim token must not be empty")
	}
	if claim.Cycle != 1 {
		t.Errorf("Cycle = %d, want 1", claim.Cycle)
	}

	doc := readEvent(t, db.events, eventID)
	if got, _ := doc[FieldInFlight].(bool); !got {
		t.Errorf("replay_in_flight = %v, want true", doc[FieldInFlight])
	}
	if got, _ := doc[FieldToken].(string); got != claim.Token {
		t.Errorf("claim token persisted = %q, want %q", got, claim.Token)
	}
	if got, _ := doc[FieldCount].(int32); got != 1 {
		t.Errorf("replay_count = %v, want 1", doc[FieldCount])
	}

	if err := mgr.Release(ctx, claim); err != nil {
		t.Fatalf("Release: %v", err)
	}
	doc = readEvent(t, db.events, eventID)
	for _, field := range []string{FieldInFlight, FieldClaimedAt, FieldToken} {
		if _, present := doc[field]; present {
			t.Errorf("field %s should be unset after release, got %v", field, doc[field])
		}
	}
}

// TestClaimConcurrentHasOneWinner exercises the atomic claim under real
// concurrency against MongoDB.
func TestClaimConcurrentHasOneWinner(t *testing.T) {
	db := newReplayTestDB(t)
	eventID := seedFailedEvent(t, db.events)

	mgr := NewManager(db.events)
	const workers = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	claims := make(chan *Claim, workers)
	conflicts := make(chan error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			claim, err := mgr.Claim(ctx, replayTestTenant, eventID)
			if err == nil {
				claims <- claim
				return
			}
			conflicts <- err
		}()
	}

	close(start)
	wg.Wait()
	close(claims)
	close(conflicts)

	winners := 0
	var winner *Claim
	for c := range claims {
		winners++
		winner = c
	}
	if winners != 1 {
		t.Fatalf("winning claims = %d, want exactly 1", winners)
	}
	for err := range conflicts {
		if !errors.Is(err, ErrConflict) {
			t.Errorf("expected ErrConflict, got %v", err)
		}
	}

	doc := readEvent(t, db.events, eventID)
	if got, _ := doc[FieldCount].(int32); got != 1 {
		t.Errorf("replay_count = %v, want exactly 1 (one claim increment)", doc[FieldCount])
	}
	if err := mgr.Release(context.Background(), winner); err != nil {
		t.Fatalf("release winner: %v", err)
	}
}

// TestFreshClaimBlocksSecondRequest confirms a recent claim is not
// takeoverable before the TTL.
func TestFreshClaimBlocksSecondRequest(t *testing.T) {
	db := newReplayTestDB(t)
	eventID := seedFailedEvent(t, db.events)
	ctx := context.Background()

	mgr := NewManagerWithTTL(db.events, 30*time.Second)
	first, err := mgr.Claim(ctx, replayTestTenant, eventID)
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}

	_, err = mgr.Claim(ctx, replayTestTenant, eventID)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("second Claim err = %v, want ErrConflict", err)
	}

	if err := mgr.Release(ctx, first); err != nil {
		t.Fatalf("release: %v", err)
	}
}

// TestStaleClaimTakeoverAndTokenFencedRelease verifies that a claim past
// the TTL is taken over (cycle increments), and that the old generation's
// release cannot clear the new token.
func TestStaleClaimTakeoverAndTokenFencedRelease(t *testing.T) {
	db := newReplayTestDB(t)
	eventID := seedFailedEvent(t, db.events)
	ctx := context.Background()

	mgr := NewManagerWithTTL(db.events, 80*time.Millisecond)

	first, err := mgr.Claim(ctx, replayTestTenant, eventID)
	if err != nil {
		t.Fatalf("first Claim: %v", err)
	}

	// Simulate the first operation dying / going quiet past the TTL.
	time.Sleep(200 * time.Millisecond)

	second, err := mgr.Claim(ctx, replayTestTenant, eventID)
	if err != nil {
		t.Fatalf("stale takeover Claim: %v", err)
	}
	if second.Token == first.Token {
		t.Fatal("takeover must mint a new claim token")
	}
	if second.Cycle != 2 {
		t.Errorf("Cycle = %d, want 2", second.Cycle)
	}

	// The stale generation's release must be a no-op against the new claim.
	if err := mgr.Release(ctx, first); err != nil {
		t.Fatalf("stale release returned error: %v", err)
	}
	doc := readEvent(t, db.events, eventID)
	if got, _ := doc[FieldToken].(string); got != second.Token {
		t.Errorf("old generation release overwrote new claim: token=%v want %s", got, second.Token)
	}
	if got, _ := doc[FieldInFlight].(bool); !got {
		t.Error("new claim must still be in flight after stale release")
	}

	// The current generation releases cleanly.
	if err := mgr.Release(ctx, second); err != nil {
		t.Fatalf("current release: %v", err)
	}
	doc = readEvent(t, db.events, eventID)
	if _, present := doc[FieldToken]; present {
		t.Error("claim token should be unset after current release")
	}
}

// TestRecoverOrphanedClaimsClearsAllAtStartup verifies the restart sweep
// clears every outstanding claim regardless of age.
func TestRecoverOrphanedClaimsClearsAllAtStartup(t *testing.T) {
	db := newReplayTestDB(t)
	ctx := context.Background()

	orphan1 := seedFailedEvent(t, db.events)
	orphan2 := seedFailedEvent(t, db.events)
	healthy := seedFailedEvent(t, db.events)

	now := time.Now().UTC()
	for _, id := range []bson.ObjectID{orphan1, orphan2} {
		if _, err := db.events.UpdateOne(ctx, bson.M{"_id": id}, bson.M{"$set": bson.M{
			FieldInFlight:  true,
			FieldClaimedAt: now.Add(-5 * time.Second),
			FieldToken:     "dead-process-token",
		}}); err != nil {
			t.Fatalf("seed orphan claim: %v", err)
		}
	}
	// healthy has no claim fields.

	mgr := NewManager(db.events)
	cleared, err := mgr.RecoverOrphanedClaims(ctx)
	if err != nil {
		t.Fatalf("RecoverOrphanedClaims: %v", err)
	}
	if cleared != 2 {
		t.Errorf("cleared = %d, want 2", cleared)
	}

	for _, id := range []bson.ObjectID{orphan1, orphan2} {
		doc := readEvent(t, db.events, id)
		if _, present := doc[FieldInFlight]; present {
			t.Errorf("orphan %s still has replay_in_flight", id.Hex())
		}
		if _, present := doc[FieldToken]; present {
			t.Errorf("orphan %s still has claim token", id.Hex())
		}
	}

	// After recovery the events are immediately replayable.
	claim, err := mgr.Claim(ctx, replayTestTenant, orphan1)
	if err != nil {
		t.Fatalf("replay after startup recovery should succeed: %v", err)
	}
	if err := mgr.Release(ctx, claim); err != nil {
		t.Fatalf("release: %v", err)
	}

	// Re-running the sweep on a clean collection clears nothing.
	cleared, err = mgr.RecoverOrphanedClaims(ctx)
	if err != nil {
		t.Fatalf("second sweep: %v", err)
	}
	if cleared != 0 {
		t.Errorf("second sweep cleared %d, want 0", cleared)
	}
	_ = healthy
}

// TestReleaseStaleClaimsIsAgeBounded verifies the background reaper only
// touches claims older than the TTL.
func TestReleaseStaleClaimsIsAgeBounded(t *testing.T) {
	db := newReplayTestDB(t)
	ctx := context.Background()

	fresh := seedFailedEvent(t, db.events)
	old := seedFailedEvent(t, db.events)
	now := time.Now().UTC()

	if _, err := db.events.UpdateOne(ctx, bson.M{"_id": fresh}, bson.M{"$set": bson.M{
		FieldInFlight:  true,
		FieldClaimedAt: now.Add(-5 * time.Second),
		FieldToken:     "fresh-token",
	}}); err != nil {
		t.Fatalf("seed fresh claim: %v", err)
	}
	if _, err := db.events.UpdateOne(ctx, bson.M{"_id": old}, bson.M{"$set": bson.M{
		FieldInFlight:  true,
		FieldClaimedAt: now.Add(-2 * time.Minute),
		FieldToken:     "old-token",
	}}); err != nil {
		t.Fatalf("seed old claim: %v", err)
	}

	mgr := NewManager(db.events)
	released, err := mgr.ReleaseStaleClaims(ctx, now)
	if err != nil {
		t.Fatalf("ReleaseStaleClaims: %v", err)
	}
	if released != 1 {
		t.Errorf("released = %d, want 1", released)
	}

	freshDoc := readEvent(t, db.events, fresh)
	if got, _ := freshDoc[FieldToken].(string); got != "fresh-token" {
		t.Errorf("fresh claim token = %v, want fresh-token (must not be reaped)", got)
	}
	oldDoc := readEvent(t, db.events, old)
	if _, present := oldDoc[FieldToken]; present {
		t.Error("old claim should have been reaped")
	}
}
