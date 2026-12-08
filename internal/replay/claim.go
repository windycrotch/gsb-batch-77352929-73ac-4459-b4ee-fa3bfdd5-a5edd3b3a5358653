// Package replay coordinates the single active replay operation per event.
//
// A replay is a short, synchronous HTTP-handler flow: claim the parent
// event, requeue its failed child deliveries, recompute the parent
// status, release the claim. The claim is a MongoDB document lease with a
// generation token:
//
//   - Claim is an atomic FindOneAndUpdate, so exactly one concurrent
//     request wins for an event. Losers receive ErrConflict and the
//     handler maps that to HTTP 409.
//   - Every claim carries a unique ReplayClaimToken. Release is a
//     compare-and-swap on that token, so a slow or stale operation can
//     never release a newer claim generation that took over after the
//     previous claim expired.
//   - A claim older than DefaultClaimTTL is considered stale and may be
//     taken over by a new request. This bounds recovery when the owning
//     process dies without releasing (kill -9, power loss) or when the
//     release write itself fails.
//   - RecoverOrphanedClaims clears every outstanding claim at process
//     startup. Replay claims are only held by handler goroutines of the
//     running process; a freshly started process owns none, so all
//     outstanding claims are orphans. This makes crash-restart recovery
//     immediate instead of waiting out the TTL.
package replay

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rajputomsingh/relay/internal/lifecycle"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Claim field names persisted on the parent event document.
const (
	FieldInFlight   = "replay_in_flight"
	FieldClaimedAt  = "replay_claimed_at"
	FieldToken      = "replay_claim_token"
	FieldCount      = "replay_count"
	FieldLastReplay = "last_replayed_at"
)

// DefaultClaimTTL is how long a fresh claim blocks competing replay
// requests. It must stay longer than the handler's normal runtime and the
// 5s request budget, while remaining comfortably inside the 30s recovery
// budget of the acceptance criteria.
const DefaultClaimTTL = 30 * time.Second

// ErrConflict indicates that the event is not replayable right now: it is
// not in the failed state, or a fresh claim is still active.
var ErrConflict = errors.New("replay: event is not replayable or a replay is already in progress")

// Claim is the acquired replay lease for one event.
type Claim struct {
	EventID        bson.ObjectID
	TenantID       string
	Token          string
	ClaimedAt      time.Time
	IdempotencyKey string
	// Cycle is the new replay cycle number (the parent's replay_count
	// after the claim increment). Requeued deliveries carry this value
	// in replay_cycle so attempt history stays attributable to a round.
	Cycle int
}

// Manager owns replay-claim persistence for the events collection.
type Manager struct {
	events *mongo.Collection
	ttl    time.Duration
}

// NewManager creates a claim manager with DefaultClaimTTL.
func NewManager(events *mongo.Collection) *Manager {
	return NewManagerWithTTL(events, DefaultClaimTTL)
}

// NewManagerWithTTL creates a claim manager with a custom stale timeout.
// It is intended for tests and tightly controlled deployments.
func NewManagerWithTTL(events *mongo.Collection, ttl time.Duration) *Manager {
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}
	return &Manager{events: events, ttl: ttl}
}

// Claim atomically acquires the replay lease for a failed event owned by
// tid. It returns ErrConflict (wrapped, usable with errors.Is) when the
// claim cannot be acquired; all other errors are infrastructure failures.
func (m *Manager) Claim(
	ctx context.Context,
	tid string,
	eventID bson.ObjectID,
) (*Claim, error) {
	if m == nil || m.events == nil {
		return nil, errors.New("replay: claim manager has no events collection")
	}

	now := time.Now().UTC()
	token := bson.NewObjectID().Hex()

	// Eligibility: the parent must still be failed and either have no
	// claim, hold an inactive claim, or hold a claim older than the TTL.
	// The stale branch is what allows a crashed/interrupted operation's
	// claim to be taken over without operator intervention.
	filter := bson.M{
		"_id":             eventID,
		"tenant_id":       tid,
		"delivery_status": lifecycle.StatusFailed,
		"$or": bson.A{
			bson.M{FieldInFlight: bson.M{"$exists": false}},
			bson.M{FieldInFlight: false},
			bson.M{FieldClaimedAt: bson.M{"$lte": now.Add(-m.ttl)}},
		},
	}

	update := bson.M{
		"$set": bson.M{
			FieldLastReplay: now,
			FieldInFlight:   true,
			FieldClaimedAt:  now,
			FieldToken:      token,
		},
		"$inc": bson.M{FieldCount: 1},
	}

	var parent bson.M
	err := m.events.FindOneAndUpdate(
		ctx,
		filter,
		update,
		options.FindOneAndUpdate().SetReturnDocument(options.After),
	).Decode(&parent)
	if err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, fmt.Errorf("%w: event %s", ErrConflict, eventID.Hex())
		}
		return nil, fmt.Errorf("replay: claim event %s: %w", eventID.Hex(), err)
	}

	return &Claim{
		EventID:        eventID,
		TenantID:       tid,
		Token:          token,
		ClaimedAt:      now,
		IdempotencyKey: replayStringFromParent(parent, "idempotency_key"),
		Cycle:          replayCountFromParent(parent),
	}, nil
}

// Release releases the claim generation represented by c. The token
// compare-and-swap means a release from an older generation (for example
// a request whose context lingered past a TTL takeover) never clears the
// newer claim. A missing or mismatched token is a no-op success.
func (m *Manager) Release(ctx context.Context, c *Claim) error {
	if c == nil || m == nil || m.events == nil {
		return nil
	}

	_, err := m.events.UpdateOne(
		ctx,
		bson.M{
			"_id":         c.EventID,
			"tenant_id":   c.TenantID,
			FieldInFlight: true,
			FieldToken:    c.Token,
		},
		bson.M{"$unset": bson.M{
			FieldInFlight:  "",
			FieldClaimedAt: "",
			FieldToken:     "",
		}},
	)
	if err != nil {
		return fmt.Errorf("replay: release claim %s: %w", c.EventID.Hex(), err)
	}
	return nil
}

// RecoverOrphanedClaims clears every outstanding replay claim. It is
// invoked once at process startup: no handler from the new process can
// own a claim yet, and claims left in MongoDB belong to a previous process
// that was terminated mid-replay. Returns the number of claims cleared.
//
// In a multi-replica deployment each replica must not run this sweep
// against claims owned by a live peer; the TTL-based takeover in Claim
// remains the cross-process safety mechanism. The supported acceptance
// topology is a single Relay process per database.
func (m *Manager) RecoverOrphanedClaims(ctx context.Context) (int64, error) {
	if m == nil || m.events == nil {
		return 0, nil
	}

	result, err := m.events.UpdateMany(
		ctx,
		bson.M{FieldInFlight: true},
		bson.M{"$unset": bson.M{
			FieldInFlight:  "",
			FieldClaimedAt: "",
			FieldToken:     "",
		}},
	)
	if err != nil {
		return 0, fmt.Errorf("replay: recover orphaned claims: %w", err)
	}
	return result.ModifiedCount, nil
}

// ReleaseStaleClaims clears claims whose age exceeds ttl. It is intended
// as a background safety net (the Claim path already performs the same
// takeover atomically) so stuck claim fields are reaped even when no new
// replay request arrives.
func (m *Manager) ReleaseStaleClaims(ctx context.Context, now time.Time) (int64, error) {
	if m == nil || m.events == nil {
		return 0, nil
	}

	ttl := m.ttl
	if ttl <= 0 {
		ttl = DefaultClaimTTL
	}

	result, err := m.events.UpdateMany(
		ctx,
		bson.M{
			FieldInFlight:  true,
			FieldClaimedAt: bson.M{"$lte": now.Add(-ttl)},
		},
		bson.M{"$unset": bson.M{
			FieldInFlight:  "",
			FieldClaimedAt: "",
			FieldToken:     "",
		}},
	)
	if err != nil {
		return 0, fmt.Errorf("replay: release stale claims: %w", err)
	}
	return result.ModifiedCount, nil
}

// replayCountFromParent extracts the incremented replay_count from the
// FindOneAndUpdate After document regardless of the driver's integer
// width.
func replayCountFromParent(parent bson.M) int {
	switch v := parent[FieldCount].(type) {
	case int32:
		return int(v)
	case int64:
		return int(v)
	case int:
		return v
	case float64:
		return int(v)
	default:
		return 0
	}
}

// replayStringFromParent extracts a string field from a decoded parent
// document.
func replayStringFromParent(parent bson.M, key string) string {
	if v, ok := parent[key].(string); ok {
		return v
	}
	return ""
}
