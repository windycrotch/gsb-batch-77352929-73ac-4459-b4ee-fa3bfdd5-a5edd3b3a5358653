package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/rajputomsingh/relay/internal/replay"
	"github.com/rajputomsingh/relay/internal/tenant"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	// replayClaimTimeout bounds the claim + requeue round trips.
	replayClaimTimeout = 5 * time.Second
	// replayReleaseTimeout bounds the token-fenced claim release.
	replayReleaseTimeout = 3 * time.Second
	// replayAggregateAttempts is the number of aggregation tries after
	// the child requeue. The aggregator is idempotent, so retrying a
	// transient failure is safe.
	replayAggregateAttempts = 3
	// replayAggregateTimeout bounds each aggregation attempt.
	replayAggregateTimeout = 2 * time.Second
)

// replay godoc
// @Summary      Replay a failed event
// @Description  Requeues the failed child deliveries for a failed event. Successful deliveries are untouched. Preserves attempt history across replay cycles. A single token-fenced claim per event guarantees at most one active replay; stale claims are taken over after the claim TTL and orphaned claims are recovered at process startup.
// @Tags         events
// @Produce      json
// @Security     ApiKeyAuth
// @Param        id  path  string  true  "Event ID (MongoDB ObjectID hex)"
// @Success      202  {object}  map[string]interface{}
// @Failure      400  {object}  map[string]string
// @Failure      401  {object}  map[string]string
// @Failure      409  {object}  map[string]string
// @Failure      500  {object}  map[string]string
// @Failure      503  {object}  map[string]string
// @Router       /v1/events/{id}/replay [post]
func (h *EventsHandler) replay(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeEventJSON(w, http.StatusMethodNotAllowed, map[string]any{
			"error": "method not allowed",
		})
		return
	}

	tid, ok := tenant.FromContext(r.Context())
	if !ok {
		writeEventJSON(w, http.StatusUnauthorized, map[string]any{
			"error": "tenant context missing",
		})
		return
	}

	const suffix = "/replay"
	path := strings.TrimPrefix(r.URL.Path, "/v1/events/")
	if !strings.HasSuffix(path, suffix) {
		http.NotFound(w, r)
		return
	}

	id := strings.TrimSuffix(path, suffix)
	if id == "" || strings.Contains(id, "/") {
		http.NotFound(w, r)
		return
	}

	objectID, err := bson.ObjectIDFromHex(id)
	if err != nil {
		writeEventJSON(w, http.StatusBadRequest, map[string]any{
			"error": "invalid event ID",
		})
		return
	}

	if h.deliveries == nil || h.aggregator == nil || h.replayMgr == nil {
		writeEventJSON(w, http.StatusServiceUnavailable, map[string]any{
			"error": "webhook delivery is disabled",
		})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), replayClaimTimeout)
	defer cancel()

	// Step 1: atomically claim the replay operation with a fresh
	// generation token. The tenant filter prevents another tenant from
	// claiming this event; the TTL clause lets a crashed/interrupted
	// claim be taken over.
	claim, err := h.replayMgr.Claim(ctx, string(tid), objectID)
	if err != nil {
		if errors.Is(err, replay.ErrConflict) {
			writeEventJSON(w, http.StatusConflict, map[string]any{
				"error": "event not found, delivery status is not failed, or a replay is already in progress",
			})
			return
		}

		slog.Error("replay claim failed",
			"event_id", objectID.Hex(),
			"tenant_id", string(tid),
			"error_type", fmt.Sprintf("%T", err),
		)
		writeEventJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "failed to claim replay",
		})
		return
	}

	// Release only this claim generation. The token compare-and-swap
	// means a late release from an older generation cannot clear a
	// newer takeover. The deferred call covers panics; explicit calls
	// before each response preserve the release-before-respond ordering.
	claimReleased := false
	releaseClaim := func() {
		if claimReleased {
			return
		}
		claimReleased = true

		releaseCtx, releaseCancel := context.WithTimeout(
			context.Background(),
			replayReleaseTimeout,
		)
		defer releaseCancel()

		if relErr := h.replayMgr.Release(releaseCtx, claim); relErr != nil {
			slog.Error("failed to release replay claim",
				"event_id", objectID.Hex(),
				"replay_cycle", claim.Cycle,
				"error_type", errorType(relErr),
			)
		}
	}
	defer releaseClaim()

	now := time.Now().UTC()

	// Step 2: requeue failed deliveries belonging to this tenant only.
	// Resetting attempts to zero starts a fresh attempt sequence for the
	// new cycle; the cycle stamp on the delivery (and therefore on every
	// attempt document the worker writes) keeps rounds distinguishable.
	result, err := h.deliveries.UpdateMany(
		ctx,
		bson.M{
			"event_id":  objectID,
			"tenant_id": string(tid),
			"status":    "failed",
		},
		bson.M{
			"$set": bson.M{
				"status":       "pending",
				"attempts":     0,
				"replay_cycle": claim.Cycle,
				"updated_at":   now,
			},
			"$unset": bson.M{
				"failed_at":       "",
				"delivered_at":    "",
				"last_error":      "",
				"lease_until":     "",
				"lease_token":     "",
				"next_attempt_at": "",
			},
		},
	)
	if err != nil {
		releaseClaim()
		slog.Error("replay requeue failed",
			"event_id", objectID.Hex(),
			"replay_cycle", claim.Cycle,
			"error_type", errorType(err),
		)
		writeEventJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "failed to requeue deliveries",
		})
		return
	}

	if result.MatchedCount == 0 {
		releaseClaim()
		writeEventJSON(w, http.StatusConflict, map[string]any{
			"error": "event has no failed deliveries to replay",
		})
		return
	}

	// Step 3: recompute parent state from child deliveries, retrying
	// transient aggregation failures. A persistent failure is logged and
	// left to the reconciler's stale-parent repair loop; the requeue
	// itself is durable and the claim is released so the event remains
	// replayable.
	if aggErr := h.aggregateAfterReplay(tid, objectID); aggErr != nil {
		slog.Error("replay aggregation failed after retries; reconciler will repair parent state",
			"event_id", objectID.Hex(),
			"replay_cycle", claim.Cycle,
			"error_type", errorType(aggErr),
		)
	}

	releaseClaim()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)

	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":              "replay_queued",
		"event_id":            objectID.Hex(),
		"idempotency_key":     claim.IdempotencyKey,
		"replay_cycle":        claim.Cycle,
		"deliveries_requeued": result.ModifiedCount,
	})
}

// aggregateAfterReplay runs the lifecycle aggregator with a small retry
// budget. Aggregation is idempotent and safe to repeat. A fresh
// background context is used so a disconnected client does not abort the
// state convergence; each attempt is individually bounded.
func (h *EventsHandler) aggregateAfterReplay(
	tid tenant.TenantID,
	eventID bson.ObjectID,
) error {
	var lastErr error

	for attempt := 1; attempt <= replayAggregateAttempts; attempt++ {
		aggCtx, cancel := context.WithTimeout(
			context.Background(),
			replayAggregateTimeout,
		)
		err := h.aggregator.AggregateEvent(aggCtx, tid, eventID)
		cancel()

		if err == nil {
			if attempt > 1 {
				slog.Info("replay aggregation succeeded after retry",
					"event_id", eventID.Hex(),
					"attempt", attempt,
				)
			}
			return nil
		}

		lastErr = err
		if attempt < replayAggregateAttempts {
			select {
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
	}

	return lastErr
}

// errorType returns the concrete error type name for structured logs
// without including potentially sensitive driver details.
func errorType(err error) string {
	if err == nil {
		return ""
	}
	return fmt.Sprintf("%T", err)
}
