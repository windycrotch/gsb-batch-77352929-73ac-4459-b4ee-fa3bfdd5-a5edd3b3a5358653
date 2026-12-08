package cook

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/config"
	nats "github.com/nats-io/nats.go"
)

// blockingCooker blocks until its context is cancelled, then returns. It lets
// us prove that an explicit cancel propagates through the recipe context into
// the running ingredient.
type blockingCooker struct{}

func (b *blockingCooker) Apply(ctx context.Context) (Result, error) {
	<-ctx.Done()
	return Result{Succeeded: false}, ctx.Err()
}
func (b *blockingCooker) Test(ctx context.Context) (Result, error) {
	return b.Apply(ctx)
}
func (b *blockingCooker) Properties() (map[string]interface{}, error) {
	return map[string]interface{}{}, nil
}
func (b *blockingCooker) PropertiesForMethod(method string) (map[string]string, error) {
	return nil, nil
}
func (b *blockingCooker) Parse(id, method string, properties map[string]interface{}) (RecipeCooker, error) {
	return b, nil
}
func (b *blockingCooker) Methods() (string, []string) { return "block", []string{"run"} }

// TestCookRecipeEnvelope_CancelInterruptsRunningJob verifies the full
// sprout-side cancellation path: an active envelope is registered, a cancel
// request fires its context, and CookRecipeEnvelope returns ErrJobCancelled.
func TestCookRecipeEnvelope_CancelInterruptsRunningJob(t *testing.T) {
	nc, cleanup := startCookTestNATS(t)
	defer cleanup()

	tmpDir := t.TempDir()
	oldDir := config.JobLogDir
	config.JobLogDir = tmpDir
	defer func() { config.JobLogDir = oldDir }()

	// envelopeReturned is closed once the cooking goroutine fully returns, so
	// the factory restore waits for any cooker goroutine to stop reading it.
	envelopeReturned := make(chan struct{})

	origCooker := NewRecipeCooker
	NewRecipeCooker = func(id StepID, ingredient Ingredient, method string, params map[string]interface{}) (RecipeCooker, error) {
		return &blockingCooker{}, nil
	}
	// Restore only after the envelope goroutine has fully returned, so the
	// factory variable is never reassigned while a cooker goroutine reads it.
	defer func() {
		<-envelopeReturned
		NewRecipeCooker = origCooker
	}()

	oldSproutID := config.SproutID
	config.SproutID = "cancel-sprout"
	defer func() { config.SproutID = oldSproutID }()

	// Isolate the registry so the active envelope is discoverable for cancel.
	registry := NewJobRegistry()
	SetDefaultRegistry(registry)
	t.Cleanup(func() { SetDefaultRegistry(NewJobRegistry()) })

	const jid = "cancel-envelope-jid"
	envelope := RecipeEnvelope{
		JobID: jid,
		Steps: []Step{{
			ID:         "long-step",
			Ingredient: "block",
			Method:     "run",
		}},
	}

	// Collect all completion markers published on the bus.
	terminal := make(chan StepCompletion, 16)
	sub, err := nc.Subscribe("grlx.cook.cancel-sprout."+jid, func(msg *nats.Msg) {
		var sc StepCompletion
		if json.Unmarshal(msg.Data, &sc) == nil {
			t.Logf("received marker id=%s status=%d", sc.ID, sc.CompletionStatus)
			select {
			case terminal <- sc:
			default:
			}
		}
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer sub.Unsubscribe()

	done := make(chan error, 1)
	go func() {
		defer close(envelopeReturned)
		done <- CookRecipeEnvelope(envelope)
	}()

	// Wait until the registry knows the job is active.
	deadline := time.Now().Add(2 * time.Second)
	for registry.ActiveCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if registry.ActiveCount() == 0 {
		t.Fatal("envelope never registered as an active job")
	}

	// Fire the cancel through the registry, exactly as the NATS subscription
	// handler would.
	ack, ok := registry.RequestCancel(jid)
	if !ok || !ack.Cancelled {
		t.Fatalf("cancel not dispatched: %+v ok=%v", ack, ok)
	}

	select {
	case err := <-done:
		if !errors.Is(err, ErrJobCancelled) {
			t.Fatalf("CookRecipeEnvelope returned %v, want ErrJobCancelled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("cancelled envelope did not return in time")
	}

	// A terminal StepCancelled marker must be published so the farmer converges.
	// Other completion messages (the seeded start marker, step results) may
	// arrive first, so wait specifically for the cancel marker.
	foundCancelMarker := false
	cancelDeadline := time.After(2 * time.Second)
	for !foundCancelMarker {
		select {
		case sc := <-terminal:
			if sc.CompletionStatus == StepCancelled {
				foundCancelMarker = true
			}
		case <-cancelDeadline:
			t.Fatal("no StepCancelled terminal marker published")
		}
	}

	// The control is retired, so a later cancel is an idempotent terminal ack.
	ack2, known := registry.RequestCancel(jid)
	if !known || !ack2.Terminal || !ack2.WasCancelled {
		t.Errorf("post-finish cancel = %+v known=%v, want terminal was_cancelled", ack2, known)
	}
}

// TestCancelAndTimeoutSentinelsDistinct guards the contract that an explicit
// cancel and a cook timeout surface as distinguishable errors.
func TestCancelAndTimeoutSentinelsDistinct(t *testing.T) {
	if errors.Is(ErrCookTimeout, ErrJobCancelled) {
		t.Error("timeout and cancellation errors must be distinct")
	}
	if ErrJobCancelled == nil || ErrCookTimeout == nil {
		t.Error("both sentinel errors must be defined")
	}
}
