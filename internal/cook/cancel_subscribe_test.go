package cook

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// startEmbeddedBus brings up a real (in-process) NATS server so the cancel
// subscription and request/reply path exercise the actual bus rather than a
// mock.
func startEmbeddedBus(t *testing.T) (*nats.Conn, func()) {
	t.Helper()
	opts := &server.Options{Host: "127.0.0.1", Port: -1}
	ns, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("start embedded NATS: %v", err)
	}
	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("embedded NATS not ready")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		ns.Shutdown()
		t.Fatalf("connect embedded NATS: %v", err)
	}
	return nc, func() {
		nc.Close()
		ns.Shutdown()
	}
}

// TestSubscribeCancel_DeliveredExactlyOnce is the acceptance-level proof that
// a cancel request travels over the real bus to the sprout subscription and is
// applied exactly once, even when the farmer retries the same request.
func TestSubscribeCancel_DeliveredExactlyOnce(t *testing.T) {
	nc, cleanup := startEmbeddedBus(t)
	defer cleanup()

	registry := NewJobRegistry()
	// Exercise the production subscription against a controlled registry by
	// temporarily swapping the process default.
	prev := defaultRegistry
	defaultRegistry = registry
	t.Cleanup(func() { defaultRegistry = prev })

	var dispatches int32
	registry.RegisterActive("jid-e2e-1", func() {
		atomic.AddInt32(&dispatches, 1)
	})

	if _, err := SubscribeCancel(nc, "sprout-e2e"); err != nil {
		t.Fatalf("SubscribeCancel: %v", err)
	}
	nc.Flush()

	payload, _ := json.Marshal(CancelRequest{JID: "jid-e2e-1"})

	// First request: must reach the sprout and dispatch once.
	msg, err := nc.Request(CancelSubject("sprout-e2e"), payload, 2*time.Second)
	if err != nil {
		t.Fatalf("first cancel request: %v", err)
	}
	var ack CancelAck
	if err := json.Unmarshal(msg.Data, &ack); err != nil {
		t.Fatalf("unmarshal ack: %v", err)
	}
	if !ack.Acknowledged || !ack.Cancelled {
		t.Fatalf("expected dispatched ack, got %+v", ack)
	}

	// Retry the identical request (simulating reconnect/retry): it must
	// converge to an idempotent result and never dispatch twice.
	for range 3 {
		retry, err := nc.Request(CancelSubject("sprout-e2e"), payload, 2*time.Second)
		if err != nil {
			t.Fatalf("retry cancel request: %v", err)
		}
		var retryAck CancelAck
		if err := json.Unmarshal(retry.Data, &retryAck); err != nil {
			t.Fatalf("unmarshal retry ack: %v", err)
		}
		if retryAck.Cancelled {
			t.Error("retry must not re-dispatch the cancel")
		}
		if !retryAck.WasCancelled {
			t.Error("retry should confirm cancellation already happened")
		}
	}

	if got := atomic.LoadInt32(&dispatches); got != 1 {
		t.Errorf("cancel dispatched %d times, want exactly 1", got)
	}
}

// TestSubscribeCancel_UnknownAndMalformed verifies explicit failure acks for
// bad input instead of silent acceptance.
func TestSubscribeCancel_UnknownAndMalformed(t *testing.T) {
	nc, cleanup := startEmbeddedBus(t)
	defer cleanup()

	prev := defaultRegistry
	defaultRegistry = NewJobRegistry()
	t.Cleanup(func() { defaultRegistry = prev })

	if _, err := SubscribeCancel(nc, "sprout-bad"); err != nil {
		t.Fatalf("SubscribeCancel: %v", err)
	}
	nc.Flush()

	// Unknown JID -> negative ack, no panic.
	unknown, _ := json.Marshal(CancelRequest{JID: "no-such-job"})
	msg, err := nc.Request(CancelSubject("sprout-bad"), unknown, 2*time.Second)
	if err != nil {
		t.Fatalf("request unknown jid: %v", err)
	}
	var ack CancelAck
	json.Unmarshal(msg.Data, &ack)
	if ack.Acknowledged {
		t.Error("unknown JID must not be acknowledged")
	}

	// Malformed payload -> negative ack.
	msg2, err := nc.Request(CancelSubject("sprout-bad"), []byte("{not json"), 2*time.Second)
	if err != nil {
		t.Fatalf("request malformed: %v", err)
	}
	var ack2 CancelAck
	json.Unmarshal(msg2.Data, &ack2)
	if ack2.Acknowledged {
		t.Error("malformed payload must not be acknowledged")
	}
}

// TestSubscribeCancel_FinishedJob verifies a cancel arriving after the job
// ended is answered as terminal without re-processing.
func TestSubscribeCancel_FinishedJob(t *testing.T) {
	nc, cleanup := startEmbeddedBus(t)
	defer cleanup()

	registry := NewJobRegistry()
	prev := defaultRegistry
	defaultRegistry = registry
	t.Cleanup(func() { defaultRegistry = prev })

	registry.RegisterActive("finished-jid", func() {})
	registry.finish("finished-jid")

	if _, err := SubscribeCancel(nc, "sprout-fin"); err != nil {
		t.Fatalf("SubscribeCancel: %v", err)
	}
	nc.Flush()

	payload, _ := json.Marshal(CancelRequest{JID: "finished-jid"})
	msg, err := nc.Request(CancelSubject("sprout-fin"), payload, 2*time.Second)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	var ack CancelAck
	json.Unmarshal(msg.Data, &ack)
	if !ack.Acknowledged || !ack.Terminal {
		t.Errorf("expected terminal ack for finished job, got %+v", ack)
	}
	if ack.Cancelled {
		t.Error("finished job must not be re-cancelled")
	}
}
