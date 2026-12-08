package cook

import (
	"encoding/json"

	log "github.com/gogrlx/grlx/v2/internal/log"

	"github.com/nats-io/nats.go"
)

// CancelRequest is the JSON payload the farmer publishes to
// grlx.sprouts.<sproutID>.cancel when an operator cancels a job.
type CancelRequest struct {
	JID string `json:"jid"`
}

// CancelSubject builds the sprout-facing cancel subject for a given sprout.
// It mirrors natsapi.SproutSubject but lives here so the sprout side has no
// dependency on the farmer-only natsapi package.
func CancelSubject(sproutID string) string {
	return "grlx.sprouts." + sproutID + ".cancel"
}

// SubscribeCancel registers the cancel request handler on nc for the given
// sprout. The handler runs on the real NATS bus: every received request is
// answered over its reply subject, the registry guarantees the cancel func
// runs at most once per JID, and duplicate requests converge to one stable
// idempotent ack.
func SubscribeCancel(nc *nats.Conn, sproutID string) (*nats.Subscription, error) {
	return nc.Subscribe(CancelSubject(sproutID), func(msg *nats.Msg) {
		HandleCancelMessage(msg)
	})
}

// HandleCancelMessage decodes and applies one cancel NATS message. It is
// exported so integration harnesses (and the sprout binary) can drive the
// exact production code path.
func HandleCancelMessage(msg *nats.Msg) {
	var req CancelRequest
	if err := json.Unmarshal(msg.Data, &req); err != nil {
		log.Errorf("cancel: invalid request payload: %v", err)
		respondCancel(msg, CancelAck{Acknowledged: false, Reason: "invalid cancel request: " + err.Error()})
		return
	}
	if req.JID == "" {
		respondCancel(msg, CancelAck{Acknowledged: false, Reason: "jid is required"})
		return
	}

	ack, known := defaultRegistry.RequestCancel(req.JID)
	if !known {
		log.Warnf("cancel: unknown job %s", req.JID)
	} else if ack.Cancelled {
		log.Noticef("cancel: job %s cancellation dispatched", req.JID)
	} else {
		log.Debugf("cancel: job %s no-op: %s", req.JID, ack.Reason)
	}
	respondCancel(msg, ack)
}

// respondCancel writes the ack only when a reply subject exists, swallowing
// transport errors after logging them.
func respondCancel(msg *nats.Msg, ack CancelAck) {
	if msg.Reply == "" {
		return
	}
	data, err := json.Marshal(ack)
	if err != nil {
		log.Errorf("cancel: marshal ack: %v", err)
		return
	}
	if err := msg.Respond(data); err != nil {
		log.Errorf("cancel: respond: %v", err)
	}
}
