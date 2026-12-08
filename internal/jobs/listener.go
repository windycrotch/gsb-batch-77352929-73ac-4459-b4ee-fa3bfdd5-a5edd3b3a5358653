package jobs

// This code subscribes to the jobs topics and records jobs to the flat-file
// store via the indexed Store, so the in-memory index and the on-disk JSONL
// logs always agree.
//
// Job data expiration is configurable via the joblogttl setting on both the
// farmer (Store.StartReaperCtx) and the sprout (StartSproutReaper).

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gogrlx/grlx/v2/internal/log"
	"github.com/nats-io/nats.go"

	"github.com/gogrlx/grlx/v2/internal/config"
	"github.com/gogrlx/grlx/v2/internal/cook"
)

// nc is retained for compatibility with existing callers/tests.
var nc *nats.Conn

// defaultListenerStore is the Store the NATS subscriptions write into. It is
// wired to the same directory (config.JobLogDir) as the API-facing store so
// there is a single indexed source of truth.
var defaultListenerStore *Store

// RegisterNatsConn wires the job-event subscriptions onto conn. All writes go
// through a Store rooted at config.JobLogDir.
func RegisterNatsConn(conn *nats.Conn) {
	nc = conn
	defaultListenerStore = NewStore()

	if _, err := nc.Subscribe("grlx.cook.*.*", logJobs); err != nil {
		log.Error(err)
	}
	if _, err := nc.Subscribe("grlx.sprouts.*.cook", logJobCreation); err != nil {
		log.Error(err)
	}

	// Create the jobs directory if it does not exist. This cannot run in init
	// because the config is not yet loaded there.
	if err := ensureJobLogDir(); err != nil {
		log.Error(err)
	}
}

// ListenerStore exposes the store backing the NATS subscriptions so the
// farmer process can reuse one indexed instance instead of maintaining two
// stores over the same directory.
func ListenerStore() *Store {
	return defaultListenerStore
}

func ensureJobLogDir() error {
	if _, err := os.Stat(config.JobLogDir); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	log.Noticef("Creating jobs directory %s\n", config.JobLogDir)
	return os.MkdirAll(config.JobLogDir, 0o700)
}

func logJobCreation(msg *nats.Msg) {
	// Subject: grlx.sprouts.<sproutID>.cook
	tComponents := strings.Split(msg.Subject, ".")
	if len(tComponents) < 4 {
		log.Errorf("unexpected subject format for job creation: %s", msg.Subject)
		return
	}
	sprout := tComponents[2]

	var envelope cook.RecipeEnvelope
	if err := json.Unmarshal(msg.Data, &envelope); err != nil {
		log.Errorf("failed to unmarshal recipe envelope: %v", err)
		return
	}
	if envelope.JobID == "" {
		return
	}

	if err := defaultListenerStore.RecordJobCreation(sprout, envelope.JobID, envelope.Steps, envelope.InvokedBy); err != nil {
		log.Errorf("recording job creation for %s: %v", envelope.JobID, err)
		return
	}
	log.Noticef("job %s created for sprout %s (%d steps)", envelope.JobID, sprout, len(envelope.Steps))
}

func logJobs(msg *nats.Msg) {
	// Subscription topic is guaranteed to be grlx.cook.<sprout>.<jid>.
	tComponents := strings.Split(msg.Subject, ".")
	if len(tComponents) < 4 {
		log.Errorf("unexpected subject format for step completion: %s", msg.Subject)
		return
	}
	sprout := tComponents[2]
	jid := tComponents[3]

	var completedStep cook.StepCompletion
	if err := json.Unmarshal(msg.Data, &completedStep); err != nil {
		log.Error(err)
		return
	}

	if err := defaultListenerStore.AppendStep(sprout, jid, completedStep); err != nil {
		log.Errorf("recording step for job %s: %v", jid, err)
		return
	}
	log.Tracef("Job %s step %s recorded", jid, completedStep.ID)
}

// writePlaceholderSteps writes one "not started" JSONL line per recipe step.
func writePlaceholderSteps(writer io.StringWriter, steps []cook.Step) error {
	for _, step := range steps {
		placeholder := cook.StepCompletion{
			ID:               step.ID,
			CompletionStatus: cook.StepNotStarted,
			Started:          time.Now(),
		}
		b, err := json.Marshal(placeholder)
		if err != nil {
			return fmt.Errorf("failed to marshal placeholder step %s: %w", step.ID, err)
		}
		if err := writeFullString(writer, string(b)); err != nil {
			return fmt.Errorf("failed to write placeholder step %s: %w", step.ID, err)
		}
		if err := writeFullString(writer, "\n"); err != nil {
			return fmt.Errorf("failed to terminate placeholder step %s: %w", step.ID, err)
		}
	}
	return nil
}

func writeFullString(writer io.StringWriter, value string) error {
	written, err := writer.WriteString(value)
	if err != nil {
		return err
	}
	if written != len(value) {
		return io.ErrShortWrite
	}
	return nil
}
