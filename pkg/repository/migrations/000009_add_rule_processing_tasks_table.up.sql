-- Persistent outbox for evaluating the alert rules of a stored notification.
-- Rows are created in the same request that stores the notification (so work
-- submitted during a downtime window is never lost) and deleted as soon as
-- rule evaluation finished, either successfully (forward_tasks were created)
-- or after a user-visible failure notification was emitted.

CREATE TABLE notification_service.rule_processing_tasks (
    "id"               UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    "notification_id"  UUID        NOT NULL REFERENCES notification_service.notifications(id) ON DELETE CASCADE,
    "attempt"          INTEGER     NOT NULL DEFAULT 0,
    "next_execution"   TIMESTAMPTZ NOT NULL,
    "claimed_until"    TIMESTAMPTZ,
    "created_at"       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    "updated_at"       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- each notification needs its rules evaluated at most once
CREATE UNIQUE INDEX uq_rule_processing_tasks_notification
    ON notification_service.rule_processing_tasks(notification_id);

-- the worker polls for due, unclaimed tasks
CREATE INDEX idx_rule_processing_tasks_due ON notification_service.rule_processing_tasks(next_execution)
    WHERE claimed_until IS NULL;
