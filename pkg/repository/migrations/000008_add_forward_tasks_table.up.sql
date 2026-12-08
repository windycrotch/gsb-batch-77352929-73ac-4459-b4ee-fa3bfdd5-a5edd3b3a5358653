-- Persistent outbox of notification forwarding tasks.
-- A row represents one pending (or in-progress) delivery of a notification
-- to a specific channel/recipient. Rows are deleted once delivery is finished
-- (either succeeded or given up after a user-visible failure notification),
-- so the table only contains unfinished work and cannot grow without bound.

CREATE TABLE notification_service.forward_tasks (
    "id"               UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    "notification_id"  UUID         NOT NULL REFERENCES notification_service.notifications(id) ON DELETE CASCADE,
    "channel_id"       UUID         NOT NULL,
    "channel_type"     VARCHAR(100) NOT NULL CHECK (length(trim(channel_type)) > 0),
    "channel_name"     TEXT         NOT NULL,
    "recipient"        TEXT         NOT NULL DEFAULT '',
    "attempt"          INTEGER      NOT NULL DEFAULT 0,
    "next_execution"   TIMESTAMPTZ  NOT NULL,
    "claimed_until"    TIMESTAMPTZ,
    "created_at"       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    "updated_at"       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- the worker polls for due, unclaimed tasks
CREATE INDEX idx_forward_tasks_due ON notification_service.forward_tasks(next_execution)
    WHERE claimed_until IS NULL;

-- at most one unfinished delivery per notification / channel / recipient
CREATE UNIQUE INDEX uq_forward_tasks_delivery
    ON notification_service.forward_tasks(notification_id, channel_id, channel_type, recipient);
