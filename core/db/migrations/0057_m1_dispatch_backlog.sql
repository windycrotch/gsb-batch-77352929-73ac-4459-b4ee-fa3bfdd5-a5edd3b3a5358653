-- 0057 Module 1 settlement backlog (GET /v1/dispatches/backlog).
--
-- The backlog view aggregates the tenant's operations that the settle worker
-- still owes: status PENDING or UNRESOLVED, plus the terminal-but-unresolved
-- operator states HELD and MISMATCH reported separately. This partial index
-- keeps that one query index-only on the statuses it reads and bounds the
-- oldest-wait lookup, so a 200-operation backlog stays well inside its
-- latency target. No grant changes: the executor already reads dispatches.

CREATE INDEX dispatches_settlement_backlog
    ON steelmatter.dispatches (tenant_id, status, created_at)
    INCLUDE (op_ref)
    WHERE status IN ('PENDING', 'UNRESOLVED', 'HELD', 'MISMATCH');
