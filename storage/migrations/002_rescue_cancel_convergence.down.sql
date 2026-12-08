-- Rollback 002: remove rescue/cancel convergence objects.
-- Note: the hardened definitions of agentpg_cancel_run and
-- agentpg_create_tool_executions_and_update_run are part of 001 in this
-- snapshot and are not reverted here.

DROP TRIGGER IF EXISTS agentpg_trg_run_terminal_guard ON agentpg_runs;
DROP FUNCTION IF EXISTS agentpg_guard_terminal_run();
DROP FUNCTION IF EXISTS agentpg_rescue_stuck_runs(INTERVAL, INTEGER, INTEGER);
DROP FUNCTION IF EXISTS agentpg_retire_run_work(UUID);
