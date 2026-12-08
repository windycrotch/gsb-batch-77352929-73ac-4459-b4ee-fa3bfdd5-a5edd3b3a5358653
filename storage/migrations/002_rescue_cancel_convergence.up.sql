-- =============================================================================
-- 002: Rescue/cancel terminal-state convergence
-- =============================================================================
-- Adds:
--   * agentpg_guard_terminal_run() + BEFORE UPDATE trigger — terminal runs
--     (completed/cancelled/failed) can never be moved to another state by
--     late batch/tool results or a racing rescue.
--   * agentpg_retire_run_work() — retire stale in-flight iterations/tools of
--     a rescued or cancelled run so late writes cannot write back.
--   * agentpg_rescue_stuck_runs() — atomic set-based leader rescue scan with
--     rescue-attempt cap convergence to 'failed' (reason recorded).
--
-- The hardened versions of agentpg_cancel_run and
-- agentpg_create_tool_executions_and_update_run, plus the guarded
-- agentpg_get_stuck_runs-compatible behavior, live in 001 (the evaluation
-- snapshot ships a single migration file). This migration is idempotent and
-- also safe to apply on top of the updated 001.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Terminal run state immutability guard
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentpg_guard_terminal_run()
RETURNS TRIGGER AS $$
BEGIN
    IF OLD.state IN ('completed', 'cancelled', 'failed')
       AND NEW.state IS DISTINCT FROM OLD.state THEN
        RAISE NOTICE 'agentpg: ignoring forbidden terminal-state transition for run %: % -> %',
            OLD.id, OLD.state, NEW.state;
        RETURN NULL;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS agentpg_trg_run_terminal_guard ON agentpg_runs;
CREATE TRIGGER agentpg_trg_run_terminal_guard
    BEFORE UPDATE ON agentpg_runs
    FOR EACH ROW
    EXECUTE FUNCTION agentpg_guard_terminal_run();

-- -----------------------------------------------------------------------------
-- Retire in-flight work of a rescued/cancelled run
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentpg_retire_run_work(p_run_id UUID)
RETURNS VOID AS $$
BEGIN
    UPDATE agentpg_iterations
    SET batch_status = 'ended'::agentpg_batch_status,
        batch_completed_at = COALESCE(batch_completed_at, NOW()),
        completed_at = COALESCE(completed_at, NOW()),
        error_type = 'rescued_superseded',
        error_message = 'iteration superseded by automatic run rescue'
    WHERE run_id = p_run_id
      AND batch_status = 'in_progress';

    UPDATE agentpg_tool_executions
    SET state = 'skipped'::agentpg_tool_execution_state,
        completed_at = NOW()
    WHERE run_id = p_run_id
      AND state IN ('pending', 'running');
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_retire_run_work IS 'Retires stale in-flight iterations and tool executions for a run being rescued, preventing late results from writing back.';

-- -----------------------------------------------------------------------------
-- Atomic bulk rescue scan
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION agentpg_rescue_stuck_runs(
    p_timeout INTERVAL DEFAULT '5 minutes',
    p_max_rescue_attempts INTEGER DEFAULT 3,
    p_limit INTEGER DEFAULT 200
) RETURNS TABLE (
    out_run_id UUID,
    out_action TEXT,
    out_attempts INTEGER,
    out_state agentpg_run_state
) AS $$
DECLARE
    v_rec RECORD;
    v_new_attempts INTEGER;
    v_session_id UUID;
    v_blocks JSONB;
BEGIN
    FOR v_rec IN
        SELECT r.id,
               r.session_id,
               r.state,
               r.rescue_attempts
        FROM agentpg_runs r
        WHERE r.state IN (
                'batch_submitting', 'batch_pending', 'batch_processing',
                'streaming', 'pending_tools'
              )
          AND r.claimed_at IS NOT NULL
          AND r.claimed_at < NOW() - p_timeout
          AND NOT EXISTS (
              SELECT 1 FROM agentpg_tool_executions te
              WHERE te.run_id = r.id
                AND te.state IN ('pending', 'running')
          )
        ORDER BY r.claimed_at ASC
        LIMIT p_limit
        FOR UPDATE OF r SKIP LOCKED
    LOOP
        IF v_rec.rescue_attempts >= p_max_rescue_attempts THEN
            UPDATE agentpg_runs
            SET state = 'failed'::agentpg_run_state,
                previous_state = v_rec.state,
                error_type = 'rescue_exhausted',
                error_message = format(
                    'run remained stuck after %s rescue attempt(s); maximum %s reached, automatic rescue stopped',
                    v_rec.rescue_attempts, p_max_rescue_attempts),
                finalized_at = NOW()
            WHERE id = v_rec.id
              AND state NOT IN ('completed', 'cancelled', 'failed');

            IF FOUND THEN
                PERFORM agentpg_retire_run_work(v_rec.id);
                v_new_attempts := v_rec.rescue_attempts;
                RETURN QUERY SELECT v_rec.id,
                    'failed_exhausted'::TEXT, v_new_attempts, 'failed'::agentpg_run_state;
            ELSE
                RETURN QUERY SELECT v_rec.id,
                    'skipped'::TEXT, v_rec.rescue_attempts, v_rec.state;
            END IF;

        ELSIF v_rec.state = 'pending_tools' THEN
            SELECT session_id INTO v_session_id
            FROM agentpg_runs WHERE id = v_rec.id;

            SELECT COALESCE(jsonb_agg(
                jsonb_build_object(
                    'type', 'tool_result',
                    'tool_result_for_use_id', te.tool_use_id,
                    'tool_content', COALESCE(NULLIF(te.tool_output, ''), te.error_message, ''),
                    'is_error', te.is_error
                ) ORDER BY te.created_at, te.id
            ), '[]'::jsonb)
            INTO v_blocks
            FROM agentpg_tool_executions te
            WHERE te.run_id = v_rec.id
              AND te.iteration_id = (SELECT r2.current_iteration_id FROM agentpg_runs r2 WHERE r2.id = v_rec.id)
              AND te.state IN ('completed', 'failed', 'skipped');

            PERFORM agentpg_complete_tools_and_continue_run(
                v_session_id, v_rec.id, v_blocks
            );

            UPDATE agentpg_runs
            SET rescue_attempts = rescue_attempts + 1,
                last_rescue_at = NOW()
            WHERE id = v_rec.id
              AND state = 'pending';

            IF FOUND THEN
                v_new_attempts := v_rec.rescue_attempts + 1;
                RETURN QUERY SELECT v_rec.id,
                    'continued_tools'::TEXT, v_new_attempts, 'pending'::agentpg_run_state;
            ELSE
                SELECT r.state INTO v_rec.state FROM agentpg_runs r WHERE r.id = v_rec.id;
                RETURN QUERY SELECT v_rec.id,
                    'skipped'::TEXT, v_rec.rescue_attempts, v_rec.state;
            END IF;

        ELSE
            PERFORM agentpg_retire_run_work(v_rec.id);

            UPDATE agentpg_runs
            SET state = 'pending'::agentpg_run_state,
                previous_state = v_rec.state,
                claimed_by_instance_id = NULL,
                claimed_at = NULL,
                started_at = NULL,
                finalized_at = NULL,
                rescue_attempts = rescue_attempts + 1,
                last_rescue_at = NOW()
            WHERE id = v_rec.id
              AND state IN (
                  'batch_submitting', 'batch_pending', 'batch_processing', 'streaming'
              );

            IF FOUND THEN
                v_new_attempts := v_rec.rescue_attempts + 1;
                RETURN QUERY SELECT v_rec.id,
                    'rescued'::TEXT, v_new_attempts, 'pending'::agentpg_run_state;
            ELSE
                SELECT r.state INTO v_rec.state FROM agentpg_runs r WHERE r.id = v_rec.id;
                RETURN QUERY SELECT v_rec.id,
                    'skipped'::TEXT, v_rec.rescue_attempts, v_rec.state;
            END IF;
        END IF;
    END LOOP;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION agentpg_rescue_stuck_runs IS 'Atomic leader-only bulk rescue: resets stuck runs to pending, continues missed tool results, or converges cap-exhausted runs to failed with a reason. Race-safe with cancel via row locks.';
