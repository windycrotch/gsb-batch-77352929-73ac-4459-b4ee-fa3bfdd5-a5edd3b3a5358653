package engine

// The per-tenant settlement backlog (GET /v1/dispatches/backlog). It answers
// the on-call question the worker error alone cannot: how many dispatched
// operations are still PENDING or UNRESOLVED, how long the oldest one has
// waited, how many of them are currently backed off (and therefore not
// eligible for the next pass), and whether the batch has converged.
//
// It is a read projection over the authoritative records: one REPEATABLE
// READ, READ ONLY transaction, no locks, no writes. A caller that may not read
// dispatched operations receives NOT_FOUND, indistinguishable from an unknown
// resource, so the view never confirms whether an operation or tenant exists.

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/IronTrex-CyberTechnology/steelmatter-systems/core/auth"
)

// DispatchBacklogView is GET /v1/dispatches/backlog.
//
// Backlog is the number of dispatched operations still PENDING or UNRESOLVED:
// the amount of work the settle worker still owes the destination. HELD and
// MISMATCH are terminal here (they wait for an operator finding) and are
// reported separately; they are never part of Backlog. BackedOff counts those
// open operations whose settle backoff is still in the future, so they will
// not be picked up by the next worker pass; Due is the open count that the
// next pass can advance immediately (Backlog - BackedOff). OldestWaitMS is
// how long the oldest open operation has waited since it was dispatched, 0
// when Backlog is 0. Converged is true exactly when Backlog is 0: every
// operation in the batch has reached COMMITTED, FENCED, MISMATCH or HELD.
type DispatchBacklogView struct {
	TenantID        string `json:"tenant_id"`
	Pending         int64  `json:"pending"`
	Unresolved      int64  `json:"unresolved"`
	Backlog         int64  `json:"backlog"`
	OldestWaitMS    int64  `json:"oldest_wait_ms"`
	OldestCreatedAt string `json:"oldest_created_at,omitempty"`
	BackedOff       int64  `json:"backed_off"`
	Due             int64  `json:"due"`
	Held            int64  `json:"held"`
	Mismatch        int64  `json:"mismatch"`
	Converged       bool   `json:"converged"`
	AsOf            string `json:"as_of"`
}

// DispatchBacklog reports the caller's tenant's settlement backlog. Observer
// and operator (the principals that may already read dispatched operations)
// may call it; anyone else gets NOT_FOUND without disclosure. The query never
// changes a dispatch state.
func (e *Engine) DispatchBacklog(ctx context.Context, p auth.Principal) (*DispatchBacklogView, error) {
	if err := e.ServesTenant(p.Tenant); err != nil {
		return nil, err
	}
	// Same readers as the dispatch read endpoints. NOT_FOUND, never 403: an
	// unauthorised caller learns neither that the tenant has operations nor
	// that they exist.
	if p.Kind != auth.Observer && p.Kind != auth.Operator {
		return nil, fault("NOT_FOUND", "operation not found")
	}
	var v DispatchBacklogView
	err := e.readSnapshot(ctx, func(tx pgx.Tx) error {
		var oldest *time.Time
		var now time.Time
		// One statement over the only statuses this view reports, served by
		// the partial index on open and operator-held operations. The
		// correlated EXISTS uses worker_backoff's (worker, tenant, record)
		// primary key; at 200 open operations this stays well inside the
		// 150 ms target.
		if err := tx.QueryRow(ctx, `SELECT
			count(*) FILTER (WHERE d.status = 'PENDING'),
			count(*) FILTER (WHERE d.status = 'UNRESOLVED'),
			count(*) FILTER (WHERE d.status = 'HELD'),
			count(*) FILTER (WHERE d.status = 'MISMATCH'),
			min(d.created_at) FILTER (WHERE d.status IN ('PENDING', 'UNRESOLVED')),
			count(*) FILTER (WHERE d.status IN ('PENDING', 'UNRESOLVED') AND EXISTS (
				SELECT 1 FROM steelmatter.worker_backoff w
				WHERE w.worker = 'settle' AND w.tenant_id = d.tenant_id AND w.record_id = d.op_ref
					AND w.resolved_at IS NULL AND w.next_attempt_at > clock_timestamp())),
			clock_timestamp()
			FROM steelmatter.dispatches d
			WHERE d.tenant_id = $1 AND d.status IN ('PENDING', 'UNRESOLVED', 'HELD', 'MISMATCH')`,
			p.Tenant).Scan(&v.Pending, &v.Unresolved, &v.Held, &v.Mismatch, &oldest, &v.BackedOff, &now); err != nil {
			return err
		}
		v.TenantID = p.Tenant
		v.Backlog = v.Pending + v.Unresolved
		v.Due = v.Backlog - v.BackedOff
		v.Converged = v.Backlog == 0
		if oldest != nil {
			// The database clock measures both ends, so a skewed application
			// clock cannot make the wait negative or inflate it.
			if wait := now.Sub(*oldest).Milliseconds(); wait > 0 {
				v.OldestWaitMS = wait
			}
			v.OldestCreatedAt = ts(*oldest)
		}
		v.AsOf = ts(now)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &v, nil
}
