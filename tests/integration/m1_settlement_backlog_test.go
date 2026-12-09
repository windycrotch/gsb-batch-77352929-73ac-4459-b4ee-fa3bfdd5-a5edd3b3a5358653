//go:build integration && failpoints

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/IronTrex-CyberTechnology/steelmatter-systems/core/auth"
	"github.com/IronTrex-CyberTechnology/steelmatter-systems/core/connector/stub"
	"github.com/IronTrex-CyberTechnology/steelmatter-systems/core/engine"
)

// The settlement backlog (GET /v1/dispatches/backlog): the on-call view of
// what the settle worker still owes the destination, read-only and scoped to
// the caller's tenant with no existence oracle. These tests pin the scope,
// the counts (including backed-off and terminal exclusions), convergence
// after the destination recovers, isolation of a persistently failing record
// and the latency target at 200 open records.

func (e *env) backlog(who string) (int, map[string]any) {
	e.t.Helper()
	return e.call("GET", "/v1/dispatches/backlog", who, nil)
}

// requireBacklog reads the view as observer-a and asserts the derived
// numbers agree with each other and with what the raw records say.
func (e *env) requireBacklog(what string, wantP, wantU, wantHeld, wantMismatch int) map[string]any {
	e.t.Helper()
	st, body := e.backlog("observer-a")
	requireStatus(e.t, what, st, body, 200, "")
	if fmt.Sprint(body["tenant_id"]) != tenant {
		e.t.Fatalf("%s: tenant_id %v", what, body["tenant_id"])
	}
	if got := num(body, "pending"); got != wantP {
		e.t.Fatalf("%s: pending %d, want %d (%v)", what, got, wantP, body)
	}
	if got := num(body, "unresolved"); got != wantU {
		e.t.Fatalf("%s: unresolved %d, want %d (%v)", what, got, wantU, body)
	}
	if got := num(body, "backlog"); got != wantP+wantU {
		e.t.Fatalf("%s: backlog %d, want %d (%v)", what, got, wantP+wantU, body)
	}
	if got := num(body, "held"); got != wantHeld {
		e.t.Fatalf("%s: held %d, want %d (%v)", what, got, wantHeld, body)
	}
	if got := num(body, "mismatch"); got != wantMismatch {
		e.t.Fatalf("%s: mismatch %d, want %d (%v)", what, got, wantMismatch, body)
	}
	if got := num(body, "due"); got != num(body, "backlog")-num(body, "backed_off") {
		e.t.Fatalf("%s: due %d is not backlog - backed_off (%v)", what, got, body)
	}
	if want := wantP+wantU == 0; body["converged"] != want {
		e.t.Fatalf("%s: converged %v, want %v (%v)", what, body["converged"], want, body)
	}
	if wantP+wantU == 0 {
		if got := num(body, "oldest_wait_ms"); got != 0 {
			e.t.Fatalf("%s: oldest_wait_ms %d with no backlog (%v)", what, got, body)
		}
	}
	return body
}

func num(body map[string]any, key string) int {
	switch v := body[key].(type) {
	case json.Number: // the env helper decodes bodies with UseNumber
		n, err := v.Int64()
		if err != nil {
			return -1
		}
		return int(n)
	case float64:
		return int(v)
	default:
		return -1
	}
}

// TestR1SettlementBacklogScope is the read contract: observer and operator
// read it, an actor, issuer or owner (who may not read dispatched operations
// wholesale) gets NOT_FOUND exactly as for an unknown operation, and the
// query changes no dispatch state.
func TestR1SettlementBacklogScope(t *testing.T) {
	e := newR1Env(t)
	a := e.permitted()
	b := e.permittedIn(tenant, "owner-a", "issuer-a", "agent-a", "po-request-002")
	mustDispatch(t, e, a)
	mustDispatch(t, e, b)

	st, body := e.backlog("operator-a")
	requireStatus(t, "operator reads backlog", st, body, 200, "")
	e.requireBacklog("two pending", 2, 0, 0, 0)
	if got := num(body, "oldest_wait_ms"); got < 0 {
		t.Fatalf("oldest_wait_ms %d", got)
	}

	// The same answer as an unknown operation: no existence oracle.
	absentSt, absent := e.call("GET", "/v1/operations/op-does-not-exist", "agent-a", nil)
	requireStatus(t, "absent operation", absentSt, absent, 404, "NOT_FOUND")
	for _, who := range []string{"agent-a", "issuer-a", "owner-a"} {
		st, body = e.backlog(who)
		requireStatus(t, who+" is not a dispatch reader", st, body, 404, "NOT_FOUND")
		if body["error_code"] != absent["error_code"] || body["message"] != absent["message"] {
			t.Fatalf("%s: refused backlog %v differs from absent-operation read %v", who, body, absent)
		}
	}
	st, body = e.backlog("")
	requireStatus(t, "unauthenticated", st, body, 401, "UNAUTHENTICATED")
	st, body = e.call("GET", "/v1/dispatches/backlog?tenant=other-org", "observer-a", nil)
	requireStatus(t, "unknown query parameter", st, body, 400, "UNKNOWN_FIELD")

	// A read changes nothing: both operations keep their state and timestamps.
	before := e.count(`SELECT count(*) FROM steelmatter.dispatches WHERE tenant_id = $1 AND status = 'PENDING'`, tenant)
	e.requireBacklog("read again", 2, 0, 0, 0)
	if after := e.count(`SELECT count(*) FROM steelmatter.dispatches WHERE tenant_id = $1 AND status = 'PENDING'`, tenant); after != before {
		t.Fatalf("backlog read changed dispatch state")
	}
	if e.unresolvedBackoff() != 0 {
		t.Fatal("backlog read recorded a backoff")
	}
}

// TestR1SettlementBacklogBackoffAndConvergence: a record the destination
// cannot answer for is backed off, counted in backlog and backed_off but not
// in due; once the destination recovers the worker drives it to a terminal
// state and the view reaches zero backlog and converged.
func TestR1SettlementBacklogBackoffAndConvergence(t *testing.T) {
	e := newR1Env(t)
	a := e.permitted()
	b := e.permittedIn(tenant, "owner-a", "issuer-a", "agent-a", "po-request-002")
	mustDispatch(t, e, a)
	mustDispatch(t, e, b)
	s := stub.New()
	e.eng.Connector = s
	s.FailNextCalls(b.operation, 2) // execute, then lookup, never reach the destination

	runWorker(t, "first pass", e.eng.SettleDue, 1, false) // only a commits
	if e.dispatchStatus(a.operation) != engine.DispatchCommitted || e.dispatchStatus(b.operation) != engine.DispatchUnresolved {
		t.Fatalf("after first pass: a %s, b %s", e.dispatchStatus(a.operation), e.dispatchStatus(b.operation))
	}
	bl := e.requireBacklog("one backed off", 0, 1, 0, 0)
	if got := num(bl, "backed_off"); got != 1 {
		t.Fatalf("backed_off %d, want 1 (%v)", got, bl)
	}
	if got := num(bl, "due"); got != 0 {
		t.Fatalf("due %d, want 0: a backed-off record is not an immediate candidate (%v)", got, bl)
	}

	runWorker(t, "while backed off", e.eng.SettleDue, 0, false) // skipped until due
	e.retryNow()
	runWorker(t, "lookup unavailable", e.eng.SettleDue, 0, false)
	if e.dispatchStatus(b.operation) != engine.DispatchUnresolved {
		t.Fatalf("b %s while the lookup is unavailable", e.dispatchStatus(b.operation))
	}
	if bl := e.requireBacklog("still backed off", 0, 1, 0, 0); num(bl, "backed_off") != 1 || num(bl, "due") != 0 {
		t.Fatalf("backoff not reported while the destination is unavailable: %v", bl)
	}
	e.retryNow()
	runWorker(t, "lookup then fence", e.eng.SettleDue, 1, false)
	if e.dispatchStatus(b.operation) != engine.DispatchFenced {
		t.Fatalf("b %s, want FENCED", e.dispatchStatus(b.operation))
	}
	e.requireBacklog("converged", 0, 0, 0, 0)
	if e.unresolvedBackoff() != 0 {
		t.Fatalf("open backoff %d after convergence", e.unresolvedBackoff())
	}
	runWorker(t, "nothing left", e.eng.SettleDue, 0, false)
}

// TestR1SettlementBacklogManualSettleClearsBackoff: a record settled by an
// operator while backed off reaches a terminal state and leaves no open
// backoff behind, so it never sits in backoff for ever and the view's
// backed-off and backlog counts fall to zero.
func TestR1SettlementBacklogManualSettleClearsBackoff(t *testing.T) {
	e := newR1Env(t)
	p := e.permitted()
	mustDispatch(t, e, p)
	s := stub.New()
	e.eng.Connector = s
	s.FailNextCalls(p.operation, 1) // the worker's execute never reaches the destination
	runWorker(t, "fail and back off", e.eng.SettleDue, 0, false)
	if e.backoffAttempts("settle", p.operation) != 1 {
		t.Fatalf("attempts %d", e.backoffAttempts("settle", p.operation))
	}
	bl := e.requireBacklog("backed off", 0, 1, 0, 0)
	if num(bl, "backed_off") != 1 {
		t.Fatalf("backed_off %v", bl["backed_off"])
	}
	// An operator settles it by hand while it is still backed off; the
	// destination is healthy again and proves no order, so it fences.
	requireExecution(t, "manual settle", e.settle(p.operation, s), engine.DispatchFenced)
	if e.count(`SELECT count(*) FROM steelmatter.worker_backoff WHERE worker = 'settle' AND tenant_id = $1
		AND record_id = $2 AND resolved_at IS NULL`, tenant, p.operation) != 0 {
		t.Fatal("a terminal operation was left in backoff")
	}
	e.requireBacklog("converged after manual settle", 0, 0, 0, 0)
}

// TestR1SettlementBacklogExcludesHeldAndMismatch: HELD and MISMATCH are
// terminal for the settlement worker (they need an operator finding) and are
// reported separately; they never count toward backlog.
func TestR1SettlementBacklogExcludesHeldAndMismatch(t *testing.T) {
	e := newR1Env(t)
	held := e.permitted()
	open := e.permittedIn(tenant, "owner-a", "issuer-a", "agent-a", "po-request-002")
	mustDispatch(t, e, held)
	mustDispatch(t, e, open)
	e.heldVia(held.operation, stub.New())
	if e.dispatchStatus(held.operation) != engine.DispatchHeld {
		t.Fatalf("held op is %s", e.dispatchStatus(held.operation))
	}
	bl := e.requireBacklog("held excluded", 1, 0, 1, 0)
	if num(bl, "backlog") != 1 {
		t.Fatalf("HELD counted toward backlog: %v", bl["backlog"])
	}
	// Settling the open operation leaves only the HELD one: backlog is 0 and
	// converged is true, because HELD is terminal for settlement.
	s := stub.New()
	e.eng.Connector = s
	requireExecution(t, "settle the open operation", e.settle(open.operation, s), engine.DispatchCommitted)
	bl = e.requireBacklog("only held left", 0, 0, 1, 0)
	if bl["converged"] != true {
		t.Fatalf("a batch with only a HELD operation is not converged: %v", bl)
	}
}

// TestR1SettlementBacklogPerTenantIsolation: a record that keeps failing in
// one tenant is backed off on its own and does not hold back another
// tenant's record in the same worker pass; each tenant's view sees only its
// own backlog.
func TestR1SettlementBacklogPerTenantIsolation(t *testing.T) {
	e := newR1Env(t)
	other := e.permittedIn("other-org", "owner-x", "issuer-x", "agent-x", "po-other-backlog")
	healthy := e.permitted()
	if _, err := e.dispatchAs("agent-x", "other-org", other); err != nil {
		t.Fatalf("dispatch other-org: %v", err)
	}
	mustDispatch(t, e, healthy)

	s := stub.New()
	e.eng.Connector = s
	s.FailNextCalls(other.operation, 2) // other-org never reaches the destination
	runWorker(t, "one pass", e.eng.SettleDue, 1, false)

	if e.dispatchStatus(healthy.operation) != engine.DispatchCommitted {
		t.Fatalf("healthy op %s; a failing other-tenant record blocked it", e.dispatchStatus(healthy.operation))
	}
	e.requireBacklog("this tenant converged", 0, 0, 0, 0)

	// The other tenant's view, read through the engine with its own principal.
	ov, err := e.eng.DispatchBacklog(context.Background(), auth.Principal{ID: "observer-x", Tenant: "other-org", Kind: auth.Observer})
	if err != nil {
		t.Fatal(err)
	}
	if ov.Pending != 0 || ov.Unresolved != 1 || ov.Backlog != 1 || ov.BackedOff != 1 || ov.Converged {
		t.Fatalf("other-org backlog %+v", ov)
	}
}

// dispatchAs dispatches a permitted scenario for a named tenant and actor.
func (e *env) dispatchAs(actor, tenantID string, p permitted) (*engine.DispatchResult, error) {
	e.t.Helper()
	action, err := json.Marshal(p.action)
	if err != nil {
		e.t.Fatal(err)
	}
	return e.eng.Dispatch(context.Background(), auth.Principal{ID: actor, Tenant: tenantID, Kind: auth.Actor}, action, p.jws)
}

// TestR1SettlementBacklogLatency200 measures the read under 200 open
// dispatches: the P95 must stay within 150 ms (one read-only snapshot served
// by the partial backlog index).
func TestR1SettlementBacklogLatency200(t *testing.T) {
	e := newR1Env(t)
	m := e.mandate(mandateOpts{limit: 201})
	e.assign(m, "agent-a")
	for i := 0; i < 200; i++ {
		inst := e.instruction(fmt.Sprintf("bl-record-%03d", i), m, line("item-a", 1, 1))
		st, body := e.evaluate("agent-a", inst["instruction_id"].(string), 1)
		requireStatus(t, "evaluate backlog seed", st, body, 201, "")
		permit := body["permit"].(map[string]any)
		p := permitted{mandate: m, instruction: inst["instruction_id"].(string), action: body["action"].(map[string]any),
			jws: body["permit_jws"].(string), operation: permit["operation_id"].(string)}
		st, body = e.call("POST", "/v1/dispatches", "agent-a", dispatchBody(p))
		requireStatus(t, "dispatch backlog seed", st, body, 201, "")
	}
	e.requireBacklog("200 open", 200, 0, 0, 0)

	// Measure the query itself, not HTTP scheduling: the tenant-wide read is
	// what the 150 ms P95 bound covers.
	obs := auth.Principal{ID: "observer-a", Tenant: tenant, Kind: auth.Observer}
	const runs = 50
	lat := make([]time.Duration, 0, runs)
	for i := 0; i < runs; i++ {
		start := time.Now()
		v, err := e.eng.DispatchBacklog(context.Background(), obs)
		el := time.Since(start)
		if err != nil {
			t.Fatalf("latency read: %v", err)
		}
		if v.Backlog != 200 || v.Converged {
			t.Fatalf("latency read: backlog %d converged %v", v.Backlog, v.Converged)
		}
		lat = append(lat, el)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[(runs*95)/100]
	if p95 > 150*time.Millisecond {
		t.Fatalf("backlog P95 %s at 200 open records; limit 150ms", p95)
	}
	t.Logf("backlog at 200 open records: p50 %s, p95 %s", lat[runs/2], p95)
}
