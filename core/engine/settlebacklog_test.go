package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/IronTrex-CyberTechnology/steelmatter-systems/core/auth"
)

// The backlog view is readable only by the principals that may already read
// dispatched operations (observer, operator). Every other kind gets
// NOT_FOUND, the same answer as an unknown operation, so the endpoint cannot
// be used to probe whether an operation or tenant exists. The check happens
// before any database access, so it holds even on an engine with no pool.
func TestDispatchBacklogRefusesNonReadersWithoutDisclosure(t *testing.T) {
	e := &Engine{}
	for _, kind := range []string{auth.Actor, auth.Issuer, auth.Owner, auth.Assessor, auth.Host} {
		_, err := e.DispatchBacklog(context.Background(), auth.Principal{ID: "p", Tenant: "t", Kind: kind})
		if err == nil {
			t.Fatalf("%s read the backlog", kind)
		}
		var f *Fault
		if !errors.As(err, &f) || f.Code != "NOT_FOUND" {
			t.Fatalf("%s: %v, want NOT_FOUND", kind, err)
		}
		// Indistinguishable from an unknown operation: the message names no
		// tenant or record.
		if f.Message != "operation not found" {
			t.Fatalf("%s: message %q", kind, f.Message)
		}
	}
}

// A deployment that serves one tenant refuses another tenant's principal
// before it reads anything.
func TestDispatchBacklogRefusesAnotherTenant(t *testing.T) {
	e := &Engine{Cfg: Config{Tenant: "served"}}
	_, err := e.DispatchBacklog(context.Background(), auth.Principal{ID: "o", Tenant: "other", Kind: auth.Observer})
	var f *Fault
	if !errors.As(err, &f) || f.Code != "FORBIDDEN" {
		t.Fatalf("another tenant: %v", err)
	}
}
