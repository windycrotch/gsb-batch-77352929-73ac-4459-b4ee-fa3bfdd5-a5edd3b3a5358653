package ldapsvc

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"

	envsvc "github.com/froz42/kerbernetes/internal/services/env"
	"github.com/go-ldap/ldap/v3"
	"github.com/samber/do"
)

// LDAPSvc exposes the LDAP lookups needed for authentication and authorization.
// All methods are context-aware so a cancelled request (e.g. during shutdown)
// aborts the lookup instead of leaving the caller hanging.
type LDAPSvc interface {
	// GetUser retrieves a user from LDAP by username
	GetUser(ctx context.Context, username string) (*ldap.Entry, error)

	// GetUserGroups retrieves groups for a user from LDAP
	GetUserGroups(ctx context.Context, dn string) ([]string, error)
}

type ldapSvc struct {
	env    envsvc.Env
	logger *slog.Logger
}

func NewProvider() func(i *do.Injector) (LDAPSvc, error) {
	return func(i *do.Injector) (LDAPSvc, error) {
		config := do.MustInvoke[envsvc.EnvSvc](i).GetEnv()
		logger := do.MustInvoke[*slog.Logger](i)
		return New(config, logger)
	}
}

func New(env envsvc.Env, logger *slog.Logger) (LDAPSvc, error) {
	return &ldapSvc{
		env:    env,
		logger: logger.With("service", "ldap"),
	}, nil
}

// GetUser retrieves a user from LDAP by username
func (s *ldapSvc) GetUser(ctx context.Context, username string) (*ldap.Entry, error) {
	var user *ldap.Entry
	err := s.withConnection(ctx, func(conn *ldap.Conn) error {
		filter := normalizeFilter(fmt.Sprintf(s.env.LDAPUserFilter, username))
		searchRequest := ldap.NewSearchRequest(
			s.env.LDAPUserBaseDN,
			ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
			filter,
			[]string{"dn"},
			nil,
		)

		result, err := conn.Search(searchRequest)
		if err != nil {
			if ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
				return ldap.NewError(ldap.LDAPResultNoSuchObject, nil)
			}
			return err
		}

		if len(result.Entries) == 0 {
			return ldap.NewError(ldap.LDAPResultNoSuchObject, nil)
		}

		if len(result.Entries) > 1 {
			return ldap.NewError(ldap.LDAPResultAmbiguousResponse, nil)
		}

		user = result.Entries[0]
		return nil
	})

	return user, err
}

// GetUserGroups retrieves groups for a user from LDAP. A user that belongs to
// no group yields an empty slice and no error so reconciliation can clear the
// previously granted bindings instead of failing the login.
func (s *ldapSvc) GetUserGroups(ctx context.Context, dn string) ([]string, error) {
	groups := []string{}
	err := s.withConnection(ctx, func(conn *ldap.Conn) error {
		filter := normalizeFilter(fmt.Sprintf(s.env.LDAPGroupFilter, ldap.EscapeFilter(dn)))
		searchRequest := ldap.NewSearchRequest(
			s.env.LDAPGroupBaseDN,
			ldap.ScopeWholeSubtree, ldap.NeverDerefAliases, 0, 0, false,
			filter,
			[]string{"dn"},
			nil,
		)

		result, err := conn.Search(searchRequest)
		if err != nil {
			if ldap.IsErrorWithCode(err, ldap.LDAPResultNoSuchObject) {
				return nil
			}
			return err
		}

		for _, entry := range result.Entries {
			groups = append(groups, entry.DN)
		}

		return nil
	})

	return groups, err
}

// withConnection handles connection setup, bind, and cleanup per operation.
func (s *ldapSvc) withConnection(ctx context.Context, fn func(conn *ldap.Conn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	conn, err := ldap.DialURL(s.env.LDAPURL, ldap.DialWithDialer(&net.Dialer{
		Timeout: ldap.DefaultTimeout,
	}))
	if err != nil {
		return err
	}

	var closeOnce sync.Once
	closeConn := func() {
		closeOnce.Do(func() {
			if err := conn.Close(); err != nil {
				s.logger.Error("Failed to close LDAP connection", "error", err)
			}
		})
	}
	defer closeConn()

	if err := conn.Bind(s.env.LDAPBindDN, s.env.LDAPBindPassword); err != nil {
		return err
	}

	// Honour request cancellation while the search is in flight.
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			closeConn()
		case <-done:
		}
	}()

	return fn(conn)
}

// normalizeFilter guards against the unbalanced parentheses present in some
// configured filter defaults (e.g. "((member=%s)"), which would otherwise be
// rejected as a malformed filter and silently drop all LDAP results. Extra
// opening groups are simply re-closed, producing an equivalent nested filter.
func normalizeFilter(filter string) string {
	filter = strings.TrimSpace(filter)
	if filter == "" {
		return filter
	}

	opens, closes := strings.Count(filter, "("), strings.Count(filter, ")")
	if closes > opens {
		// More closing than opening: add the missing openers up front.
		filter = strings.Repeat("(", closes-opens) + filter
		opens = closes
	}
	if opens > closes {
		// More opening than closing: re-close the extra groups at the end.
		filter += strings.Repeat(")", opens-closes)
	}
	return filter
}
