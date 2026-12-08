package lmtp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"raven/internal/delivery/config"
	"raven/internal/socketmap/protocol"
)

// identityResolver resolves recipient address to mailbox identity.
type identityResolver interface {
	Resolve(recipient string) (string, error)
	Close() error
}

type identityResolverFunc func(recipient string) (string, error)

func (f identityResolverFunc) Resolve(recipient string) (string, error) {
	return f(recipient)
}

func (f identityResolverFunc) Close() error {
	return nil
}

func newIdentityResolver(cfg *config.Config) identityResolver {
	if cfg == nil || !cfg.Socketmap.Enabled {
		return nil
	}

	return newSocketmapIdentityResolver(cfg)
}

// maxResolveTimeout caps how long a single identity resolution may take even
// if the configured socketmap timeout is larger. The delivery service must
// never block a session indefinitely on an unavailable mapping service.
const maxResolveTimeout = 2 * time.Second

// socketmapIdentityResolver maintains at most one persistent connection to the
// socketmap service per LMTP session. All access is serialized: the LMTP
// session itself is single-threaded, but a shared resolver must stay safe if
// callers ever resolve concurrently, and the connection bookkeeping below must
// not interleave.
type socketmapIdentityResolver struct {
	network string
	address string
	timeout time.Duration

	mu     sync.Mutex
	conn   net.Conn
	reader *bufio.Reader
}

func newSocketmapIdentityResolver(cfg *config.Config) identityResolver {
	timeout := time.Duration(cfg.Socketmap.TimeoutSeconds) * time.Second
	if timeout <= 0 || timeout > maxResolveTimeout {
		timeout = maxResolveTimeout
	}
	return &socketmapIdentityResolver{
		network: cfg.Socketmap.Network,
		address: cfg.Socketmap.Address,
		timeout: timeout,
	}
}

// Resolve maps one recipient to its mailbox identity.
//
// A resolution either succeeds or returns within the configured timeout (at
// most two seconds): both the dial and every read/write are bounded, and the
// single stale-connection retry shares the same overall deadline. On any
// failure the broken connection is discarded, so once the mapping service
// recovers the next Resolve on the same resolver (same LMTP connection) dials
// fresh and succeeds.
func (r *socketmapIdentityResolver) Resolve(recipient string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	deadline := time.Now().Add(r.timeout)

	identity, err := r.attemptResolve(recipient, deadline)
	if err == nil {
		return identity, nil
	}

	// The connection may be stale or half-open. Drop it and retry exactly
	// once with the remaining time so a transient failure does not poison the
	// whole LMTP session, while still bounding total wait time.
	r.closeConnLocked()

	identity, retryErr := r.attemptResolve(recipient, deadline)
	if retryErr != nil {
		r.closeConnLocked()
		return "", fmt.Errorf("identity resolution failed for %q: %w", recipient, retryErr)
	}
	return identity, nil
}

func (r *socketmapIdentityResolver) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeConnLocked()
	return nil
}

// attemptResolve ensures a connection exists and performs one request/response
// round trip. Caller holds r.mu.
func (r *socketmapIdentityResolver) attemptResolve(recipient string, deadline time.Time) (string, error) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return "", errors.New("identity resolution timed out")
	}

	if r.conn == nil {
		if err := r.dialLocked(remaining); err != nil {
			return "", err
		}
	}

	return r.resolveWithConnLocked(recipient, deadline)
}

func (r *socketmapIdentityResolver) dialLocked(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var d net.Dialer
	conn, err := d.DialContext(ctx, r.network, r.address)
	if err != nil {
		return fmt.Errorf("socketmap dial failed: %w", err)
	}

	r.conn = conn
	r.reader = bufio.NewReader(conn)
	return nil
}

func (r *socketmapIdentityResolver) resolveWithConnLocked(recipient string, deadline time.Time) (string, error) {
	if err := r.conn.SetDeadline(deadline); err != nil {
		return "", fmt.Errorf("socketmap deadline failed: %w", err)
	}

	if err := protocol.WriteNetstring(r.conn, fmt.Sprintf("user-exists %s", recipient)); err != nil {
		return "", fmt.Errorf("socketmap write failed: %w", err)
	}

	resp, err := protocol.ReadNetstring(r.reader)
	if err != nil {
		return "", fmt.Errorf("socketmap read failed: %w", err)
	}

	if strings.HasPrefix(resp, "OK ") {
		parts := strings.Fields(resp)
		if len(parts) >= 2 {
			return parts[1], nil
		}
		return recipient, nil
	}

	if resp == "NOTFOUND" {
		return recipient, nil
	}

	if strings.HasPrefix(resp, "PERM") || strings.HasPrefix(resp, "TEMP") {
		return "", fmt.Errorf("socketmap returned %q", resp)
	}

	return recipient, nil
}

func (r *socketmapIdentityResolver) closeConnLocked() {
	if r.conn != nil {
		_ = r.conn.Close()
	}
	r.conn = nil
	r.reader = nil
}
