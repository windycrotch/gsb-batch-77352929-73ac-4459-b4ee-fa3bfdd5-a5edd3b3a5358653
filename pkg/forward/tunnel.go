// Package forward maps cluster addresses onto local loopback aliases and keeps
// a set of port-forwards in sync with a desired state. It is shared by the
// catapult (service/pod addresses) and gateway (ingress/route hostnames)
// implementations, which differ only in how they derive that desired state.
package forward

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/adrianliechti/loop/pkg/system"
)

// PortForwarder is the narrow slice of kubernetes.Client a Tunnel needs. The
// production client implements it; the local acceptance harness implements it
// with an in-memory fake so refresh behaviour can be verified without a
// cluster.
type PortForwarder interface {
	PodPortForward(ctx context.Context, namespace, name, address string, ports map[int]int, readyChan chan struct{}) error
}

// AliasBackend manages the loopback alias a tunnel's local listeners bind to
// and the hostnames resolve through. The production backend delegates to
// pkg/system; tests substitute a counting in-memory backend so alias
// acquisition/release — and residue — are observable.
type AliasBackend interface {
	Alias(ctx context.Context, address string) error
	Unalias(ctx context.Context, address string) error
}

// SystemAliasBackend is the production AliasBackend.
type SystemAliasBackend struct{}

func (SystemAliasBackend) Alias(ctx context.Context, address string) error {
	return system.AliasIP(ctx, address)
}

func (SystemAliasBackend) Unalias(ctx context.Context, address string) error {
	return system.UnaliasIP(ctx, address)
}

// Defaults bound how long a single tunnel establishment may take. A target
// whose forward never becomes ready must fail its round quickly enough that a
// batch of hundreds stays well inside the refresh budget; the failure is
// retried on the next refresh.
const (
	defaultStartTimeout = 5 * time.Second
	defaultStopTimeout  = 2 * time.Second
)

// ErrTunnelStopped is returned by Start on a Tunnel that has already been
// stopped. The Registry never reuses such an object; it constructs a fresh
// Tunnel for the next attempt.
var ErrTunnelStopped = errors.New("tunnel is stopped")

// Tunnel forwards a set of ports on a dedicated loopback address to a pod.
//
// A Tunnel owns exactly one establishment attempt at a time: Start acquires
// the alias, launches the blocking port-forward and waits until the forwarder
// signals readiness. If any step fails the alias is rolled back and the error
// is returned so the Registry can keep the hostname out of hosts and retry the
// address on a later refresh. Stop cancels the forward, waits for its listeners
// to be released and then removes the alias; it is safe to call repeatedly.
type Tunnel struct {
	forwarder PortForwarder
	aliases   AliasBackend

	namespace string
	name      string

	address string
	ports   map[int]int
	hosts   []string

	startTimeout time.Duration
	stopTimeout  time.Duration

	logger *slog.Logger

	mu        sync.Mutex
	cancel    context.CancelFunc
	done      chan struct{} // closed when the port-forward goroutine has exited
	ready     chan struct{} // closed by the forwarder once local listeners are up
	runErr    error
	started   bool // Start completed and the tunnel is ready to serve
	stopped   bool // Stop has been called
	aliasHeld bool // the alias was acquired and not yet released
}

// TunnelOption configures a Tunnel beyond its descriptor.
type TunnelOption func(*Tunnel)

// WithAliasBackend overrides the OS alias backend (used by tests and the
// cluster-free acceptance sample).
func WithAliasBackend(backend AliasBackend) TunnelOption {
	return func(t *Tunnel) {
		if backend != nil {
			t.aliases = backend
		}
	}
}

// WithStartTimeout overrides how long Start waits for the forward to become
// ready.
func WithStartTimeout(timeout time.Duration) TunnelOption {
	return func(t *Tunnel) {
		if timeout > 0 {
			t.startTimeout = timeout
		}
	}
}

// WithStopTimeout overrides how long Stop waits for the forward goroutine to
// exit before releasing the alias.
func WithStopTimeout(timeout time.Duration) TunnelOption {
	return func(t *Tunnel) {
		if timeout > 0 {
			t.stopTimeout = timeout
		}
	}
}

// WithTunnelLogger sets the logger used for forward goroutine errors. It
// defaults to slog.Default; the acceptance harness passes a discard logger
// because scripted failures are expected and counted.
func WithTunnelLogger(logger *slog.Logger) TunnelOption {
	return func(t *Tunnel) {
		if logger != nil {
			t.logger = logger
		}
	}
}

func NewTunnel(client PortForwarder, namespace, name, address string, ports map[int]int, hosts []string, opts ...TunnelOption) *Tunnel {
	t := &Tunnel{
		forwarder: client,
		aliases:   SystemAliasBackend{},

		namespace: namespace,
		name:      name,

		address: address,
		ports:   ports,
		hosts:   hosts,

		startTimeout: defaultStartTimeout,
		stopTimeout:  defaultStopTimeout,

		logger: slog.Default(),
	}

	for _, opt := range opts {
		opt(t)
	}

	return t
}

func (t *Tunnel) Address() string {
	return t.address
}

func (t *Tunnel) Hosts() []string {
	return t.hosts
}

// AddHost registers an additional hostname resolving to this tunnel's address.
func (t *Tunnel) AddHost(host string) {
	t.hosts = append(t.hosts, host)
}

// Start establishes the tunnel and blocks until the port-forward is ready (or
// the attempt fails). On failure all resources acquired for the attempt —
// including the loopback alias — are released before Start returns.
func (t *Tunnel) Start(ctx context.Context) error {
	t.mu.Lock()

	if t.started {
		t.mu.Unlock()
		return nil
	}

	if t.stopped {
		t.mu.Unlock()
		return ErrTunnelStopped
	}

	aliases := t.aliases
	startTimeout := t.startTimeout

	runCtx, cancel := context.WithCancel(ctx)
	t.cancel = cancel

	ready := make(chan struct{})
	done := make(chan struct{})
	t.ready = ready
	t.done = done

	t.mu.Unlock()

	// The alias must exist before the forwarder binds its local listeners on
	// t.address; binding a non-local alias would fail the establishment.
	if err := aliases.Alias(runCtx, t.address); err != nil {
		cancel()
		return fmt.Errorf("add loopback alias %s: %w", t.address, err)
	}

	t.mu.Lock()
	t.aliasHeld = true
	t.mu.Unlock()

	go func() {
		defer close(done)

		err := t.forwarder.PodPortForward(runCtx, t.namespace, t.name, t.address, t.ports, ready)

		t.mu.Lock()
		t.runErr = err
		t.mu.Unlock()

		if err != nil && !errors.Is(err, context.Canceled) {
			t.logger.ErrorContext(runCtx, "failed to forward", "address", t.address, "ports", t.ports, "error", err)
		}
	}()

	timer := time.NewTimer(startTimeout)
	defer timer.Stop()

	select {
	case <-ready:
		t.mu.Lock()
		t.started = true
		t.mu.Unlock()
		return nil

	case <-done:
		// The forward exited before signalling readiness. Make sure the
		// cancellation is propagated (the goroutine has already returned) and
		// roll the alias back so the failed address leaves no residue.
		cancel()
		runErr := t.captureRunErr()
		t.releaseAlias(aliases)

		if runErr != nil {
			return fmt.Errorf("port-forward %s/%s on %s failed before ready: %w", t.namespace, t.name, t.address, runErr)
		}

		return fmt.Errorf("port-forward %s/%s on %s exited before becoming ready", t.namespace, t.name, t.address)

	case <-ctx.Done():
		cancel()
		t.waitDone(done)
		t.releaseAlias(aliases)
		return ctx.Err()

	case <-timer.C:
		cancel()
		t.waitDone(done)
		t.releaseAlias(aliases)
		return fmt.Errorf("timed out after %s waiting for tunnel %s to become ready", startTimeout, t.address)
	}
}

// Stop tears the tunnel down. It cancels the forward, waits for the goroutine
// to release its local listeners and only then removes the alias — this is the
// ordering that lets a replacement tunnel on the same address acquire the
// alias without two tunnels sharing it. Repeated calls return nil.
func (t *Tunnel) Stop() error {
	t.mu.Lock()

	if t.stopped {
		t.mu.Unlock()
		return nil
	}

	t.stopped = true

	cancel := t.cancel
	done := t.done
	aliases := t.aliases
	stopTimeout := t.stopTimeout
	aliasHeld := t.aliasHeld

	t.cancel = nil
	t.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	if done != nil {
		t.waitDoneWith(done, stopTimeout)
	}

	if aliasHeld {
		return t.releaseAlias(aliases)
	}

	return nil
}

// releaseAlias removes the alias exactly once per acquisition and clears the
// held flag so a later Stop cannot remove it a second time.
func (t *Tunnel) releaseAlias(aliases AliasBackend) error {
	t.mu.Lock()
	held := t.aliasHeld
	t.aliasHeld = false
	t.mu.Unlock()

	if !held {
		return nil
	}

	if aliases == nil {
		aliases = SystemAliasBackend{}
	}

	if err := aliases.Unalias(context.Background(), t.address); err != nil {
		return fmt.Errorf("remove loopback alias %s: %w", t.address, err)
	}

	return nil
}

func (t *Tunnel) captureRunErr() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.runErr
}

func (t *Tunnel) waitDone(done <-chan struct{}) {
	t.waitDoneWith(done, defaultStopTimeout)
}

func (t *Tunnel) waitDoneWith(done <-chan struct{}, timeout time.Duration) {
	if done == nil {
		return
	}

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		// The forwarder did not exit in time (a misbehaving fake or a stuck
		// dial). Proceed to alias release anyway; the cancelled context still
		// owns the goroutine and it exits as soon as the call returns.
		t.logger.Warn("tunnel forward did not exit within stop timeout", "address", t.address, "timeout", timeout)
	}
}

// equivalent reports whether two tunnels target the same workload with the
// same hosts and port mappings — i.e. whether the running goroutine is still
// correct for the new desired state. A tunnel whose forward goroutine has
// exited is never equivalent and is rebuilt.
func (t *Tunnel) equivalent(o *Tunnel) bool {
	select {
	case <-t.done:
		return false
	default:
	}

	if t.namespace != o.namespace || t.name != o.name {
		return false
	}

	if !maps.Equal(t.ports, o.ports) {
		return false
	}

	a := slices.Clone(t.hosts)
	b := slices.Clone(o.hosts)
	slices.Sort(a)
	slices.Sort(b)

	return slices.Equal(a, b)
}

// MapAddress derives a stable loopback address for a cluster address. group
// must be 0 or 1 and partitions the space so that, for example, catapult and
// gateway tunnels can never collide on the same alias.
//
// 127.0.0.0/8 leaves 24 bits to work with. The group takes the top bit of the
// second octet and the remaining 23 come from the digest; spending a whole
// octet on the group instead would leave only 16, which starts colliding at a
// few hundred addresses — well inside what a cluster-wide connect produces,
// and a collision silently costs one of the two services its hosts entries.
func MapAddress(group byte, address string) string {
	h := md5.New()
	io.WriteString(h, address)

	addr := h.Sum(nil)[:4]
	addr[0] = 127
	addr[1] = addr[1]&0x7f | (group&0x01)<<7

	return net.IP(addr).String()
}
