package systemd

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/coreos/go-systemd/v22/dbus"
	godbus "github.com/godbus/dbus/v5"

	"github.com/b0bbywan/go-odio-api/cache"
	"github.com/b0bbywan/go-odio-api/config"
	"github.com/b0bbywan/go-odio-api/events"
	"github.com/b0bbywan/go-odio-api/logger"
)

// New now takes the services list from the config
func New(ctx context.Context, config *config.SystemdConfig) (*SystemdBackend, error) {
	if config == nil || !config.Enabled {
		return nil, nil
	}

	if len(config.SystemServices) == 0 && len(config.UserServices) == 0 {
		logger.Debug("[systemd] no unit configured, disabling backend")
		return nil, nil
	}

	var sysC, userC *dbus.Conn
	var err error
	if len(config.SystemServices) > 0 {
		sysC, err = dbus.NewSystemConnectionContext(ctx)
		if err != nil {
			return nil, err
		}
	}

	if len(config.UserServices) > 0 {
		userC, err = dbus.NewUserConnectionContext(ctx)
		if err != nil {
			return nil, err
		}
	}

	b := NewConfigured(config)
	b.ctx = ctx
	b.sysConn = sysC
	b.userConn = userC
	return b, nil
}

// NewConfigured builds a SystemdBackend from config and its in-memory state
// machinery without opening D-Bus connections. It is intended for tests and
// wiring layers; mutating actions need sysConn/userConn populated (the real
// New constructor does so).
func NewConfigured(cfg *config.SystemdConfig) *SystemdBackend {
	return &SystemdBackend{
		ctx:           context.Background(),
		config:        cfg,
		cache:         cache.New[[]Service](0), // TTL=0 = no expiration
		stateVersions: make(map[string]uint64),
		ops:           newOpQueue(),
		events:        make(chan events.Event, 256),
	}
}

// AddInternalUserUnits registers extra user units as internal: triggerable and
// state-tracked, but hidden from /services and service.updated events. Must be
// called before Start, since the listener snapshots the unit list then.
func (s *SystemdBackend) AddInternalUserUnits(names ...string) {
next:
	for _, name := range names {
		if name == "" {
			continue
		}
		for _, svc := range s.config.UserServices {
			if svc.Name == name {
				continue next // already configured; don't duplicate
			}
		}
		s.config.UserServices = append(s.config.UserServices, config.SystemdService{Name: name, Internal: true})
	}
}

// Start loads the initial cache and starts the listener
func (s *SystemdBackend) Start() error {
	logger.Debug("[systemd] starting backend (utmp=%v)", s.config.SupportsUTMP)

	// Load the cache at startup
	services, err := s.ListServices()
	if err != nil {
		return err
	}

	// Start the listener for systemd changes
	s.listener = NewListener(s)
	if err := s.listener.Start(); err != nil {
		return err
	}
	s.listener.trackTransitional(services)

	logger.Info("[systemd] backend started successfully")
	return nil
}

// Close cleanly closes the connections and stops the listener and operation
// queues. It is safe to call multiple times during process shutdown.
func (s *SystemdBackend) Close() {
	s.closeOnce.Do(func() {
		if s.listener != nil {
			s.listener.Stop()
			s.listener = nil
		}
		// Stop accepting and drain per-unit operation workers so no queue
		// goroutine is left behind. The application context is already cancelled
		// by the caller, so in-flight D-Bus job waits unblock promptly.
		if s.ops != nil {
			s.ops.close()
		}
		if s.sysConn != nil {
			s.sysConn.Close()
			s.sysConn = nil
		}
		if s.userConn != nil {
			s.userConn.Close()
			s.userConn = nil
		}
		close(s.events)
	})
}

func (s *SystemdBackend) notify(e events.Event) {
	select {
	case s.events <- e:
	default:
		logger.Warn("[systemd] event channel full, dropping %s event", e.Type)
	}
}

// notifyService emits a service.updated event for a refreshed unit so other
// backends can react over the bus. Internal units are flagged so the SSE stream
// drops them.
func (s *SystemdBackend) notifyService(svc Service) {
	s.notify(events.Event{Type: events.TypeServiceUpdated, Data: svc, Internal: svc.Internal})
}

// Events returns the read-only event channel for this backend.
func (s *SystemdBackend) Events() <-chan events.Event { return s.events }

func (b *SystemdBackend) canExecute(name string, scope UnitScope) error {
	switch scope {
	case ScopeSystem:
		return &PermissionSystemError{Unit: name}
	case ScopeUser:
		if !b.listener.userWatched[name] {
			return &PermissionUserError{Unit: name}
		}
	}
	return nil
}

// operationQueue returns the per-unit serializer, lazily creating it for
// hand-built backends (tests) that were not produced by New.
func (s *SystemdBackend) operationQueue() *opQueue {
	s.opsInit.Do(func() {
		if s.ops == nil {
			s.ops = newOpQueue()
		}
	})
	return s.ops
}

// Execute runs a mutating action on a systemd unit.
//
// SECURITY: All mutating actions are intentionally executed using the *user*
// systemd D-Bus connection only. The system connection is strictly read-only
// in this backend and can not be used as is for start/stop/enable operations.
// This provides a structural safety guarantee, even in case of permission
// check regressions or future refactors.
//
// CONCURRENCY: Actions for the same (scope, unit) are serialized through a
// FIFO per-unit queue, so concurrent start/stop requests execute in acceptance
// order and the last accepted operation's effect is the final state. A
// successful action is immediately reconciled into the state cache and event
// stream inside that same ordered critical section; a failed action returns
// its error without touching the previous state.
func (s *SystemdBackend) Execute(
	ctx context.Context,
	name string,
	scope UnitScope,
	action unitActionFunc,
) error {
	if err := s.canExecute(name, scope); err != nil {
		return err
	}

	key := opKey{scope: scope, name: name}
	run := func(opCtx context.Context) error {
		err := action(opCtx, s.userConn, name)
		if err != nil {
			// Classify missing-unit failures so the HTTP layer can answer 404
			// while still surfacing the underlying reason.
			return classifyActionError(name, err)
		}
		// Success: refresh the authoritative state and publish it while the
		// per-unit ordering is still held. This makes the result of the last
		// accepted operation visible immediately instead of depending solely
		// on D-Bus signal timing. Best-effort; the signal listener reconciles
		// any remaining detail.
		s.reconcileAfterOperation(opCtx, name, scope)
		return nil
	}

	return s.operationQueue().submit(ctx, key, run)
}

// reconcileAfterOperation refreshes one unit from systemd after a successful
// mutating action and emits the updated service event. It is a no-op for
// hand-built test backends without a D-Bus connection or when the context is
// already cancelled (shutdown).
func (s *SystemdBackend) reconcileAfterOperation(ctx context.Context, name string, scope UnitScope) {
	if s.userConn == nil || ctx.Err() != nil {
		return
	}
	refreshCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	svc, err := s.RefreshService(refreshCtx, name, scope)
	if err != nil || svc == nil {
		logger.Debug("[systemd] post-action refresh failed for %s/%s: %v", scope, name, err)
		return
	}
	s.notifyService(*svc)
}

// classifyActionError wraps D-Bus "unit not found" failures in a typed
// UnitNotFoundError; all other errors pass through unchanged.
func classifyActionError(name string, err error) error {
	if err == nil {
		return nil
	}
	if IsUnitNotFoundError(err) {
		return &UnitNotFoundError{Unit: name, Err: err}
	}
	return err
}

// IsUnitNotFoundError reports whether err is a systemd/D-Bus missing-unit
// failure (NoSuchUnit error name or the canonical "not found" message).
func IsUnitNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var notFound *UnitNotFoundError
	if errors.As(err, &notFound) {
		return true
	}
	var dbusErr *godbus.Error
	if errors.As(err, &dbusErr) && strings.Contains(strings.ToLower(dbusErr.Name), "nosuchunit") {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "nosuchunit") ||
		strings.Contains(msg, "no such unit") ||
		(strings.Contains(msg, "unit ") && strings.Contains(msg, "not found"))
}

func (s *SystemdBackend) ListServices() ([]Service, error) {
	// Check the cache first
	if services, ok := s.cache.Get(cacheKey); ok {
		logger.Debug("[systemd] returning %d units from cache", len(services))
		return services, nil
	}

	// Cache miss, load from D-Bus
	logger.Debug("[systemd] cache miss, loading units")
	out := make([]Service, 0, len(s.config.SystemServices)+len(s.config.UserServices))
	start := time.Now()

	sysSvcs, err := s.listServices(s.ctx, s.sysConn, ScopeSystem, s.config.SystemServices)
	if err != nil {
		logger.Warn("[systemd] failed to list system services: %v", err)
	}
	userSvcs, err := s.listServices(s.ctx, s.userConn, ScopeUser, s.config.UserServices)
	if err != nil {
		logger.Warn("[systemd] failed to list user services: %v", err)
	}
	elapsed := time.Since(start)

	out = append(out, sysSvcs...)
	out = append(out, userSvcs...)
	logger.Debug("[systemd] loaded %d units in %s", len(out), elapsed)

	// Update the cache
	s.cache.Set(cacheKey, out)

	return out, nil
}

// PublicServices returns the configured services minus internal ones, for the
// public /services listing.
func (s *SystemdBackend) PublicServices() ([]Service, error) {
	all, err := s.ListServices()
	if err != nil {
		return nil, err
	}
	public := make([]Service, 0, len(all))
	for _, svc := range all {
		if !svc.Internal {
			public = append(public, svc)
		}
	}
	return public, nil
}

// GetService retrieves a specific service from the cache. The returned pointer
// is an independent copy, so callers cannot mutate the cached slice.
func (s *SystemdBackend) GetService(name string, scope UnitScope) (*Service, bool) {
	services, ok := s.cache.Get(cacheKey)
	if !ok {
		return nil, false
	}

	for i := range services {
		if services[i].Name == name && services[i].Scope == scope {
			svc := services[i]
			return &svc, true
		}
	}
	return nil, false
}

// ApplyService stores svc through the serialized copy-on-write path and bumps
// the per-unit monotonic state version. All cache writes (listener refreshes,
// operation reconciliation, tests) go through here or UpdateService so
// concurrent list reads never see a mutated slice.
func (s *SystemdBackend) ApplyService(svc Service) uint64 {
	if s.cache == nil {
		s.cache = cache.New[[]Service](0)
	}

	s.stateMu.Lock()
	defer s.stateMu.Unlock()

	if s.stateVersions == nil {
		s.stateVersions = make(map[string]uint64)
	}
	key := stateKey(svc.Name, svc.Scope)
	version := s.stateVersions[key] + 1
	s.stateVersions[key] = version

	services, _ := s.cache.Get(cacheKey)
	next := make([]Service, len(services))
	copy(next, services)

	found := false
	for i := range next {
		if next[i].Name == svc.Name && next[i].Scope == svc.Scope {
			next[i] = svc
			found = true
			break
		}
	}
	if !found {
		next = append(next, svc)
	}
	s.cache.Set(cacheKey, next)
	return version
}

// ServiceVersion returns the last applied state version for a unit (0 if never
// updated).
func (s *SystemdBackend) ServiceVersion(name string, scope UnitScope) uint64 {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.stateVersions[stateKey(name, scope)]
}

// UpdateService updates a specific service in the cache. It is copy-on-write
// and safe for concurrent use.
func (s *SystemdBackend) UpdateService(updated Service) error {
	if s.cache == nil {
		s.cache = cache.New[[]Service](0)
	}
	if _, ok := s.cache.Get(cacheKey); !ok {
		// If no cache, load everything first (Start() normally does this).
		if _, err := s.ListServices(); err != nil {
			return err
		}
	}
	s.ApplyService(updated)
	return nil
}

// RefreshService reloads a specific service from systemd and updates the cache
func (s *SystemdBackend) RefreshService(ctx context.Context, name string, scope UnitScope) (*Service, error) {
	conn := s.connForScope(scope)

	props, err := conn.GetUnitPropertiesContext(ctx, name)
	if err != nil {
		logger.Debug("[systemd] failed to get %s unit properties: %v", name, err)
		props = nil
	}

	svc := serviceFromProps(name, scope, props)
	// URL, Open and Internal are config-derived, not D-Bus-derived, so
	// serviceFromProps can't know about them. Without this lookup, every
	// refresh wipes them.
	cfg := s.configured(name, scope)
	svc.URL, svc.Open, svc.Internal = cfg.URL, cfg.Open, cfg.Internal

	if err := s.UpdateService(svc); err != nil {
		logger.Debug("[systemd] failed to update %s: %v", name, err)
		return nil, err
	}

	return &svc, nil
}

// configured returns the config entry for this service, the zero value if
// it isn't in the configured list.
func (s *SystemdBackend) configured(name string, scope UnitScope) config.SystemdService {
	var configured []config.SystemdService
	switch scope {
	case ScopeSystem:
		configured = s.config.SystemServices
	case ScopeUser:
		configured = s.config.UserServices
	}
	for _, svc := range configured {
		if svc.Name == name {
			return svc
		}
	}
	return config.SystemdService{}
}

// IsInternal reports whether the unit is registered as internal.
func (s *SystemdBackend) IsInternal(name string, scope UnitScope) bool {
	if s == nil {
		return false
	}
	return s.configured(name, scope).Internal
}

func (s *SystemdBackend) listServices(
	ctx context.Context,
	conn *dbus.Conn,
	scope UnitScope,
	configured []config.SystemdService,
) ([]Service, error) {
	if conn == nil {
		return nil, nil
	}
	names := make([]string, len(configured))
	byName := make(map[string]config.SystemdService, len(configured))
	for i, svc := range configured {
		names[i] = svc.Name
		byName[svc.Name] = svc
	}
	services := make([]Service, 0, len(names))
	units, err := conn.ListUnitsByNamesContext(ctx, names)
	if err != nil {
		return nil, err
	}

	for _, unit := range units {
		if loaded := unit.LoadState == "loaded"; loaded {
			svc := Service{
				Name:        unit.Name,
				Scope:       scope,
				ActiveState: unit.ActiveState,
				SubState:    unit.SubState,
				Running:     unit.SubState == "running",
				Exists:      loaded,
				URL:         byName[unit.Name].URL,
				Open:        byName[unit.Name].Open,
				Internal:    byName[unit.Name].Internal,
			}
			enabled, err := conn.GetUnitPropertyContext(ctx, unit.Name, "UnitFileState")
			if err != nil {
				logger.Warn("[systemd] failed to get %s UnitFileState: %v", unit.Name, err)
			} else {
				svc.Enabled = enabled.Value.Value().(string) == "enabled"
			}
			description, err := conn.GetUnitPropertyContext(ctx, unit.Name, "Description")
			if err != nil {
				logger.Warn("[systemd] failed to get %s Description: %v", unit.Name, err)
			} else {
				svc.Description = description.Value.Value().(string)
			}

			services = append(services, svc)
		}
	}

	return services, nil
}

func (s *SystemdBackend) EnableService(name string, scope UnitScope) error {
	logger.Debug("[systemd] enabling service %s/%s", scope, name)
	return s.Execute(s.ctx, name, scope, enableUnit)
}

func (s *SystemdBackend) DisableService(name string, scope UnitScope) error {
	logger.Debug("[systemd] disabling service %s/%s", scope, name)
	return s.Execute(s.ctx, name, scope, disableUnit)
}

func (s *SystemdBackend) StartService(name string, scope UnitScope) error {
	logger.Debug("[systemd] starting service %s/%s", scope, name)
	return s.Execute(s.ctx, name, scope, startUnit)
}

// TriggerUserUnit starts a user unit without waiting for completion; callers
// observe the run through service.updated events instead (see the upgrade
// backend). User scope only.
func (s *SystemdBackend) TriggerUserUnit(ctx context.Context, name string) error {
	return s.Execute(ctx, name, ScopeUser, triggerUnit)
}

func (s *SystemdBackend) StopService(name string, scope UnitScope) error {
	logger.Debug("[systemd] stopping service %s/%s", scope, name)
	return s.Execute(s.ctx, name, scope, stopUnit)
}

func (s *SystemdBackend) RestartService(name string, scope UnitScope) error {
	logger.Debug("[systemd] restarting service %s/%s", scope, name)
	return s.Execute(s.ctx, name, scope, restartUnit)
}

func (s *SystemdBackend) connForScope(scope UnitScope) *dbus.Conn {
	if scope == ScopeUser {
		return s.userConn
	}
	return s.sysConn
}

// CacheUpdatedAt returns the last time the service cache was written to.
func (s *SystemdBackend) CacheUpdatedAt() time.Time {
	return s.cache.UpdatedAt()
}

// invalidateCache invalidates the entire cache (used if need to reload everything)
func (s *SystemdBackend) invalidateCache() {
	s.cache.Delete(cacheKey)
}

// InvalidateCache is the public API to invalidate the cache if necessary
func (s *SystemdBackend) InvalidateCache() {
	s.invalidateCache()
}
