package systemd

import (
	"context"
	"sync"

	"github.com/coreos/go-systemd/v22/dbus"

	"github.com/b0bbywan/go-odio-api/cache"
	"github.com/b0bbywan/go-odio-api/config"
	"github.com/b0bbywan/go-odio-api/events"
)

// Listener listens for systemd changes via native D-Bus signals (godbus)
type Listener struct {
	backend      *SystemdBackend
	ctx          context.Context
	cancel       context.CancelFunc
	sysWatched   map[string]bool
	userWatched  map[string]bool
	supportsUTMP bool

	// Deduplication: last known state per service/scope
	lastState   map[string]string
	lastStateMu sync.RWMutex

	// User units watched to a stable state; true = an event came in since.
	watching map[string]bool
	watchMu  sync.Mutex
}

type UnitScope string

const (
	ScopeSystem UnitScope = "system"
	ScopeUser   UnitScope = "user"
	cacheKey    string    = "services"
)

type SystemdBackend struct {
	sysConn  *dbus.Conn
	userConn *dbus.Conn
	ctx      context.Context
	config   *config.SystemdConfig // Comes from the config

	// permanent cache (no expiration)
	cache *cache.Cache[[]Service]

	// stateMu serializes copy-on-write cache replacements so concurrent
	// readers (GET /services) and writers (listener refreshes, operations)
	// never race on the service slice backing array.
	stateMu       sync.RWMutex
	stateVersions map[string]uint64 // monotonic apply version per scope/unit

	// ops serializes mutating operations per (scope, unit). Lazily created
	// so zero-value backends used in tests keep working.
	ops     *opQueue
	opsInit sync.Once

	// closeOnce makes Close idempotent (the process shutdown path may reach
	// it from both the signal handler and the server-error branch).
	closeOnce sync.Once

	// listener for systemd changes
	listener *Listener

	events chan events.Event
}

type Service struct {
	Name        string          `json:"name"`
	Scope       UnitScope       `json:"scope"`
	ActiveState string          `json:"active_state,omitempty"`
	SubState    string          `json:"sub_state,omitempty"`
	Running     bool            `json:"running"`
	Enabled     bool            `json:"enabled"`
	Exists      bool            `json:"exists"`
	Description string          `json:"description,omitempty"`
	URL         string          `json:"url,omitempty"`
	Open        config.OpenMode `json:"open,omitempty"`
	Internal    bool            `json:"-"` // triggerable but hidden from listings/events
}

type unitActionFunc func(ctx context.Context, conn *dbus.Conn, name string) error

// UnitNotFoundError means a mutating action targeted a unit systemd does not
// know (or the D-Bus call reported it missing). The state store is left
// untouched and the API maps it to 404 with the reason in the body.
type UnitNotFoundError struct {
	Unit string
	Err  error
}

func (e *UnitNotFoundError) Error() string {
	if e.Err != nil {
		return "unit not found: " + e.Unit + ": " + e.Err.Error()
	}
	return "unit not found: " + e.Unit
}

func (e *UnitNotFoundError) Unwrap() error { return e.Err }

type PermissionSystemError struct {
	Unit string
}

func (e *PermissionSystemError) Error() string {
	return "can not act on system units: " + e.Unit
}

type PermissionUserError struct {
	Unit string
}

func (e *PermissionUserError) Error() string {
	return "cannot act on unmanaged user unit: " + e.Unit
}
