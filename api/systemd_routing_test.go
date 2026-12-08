package api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/b0bbywan/go-odio-api/backend"
	"github.com/b0bbywan/go-odio-api/backend/systemd"
	"github.com/b0bbywan/go-odio-api/config"
)

// TestWithService_InternalUnitReturns404 verifies that an internal (hidden,
// programmatically triggered) unit's HTTP action route is answered 404 even
// though it exists in the backend config.
func TestWithService_InternalUnitReturns404(t *testing.T) {
	sd := systemd.NewConfigured(&config.SystemdConfig{
		UserServices: []config.SystemdService{
			{Name: "upgrade.service", Internal: true},
			{Name: "mpd.service"},
		},
	})

	called := false
	handler := withService(sd, func(string, systemd.UnitScope) error {
		called = true
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/services/user/upgrade.service/start", nil)
	req.SetPathValue("scope", "user")
	req.SetPathValue("unit", "upgrade.service")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("internal unit status = %d, want 404", w.Code)
	}
	if !strings.Contains(w.Body.String(), "unknown unit") {
		t.Errorf("body = %q, want 'unknown unit'", w.Body.String())
	}
	if called {
		t.Error("action fn must not run for an internal unit")
	}

	// A public whitelisted unit reaches the action (which returns nil → 202).
	req2 := httptest.NewRequest(http.MethodPost, "/services/user/mpd.service/start", nil)
	req2.SetPathValue("scope", "user")
	req2.SetPathValue("unit", "mpd.service")
	w2 := httptest.NewRecorder()
	withService(sd, func(string, systemd.UnitScope) error { return nil })(w2, req2)
	if w2.Code != http.StatusAccepted {
		t.Errorf("public unit status = %d, want 202", w2.Code)
	}
}

// TestHandleSystemdError_UnitNotFoundMapsTo404 locks the missing-unit contract:
// the caller sees 404 and the underlying reason in the response body.
func TestHandleSystemdError_UnitNotFoundMapsTo404(t *testing.T) {
	err := &systemd.UnitNotFoundError{
		Unit: "ghost.service",
		Err:  errors.New("Unit ghost.service not found."),
	}
	w := httptest.NewRecorder()
	handleSystemdError(w, err)

	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", w.Code)
	}
	body := w.Body.String()
	if !strings.Contains(body, "ghost.service") || !strings.Contains(strings.ToLower(body), "not found") {
		t.Errorf("body = %q must expose the missing-unit reason", body)
	}
}

// TestWithService_ActionUnitNotFoundReturns404 exercises the full middleware
// path: the action returns a classified UnitNotFoundError.
func TestWithService_ActionUnitNotFoundReturns404(t *testing.T) {
	sd := systemd.NewConfigured(&config.SystemdConfig{
		UserServices: []config.SystemdService{{Name: "mpd.service"}},
	})
	handler := withService(sd, func(string, systemd.UnitScope) error {
		return &systemd.UnitNotFoundError{Unit: "mpd.service", Err: errors.New("Unit mpd.service not found.")}
	})

	req := httptest.NewRequest(http.MethodPost, "/services/user/mpd.service/stop", nil)
	req.SetPathValue("scope", "user")
	req.SetPathValue("unit", "mpd.service")
	w := httptest.NewRecorder()
	handler(w, req)

	if w.Code != http.StatusNotFound {
		t.Errorf("status = %d, want 404", w.Code)
	}
	if !strings.Contains(w.Body.String(), "mpd.service") {
		t.Errorf("body = %q should name the unit", w.Body.String())
	}
}

// TestServer_SystemdRoutes404WhenBackendDisabled verifies the boundary
// requirement that disabling the systemd backend leaves its routes
// unregistered, so /services and every action route answer 404.
func TestServer_SystemdRoutes404WhenBackendDisabled(t *testing.T) {
	cfg := &config.ApiConfig{Enabled: true, Port: 8018}
	srv := NewServer(cfg, &backend.Backend{})

	for _, path := range []string{
		"/services",
		"/services/user/mpd.service/start",
		"/services/user/mpd.service/stop",
		"/services/system/foo.service/restart",
	} {
		method := http.MethodGet
		if path != "/services" {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, path, nil)
		w := httptest.NewRecorder()
		srv.mux.ServeHTTP(w, req)
		if w.Code != http.StatusNotFound {
			t.Errorf("%s %s = %d, want 404 when systemd disabled", method, path, w.Code)
		}
	}
}
