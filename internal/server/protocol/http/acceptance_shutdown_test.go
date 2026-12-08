package http

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
)

// acceptShutdownURLService is a URLService double that also implements the
// optional shutdown coordination interface used by Server.Shutdown.
type acceptShutdownURLService struct {
	addErr     error
	refreshErr error
	fetchErr   error

	addCalls atomic.Int32

	beginCalled  atomic.Bool
	finishCalled atomic.Bool
	drainStarted chan struct{}
	drainRelease chan struct{}
	drainReturn  error
	drainOnce    sync.Once
}

func newAcceptShutdownURLService() *acceptShutdownURLService {
	return &acceptShutdownURLService{
		drainStarted: make(chan struct{}),
	}
}

func (m *acceptShutdownURLService) Add(_ context.Context, _ string, _ map[string]string, _ string) (string, error) {
	m.addCalls.Add(1)
	return "", m.addErr
}

func (m *acceptShutdownURLService) Delete(_ context.Context, _ string) error { return nil }

func (m *acceptShutdownURLService) Fetch(_ context.Context, _ string) (*domain.URL, error) {
	return nil, m.fetchErr
}

func (m *acceptShutdownURLService) RefreshOG(_ context.Context, _ string) error {
	return m.refreshErr
}

func (m *acceptShutdownURLService) BeginShutdown() { m.beginCalled.Store(true) }

func (m *acceptShutdownURLService) DrainBackground(ctx context.Context) error {
	m.drainOnce.Do(func() { close(m.drainStarted) })
	if m.drainRelease != nil {
		select {
		case <-m.drainRelease:
			return m.drainReturn
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return m.drainReturn
}

func (m *acceptShutdownURLService) FinishShutdown() { m.finishCalled.Store(true) }

func acceptTestLogger() *logrus.Entry {
	return logrus.NewEntry(logrus.StandardLogger())
}

// TestAcceptanceServerShutdownCoordinatesLayers verifies Server.Shutdown drives
// the usecase admission cutoff, background drain and write cutoff in order
// and is idempotent.
func TestAcceptanceServerShutdownCoordinatesLayers(t *testing.T) {
	svc := newAcceptShutdownURLService()
	svc.drainReturn = nil
	srv := NewHTTPServer(svc, nil, acceptTestLogger(), "test")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	require.NoError(t, srv.Shutdown(ctx))

	assert.True(t, svc.beginCalled.Load(), "BeginShutdown must be called")
	assert.True(t, svc.finishCalled.Load(), "FinishShutdown must be called")

	select {
	case <-svc.drainStarted:
	case <-time.After(time.Second):
		t.Fatal("DrainBackground was not called")
	}

	// Second call is a no-op due to sync.Once and returns the cached result.
	assert.NoError(t, srv.Shutdown(ctx))
}

// TestAcceptanceServerShutdownDeadlineAbandonsDrain verifies that a background
// drain which exceeds the budget returns the deadline error promptly and the
// write cutoff is still closed (the Run path then exits the process).
func TestAcceptanceServerShutdownDeadlineAbandonsDrain(t *testing.T) {
	svc := newAcceptShutdownURLService()
	svc.drainRelease = make(chan struct{}) // blocks until ctx expires
	srv := NewHTTPServer(svc, nil, acceptTestLogger(), "test")

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := srv.Shutdown(ctx)
	elapsed := time.Since(start)

	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, elapsed, 2*time.Second, "shutdown must respect the drain budget")
	assert.True(t, svc.beginCalled.Load())
	assert.True(t, svc.finishCalled.Load(), "write cutoff must close even on timeout")
}

// TestAcceptanceHTTPShutdownAndNotFoundStatuses verifies the entry protocol
// maps the lifecycle sentinels to the expected HTTP status codes while the
// existing mock-driven handler semantics remain unchanged.
func TestAcceptanceHTTPShutdownAndNotFoundStatuses(t *testing.T) {
	logger := acceptTestLogger()

	t.Run("add returns 503 while shutting down", func(t *testing.T) {
		svc := newAcceptShutdownURLService()
		svc.addErr = intErr.ShuttingDownErr
		h := NewURLHandler(svc, logger)

		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/url", strings.NewReader(`{"url":"http://example.com"}`))
		req = withCustomer(req, testCustomerID)
		h.addUrlHandle(resp, req)

		assert.Equal(t, http.StatusServiceUnavailable, resp.Code)
		assert.Contains(t, resp.Body.String(), "shutting down")
		assert.Equal(t, int32(1), svc.addCalls.Load())
	})

	t.Run("refresh returns 503 while shutting down", func(t *testing.T) {
		svc := newAcceptShutdownURLService()
		svc.refreshErr = intErr.ShuttingDownErr
		h := NewURLHandler(svc, logger)

		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/url/tok/og", strings.NewReader(""))
		req = mux.SetURLVars(req, map[string]string{"token": "tok"})
		h.refreshOgHandle(resp, req)

		assert.Equal(t, http.StatusServiceUnavailable, resp.Code)
	})

	t.Run("fetch missing token returns 404", func(t *testing.T) {
		svc := newAcceptShutdownURLService()
		svc.fetchErr = intErr.NotFoundErr
		h := NewURLHandler(svc, logger)

		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/url/missing", strings.NewReader(""))
		req = mux.SetURLVars(req, map[string]string{"token": "missing"})
		req = withCustomer(req, testCustomerID)
		h.fetchUrlHandle(resp, req)

		assert.Equal(t, http.StatusNotFound, resp.Code)
		assert.Contains(t, resp.Body.String(), "not found")
	})

	t.Run("redirect missing token returns 404", func(t *testing.T) {
		svc := newAcceptShutdownURLService()
		svc.fetchErr = intErr.NotFoundErr
		h := NewURLHandler(svc, logger)

		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/missing", strings.NewReader(""))
		req = mux.SetURLVars(req, map[string]string{"token": "missing"})
		h.redirectHandle(resp, req)

		assert.Equal(t, http.StatusNotFound, resp.Code)
	})

	t.Run("delete missing token keeps existing 500 semantics", func(t *testing.T) {
		// The delete handler's ownership pre-fetch surfaces service errors via
		// the generic 500 path; A6 requires this semantics to be preserved.
		svc := newAcceptShutdownURLService()
		svc.fetchErr = intErr.NotFoundErr
		h := NewURLHandler(svc, logger)

		resp := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodDelete, "/url/missing", strings.NewReader(""))
		req = mux.SetURLVars(req, map[string]string{"token": "missing"})
		req = withCustomer(req, testCustomerID)
		h.deleteUrlHandle(resp, req)

		assert.Equal(t, http.StatusInternalServerError, resp.Code)
	})
}
