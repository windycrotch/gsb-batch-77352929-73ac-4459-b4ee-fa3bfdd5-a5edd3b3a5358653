package http

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/mux"
	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/contrib/instrumentation/github.com/gorilla/mux/otelmux"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	"github.com/majidgolshadi/url-shortner/internal/server/protocol/http/middleware"
	"github.com/majidgolshadi/url-shortner/internal/usecase"
)

// shutdownTimeout is the total budget granted to in-flight HTTP requests and
// background preview jobs after a shutdown signal. It is kept just under the
// 5s acceptance limit so process teardown (telemetry flush etc.) still fits.
const shutdownTimeout = 4 * time.Second

// customerService is a combined interface used by the server to satisfy both
// the customer handler and the auth middleware.
type customerService interface {
	Register(ctx context.Context) (*domain.Customer, error)
	FindByAuthToken(ctx context.Context, authToken string) (*domain.Customer, error)
}

// urlServiceShutdown is implemented by the URL use-case service to coordinate
// admission cutoff and background-job draining during shutdown. Optional:
// handler test doubles that do not implement it fall back to HTTP-only drain.
type urlServiceShutdown interface {
	BeginShutdown()
	DrainBackground(ctx context.Context) error
	FinishShutdown()
}

// Server holds HTTP server dependencies.
type Server struct {
	urlService  URLService
	custService customerService
	logger      *logrus.Entry
	serviceName string

	httpServerMu sync.Mutex
	httpServer   *http.Server

	shutdownOnce sync.Once
}

// NewHTTPServer creates a new HTTP server instance.
func NewHTTPServer(urlService URLService, custService customerService, logger *logrus.Entry, serviceName string) *Server {
	return &Server{
		urlService:  urlService,
		custService: custService,
		logger:      logger,
		serviceName: serviceName,
	}
}

// Run starts the HTTP server and handles graceful shutdown. On SIGINT/SIGTERM
// (and Windows CTRL_BREAK/close events, which the Go runtime maps to the same
// signals) it stops accepting new create/refresh requests, drains in-flight
// requests and tracked background preview jobs within shutdownTimeout, then
// closes the write cutoff and returns so the process exits promptly.
func (s *Server) Run(tag string, commit string, httpPort string) error {
	router := s.setupRoutes(tag, commit)

	srv := &http.Server{
		Addr:    ":" + httpPort,
		Handler: router,
	}

	s.httpServerMu.Lock()
	s.httpServer = srv
	s.httpServerMu.Unlock()

	signals := []os.Signal{os.Interrupt, syscall.SIGTERM}
	c := make(chan os.Signal, 1)
	signal.Notify(c, signals...)
	defer signal.Stop(c)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- srv.ListenAndServe()
	}()

	s.logger.Info("starting HTTP/REST gateway on port ", httpPort)

	select {
	case err := <-serverErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case sig := <-c:
		s.logger.WithField("signal", sig.String()).Info("shutdown signal received; draining in-flight requests and background jobs")

		ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		if err := s.Shutdown(ctx); err != nil {
			s.logger.WithError(err).Warn("shutdown drain did not complete within the grace budget; abandoning remaining work")
		} else {
			s.logger.Info("all in-flight requests and background jobs finished during shutdown")
		}
		s.logger.Info("HTTP/REST server stopped")
		return nil
	}
}

// Shutdown performs the coordinated graceful shutdown. It is safe to call
// directly (e.g. from tests) and idempotent. The same ctx budget bounds both
// the HTTP drain and the background-job drain; when the deadline expires the
// use-case write cutoff is closed and background contexts are canceled so no
// new persistence write can land.
func (s *Server) Shutdown(ctx context.Context) error {
	var shutdownErr error
	s.shutdownOnce.Do(func() {
		// 1. Cut admission at the use-case layer first: new create/refresh
		//    calls fail fast with 503 even if a connection is still accepted.
		if sd, ok := s.urlService.(urlServiceShutdown); ok {
			sd.BeginShutdown()
		}

		// 2. Stop accepting new HTTP connections/requests and wait for
		//    active handlers. This also ensures every Add handler that may
		//    have spawned a tracked background job has registered it.
		s.httpServerMu.Lock()
		httpSrv := s.httpServer
		s.httpServerMu.Unlock()

		httpDone := make(chan error, 1)
		if httpSrv != nil {
			go func() {
				httpDone <- httpSrv.Shutdown(ctx)
			}()
		} else {
			httpDone <- nil
		}

		var httpErr error
		select {
		case httpErr = <-httpDone:
		case <-ctx.Done():
			httpErr = ctx.Err()
		}

		// 3. Drain tracked background preview jobs with the remaining budget.
		var bgErr error
		if sd, ok := s.urlService.(urlServiceShutdown); ok {
			bgDone := make(chan error, 1)
			go func() {
				bgDone <- sd.DrainBackground(ctx)
			}()
			select {
			case bgErr = <-bgDone:
			case <-ctx.Done():
				bgErr = ctx.Err()
			}
		}

		// 4. Final cutoff: cancel lingering background fetches and block any
		//    write that starts after the budget. The caller (Run/main) returns
		//    immediately afterwards and the process exits, terminating any
		//    goroutine still stuck in an external call.
		if sd, ok := s.urlService.(urlServiceShutdown); ok {
			sd.FinishShutdown()
		}

		switch {
		case httpErr != nil && !errors.Is(httpErr, context.Canceled):
			shutdownErr = httpErr
		case bgErr != nil:
			shutdownErr = bgErr
		default:
			shutdownErr = nil
		}
	})
	return shutdownErr
}

func (s *Server) setupRoutes(tag string, commit string) *mux.Router {
	urlHandler := NewURLHandler(s.urlService, s.logger)
	customerHandler := NewCustomerHandler(s.custService, s.logger)

	hcs := usecase.NewHealthCheckService()
	hc := NewHealthCheckHandler(tag, commit, s.logger, hcs)

	router := mux.NewRouter()

	// OpenTelemetry middleware for automatic HTTP request tracing
	router.Use(otelmux.Middleware(s.serviceName))
	router.Use(middleware.ContentType)

	router.HandleFunc("/customer", customerHandler.registerHandle).Methods(http.MethodPost)

	// Subrouter scopes auth middleware to /url/* only; the /{token} redirect must remain public.
	authMiddleware := middleware.Auth(s.custService)
	urlRoutes := router.PathPrefix("/url").Subrouter()
	urlRoutes.Use(authMiddleware)
	urlRoutes.HandleFunc("", urlHandler.addUrlHandle).Methods(http.MethodPost)
	urlRoutes.HandleFunc("/{token}", urlHandler.fetchUrlHandle).Methods(http.MethodGet)
	urlRoutes.HandleFunc("/{token}", urlHandler.deleteUrlHandle).Methods(http.MethodDelete)
	urlRoutes.HandleFunc("/{token}/og", urlHandler.refreshOgHandle).Methods(http.MethodPut)

	router.HandleFunc("/healthcheck", hc.Handle)

	// Registered last so more specific /url/* and /customer routes take precedence.
	router.HandleFunc("/{token}", urlHandler.redirectHandle).Methods(http.MethodGet)

	return router
}
