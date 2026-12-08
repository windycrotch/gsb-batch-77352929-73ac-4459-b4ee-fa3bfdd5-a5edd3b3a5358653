package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/arixbit/ginblade/config"
	"github.com/arixbit/ginblade/internal/bootstrap"
	"github.com/arixbit/ginblade/internal/handler"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/middleware"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/router"
	"github.com/arixbit/ginblade/internal/service"
)

var (
	errNilRegistry   = errors.New("app: nil registry")
	errNilConfig     = errors.New("app: nil config")
	errMissingDB     = errors.New("app: missing database")
	errNilHTTPServer = errors.New("app: nil http server")
	errNilWorker     = errors.New("app: nil worker")
)

// HTTPHandlers groups pre-constructed handlers used by the HTTP server.
type HTTPHandlers struct {
	Auth    *handler.AuthHandler
	Health  *handler.HealthHandler
	Example *handler.ExampleHandler
	Task    *handler.TaskHandler
}

// Server owns the HTTP transport created from application dependencies.
type Server struct {
	Engine      *gin.Engine
	HTTP        *http.Server
	Handlers    *HTTPHandlers
	rateLimiter *middleware.IPRateLimiter
	gate        *lifecycle.Gate
}

// NewServer wires HTTP handlers, middleware, and the underlying http.Server.
func NewServer(reg *bootstrap.Registry) (*Server, error) {
	if err := validateHTTPRegistry(reg); err != nil {
		return nil, err
	}

	var rl *middleware.IPRateLimiter
	if rpm := reg.Cfg.RateLimit.RequestsPerMinute; rpm > 0 {
		rl = middleware.NewIPRateLimiterPerMinute(rpm)
	}

	gate := lifecycle.NewGate()
	handlers := newHTTPHandlers(reg, gate)
	engine, err := newEngine(reg, handlers, rl, gate)
	if err != nil {
		return nil, err
	}

	return &Server{
		Engine:      engine,
		HTTP:        newHTTPServer(reg.Cfg, engine),
		Handlers:    handlers,
		rateLimiter: rl,
		gate:        gate,
	}, nil
}

// Run starts serving HTTP requests until Shutdown is called.
func (s *Server) Run() error {
	if s == nil || s.HTTP == nil {
		return errNilHTTPServer
	}
	if err := s.HTTP.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("listen and serve http server: %w", err)
	}
	return nil
}

// Shutdown flips the readiness gate first so new task submissions are rejected
// with a recognizable error, then gracefully drains in-flight HTTP requests.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.HTTP == nil {
		return errNilHTTPServer
	}
	if s.gate != nil {
		s.gate.Shutdown()
	}
	if s.rateLimiter != nil {
		s.rateLimiter.Stop()
	}
	return s.HTTP.Shutdown(ctx)
}

// Close immediately closes the HTTP server and releases owned resources.
func (s *Server) Close() error {
	if s == nil || s.HTTP == nil {
		return errNilHTTPServer
	}
	if s.gate != nil {
		s.gate.Shutdown()
	}
	if s.rateLimiter != nil {
		s.rateLimiter.Stop()
	}
	if err := s.HTTP.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func validateHTTPRegistry(reg *bootstrap.Registry) error {
	switch {
	case reg == nil:
		return errNilRegistry
	case reg.Cfg == nil:
		return errNilConfig
	case reg.DB == nil || reg.DB.DB() == nil:
		return errMissingDB
	default:
		return nil
	}
}

func newHTTPHandlers(reg *bootstrap.Registry, gate *lifecycle.Gate) *HTTPHandlers {
	db := reg.DB.DB()
	exampleRepository := repository.NewExampleRepository(db)
	exampleService := service.NewExampleService(exampleRepository, reg.Queue)
	taskService := buildTaskService(reg, gate)

	handlers := &HTTPHandlers{
		Auth:    handler.NewAuthHandler(reg.Auth),
		Health:  handler.NewHealthHandler(reg.DB, reg.Cache),
		Example: handler.NewExampleHandler(exampleService),
	}
	if taskService != nil {
		handlers.Task = handler.NewTaskHandler(taskService)
	}
	return handlers
}

func newEngine(reg *bootstrap.Registry, handlers *HTTPHandlers, rl *middleware.IPRateLimiter, gate *lifecycle.Gate) (*gin.Engine, error) {
	engine := gin.New()
	if err := engine.SetTrustedProxies(reg.Cfg.Server.TrustedProxies); err != nil {
		return nil, fmt.Errorf("set trusted proxies: %w", err)
	}

	engine.Use(middleware.TraceLogger(reg.Cfg.Log.AuditEnabled, reg.Cfg.Log.AuditExcludes))
	engine.Use(middleware.Recovery())
	engine.Use(middleware.Timeout(reg.Cfg.Server.RequestTimeout))
	engine.Use(middleware.CORS(reg.Cfg.Cors.AllowOrigins))
	if rl != nil {
		engine.Use(rl.Middleware())
	}

	engine.GET("/health", handlers.Health.Health)
	api := engine.Group("/api/v1")

	var authRequired gin.HandlerFunc
	if reg.Auth != nil {
		authRequired = middleware.BearerAuth(reg.Auth)
	}
	if err := router.RegisterRoutes(api, router.Dependencies{
		Auth:         handlers.Auth,
		AuthRequired: authRequired,
		Example:      handlers.Example,
		Task:         handlers.Task,
		Gate:         gate,
	}); err != nil {
		return nil, err
	}

	return engine, nil
}

func newHTTPServer(cfg *config.Config, engine *gin.Engine) *http.Server {
	return &http.Server{
		Addr:              cfg.Server.Port,
		Handler:           engine,
		ReadHeaderTimeout: cfg.Server.RequestTimeout,
		ReadTimeout:       cfg.Server.ReadTimeout,
		WriteTimeout:      cfg.Server.WriteTimeout,
		IdleTimeout:       cfg.Server.IdleTimeout,
	}
}
