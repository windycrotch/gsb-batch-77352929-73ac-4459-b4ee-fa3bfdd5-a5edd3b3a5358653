package ginboot

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strings"
	"sync"
	"syscall"
	"time"

	"log/slog"

	"github.com/gin-contrib/cors"
	"github.com/gin-gonic/gin"
	"github.com/klass-lk/ginboot/config"
	"github.com/klass-lk/ginboot/lifecycle"
	"github.com/klass-lk/ginboot/service"
)

var osExit = os.Exit

type Runner func(engine *gin.Engine) error

type Server struct {
	engine        *gin.Engine
	runner        Runner
	corsConfig    *cors.Config
	basePath      string
	fileService   FileService
	logger        Logger
	scheduler     *Scheduler
	consumers     *ConsumerRegistry
	config        *config.Config
	serviceClient service.ServiceClient

	// coord is the single gate shared by workers and consumers. It exists even
	// when neither is registered so the shutdown sequence and the observability
	// endpoint have one stable object to talk to.
	coord *lifecycle.Coordinator
	// pendingStore is non-nil when durable redelivery is configured.
	pendingStore lifecycle.BatchStore

	httpServer *http.Server

	instrumentedMu    sync.Mutex
	instrumented      bool
	telemetryShutdown func(context.Context) error
}

func init() {
	// Customize route debug printing for Ginboot framework
	gin.DebugPrintRouteFunc = func(httpMethod, absolutePath, handlerName string, nuHandlers int) {
		if gin.Mode() == gin.DebugMode {
			fmt.Printf("[GINBOOT-debug] %-6s %-45s (%d handlers)\n", httpMethod, absolutePath, nuHandlers)
		}
	}
}

func New() *Server {
	engine := gin.New()
	engine.Use(gin.Recovery())

	logger := NewSlogLogger(slog.Default())
	cfg, _ := config.LoadConfig("")
	svcClient := service.NewServiceClient(service.NewConfigServiceResolver(cfg))

	// Ensure .air.toml auto-reload configuration is present for development
	if gin.Mode() == gin.DebugMode {
		_ = EnsureAirConfig("")
	}

	srv := &Server{
		engine:    engine,
		logger:    logger,
		scheduler: NewScheduler(logger),
		consumers: NewConsumerRegistry(logger),
		config:    cfg,
		coord: lifecycle.New(
			lifecycle.WithGrace(shutdownGraceFromEnv()),
			lifecycle.WithEventObserver(srvLifecycleObserver(logger)),
		),
		serviceClient: svcClient,
	}

	// One gate for both kinds of work, so a stop signal closes them at the same
	// instant and the rejection count is one number.
	srv.scheduler.BindCoordinator(srv.coord)
	srv.consumers.BindCoordinator(srv.coord)

	// Durable redelivery is opt-in by directory: absent, outcomes stay in
	// memory exactly as before; present, rejected and unfinished batches
	// survive the process.
	if dir := pendingDirFromEnv(); dir != "" {
		if store, err := lifecycle.NewFilePendingStore(dir); err != nil {
			logger.Error(fmt.Sprintf("[Shutdown] pending store unavailable, redelivery will be in-memory only: %v", err))
		} else {
			srv.pendingStore = store
			srv.consumers.BindPendingStore(store)
		}
	}

	// Before the caller registers a single route, because gin only applies
	// middleware to what is declared after it.
	srv.instrumentFromConfig()

	return srv
}

// sharedCoordinator returns the process-wide gate, falling back to the
// scheduler's own when a server was assembled without New (tests).
func (s *Server) sharedCoordinator() *lifecycle.Coordinator {
	if s.coord != nil {
		return s.coord
	}
	if s.scheduler != nil {
		return s.scheduler.Coordinator()
	}
	return nil
}

// srvLifecycleObserver turns terminal lifecycle records into structured logs,
// giving every run and batch an observable end state — including incomplete and
// rejected ones, the states that used to look like success.
func srvLifecycleObserver(logger Logger) func(lifecycle.UnitRecord) {
	return func(rec lifecycle.UnitRecord) {
		if rec.Outcome == lifecycle.OutcomeSuccess {
			return
		}
		logger.Warn(fmt.Sprintf("[Lifecycle] %s %q attempt %d ended %s: %s",
			rec.Kind, rec.Name, rec.Attempt, rec.Outcome, rec.Detail))
	}
}

func (s *Server) Config() *config.Config {
	return s.config
}

func (s *Server) SetConfig(cfg *config.Config) *Server {
	s.config = cfg
	if s.serviceClient != nil {
		s.serviceClient.SetResolver(service.NewConfigServiceResolver(cfg))
	}
	return s
}

func (s *Server) ServiceClient() service.ServiceClient {
	return s.serviceClient
}

func (s *Server) SetServiceClient(client service.ServiceClient) *Server {
	s.serviceClient = client
	return s
}

func (s *Server) Scheduler() *Scheduler {
	return s.scheduler
}

// Consumers returns the registry of event consumers.
func (s *Server) Consumers() *ConsumerRegistry {
	return s.consumers
}

// RegisterConsumer registers a handler for an event source.
//
// A refused registration is logged and dropped rather than returned, matching
// RegisterWorkerStruct beside it: these are called from main, in a run of
// statements nobody wants to error-check individually, and the failures are all
// of a kind a developer fixes at the keyboard — a missing name, a queue declared
// by name where an ARN was wanted. Logging names the consumer at startup, which
// is where whoever wrote it is looking.
//
// Use RegisterConsumerErr where the caller does want the error.
func (s *Server) RegisterConsumer(c Consumer) {
	if err := s.RegisterConsumerErr(c); err != nil {
		s.logger.Error(fmt.Sprintf("[Consumers] %v", err))
	}
}

// RegisterConsumerErr is RegisterConsumer, returning why a registration failed.
func (s *Server) RegisterConsumerErr(c Consumer) error {
	return s.consumers.Register(c)
}

// RegisterWorker registers a scheduled background worker with a custom time interval.
func (s *Server) RegisterWorker(name string, interval time.Duration, fn TaskFunc) {
	s.scheduler.RegisterTask(TaskOptions{
		Name:         name,
		Interval:     interval,
		RunOnStartup: true,
	}, fn)
}

// RegisterWorkerStruct registers a struct implementing the Worker interface.
//
// A worker that also states a cron expression is registered on that rather than
// on its interval. It is the more specific instruction, and the only one a
// runtime that freezes between invocations can honour without keeping external
// state, so it wins when a type offers both.
func (s *Server) RegisterWorkerStruct(worker Worker) {
	if cronWorker, ok := worker.(CronWorker); ok {
		if expr := strings.TrimSpace(cronWorker.Cron()); expr != "" {
			s.scheduler.RegisterTask(TaskOptions{
				Name:     worker.Name(),
				CronExpr: expr,
			}, worker.Execute)
			return
		}
	}
	s.RegisterWorker(worker.Name(), worker.Interval(), worker.Execute)
}

func (s *Server) Engine() *gin.Engine {
	return s.engine
}

// IsExportingSwagger returns true if the current execution is for Swagger/OpenAPI spec generation.
func IsExportingSwagger() bool {
	return os.Getenv("GINBOOT_EXPORT_SWAGGER") != ""
}

func (s *Server) registerDefaultHealthRoutes() {
	healthHandler := func(c *gin.Context) {
		c.JSON(200, gin.H{
			"status":    "UP",
			"timestamp": time.Now().UTC().Format(time.RFC3339),
			"service":   "ginboot",
		})
	}

	s.engine.GET("/healthz", healthHandler)
	s.engine.GET("/health", healthHandler)

	if s.basePath != "" && s.basePath != "/" {
		p := s.basePath
		if !strings.HasPrefix(p, "/") {
			p = "/" + p
		}
		s.engine.GET(path.Join(p, "healthz"), healthHandler)
		s.engine.GET(path.Join(p, "health"), healthHandler)
	}
}

func (s *Server) Start(port int) error {
	s.registerDefaultHealthRoutes()

	// After the application's routes, because the specification it serves is
	// built as those routes are registered.
	s.registerOpenAPIEndpoint()
	s.registerWorkersEndpoint()
	s.registerTriggersEndpoint()
	s.registerTriggerDeliveryEndpoint()
	s.registerLifecycleEndpoint()

	exportPath := os.Getenv("GINBOOT_EXPORT_SWAGGER")
	if exportPath != "" {
		err := exportOpenAPISpec(exportPath)
		if err != nil {
			fmt.Printf("Failed to export OpenAPI spec: %v\n", err)
			osExit(1)
			return err
		}
		fmt.Printf("Successfully exported OpenAPI spec to %s\n", exportPath)
		osExit(0)
		return nil
	}

	if s.runner != nil {
		return s.runner(s.engine)
	}

	// Replay work the previous life never finished before taking new traffic.
	// The gate is still open at this point.
	if s.consumers != nil && s.pendingStore != nil {
		report := s.consumers.ReplayPendingBatches(context.Background())
		for name, cr := range report.ByConsumer {
			s.logger.Info(fmt.Sprintf("[Shutdown] redelivery for %q: %d batch(es) replayed, %d resolved, %d record(s) still unresolved",
				name, cr.AttemptedBatches, cr.ResolvedBatches, cr.UnresolvedRecords))
		}
	}

	if s.scheduler != nil && len(s.scheduler.GetTasks()) > 0 {
		ctx := context.Background()
		s.scheduler.Start(ctx)
	}

	return s.startHTTP(port)
}

// startHTTP serves until the listener fails or a stop signal arrives. On a
// signal it runs the full coordinated shutdown: the lifecycle gate closes
// first (so no new worker firing or batch delivery starts and refusals are
// counted), the HTTP server stops accepting connections concurrently, and
// in-flight work drains within its grace before the call returns. The total
// signal-to-return budget is bounded by lifecycle.ExitBudget (8s).
func (s *Server) startHTTP(port int) error {
	addr := fmt.Sprintf(":%d", port)
	s.httpServer = &http.Server{
		Addr:    addr,
		Handler: s.engine,
	}

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	serveErr := make(chan error, 1)
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	select {
	case err := <-serveErr:
		return err
	case sig := <-sigCh:
		s.logger.Info(fmt.Sprintf("[Shutdown] received %s; beginning coordinated shutdown", sig.String()))
		go func() {
			second := <-sigCh
			s.logger.Error(fmt.Sprintf("[Shutdown] second signal %s; abandoning graceful drain", second.String()))
			osExit(130)
		}()
		return s.gracefulStop()
	}
}

// gracefulStop runs the coordinated drain and returns nil on a clean stop. A
// drain that reaches its exit budget with work still active returns an error,
// because exiting silently after failing the contract would hide the breach.
func (s *Server) gracefulStop() error {
	coord := s.sharedCoordinator()
	logger := s.logger

	var hooks []lifecycle.DrainHook
	if s.httpServer != nil {
		hooks = append(hooks, lifecycle.DrainHook{
			Name: "http-server",
			Run: func(ctx context.Context) error {
				return s.httpServer.Shutdown(ctx)
			},
		})
	}
	if s.scheduler != nil {
		hooks = append(hooks, lifecycle.DrainHook{
			Name: "scheduler-loops",
			Run: func(ctx context.Context) error {
				s.scheduler.Stop(lifecycle.ExitBudget)
				return nil
			},
		})
	}

	report := lifecycle.Shutdown(coord, lifecycleLoggerAdapter{logger}, hooks...)

	// Flush telemetry and pending files inside whatever budget remains.
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(flushCtx); err != nil {
		logger.Error(fmt.Sprintf("[Shutdown] telemetry drain failed: %v", err))
	}
	if store, ok := s.pendingStore.(*lifecycle.FilePendingStore); ok && store != nil {
		if err := store.Close(); err != nil {
			logger.Error(fmt.Sprintf("[Shutdown] pending store close failed: %v", err))
		}
	}

	if report.TimedOut {
		return fmt.Errorf("shutdown reached its %s budget with %d unit(s) still active",
			report.Duration.Round(time.Millisecond), report.Snapshot.Active)
	}
	logger.Info(fmt.Sprintf("[Shutdown] clean exit after %s; rejected=%d outcomes=%v",
		report.Duration.Round(time.Millisecond), report.Snapshot.Rejected, report.Snapshot.ByOutcome))
	return nil
}

// lifecycleLoggerAdapter bridges ginboot.Logger to lifecycle.Logger.
type lifecycleLoggerAdapter struct{ l Logger }

func (a lifecycleLoggerAdapter) Info(msg string, args ...any)  { a.l.Info(msg, args...) }
func (a lifecycleLoggerAdapter) Warn(msg string, args ...any)  { a.l.Warn(msg, args...) }
func (a lifecycleLoggerAdapter) Error(msg string, args ...any) { a.l.Error(msg, args...) }

func (s *Server) SetRunner(runner Runner) {
	s.runner = runner
}

func (s *Server) SetLogger(logger Logger) *Server {
	s.logger = logger
	return s
}

func (s *Server) SetBasePath(path string) *Server {
	s.basePath = path
	return s
}

func (s *Server) WithCORS(config *cors.Config) *Server {
	s.corsConfig = config
	s.engine.Use(cors.New(*config))
	return s
}

func (s *Server) BindFileService(fileService FileService) *Server {
	s.fileService = fileService
	return s
}

func (s *Server) DefaultCORS() *Server {
	config := cors.DefaultConfig()
	config.AllowAllOrigins = true
	config.AllowMethods = []string{"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
	config.AllowHeaders = []string{"Origin", "Content-Length", "Content-Type", "Authorization", "X-Request-ID", "x-request-id"}
	config.ExposeHeaders = []string{"X-Request-ID", "x-request-id"}
	config.MaxAge = 12 * time.Hour
	return s.WithCORS(&config)
}

func (s *Server) CustomCORS(allowOrigins []string, allowMethods []string, allowHeaders []string, maxAge time.Duration) *Server {
	config := cors.Config{
		AllowOrigins: allowOrigins,
		AllowMethods: allowMethods,
		AllowHeaders: allowHeaders,
		MaxAge:       maxAge,
	}
	return s.WithCORS(&config)
}
