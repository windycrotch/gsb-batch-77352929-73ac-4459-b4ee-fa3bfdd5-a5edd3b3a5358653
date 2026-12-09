package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/froz42/kerbernetes/internal/controllers"
	"github.com/froz42/kerbernetes/internal/openapi"
	"github.com/froz42/kerbernetes/internal/services"
	authsvc "github.com/froz42/kerbernetes/internal/services/auth"
	envsvc "github.com/froz42/kerbernetes/internal/services/env"
	ldapgroupbindingssvc "github.com/froz42/kerbernetes/internal/services/k8s/ldapgroupbindings"
	"github.com/go-chi/chi/v5"
	"github.com/samber/do"

	"github.com/MatusOllah/slogcolor"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	_ "github.com/danielgtaylor/huma/v2/formats/cbor"
	"github.com/go-chi/httplog/v3"
)

var Version = "dev"

const (
	// shutdownTimeout is how long a graceful shutdown waits for the HTTP server
	// to drain and for in-flight logins to finish their authorization step.
	shutdownTimeout = 20 * time.Second
	// startupSyncTimeout bounds how long we wait for the binding informer
	// before serving traffic anyway.
	startupSyncTimeout = 10 * time.Second
)

func main() {
	apiBootstrap()
}

// apiBootstrap initializes the API server
func apiBootstrap() {
	logger := slog.New(slogcolor.NewHandler(os.Stderr, slogcolor.DefaultOptions)).With(
		slog.String("app", "kerbernetes-api"),
		slog.String("version", Version),
	)

	injector := do.New()
	do.ProvideValue(injector, logger)
	err := services.InitServices(injector)
	if err != nil {
		logger.Error("Failed to initialize services", "error", err)
		os.Exit(1)
	}

	bindingsSvc := do.MustInvoke[ldapgroupbindingssvc.LdapGroupBindingService](injector)
	authSvc := do.MustInvoke[authsvc.AuthService](injector)
	env := do.MustInvoke[envsvc.EnvSvc](injector).GetEnv()

	rootCtx, stopInformer := context.WithCancel(context.Background())
	defer stopInformer()

	informerErr := make(chan error, 1)
	go func() {
		informerErr <- bindingsSvc.Start(rootCtx)
	}()

	// Give the informer a moment to complete its initial list so the first
	// logins reconcile against the authoritative binding set rather than an
	// empty snapshot.
	syncCtx, cancelSync := context.WithTimeout(rootCtx, startupSyncTimeout)
	if err := bindingsSvc.WaitForSync(syncCtx); err != nil {
		logger.Warn("Binding informer not synced before startup; serving anyway", "error", err)
	}
	cancelSync()

	router := chi.NewRouter()

	router.Use(httplog.RequestLogger(logger, &httplog.Options{
		Level:         slog.LevelInfo,
		Schema:        httplog.SchemaECS,
		RecoverPanics: true,
	}))

	router.Route(env.APIPrefix, apiMux(injector))

	server := &http.Server{
		Addr:    fmt.Sprintf(":%d", env.HTTPPort),
		Handler: router,
		// A slow client must not be able to hold a login open indefinitely.
		ReadHeaderTimeout: 10 * time.Second,
	}

	serverErr := make(chan error, 1)
	logger.Info("Started API server", "port", env.HTTPPort, "prefix", env.APIPrefix)
	go func() {
		serverErr <- server.ListenAndServe()
	}()

	signalCtx, stopSignals := signal.NotifyContext(
		context.Background(), syscall.SIGINT, syscall.SIGTERM,
	)
	defer stopSignals()

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("API server stopped", "error", err)
			os.Exit(1)
		}
		return
	case err := <-informerErr:
		if err != nil {
			logger.Error("LDAP Group Bindings informer stopped", "error", err)
			os.Exit(1)
		}
		return
	case <-signalCtx.Done():
		logger.Info("Shutdown signal received; draining")
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelShutdown()

	// 1. Stop admitting new logins and wait for the in-flight ones to finish
	//    their (detached, bounded) reconciliation.
	if err := authSvc.BeginShutdown(shutdownCtx); err != nil {
		logger.Warn("In-flight logins did not finish before shutdown deadline", "error", err)
	}

	// 2. Drain HTTP requests.
	server.SetKeepAlivesEnabled(false)
	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Warn("HTTP server shutdown was not graceful", "error", err)
	}

	// 3. Stop the informer last so reconciliation always had a consistent view.
	stopInformer()
	logger.Info("Shutdown complete")
}

// apiMux returns a function that initializes the API routes
func apiMux(
	injector *do.Injector,
) func(chi.Router) {
	logger := do.MustInvoke[*slog.Logger](injector)
	return func(router chi.Router) {
		config := do.MustInvoke[envsvc.EnvSvc](injector).GetEnv()
		humaConfig := huma.DefaultConfig("Kerbernetes API", "dev")
		humaConfig = openapi.WithOverviewDoc(humaConfig)
		humaConfig = openapi.WithServers(humaConfig, config)
		api := humachi.New(router, humaConfig)
		err := controllers.ControllersInit(api, injector)
		if err != nil {
			logger.Error("Failed to initialize controllers", "error", err)
			os.Exit(1)
		}
		router.Get("/docs", notFoundHandler)
	}
}

func notFoundHandler(w http.ResponseWriter, r *http.Request) {
	http.Error(w, "404 page not found", http.StatusNotFound)
}
