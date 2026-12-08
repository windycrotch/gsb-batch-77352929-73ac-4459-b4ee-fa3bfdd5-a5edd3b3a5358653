package responder

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"filippo.io/mostly-harmless/cryptosource"
	"github.com/caddyserver/certmagic"
	"github.com/google/go-github/v93/github"
	"github.com/google/uuid"
	"github.com/justinas/alice"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	ghtokName = "GITHUB_TOKEN"

	// defaultDedupWindow is how long a delivery ID is remembered for
	// deduplication. GitHub redelivers on timeouts/network flaps, typically
	// within minutes, so an hour is generous. Override with DEDUP_WINDOW.
	defaultDedupWindow = time.Hour

	// defaultDedupMaxEntries bounds the number of delivery IDs tracked at any
	// time; the oldest records are evicted first. Override with
	// DEDUP_MAX_ENTRIES.
	defaultDedupMaxEntries = 10000

	// defaultShutdownGracePeriod is how long shutdown waits for accepted
	// commands to finish before terminating them. Override with
	// SHUTDOWN_GRACE_PERIOD.
	defaultShutdownGracePeriod = 10 * time.Second

	// defaultServerDrainTimeout bounds draining of in-flight HTTP requests
	// during shutdown. Handlers respond in milliseconds, so this is generous.
	defaultServerDrainTimeout = 2 * time.Second

	// defaultCleanupTimeout bounds webhook unregistration on shutdown, so the
	// whole exit (drain + grace + cleanup) stays within ~15 seconds.
	defaultCleanupTimeout = 3 * time.Second
)

type repository struct {
	owner string
	name  string
}

// Responder -
type Responder struct {
	secret      string
	callbackURL string
	domain      string
	ghclient    *github.Client
	repos       []repository
	actions     []HookHandler

	dedup *deduper
	exec  *executor

	mu                 sync.Mutex
	servers            []*http.Server
	serverDrainTimeout time.Duration
	cleanupTimeout     time.Duration
}

// New -
func New(repos []string, domain string, actions ...HookHandler) (*Responder, error) {
	if len(repos) == 0 {
		return nil, errors.New("must provide repo")
	}

	repositories := make([]repository, 0, len(repos))

	for _, r := range repos {
		repoParts := strings.SplitN(r, "/", 2)
		if len(repoParts) != 2 {
			return nil, fmt.Errorf("invalid repo %s - need 'owner/repo' form", r)
		}

		repositories = append(repositories, repository{repoParts[0], repoParts[1]})
	}

	// init callback URL
	callbackURL := buildCallbackURL(domain)

	// choose random secret
	//nolint:gosec // cryptosource backs with crypto/rand
	r := rand.New(cryptosource.New())
	secret := fmt.Sprintf("%x", r.Int63())

	token := os.Getenv(ghtokName)
	if token == "" {
		return nil, fmt.Errorf("GitHub API token missing - must set %s", ghtokName)
	}

	opts := []github.ClientOptionsFunc{github.WithAuthToken(token)}

	// allow overriding the GitHub API URL (GitHub Enterprise, or a mock API
	// for local acceptance testing)
	if apiURL := os.Getenv("GITHUB_API_URL"); apiURL != "" {
		opts = append(opts, github.WithURLs(&apiURL, nil))
	}

	client, err := github.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("creating GitHub client: %w", err)
	}

	return &Responder{
		ghclient:    client,
		secret:      secret,
		repos:       repositories,
		domain:      domain,
		callbackURL: callbackURL,
		actions:     actions,

		dedup: newDeduper(
			envDuration("DEDUP_WINDOW", defaultDedupWindow),
			envInt("DEDUP_MAX_ENTRIES", defaultDedupMaxEntries),
		),
		exec: newExecutor(envDuration("SHUTDOWN_GRACE_PERIOD", defaultShutdownGracePeriod)),

		serverDrainTimeout: defaultServerDrainTimeout,
		cleanupTimeout:     defaultCleanupTimeout,
	}, nil
}

func envDuration(name string, def time.Duration) time.Duration {
	v := os.Getenv(name)
	if v == "" {
		return def
	}

	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		slog.Warn("invalid duration in env var, using default",
			"name", name, "value", v, "default", def)

		return def
	}

	return d
}

func envInt(name string, def int) int {
	v := os.Getenv(name)
	if v == "" {
		return def
	}

	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		slog.Warn("invalid integer in env var, using default",
			"name", name, "value", v, "default", def)

		return def
	}

	return n
}

func buildCallbackURL(domain string) string {
	u := uuid.NewString()
	scheme := "https://"

	if tlsDisabled() {
		scheme = "http://"
	}

	return scheme + domain + "/gh-callback/" + u
}

// Register a new webhook with the watched repositories for the listed events. A
// cleanup function is returned when the hook is successfully registered - this
// function must be called (usually deferred), otherwise invalid webhooks will be
// left behind.
//
// The cleanup function uses a detached, time-bounded context so webhooks are
// removed even when the registration context has already been cancelled
// (e.g. during shutdown).
func (r *Responder) Register(ctx context.Context, events []string) (func(), error) {
	inHook := &github.Hook{
		Events: events,
		Config: &github.HookConfig{
			URL:         new(r.callbackURL),
			ContentType: new("json"),
			Secret:      new(r.secret),
		},
	}

	unregFuncs := make([]func(context.Context), 0, len(r.repos))

	for _, repo := range r.repos {
		owner := repo.owner
		repoName := repo.name

		hook, resp, err := r.ghclient.Repositories.CreateHook(ctx, owner, repoName, inHook)
		if err != nil {
			return nil, fmt.Errorf("failed to create hook: %w", err)
		}

		if resp.StatusCode > 299 {
			return nil, fmt.Errorf("request failed with %s", resp.Status)
		}

		id := hook.GetID()
		slog.Info("Registered WebHook",
			"hook_url", hook.GetURL(),
			"hook_id", id,
			"callback", r.callbackURL)

		unregFuncs = append(unregFuncs, func(ctx context.Context) {
			slog.Info("Cleaning up webhook", "hook_id", id)

			_, err := r.ghclient.Repositories.DeleteHook(ctx, owner, repoName, id)
			if err != nil {
				err = fmt.Errorf("failed to delete webhook: %w", err)
				slog.Error("", "error", err)
			}
		})
	}

	unregister := func() {
		ctx, cancel := context.WithTimeout(context.Background(), r.cleanupTimeout)
		defer cancel()

		for _, f := range unregFuncs {
			f(ctx)
		}
	}

	return unregister, nil
}

// slogHandler creates an HTTP middleware that adds structured logging to requests
func slogHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Create a response writer that captures status code and size
		lrw := &loggingResponseWriter{ResponseWriter: w, statusCode: 200}

		// Call the next handler
		next.ServeHTTP(lrw, r)

		// Log the request
		duration := time.Since(start)
		eventType := github.WebHookType(r)
		deliveryID := github.DeliveryID(r)

		level := slog.LevelInfo
		if lrw.statusCode > 399 {
			level = slog.LevelWarn
		}

		slog.Log(r.Context(), level, fmt.Sprintf("%s %s - %d", r.Method, r.URL, lrw.statusCode),
			"method", r.Method,
			"url", r.URL.String(),
			"remoteAddr", r.RemoteAddr,
			"user_agent", r.Header.Get("User-Agent"),
			"referer", r.Header.Get("Referer"),
			"status", lrw.statusCode,
			"size", lrw.size,
			"duration", duration,
			"eventType", eventType,
			"deliveryID", deliveryID)
	})
}

// loggingResponseWriter wraps http.ResponseWriter to capture status code and response size
type loggingResponseWriter struct {
	http.ResponseWriter
	statusCode int
	size       int
}

func (lrw *loggingResponseWriter) WriteHeader(code int) {
	lrw.statusCode = code
	lrw.ResponseWriter.WriteHeader(code)
}

func (lrw *loggingResponseWriter) Write(b []byte) (int, error) {
	size, err := lrw.ResponseWriter.Write(b)
	lrw.size += size

	return size, err
}

// Listen for webhooks. Servers are started in the background and tracked so
// they can be drained by Shutdown.
func (r *Responder) Listen(_ context.Context) {
	initMetrics()

	// now listen for events
	c := alice.New(slogHandler)

	mux := http.NewServeMux()
	mux.Handle("/metrics", c.Append(filterByIP).
		Then(
			promhttp.InstrumentMetricHandler(
				MetricsRegisterer,
				promhttp.HandlerFor(MetricsGatherer,
					promhttp.HandlerOpts{},
				),
			),
		))
	mux.Handle(getPath(r.callbackURL), c.Extend(instrumentHTTP("callback")).Then(r))
	mux.Handle("/", c.Extend(instrumentHTTP("default")).ThenFunc(http.NotFound))

	if tlsDisabled() {
		srv := &http.Server{
			Addr:              ":" + strconv.Itoa(certmagic.HTTPPort),
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		}
		r.addServer(srv)

		go func() {
			slog.Info("Listening for webhook callbacks", "port", certmagic.HTTPPort)

			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				slog.Error("", "error", err)
			}
		}()

		return
	}

	// Manage certificates and serve HTTPS with our own http.Server (instead of
	// certmagic.HTTPS) so the listeners can be drained on shutdown.
	certmagic.DefaultACME.Agreed = true

	cfg := certmagic.NewDefault()

	err := cfg.ManageSync(context.Background(), []string{r.domain})
	if err != nil {
		slog.Error("failed to manage certificates", "error", err)

		return
	}

	tlsConfig := cfg.TLSConfig()
	tlsConfig.NextProtos = append([]string{"h2", "http/1.1"}, tlsConfig.NextProtos...)

	httpsSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(certmagic.HTTPSPort),
		Handler:           mux,
		TLSConfig:         tlsConfig,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       5 * time.Minute,
	}
	r.addServer(httpsSrv)

	// HTTP server to solve ACME HTTP challenges and redirect to HTTPS
	httpSrv := &http.Server{
		Addr:              ":" + strconv.Itoa(certmagic.HTTPPort),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       5 * time.Second,
	}

	if len(cfg.Issuers) > 0 {
		if am, ok := cfg.Issuers[0].(*certmagic.ACMEIssuer); ok {
			httpSrv.Handler = am.HTTPChallengeHandler(http.HandlerFunc(httpRedirectHandler))
		}
	}

	r.addServer(httpSrv)

	go func() {
		slog.Info("Listening for webhook callbacks", "port", certmagic.HTTPSPort)

		if err := httpsSrv.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
			slog.Error("listening with certmagic", "error", err)
		}
	}()

	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("listening for ACME challenges/redirects", "error", err)
		}
	}()
}

// httpRedirectHandler redirects HTTP requests to HTTPS, preserving host and path
func httpRedirectHandler(w http.ResponseWriter, r *http.Request) {
	toURL := "https://" + r.Host + r.URL.RequestURI()
	http.Redirect(w, r, toURL, http.StatusMovedPermanently)
}

func (r *Responder) addServer(srv *http.Server) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.servers = append(r.servers, srv)
}

// Shutdown stops accepting new callbacks, drains in-flight HTTP requests,
// then waits for accepted commands to complete. Commands still running after
// the grace period (SHUTDOWN_GRACE_PERIOD, default 10s) are terminated. It
// does not unregister webhooks - use the cleanup function returned by
// Register for that.
func (r *Responder) Shutdown() {
	r.mu.Lock()
	servers := make([]*http.Server, len(r.servers))
	copy(servers, r.servers)
	r.mu.Unlock()

	// stop accepting new callbacks and drain in-flight requests
	ctx, cancel := context.WithTimeout(context.Background(), r.serverDrainTimeout)
	defer cancel()

	var wg sync.WaitGroup

	for _, srv := range servers {
		wg.Add(1)

		go func(s *http.Server) {
			defer wg.Done()

			if err := s.Shutdown(ctx); err != nil {
				slog.Error("error shutting down HTTP server", "error", err)
				s.Close() //nolint:errcheck // best-effort
			}
		}(srv)
	}

	wg.Wait()

	// wait for accepted commands, terminating any that exceed the grace period
	if !r.exec.shutdown() {
		slog.Warn("shutdown grace period exceeded - in-flight commands were terminated",
			"gracePeriod", r.exec.gracePeriod)
	}
}

// RegisterAndListen - unlike calling `Register` and `Listen` separately, this
// will block while waiting for the context to be cancelled or an interrupt
// signal. On shutdown it stops accepting new callbacks, waits for accepted
// commands to finish (bounded by the grace period), then unregisters the
// webhooks before returning, so no webhooks are left behind.
func (r *Responder) RegisterAndListen(ctx context.Context, events []string) error {
	cleanup, err := r.Register(ctx, events)
	if err != nil {
		return err
	}

	r.Listen(ctx)

	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(c)

	select {
	case s := <-c:
		slog.Info("received signal, shutting down gracefully...",
			"signal", s.String(),
			"gracePeriod", r.exec.gracePeriod)
	case <-ctx.Done():
		err = ctx.Err()
		slog.Info("context cancelled, shutting down gracefully...", "error", err)
	}

	start := time.Now()

	// stop accepting callbacks and wait for accepted commands
	r.Shutdown()

	// remove the registered webhooks - this runs even when commands had to be
	// terminated, so no webhooks are left behind
	cleanup()

	slog.Info("shutdown complete", "duration", time.Since(start))

	return err
}

func tlsDisabled() bool {
	disableTLS, err := strconv.ParseBool(os.Getenv("TLS_DISABLE"))
	if err != nil {
		return false
	}

	return disableTLS
}

func getPath(u string) string {
	parsed, err := url.Parse(u)
	if err != nil {
		return u
	}

	if parsed.Path != "" {
		return parsed.Path
	}

	return u
}

func (r *Responder) ServeHTTP(resp http.ResponseWriter, req *http.Request) {
	ctx := req.Context()

	payload, err := github.ValidatePayload(req, []byte(r.secret))
	if err != nil {
		// invalid signatures are rejected before any dedup record is written
		// or command is triggered
		deliveriesTotal.WithLabelValues("invalid").Inc()
		slog.ErrorContext(ctx, "invalid payload", "error", err)
		http.Error(resp, err.Error(), http.StatusBadRequest)

		return
	}

	eventType := github.WebHookType(req)
	deliveryID := github.DeliveryID(req)
	slog.InfoContext(ctx, "Incoming request", "eventType", eventType, "deliveryID", deliveryID)

	if eventType == "ping" {
		event, err := github.ParseWebHook(eventType, payload)
		if err != nil {
			slog.ErrorContext(ctx, "failed to parse payload", "error", err)
			http.Error(resp, err.Error(), http.StatusBadRequest)

			return
		}

		ping, ok := event.(*github.PingEvent)
		if !ok {
			http.Error(resp, fmt.Sprintf("wrong event type %T", event), http.StatusBadRequest)

			return
		}

		_, err = resp.Write([]byte(*ping.Zen))
		if err != nil {
			slog.ErrorContext(ctx, "failed to write response", "error", err)
		}

		return
	}

	// during shutdown, reject new deliveries before recording anything, so
	// GitHub redelivers to a healthy instance
	if !r.exec.isAccepting() {
		deliveriesTotal.WithLabelValues("rejected").Inc()
		http.Error(resp, "shutting down", http.StatusServiceUnavailable)

		return
	}

	// duplicate deliveries (GitHub retries) are acknowledged with success but
	// the command is only executed once per dedup window
	if deliveryID != "" && !r.dedup.check(deliveryID) {
		deliveriesTotal.WithLabelValues("duplicate").Inc()
		slog.InfoContext(ctx, "duplicate delivery, not re-executing", "deliveryID", deliveryID)
		resp.Header().Set("X-Webhook-Duplicate", "true")
		resp.WriteHeader(http.StatusNoContent)

		return
	}

	for _, a := range r.actions {
		if !r.exec.dispatch(a, eventType, deliveryID, payload) {
			deliveriesTotal.WithLabelValues("rejected").Inc()
			http.Error(resp, "shutting down", http.StatusServiceUnavailable)

			return
		}
	}

	deliveriesTotal.WithLabelValues("executed").Inc()
	resp.WriteHeader(http.StatusNoContent)
}

// HookHandler - A function that will be executed by the callback.
//
// Payload is provided as []byte, and can be parsed with github.ParseWebHook if desired
type HookHandler func(ctx context.Context, eventType, deliveryID string, payload []byte)
