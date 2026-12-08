package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bluvenr/hookrun/internal/config"
	"github.com/bluvenr/hookrun/internal/engine"
	"github.com/bluvenr/hookrun/internal/logger"
	"github.com/bluvenr/hookrun/internal/version"
)

// maxBodyHardLimitMB caps request bodies even when max_body_size_mb is 0
// (unlimited) to protect against memory exhaustion attacks.
const maxBodyHardLimitMB = 512

// DefaultAsyncDrainGrace bounds the total shutdown drain. In-flight async
// tasks get this long to finish normally; whatever is still running when it
// expires is aborted and marked failed, so the process never exits with a
// "running" record left behind. The whole drain stays within this budget.
const DefaultAsyncDrainGrace = 10 * time.Second

// Server wraps the HTTP server and all dependencies.
type Server struct {
	httpServer  *http.Server
	engine      *engine.Engine
	configMgr   *config.Manager
	logger      *logger.Logger
	startTime   time.Time
	errCh       chan error // captures HTTP server listen errors
	relayClient *engine.RelayClient
	// asyncDrainGrace bounds the async drain at shutdown (default 10s).
	asyncDrainGrace time.Duration
	// draining is set once shutdown starts: new webhook requests are refused
	// with 503 while the store/API stay readable for verification.
	draining atomic.Bool
}

// New creates a new Server instance.
func New(configMgr *config.Manager, eng *engine.Engine, log *logger.Logger) *Server {
	return &Server{
		engine:          eng,
		configMgr:       configMgr,
		logger:          log,
		asyncDrainGrace: DefaultAsyncDrainGrace,
	}
}

// SetAsyncDrainGrace overrides how long shutdown waits for in-flight async
// tasks before marking them failed.
func (s *Server) SetAsyncDrainGrace(d time.Duration) {
	if d > 0 {
		s.asyncDrainGrace = d
	}
}

// SetRelayClient sets the relay client for status queries.
func (s *Server) SetRelayClient(client *engine.RelayClient) {
	s.relayClient = client
}

// ListenAndServe sets up routes and starts the HTTP server in a background goroutine.
// Returns immediately after the server begins listening. Non-blocking alternative to Start().
func (s *Server) ListenAndServe() error {
	cfg := s.configMgr.Global()
	route := cfg.Server.Route
	if route == "" {
		route = "/webhook"
	}

	mux := http.NewServeMux()

	// Webhook endpoints:
	//   /webhook          -> iterate all configs (if allow_all is true)
	//   /webhook/{name}   -> target specific config by filename
	mux.HandleFunc(route, s.handleWebhook)
	if !strings.HasSuffix(route, "/") {
		mux.HandleFunc(route+"/", s.handleWebhook)
	}

	// Health check endpoint
	mux.HandleFunc("/health", s.handleHealth)

	// Async execution records (read-only)
	mux.HandleFunc("/api/executions", s.handleExecutions)

	// Reload endpoint (internal use)
	mux.HandleFunc("/_reload", s.handleReload)

	// Relay status API (always available)
	mux.HandleFunc("/api/relay/status", s.handleRelayStatus)

	// Relay registry API (conditionally registered)
	if cfg.Server.IsRelayRegistryEnabled() {
		mux.HandleFunc("/api/relay/register", s.handleRelayRegister)
		mux.HandleFunc("/api/relay/targets", s.handleRelayTargets)
		s.logger.Info("Relay registry enabled (max entries: %d, max TTL: %ds)", cfg.Server.MaxRegistryEntries, cfg.Server.MaxRelayTTL)
	}

	addr := fmt.Sprintf(":%d", cfg.Server.Port)
	s.httpServer = &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 300 * time.Second, // longer for slow actions
		IdleTimeout:  60 * time.Second,
	}

	s.startTime = time.Now()
	s.logger.Info("HookRun server starting on %s (route: %s)", addr, route)
	s.logger.Info("Loaded %d rule config file(s)", s.configMgr.RuleCount())

	// Start server in background goroutine
	s.errCh = make(chan error, 1)
	go func() {
		if err := s.httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			s.errCh <- err
		}
	}()

	return nil
}

// GracefulShutdown shuts the server down in a verifiable order:
//
//  1. Refuse new work — webhook requests get 503 and no new async task can be
//     accepted (the engine flips its shutdown gate).
//  2. Drain in-flight async tasks — they get a bounded grace period to finish
//     normally; anything still running when it expires is aborted and marked
//     failed with a reason. This happens before the HTTP listener closes, so
//     the final lifecycle state is observable via /api/executions.
//  3. Persist the records and stop the HTTP listener / relay client.
//
// The ctx bounds the final HTTP drain (in-flight webhook responses); the async
// drain is additionally bounded by asyncDrainGrace (default 10s).
func (s *Server) GracefulShutdown(ctx context.Context) error {
	s.logger.Info("Shutting down HTTP server...")
	budgetStart := time.Now()
	s.refuseNewWork()

	s.engine.DrainAsync(remaining(deadlineAfter(budgetStart, s.asyncDrainGrace)), engine.ShutdownDrainError)
	// Persist the final lifecycle state before the process exits.
	if err := s.engine.ExecStore().Close(); err != nil {
		s.logger.Warn("Failed to persist execution records: %v", err)
	}

	err := s.httpServer.Shutdown(ctx)
	s.engine.CloseRuleLoggers()
	s.engine.Stop()
	return err
}

// refuseNewWork switches the server into draining mode: webhook requests are
// answered 503 and no new async task can be accepted.
func (s *Server) refuseNewWork() {
	s.draining.Store(true)
	s.engine.BeginShutdown()
}

func deadlineAfter(start time.Time, d time.Duration) time.Time {
	return start.Add(d)
}

// remaining returns the time left until deadline, never less than a hair.
func remaining(deadline time.Time) time.Duration {
	if d := time.Until(deadline); d > 0 {
		return d
	}
	return time.Millisecond
}

// ErrCh returns the channel that receives HTTP server listen errors.
// Returns nil if ListenAndServe has not been called yet.
func (s *Server) ErrCh() <-chan error {
	return s.errCh
}

// handleWebhook processes incoming webhook requests.
func (s *Server) handleWebhook(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, engine.Response{
			Code:    405,
			Message: "Method not allowed",
		})
		return
	}

	// Phase 1 of shutdown: refuse new work before any record could be created.
	if s.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, engine.Response{
			Code:    503,
			Message: "Server is shutting down, request not accepted",
		})
		return
	}

	cfg := s.configMgr.Global()
	baseRoute := cfg.Server.Route
	if baseRoute == "" {
		baseRoute = "/webhook"
	}

	// Extract target filename from URL path (e.g. /webhook/my-app -> "my-app")
	target := ""
	path := r.URL.Path
	if strings.HasPrefix(path, baseRoute+"/") {
		target = strings.TrimPrefix(path, baseRoute+"/")
		target = strings.TrimSuffix(target, "/") // remove trailing slash
	}

	s.logger.Info("Webhook request from %s (target: %s)", r.RemoteAddr, targetOrAll(target))

	// Apply request body size limit (with a hard cap even when "unlimited")
	limitMB := maxBodyHardLimitMB
	if cfg.Server.MaxBodySizeMB != nil && *cfg.Server.MaxBodySizeMB > 0 && *cfg.Server.MaxBodySizeMB < limitMB {
		limitMB = *cfg.Server.MaxBodySizeMB
	}
	maxBytes := int64(limitMB) * 1024 * 1024
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	// Parse request
	reqData, err := engine.ParseRequest(r)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			s.logger.Warn("Request body too large from %s (limit: %d bytes)", r.RemoteAddr, maxBytesErr.Limit)
			writeJSON(w, http.StatusRequestEntityTooLarge, engine.Response{
				Code:    413,
				Message: fmt.Sprintf("Request body too large (limit: %d MB)", limitMB),
			})
			return
		}
		s.logger.Warn("Failed to read request body from %s: %v", r.RemoteAddr, err)
		writeJSON(w, http.StatusBadRequest, engine.Response{
			Code:    400,
			Message: fmt.Sprintf("Failed to read request body: %v", err),
		})
		return
	}

	var responses []engine.Response

	if target != "" {
		// Targeted mode: route to specific config file
		ruleConfig := s.configMgr.FindByFileName(target)
		if ruleConfig == nil {
			s.logger.Warn("Target config '%s' not found", target)
			writeJSON(w, http.StatusNotFound, engine.Response{
				Code:    404,
				Message: fmt.Sprintf("Config '%s' not found", target),
			})
			return
		}
		responses = s.engine.ProcessTargeted(ruleConfig, reqData)
	} else {
		// Base route: check if allow_all is enabled
		if !cfg.Server.IsAllowAll() {
			s.logger.Warn("Base route iteration is disabled (allow_all: false)")
			writeJSON(w, http.StatusBadRequest, engine.Response{
				Code:    400,
				Message: "Base route iteration is disabled, please specify target: /webhook/{name}",
			})
			return
		}
		// Choose processing mode
		responses = s.engine.Process(reqData) // first match wins
	}

	// Log results
	for _, resp := range responses {
		s.logger.Info("Response [%d] config=%s rule=%s: %s", resp.Code, resp.Config, resp.Rule, resp.Message)
	}

	// Determine overall HTTP status: error codes (>= 400) take precedence;
	// otherwise a 202 from async acceptance must surface as HTTP 202.
	statusCode := http.StatusOK
	for _, resp := range responses {
		if resp.Code >= 400 {
			statusCode = resp.Code
			break
		}
		if resp.Code == http.StatusAccepted {
			statusCode = http.StatusAccepted
		}
	}

	// If single response, return it directly; otherwise return array
	if len(responses) == 1 {
		writeJSON(w, statusCode, responses[0])
	} else {
		writeJSON(w, statusCode, responses)
	}
}

// targetOrAll returns the target name or "all" for logging.
func targetOrAll(target string) string {
	if target == "" {
		return "all"
	}
	return target
}

// handleHealth returns server health status.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	uptime := time.Since(s.startTime)

	response := map[string]interface{}{
		"status":  "ok",
		"uptime":  uptime.String(),
		"rules":   s.configMgr.RuleCount(),
		"version": version.Version,
	}

	// Add relay info if available
	relayInfo := s.buildRelayInfo()
	if relayInfo != nil {
		response["relay"] = relayInfo
	}

	writeJSON(w, http.StatusOK, response)
}

// buildRelayInfo builds the relay status info for health endpoint.
func (s *Server) buildRelayInfo() map[string]interface{} {
	cfg := s.configMgr.Global()
	isUpstream := cfg.Server.IsRelayRegistryEnabled()
	isDownstream := s.relayClient != nil

	if !isUpstream && !isDownstream {
		return nil
	}

	info := make(map[string]interface{})

	// Determine role
	var role string
	switch {
	case isUpstream && isDownstream:
		role = "upstream+downstream"
	case isUpstream:
		role = "upstream"
	case isDownstream:
		role = "downstream"
	}
	info["role"] = role

	// Upstream info
	if isUpstream {
		registry := s.engine.Registry()
		if registry != nil {
			info["upstream_targets"] = registry.Count()
		}
	}

	// Downstream info
	if isDownstream {
		status := s.relayClient.Status()
		info["downstream_connected"] = status.Connected
	}

	return info
}

// handleReload triggers a hot-reload of all configs.
// Restricted to localhost: the endpoint has no authentication of its own.
func (s *Server) handleReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, engine.Response{
			Code:    405,
			Message: "Method not allowed",
		})
		return
	}

	if !isLoopbackAddr(r.RemoteAddr) {
		s.logger.Warn("Reload rejected: request from non-loopback address %s", r.RemoteAddr)
		writeJSON(w, http.StatusForbidden, engine.Response{
			Code:    403,
			Message: "Reload is only allowed from localhost",
		})
		return
	}

	s.logger.Info("Hot-reload triggered via API")

	if err := s.configMgr.Reload(); err != nil {
		s.logger.Error("Reload failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, engine.Response{
			Code:    500,
			Message: fmt.Sprintf("Reload failed: %v", err),
		})
		return
	}

	// Update engine with new configs
	s.engine.CloseRuleLoggers() // close old rule-level loggers
	s.engine.UpdateConfigs(s.configMgr.Rules())

	s.logger.Info("Reload successful, loaded %d rule config(s)", s.configMgr.RuleCount())
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"status": "ok",
		"rules":  s.configMgr.RuleCount(),
	})
}

// isLoopbackAddr reports whether the remote address is a loopback address.
func isLoopbackAddr(remoteAddr string) bool {
	host := remoteAddr
	if h, _, err := net.SplitHostPort(remoteAddr); err == nil {
		host = h
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// handleExecutions lists recent async execution records, newest first.
// No authentication: consistent with /health and /api/relay/status.
func (s *Server) handleExecutions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, engine.Response{
			Code:    405,
			Message: "Method not allowed",
		})
		return
	}

	limit := 20
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > s.engine.ExecStore().Capacity() {
		limit = s.engine.ExecStore().Capacity()
	}

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"executions": s.engine.ExecStore().List(limit),
	})
}

// writeJSON writes a JSON response.
func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
