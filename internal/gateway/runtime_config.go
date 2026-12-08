package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const maxRuntimeConfigBytes = 64 << 10

type runtimeSettings struct {
	DefaultUpstream              string `json:"default_upstream"`
	AllowedUpstreams             string `json:"allowed_upstreams"`
	AllowUnsigned                bool   `json:"allow_unsigned_targets"`
	PassClientIP                 bool   `json:"pass_client_ip"`
	DisableCache                 bool   `json:"disable_cache"`
	RewriteMaxBytes              int64  `json:"rewrite_max_bytes"`
	DNSCacheTTLSeconds           int64  `json:"dns_cache_ttl_seconds"`
	DialTimeoutSeconds           int64  `json:"dial_timeout_seconds"`
	ResponseHeaderTimeoutSeconds int64  `json:"response_header_timeout_seconds"`
	MaxConcurrentRequests        int    `json:"max_concurrent_requests"`
	MaxConcurrentPerIP           int    `json:"max_concurrent_per_ip"`
	MaxDownloadMbitPerIP         int64  `json:"max_download_mbps_per_ip"`
	UpstreamIPMode               string `json:"upstream_ip_mode,omitempty"`
	ImageCacheEnabled            bool   `json:"image_cache_enabled,omitempty"`
	ImageCacheMaxMB              int    `json:"image_cache_max_mb,omitempty"`
	ImageCacheTTLSeconds         int    `json:"image_cache_ttl_seconds,omitempty"`
	RedirectMode                 string `json:"redirect_mode,omitempty"`
	RedirectRules                string `json:"redirect_rules,omitempty"`
}

type runtimeSettingsView struct {
	runtimeSettings
	Revision       uint64 `json:"revision"`
	PublicBaseURL  string `json:"public_base_url"`
	HotReload      bool   `json:"hot_reload"`
	RestartOnSave  bool   `json:"restart_on_save"`
	RestartPending bool   `json:"restart_pending"`
}

// runtimeConfigSaveError distinguishes rejected input (the committed state is
// untouched) from a durable-persistence failure (also atomic, but reported as a
// server-side failure). Both leave memory and the previous files intact.
type runtimeConfigSaveError struct {
	validation bool
	err        error
}

func (e *runtimeConfigSaveError) Error() string { return e.err.Error() }
func (e *runtimeConfigSaveError) Unwrap() error { return e.err }

// IsValidation reports whether the save was rejected before any state or file
// mutation (e.g. an out-of-range value).
func (e *runtimeConfigSaveError) IsValidation() bool { return e != nil && e.validation }

type runtimeConfigManager struct {
	// saveMu serializes the whole save transaction (validate, backup, atomic
	// primary write, publish, hot-apply). Concurrent saves therefore form a
	// strict total order: the last transaction to acquire saveMu is the last
	// successful save and is exactly what ends up on disk and in memory.
	saveMu sync.Mutex
	// stateMu guards the published panel snapshot `current` and `revision`.
	// Readers only take an RLock for a value copy, so a read never waits on
	// the disk I/O performed by an in-flight save.
	stateMu  sync.RWMutex
	path     string
	current  runtimeSettings
	revision uint64
	public   string
	restart  bool
	onApply  func(Config)
}

// Path returns the absolute path of the primary runtime configuration file.
func (m *runtimeConfigManager) Path() string {
	if m == nil {
		return ""
	}
	return m.path
}

func resolveRuntimeConfigPath(configured, databasePath string) string {
	path := strings.TrimSpace(configured)
	if path == "" && databasePath != "" && databasePath != ":memory:" {
		path = filepath.Join(filepath.Dir(databasePath), "runtime-config.json")
	}
	if path == "" {
		return ""
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return ""
	}
	return absolute
}

func (a *adminServer) handleRuntimeConfig(w http.ResponseWriter, r *http.Request, session adminSession) {
	if a.gateway.runtime == nil {
		a.writeError(w, http.StatusServiceUnavailable, "runtime configuration unavailable")
		return
	}
	switch r.Method {
	case http.MethodGet:
		a.writeJSON(w, http.StatusOK, a.gateway.runtime.View(a.gateway.restarting.Load()))
	case http.MethodPut:
		if !sameOriginRequest(r) {
			a.writeError(w, http.StatusForbidden, "same-origin request required")
			return
		}
		if a.gateway.restarting.Load() {
			a.writeError(w, http.StatusConflict, "configuration restart is already pending")
			return
		}
		var settings runtimeSettings
		if err := decodeAdminJSON(w, r, &settings); err != nil {
			a.writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		view, err := a.gateway.runtime.Save(settings)
		if err != nil {
			a.auditRequest(r, "system.configuration", "runtime", err.Error(), false)
			var saveErr *runtimeConfigSaveError
			if errors.As(err, &saveErr) && saveErr.IsValidation() {
				a.writeError(w, http.StatusBadRequest, "invalid runtime configuration")
				return
			}
			log.Printf("runtime configuration save failed path=%s error=%v", a.gateway.runtime.Path(), err)
			a.writeError(w, http.StatusInternalServerError, "failed to persist runtime configuration")
			return
		}
		detail := fmt.Sprintf("requested_by=%s mode=hot_reload public_proxy=%t pass_client_ip=%t disable_cache=%t concurrency=%d/%d download_mbps_per_ip=%d", session.Username, view.AllowUnsigned, view.PassClientIP, view.DisableCache, view.MaxConcurrentRequests, view.MaxConcurrentPerIP, view.MaxDownloadMbitPerIP)
		a.auditRequest(r, "system.configuration", "runtime", detail, true)
		a.gateway.notifyClusterConfigChanged("")
		if !view.HotReload && view.RestartOnSave && a.gateway.restarting.CompareAndSwap(false, true) {
			view.RestartPending = true
			a.writeJSON(w, http.StatusAccepted, view)
			go func() {
				time.Sleep(900 * time.Millisecond)
				os.Exit(75)
			}()
			return
		}
		a.writeJSON(w, http.StatusOK, view)
	default:
		a.methodNotAllowed(w, http.MethodGet+", "+http.MethodPut)
	}
}

func newRuntimeConfigManager(cfg Config) *runtimeConfigManager {
	public := ""
	if cfg.PublicBaseURL != nil {
		public = cfg.PublicBaseURL.String()
	}
	return &runtimeConfigManager{
		path: cfg.RuntimeConfigPath, current: runtimeSettingsFromConfig(cfg), public: public, restart: cfg.RestartOnConfigSave,
	}
}

func (m *runtimeConfigManager) View(restartPending bool) runtimeSettingsView {
	m.stateMu.RLock()
	current := m.current
	revision := m.revision
	public := m.public
	restart := m.restart
	hotReload := m.onApply != nil
	m.stateMu.RUnlock()
	return runtimeSettingsView{
		runtimeSettings: current, Revision: revision, PublicBaseURL: public,
		HotReload: hotReload, RestartOnSave: restart, RestartPending: restartPending,
	}
}

// Revision returns the monotonic sequence number of the last successfully
// committed save in this process (zero when the manager was built from the
// recovered/startup configuration and no save has happened yet).
func (m *runtimeConfigManager) Revision() uint64 {
	m.stateMu.RLock()
	defer m.stateMu.RUnlock()
	return m.revision
}

// Save runs the converging configuration transaction.
//
// Ordering is the contract that makes panel, data plane and disk agree:
//  1. validate/normalize the incoming settings (no state or disk mutation);
//  2. atomically refresh <path>.backup with the last committed configuration
//     (the most recent known-good version) and atomically replace <path> with
//     the new canonical configuration (temp file + fsync + rename, so a
//     failure can never leave a half-written file);
//  3. only after both files are durable, publish the new snapshot in memory
//     and run the hot-apply callback.
//
// Any error before step 3 leaves memory, the primary file and the backup at
// their pre-save state. Concurrent Save calls are serialized by saveMu, so the
// final state always equals the last successful save and files are never
// written concurrently.
func (m *runtimeConfigManager) Save(settings runtimeSettings) (runtimeSettingsView, error) {
	m.saveMu.Lock()
	defer m.saveMu.Unlock()
	if m.path == "" || !filepath.IsAbs(m.path) {
		return runtimeSettingsView{}, &runtimeConfigSaveError{validation: true, err: errors.New("runtime configuration path is unavailable")}
	}
	normalized, canonical, err := applyRuntimeSettings(Config{}, settings)
	if err != nil {
		return runtimeSettingsView{}, &runtimeConfigSaveError{validation: true, err: err}
	}

	m.stateMu.RLock()
	previous := m.current
	m.stateMu.RUnlock()

	currentData, err := json.MarshalIndent(previous, "", "  ")
	if err != nil {
		return runtimeSettingsView{}, &runtimeConfigSaveError{err: err}
	}
	nextData, err := json.MarshalIndent(canonical, "", "  ")
	if err != nil {
		return runtimeSettingsView{}, &runtimeConfigSaveError{err: err}
	}
	backupPayload := append(append(make([]byte, 0, len(currentData)+1), currentData...), '\n')
	primaryPayload := append(append(make([]byte, 0, len(nextData)+1), nextData...), '\n')

	// The backup is the previous committed configuration. It is replaced
	// atomically before the primary, so at every instant at least one complete,
	// parseable configuration exists on disk.
	if err := writePrivateFileAtomic(m.path+".backup", backupPayload); err != nil {
		return runtimeSettingsView{}, &runtimeConfigSaveError{err: fmt.Errorf("backup runtime configuration: %w", err)}
	}
	if err := writePrivateFileAtomic(m.path, primaryPayload); err != nil {
		// The primary rename did not happen (the atomic writer cleans its temp
		// file on failure); the backup now holds the same previous state that
		// remains in memory. Nothing half-new is visible anywhere.
		return runtimeSettingsView{}, &runtimeConfigSaveError{err: fmt.Errorf("save runtime configuration: %w", err)}
	}

	m.stateMu.Lock()
	m.current = canonical
	m.revision++
	revision := m.revision
	public := m.public
	restart := m.restart
	hotReload := m.onApply != nil
	m.stateMu.Unlock()

	if m.onApply != nil {
		m.onApply(normalized)
	}
	return runtimeSettingsView{
		runtimeSettings: canonical, Revision: revision, PublicBaseURL: public,
		HotReload: hotReload, RestartOnSave: restart,
	}, nil
}

func runtimeSettingsFromConfig(cfg Config) runtimeSettings {
	defaultUpstream := ""
	if cfg.DefaultUpstream != nil {
		defaultUpstream = cfg.DefaultUpstream.String()
	}
	allowed := strings.TrimSpace(cfg.AllowedUpstreamsRaw)
	if allowed == "" && len(cfg.AllowedUpstreams) > 0 {
		allowed = formatTargetPatterns(cfg.AllowedUpstreams, cfg.DefaultUpstream)
	}
	return runtimeSettings{
		DefaultUpstream:              defaultUpstream,
		AllowedUpstreams:             allowed,
		AllowUnsigned:                cfg.AllowUnsigned,
		PassClientIP:                 cfg.PassClientIP,
		DisableCache:                 cfg.DisableCache,
		RewriteMaxBytes:              cfg.RewriteMaxBytes,
		DNSCacheTTLSeconds:           int64(cfg.DNSCacheTTL / time.Second),
		DialTimeoutSeconds:           int64(cfg.DialTimeout / time.Second),
		ResponseHeaderTimeoutSeconds: int64(cfg.ResponseTimeout / time.Second),
		MaxConcurrentRequests:        cfg.MaxConcurrent,
		MaxConcurrentPerIP:           cfg.MaxConcurrentPerIP,
		MaxDownloadMbitPerIP:         bytesToMegabits(cfg.MaxDownloadBPSPerIP),
		UpstreamIPMode:               upstreamIPModeOrAuto(cfg.UpstreamIPMode),
		ImageCacheEnabled:            cfg.ImageCacheEnabled,
		ImageCacheMaxMB:              nonZeroInt(cfg.ImageCacheMaxMB, defaultImageCacheMaxMB),
		ImageCacheTTLSeconds:         nonZeroInt(cfg.ImageCacheTTLSeconds, defaultImageCacheTTLSeconds),
		RedirectMode:                 redirectModeOrProxy(cfg.RedirectMode),
		RedirectRules:                strings.TrimSpace(cfg.RedirectRules),
	}
}

func nonZeroInt(v, fallback int) int {
	if v > 0 {
		return v
	}
	return fallback
}

func redirectModeOrProxy(raw string) string {
	if norm, ok := normalizeRedirectMode(raw); ok {
		return norm
	}
	return redirectModeProxy
}

func upstreamIPModeOrAuto(raw string) string {
	if normalized, ok := normalizeUpstreamIPMode(raw); ok {
		return normalized
	}
	return upstreamIPAuto
}

func applyRuntimeSettings(base Config, settings runtimeSettings) (Config, runtimeSettings, error) {
	settings.DefaultUpstream = strings.TrimSpace(settings.DefaultUpstream)
	settings.AllowedUpstreams = strings.TrimSpace(settings.AllowedUpstreams)
	if len(settings.DefaultUpstream) > 2048 || len(settings.AllowedUpstreams) > 8192 {
		return Config{}, runtimeSettings{}, errors.New("upstream configuration is too long")
	}
	var defaultUpstream *url.URL
	var err error
	if settings.DefaultUpstream != "" {
		defaultUpstream, err = parseHTTPURL(settings.DefaultUpstream)
		if err != nil || defaultUpstream.RawQuery != "" || defaultUpstream.Fragment != "" || strings.Contains(defaultUpstream.Path, "..") {
			return Config{}, runtimeSettings{}, errors.New("default upstream must be an HTTP/HTTPS origin without query or fragment")
		}
		defaultUpstream.Path = strings.TrimRight(defaultUpstream.Path, "/")
		settings.DefaultUpstream = defaultUpstream.String()
	}
	patterns, err := parseTargetPatterns(settings.AllowedUpstreams)
	if err != nil {
		return Config{}, runtimeSettings{}, fmt.Errorf("allowed upstreams: %w", err)
	}
	if defaultUpstream != nil {
		patterns = append(patterns, patternFromURL(defaultUpstream))
	}
	if settings.RewriteMaxBytes < 1024 || settings.RewriteMaxBytes > 64<<20 {
		return Config{}, runtimeSettings{}, errors.New("rewrite limit must be between 1 KiB and 64 MiB")
	}
	if settings.DNSCacheTTLSeconds < 1 || settings.DNSCacheTTLSeconds > 3600 {
		return Config{}, runtimeSettings{}, errors.New("DNS cache TTL must be between 1 and 3600 seconds")
	}
	if settings.DialTimeoutSeconds < 1 || settings.DialTimeoutSeconds > 120 {
		return Config{}, runtimeSettings{}, errors.New("dial timeout must be between 1 and 120 seconds")
	}
	if settings.ResponseHeaderTimeoutSeconds < 1 || settings.ResponseHeaderTimeoutSeconds > 600 {
		return Config{}, runtimeSettings{}, errors.New("response timeout must be between 1 and 600 seconds")
	}
	if settings.MaxConcurrentRequests < 1 || settings.MaxConcurrentRequests > 4096 {
		return Config{}, runtimeSettings{}, errors.New("global concurrency must be between 1 and 4096")
	}
	if settings.MaxConcurrentPerIP < 1 || settings.MaxConcurrentPerIP > settings.MaxConcurrentRequests {
		return Config{}, runtimeSettings{}, errors.New("per-IP concurrency must not exceed global concurrency")
	}
	if settings.MaxDownloadMbitPerIP < 0 || settings.MaxDownloadMbitPerIP > 100000 {
		return Config{}, runtimeSettings{}, errors.New("per-IP download limit must be between 0 and 100000 Mbps")
	}
	ipMode, ipModeOK := normalizeUpstreamIPMode(settings.UpstreamIPMode)
	if !ipModeOK {
		return Config{}, runtimeSettings{}, errors.New("upstream IP mode must be auto, ipv4_first, ipv4_only, ipv6_first, or ipv6_only")
	}
	imgMaxMB := settings.ImageCacheMaxMB
	if imgMaxMB == 0 {
		imgMaxMB = defaultImageCacheMaxMB
	}
	if imgMaxMB < 16 || imgMaxMB > 4096 {
		return Config{}, runtimeSettings{}, errors.New("image cache max MB must be between 16 and 4096")
	}
	imgTTL := settings.ImageCacheTTLSeconds
	if imgTTL == 0 {
		imgTTL = defaultImageCacheTTLSeconds
	}
	if imgTTL < 60 || imgTTL > 604800 {
		return Config{}, runtimeSettings{}, errors.New("image cache TTL must be between 60 and 604800 seconds")
	}
	redirMode, redirOK := normalizeRedirectMode(settings.RedirectMode)
	if !redirOK {
		return Config{}, runtimeSettings{}, errors.New("redirect_mode must be proxy, direct_matched, or direct_all")
	}
	_, redirRules, redirErr := validateRedirectRules(settings.RedirectRules)
	if redirErr != nil {
		return Config{}, runtimeSettings{}, redirErr
	}
	base.DefaultUpstream = defaultUpstream
	base.AllowedUpstreamsRaw = settings.AllowedUpstreams
	base.AllowedUpstreams = patterns
	base.AllowUnsigned = settings.AllowUnsigned
	base.PassClientIP = settings.PassClientIP
	base.DisableCache = settings.DisableCache
	base.RewriteMaxBytes = settings.RewriteMaxBytes
	base.DNSCacheTTL = time.Duration(settings.DNSCacheTTLSeconds) * time.Second
	base.DialTimeout = time.Duration(settings.DialTimeoutSeconds) * time.Second
	base.ResponseTimeout = time.Duration(settings.ResponseHeaderTimeoutSeconds) * time.Second
	base.MaxConcurrent = settings.MaxConcurrentRequests
	base.MaxConcurrentPerIP = settings.MaxConcurrentPerIP
	base.MaxDownloadBPSPerIP = megabitsToBytes(settings.MaxDownloadMbitPerIP)
	base.UpstreamIPMode = ipMode
	base.ImageCacheEnabled = settings.ImageCacheEnabled
	base.ImageCacheMaxMB = imgMaxMB
	base.ImageCacheTTLSeconds = imgTTL
	base.RedirectMode = redirMode
	base.RedirectRules = redirRules
	return base, runtimeSettingsFromConfig(base), nil
}

// loadRuntimeConfigWithFallback resolves the effective runtime configuration
// at startup without human intervention. The primary file is preferred; when
// it is missing, unparseable or fails validation, the most recent usable
// backup (<primary>.backup, maintained by every successful Save as the last
// committed configuration) is used instead. The returned Config is what the
// runtime manager publishes to the admin panel and what the data plane uses,
// so panel and serving stay identical after a rollback.
//
// When a backup is recovered, the primary is best-effort restored from the
// backup bytes so the on-disk primary converges to the effective config for
// the next restart. If neither file is usable (e.g. a fresh install that has
// never saved), the base configuration derived from the process environment
// and the static config file is returned.
func loadRuntimeConfigWithFallback(base Config) Config {
	if base.RuntimeConfigPath == "" || !filepath.IsAbs(base.RuntimeConfigPath) {
		return base
	}
	primaryPath := base.RuntimeConfigPath
	backupPath := primaryPath + ".backup"

	primarySettings, primaryErr := readRuntimeSettings(primaryPath)
	if primaryErr == nil {
		configured, _, err := applyRuntimeSettings(base, primarySettings)
		if err == nil {
			return configured
		}
		log.Printf("runtime configuration rejected path=%s error=%v", primaryPath, err)
		primaryErr = err
	} else if !errors.Is(primaryErr, os.ErrNotExist) {
		log.Printf("runtime configuration ignored path=%s error=%v", primaryPath, primaryErr)
	}

	backupSettings, backupErr := readRuntimeSettings(backupPath)
	if backupErr == nil {
		configured, _, err := applyRuntimeSettings(base, backupSettings)
		if err == nil {
			log.Printf("runtime configuration rolled back to %s (primary unavailable: %v)", backupPath, primaryErr)
			if backupBytes, readErr := os.ReadFile(backupPath); readErr == nil {
				if repairErr := writePrivateFileAtomic(primaryPath, backupBytes); repairErr != nil {
					log.Printf("runtime configuration primary repair failed path=%s error=%v", primaryPath, repairErr)
				}
			}
			return configured
		}
		log.Printf("runtime configuration backup rejected path=%s error=%v", backupPath, err)
		backupErr = err
	} else if !errors.Is(backupErr, os.ErrNotExist) {
		log.Printf("runtime configuration backup ignored path=%s error=%v", backupPath, backupErr)
	}

	if errors.Is(primaryErr, os.ErrNotExist) && errors.Is(backupErr, os.ErrNotExist) {
		return base
	}
	log.Printf("runtime configuration unavailable on disk; continuing with base configuration primary=%s backup=%s", primaryPath, backupPath)
	return base
}

func readRuntimeSettings(path string) (runtimeSettings, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return runtimeSettings{}, err
	}
	if len(data) > maxRuntimeConfigBytes {
		return runtimeSettings{}, errors.New("runtime configuration exceeds size limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var settings runtimeSettings
	if err := decoder.Decode(&settings); err != nil {
		return runtimeSettings{}, err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return runtimeSettings{}, errors.New("runtime configuration contains trailing data")
	}
	return settings, nil
}

func writePrivateFileAtomic(path string, data []byte) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(directory, ".runtime-config-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	keep := false
	defer func() {
		_ = file.Close()
		if !keep {
			_ = os.Remove(temporary)
		}
	}()
	if err := file.Chmod(0o600); err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		return err
	}
	keep = true
	return nil
}

func formatTargetPatterns(patterns []TargetPattern, defaultUpstream *url.URL) string {
	defaultPattern := TargetPattern{}
	if defaultUpstream != nil {
		defaultPattern = patternFromURL(defaultUpstream)
	}
	values := make([]string, 0, len(patterns))
	for _, pattern := range patterns {
		if defaultUpstream != nil && pattern == defaultPattern {
			continue
		}
		host := pattern.Host
		if pattern.Wildcard {
			host = "*." + host
		}
		if strings.Contains(host, ":") {
			host = "[" + host + "]"
		}
		if pattern.Port != "" {
			host += ":" + pattern.Port
		}
		values = append(values, host)
	}
	return strings.Join(values, ",")
}
