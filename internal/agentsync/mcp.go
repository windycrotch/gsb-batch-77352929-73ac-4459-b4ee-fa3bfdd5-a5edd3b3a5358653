package agentsync

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	mcpNoticeBegin = "<!-- agentsync:begin -->"
	mcpNoticeEnd   = "<!-- agentsync:end -->"
	legacyMCPBegin = "<!-- agentsync:begin mcp -->"
	legacyMCPEnd   = "<!-- agentsync:end mcp -->"
)

func syncMCP(cfg Config, opts Options) ([]TargetResult, []string, error) {
	if cfg.MCPSource == "" || len(cfg.MCPTargets) == 0 {
		return nil, nil, nil
	}

	var results []TargetResult
	var backups []string

	policy, err := loadSyncPolicy(cfg.PolicyPath)
	if err != nil {
		return results, backups, err
	}
	cfg, err = resolvePiMCPConfig(cfg, policy.PiMCP)
	if err != nil {
		return results, backups, err
	}
	results = append(results, policyWarningResults(cfg.PolicyPath, policy, cfg.MCPTargets, nil)...)

	servers, sourceResult, err := ensureMCPSource(cfg, opts)
	if err != nil {
		return results, backups, err
	}
	if sourceResult != nil {
		results = append(results, *sourceResult)
	}
	if shouldRefuseEmptyMCP(cfg, opts, servers) {
		return results, backups, fmt.Errorf("refusing to apply empty mcp.json while watching: installed tools still have MCP servers")
	}
	if opts.Check && !pathExists(cfg.MCPSource) {
		// Missing source during a preview: describe each target's future write
		// without planning a real transaction.
		for _, target := range cfg.MCPTargets {
			plan, err := planMCPTarget(target, nil, opts, nil)
			if err != nil {
				return results, backups, err
			}
			results = append(results, plan.result)
		}
		return results, backups, nil
	}

	ignoreResults, err := ensureSecretIgnores(filepath.Dir(cfg.MCPSource), opts)
	if err != nil {
		return results, backups, err
	}
	results = append(results, ignoreResults...)

	// Phase 1: plan every target from read-only state. No target is written
	// until all plans render and validate, so a blocked or invalid later target
	// can never leave earlier targets on a different server set.
	plans := make([]mcpTargetPlan, 0, len(cfg.MCPTargets))
	resultIdx := make([]int, 0, len(cfg.MCPTargets))
	blocked := false
	for _, target := range cfg.MCPTargets {
		filtered, dropped := filterServersForPolicy(servers, policy.MCP, target.Name)
		plan, err := planMCPTarget(target, filtered, opts, dropped)
		if err != nil {
			return results, backups, err
		}
		if plan.result.Status == "blocked" {
			blocked = true
		}
		plans = append(plans, plan)
		resultIdx = append(resultIdx, len(results))
		results = append(results, plan.result)
	}
	if opts.Check {
		return results, backups, nil
	}
	// A blocked target makes the whole transaction unsafe: report every
	// planned status to the caller and apply nothing, so all targets keep
	// their pre-sync server set. The blocked result itself is the explicit
	// failure signal (runOnce converts blocked results into a non-zero exit).
	if blocked {
		return results, backups, nil
	}

	// Phase 2: apply the planned changes transactionally. Any write failure
	// restores every plan already applied to its pre-sync snapshot, and a
	// failed restore is reported instead of being swallowed.
	var applied []mcpTargetPlan
	for i := range plans {
		plan := &plans[i]
		backup, applyErr := applyMCPPlan(plan)
		if backup != "" {
			backups = append(backups, backup)
		}
		if errors.Is(applyErr, errMCPPlanBlocked) {
			// The dsh target already restored itself inside applyMCPPlan; only
			// the earlier plans still need rolling back. Surface the blocked
			// status (runOnce turns it into a non-zero exit) instead of a
			// generic transport error.
			if rollbackErr := rollbackMCPPlans(applied); rollbackErr != nil {
				return results, backups, fmt.Errorf("mcp target %s blocked and rollback of earlier targets failed: %w",
					plan.target.Path, rollbackErr)
			}
			results[resultIdx[i]] = plan.result
			return results, backups, nil
		}
		if applyErr != nil {
			// The failing plan may itself have partially taken effect (for
			// example its main file was written but the opencode.jsonc overlay
			// clear failed), so it joins the rollback set alongside the plans
			// applied earlier.
			rollbackSet := append(append([]mcpTargetPlan{}, applied...), *plan)
			rollbackErr := rollbackMCPPlans(rollbackSet)
			if rollbackErr != nil {
				return results, backups, fmt.Errorf("mcp sync failed at %s: %w; rollback also failed: %w",
					plan.target.Path, applyErr, rollbackErr)
			}
			return results, backups, fmt.Errorf("mcp sync failed at %s and all targets were restored: %w",
				plan.target.Path, applyErr)
		}
		if plan.write {
			applied = append(applied, *plan)
		}
	}
	return results, backups, nil
}

func ensureMCPSource(cfg Config, opts Options) ([]mcpServer, *TargetResult, error) {
	if pathExists(cfg.MCPSource) {
		data, err := os.ReadFile(cfg.MCPSource)
		if err != nil {
			return nil, nil, err
		}
		servers, err := parseCanonical(data)
		if err != nil {
			return nil, nil, err
		}
		return servers, nil, nil
	}

	imported, err := importMCPUnion(cfg.MCPTargets)
	if err != nil {
		return nil, nil, err
	}
	data, err := marshalCanonical(imported)
	if err != nil {
		return nil, nil, err
	}
	if _, err := parseCanonical(data); err != nil {
		return nil, nil, fmt.Errorf("validate imported mcp source: %w", err)
	}
	result := TargetResult{Path: cfg.MCPSource, Status: "created", Detail: "canonical mcp source"}
	if opts.Check {
		result.Status = "missing"
		if len(imported) > 0 {
			result.Detail = "would create canonical mcp source from existing target files"
		} else {
			result.Detail = "would create canonical mcp source"
		}
		return imported, &result, nil
	}
	if err := writeFileAtomic(cfg.MCPSource, appendNewline(data), 0o600); err != nil {
		return nil, nil, err
	}
	if len(imported) > 0 {
		result.Detail = "canonical mcp source created from existing target files"
	}
	return imported, &result, nil
}

func importMCPUnion(targets []MCPTarget) ([]mcpServer, error) {
	seen := map[string]mcpServer{}
	seenLower := map[string]string{}
	names := make([]string, 0)
	for _, target := range targets {
		target = resolveMCPTarget(target)
		if target.Detect != "" && !pathExists(target.Detect) {
			continue
		}
		servers, err := loadTargetServers(target)
		if err != nil {
			return nil, fmt.Errorf("import mcp config %s: %w", target.Path, err)
		}
		for _, srv := range servers {
			if err := validateMCPConnection(srv); err != nil {
				return nil, fmt.Errorf("import mcp config %s server %q: %w", target.Path, srv.Name, err)
			}
			if _, ok := seen[srv.Name]; ok {
				continue
			}
			lower := strings.ToLower(srv.Name)
			if _, ok := seenLower[lower]; ok {
				continue
			}
			seen[srv.Name] = srv
			seenLower[lower] = srv.Name
			names = append(names, srv.Name)
		}
	}
	out := make([]mcpServer, 0, len(names))
	for _, name := range names {
		out = append(out, seen[name])
	}
	return out, nil
}

// syncMCPTarget is a single-target compatibility wrapper around the
// plan/apply transaction primitives. The multi-target syncMCP path plans all
// targets before writing; callers that synchronize one target in isolation use
// this wrapper, which still restores the target on write failure.
func syncMCPTarget(target MCPTarget, servers []mcpServer, opts Options, dropped []string) (TargetResult, string, error) {
	plan, err := planMCPTarget(target, servers, opts, dropped)
	if err != nil {
		return TargetResult{Path: resolveMCPTarget(target).Path}, "", err
	}
	if opts.Check || !plan.write {
		return plan.result, "", nil
	}
	backup, err := applyMCPPlan(&plan)
	if errors.Is(err, errMCPPlanBlocked) {
		return plan.result, backup, nil
	}
	if err != nil {
		if rollbackErr := rollbackMCPPlan(plan); rollbackErr != nil {
			return plan.result, backup, fmt.Errorf("%w; rollback also failed: %v", err, rollbackErr)
		}
		return plan.result, backup, err
	}
	return plan.result, backup, nil
}

func isCrushRejected(err error) bool {
	return err != nil && strings.Contains(err.Error(), "crush rejected")
}

func readExistingMCP(path string) ([]byte, os.FileMode, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	if info.IsDir() {
		return nil, 0, fmt.Errorf("mcp target is a directory: %s", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, 0, err
	}
	return data, info.Mode().Perm(), nil
}

func loadTargetServers(target MCPTarget) ([]mcpServer, error) {
	if target.Name == "opencode" {
		return loadOpenCodeServers(filepath.Dir(target.Path))
	}
	if target.Dialect == "dsh" {
		data, _, err := readExistingMCP(target.Path)
		if err != nil {
			return nil, err
		}
		if len(data) == 0 {
			return []mcpServer{}, nil
		}
		// Read only the managed block; custom tags in manual entries do not affect import.
		return extractDshServers(data)
	}
	data, _, err := readExistingMCP(target.Path)
	if err != nil {
		return nil, err
	}
	if len(data) == 0 {
		return []mcpServer{}, nil
	}
	return extractMCPServers(target.Dialect, target.Format, data)
}

func loadOpenCodeServers(dir string) ([]mcpServer, error) {
	jsonPath := filepath.Join(dir, "opencode.json")
	jsoncPath := filepath.Join(dir, "opencode.jsonc")
	merged := map[string]mcpServer{}
	names := make([]string, 0)
	for _, item := range []struct {
		path   string
		format string
	}{
		{jsonPath, "json"},
		{jsoncPath, "jsonc"},
	} {
		data, _, err := readExistingMCP(item.path)
		if err != nil {
			return nil, err
		}
		if len(data) == 0 {
			continue
		}
		servers, err := extractMCPServers("opencode", item.format, data)
		if err != nil {
			return nil, err
		}
		for _, srv := range servers {
			if _, ok := merged[srv.Name]; !ok {
				names = append(names, srv.Name)
			}
			merged[srv.Name] = srv
		}
	}
	out := make([]mcpServer, 0, len(names))
	for _, name := range names {
		out = append(out, merged[name])
	}
	return out, nil
}

func resolveMCPTarget(target MCPTarget) MCPTarget {
	switch target.Name {
	case "claude":
		if dir := os.Getenv("CLAUDE_CONFIG_DIR"); dir != "" {
			target.Path = filepath.Join(dir, ".claude.json")
			target.Detect = dir
		}
	case "kimi-code":
		if dir := os.Getenv("KIMI_CODE_HOME"); dir != "" {
			target.Path = filepath.Join(dir, "mcp.json")
			target.Detect = dir
		}
	case "qoder":
		if dir := os.Getenv("QODER_CONFIG_DIR"); dir != "" {
			target.Path = filepath.Join(dir, "settings.json")
			target.Detect = dir
		}
	case "opencode":
		target = resolveOpenCodeTarget(target)
	case "kilo":
		target = resolveKiloTarget(target)
	case "codebuddy":
		target = resolveCodeBuddyTarget(target)
	case "dsh":
		home := dshHomeDir()
		target.Path = filepath.Join(home, "cordis.patch.yml")
		target.Detect = home
	}
	return target
}

func resolveOpenCodeTarget(target MCPTarget) MCPTarget {
	dir := target.Detect
	if dir == "" {
		dir = filepath.Dir(target.Path)
	}
	jsonPath := filepath.Join(dir, "opencode.json")
	jsoncPath := filepath.Join(dir, "opencode.jsonc")
	switch {
	case pathExists(jsonPath):
		target.Path = jsonPath
		target.Format = "json"
	case pathExists(jsoncPath):
		target.Path = jsoncPath
		target.Format = "jsonc"
	default:
		target.Path = jsonPath
		target.Format = "json"
	}
	return target
}

func resolveKiloTarget(target MCPTarget) MCPTarget {
	dir := target.Detect
	if dir == "" {
		dir = filepath.Dir(target.Path)
	}
	jsoncPath := filepath.Join(dir, "kilo.jsonc")
	jsonPath := filepath.Join(dir, "kilo.json")
	switch {
	case pathExists(jsoncPath):
		target.Path = jsoncPath
		target.Format = "jsonc"
	case pathExists(jsonPath):
		target.Path = jsonPath
		target.Format = "json"
	default:
		target.Path = jsoncPath
		target.Format = "jsonc"
	}
	return target
}

func resolveCodeBuddyTarget(target MCPTarget) MCPTarget {
	home := target.Detect
	if home == "" {
		home = filepath.Dir(target.Path)
	}
	dot := filepath.Join(home, ".mcp.json")
	plain := filepath.Join(home, "mcp.json")
	legacy := filepath.Join(filepath.Dir(home), ".codebuddy.json")
	switch {
	case pathExists(dot):
		target.Path = dot
		target.Mode = "file"
	case pathExists(plain):
		target.Path = plain
		target.Mode = "file"
	case pathExists(legacy):
		target.Path = legacy
		target.Mode = "key"
	default:
		target.Path = dot
		target.Mode = "file"
	}
	return target
}

func openCodeJSONCOverlay(target MCPTarget) (bool, string, error) {
	if target.Name != "opencode" || !strings.HasSuffix(target.Path, "opencode.json") {
		return false, "", nil
	}
	jsoncPath := filepath.Join(filepath.Dir(target.Path), "opencode.jsonc")
	data, _, err := readExistingMCP(jsoncPath)
	if err != nil {
		return false, jsoncPath, err
	}
	if len(data) == 0 {
		return false, jsoncPath, nil
	}
	servers, err := extractMCPServers("opencode", "jsonc", data)
	if err != nil {
		return false, jsoncPath, err
	}
	return len(servers) > 0, jsoncPath, nil
}

func jsonMarshalObject(v any) ([]byte, error) {
	return json.Marshal(v)
}

func appendNewline(data []byte) []byte {
	if len(data) == 0 || data[len(data)-1] != '\n' {
		return append(data, '\n')
	}
	return data
}

// mcpNoticeText contains only rules that change Agent behavior. Generic
// agentsync markers delimit this managed context without an MCP-specific tag.
func mcpNoticeText() string {
	return mcpNoticeBegin + "\n" +
		"Edit MCP servers only in `~/.config/agentsync/mcp.json`; per-tool exclusions go in `sync-policy.json` beside it. " +
		"`agentsync` writes outward to installed tools and never imports servers added through their UI.\n" +
		mcpNoticeEnd
}

func syncMCPNotice(source string, opts Options) (*TargetResult, error) {
	if source == "" || !pathExists(source) {
		return nil, nil
	}
	data, err := os.ReadFile(source)
	if err != nil {
		return nil, err
	}
	next, changed := upsertMCPNotice(string(data))
	if !changed {
		return nil, nil
	}
	result := TargetResult{Path: source, Status: "replaced", Detail: "injected agentsync notice"}
	if opts.Check {
		result.Status = "replaceable"
		result.Detail = "would inject agentsync notice"
		return &result, nil
	}
	info, err := os.Lstat(source)
	if err != nil {
		return nil, err
	}
	if err := writeFileAtomic(source, []byte(next), info.Mode().Perm()); err != nil {
		return nil, err
	}
	return &result, nil
}

func upsertMCPNotice(body string) (string, bool) {
	notice := mcpNoticeText()
	for _, markers := range [][2]string{{mcpNoticeBegin, mcpNoticeEnd}, {legacyMCPBegin, legacyMCPEnd}} {
		begin := strings.Index(body, markers[0])
		end := strings.Index(body, markers[1])
		if begin >= 0 && end > begin {
			end += len(markers[1])
			current := body[begin:end]
			if current == notice {
				return body, false
			}
			return body[:begin] + notice + body[end:], true
		}
	}
	trimmed := strings.TrimRight(body, "\n")
	if trimmed == "" {
		return notice + "\n", true
	}
	return trimmed + "\n\n" + notice + "\n", true
}

var secretIgnoreLines = []string{"mcp.json", "backups/", "merge-drafts/"}

func shouldRefuseEmptyMCP(cfg Config, opts Options, servers []mcpServer) bool {
	if !opts.Watch || len(servers) > 0 {
		return false
	}
	return mcpTargetsHaveServers(cfg.MCPTargets)
}

func mcpTargetsHaveServers(targets []MCPTarget) bool {
	for _, target := range targets {
		target = resolveMCPTarget(target)
		if target.Detect != "" && !pathExists(target.Detect) {
			continue
		}
		servers, err := loadTargetServers(target)
		if err != nil {
			continue
		}
		if len(servers) > 0 {
			return true
		}
	}
	return false
}

func ensureSecretIgnores(root string, opts Options) ([]TargetResult, error) {
	if root == "" {
		return nil, nil
	}
	var results []TargetResult
	if pathExists(filepath.Join(root, ".git")) {
		result, err := ensureIgnoreFile(filepath.Join(root, ".gitignore"), secretIgnoreLines, opts)
		if err != nil {
			return results, err
		}
		if result != nil {
			results = append(results, *result)
		}
	}
	if pathExists(filepath.Join(root, ".stfolder")) {
		result, err := ensureIgnoreFile(filepath.Join(root, ".stignore"), secretIgnoreLines, opts)
		if err != nil {
			return results, err
		}
		if result != nil {
			results = append(results, *result)
		}
	}
	return results, nil
}

func ensureIgnoreFile(path string, lines []string, opts Options) (*TargetResult, error) {
	existing := ""
	if data, err := os.ReadFile(path); err == nil {
		existing = string(data)
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	missing := missingIgnoreLines(existing, lines)
	if len(missing) == 0 {
		return nil, nil
	}
	result := TargetResult{Path: path, Status: "created", Detail: "ignore " + strings.Join(missing, ", ")}
	if opts.Check {
		result.Status = "missing"
		result.Detail = "would ignore " + strings.Join(missing, ", ")
		return &result, nil
	}
	next := existing
	if next != "" && !strings.HasSuffix(next, "\n") {
		next += "\n"
	}
	for _, line := range missing {
		next += line + "\n"
	}
	perm := os.FileMode(0o644)
	if info, err := os.Lstat(path); err == nil {
		perm = info.Mode().Perm()
	}
	if err := writeFileAtomic(path, []byte(next), perm); err != nil {
		return nil, err
	}
	return &result, nil
}

func missingIgnoreLines(content string, lines []string) []string {
	var missing []string
	for _, line := range lines {
		if !ignoreHasEntry(content, line) {
			missing = append(missing, line)
		}
	}
	return missing
}

func gitignoreHasMCP(content string) bool {
	return ignoreHasEntry(content, "mcp.json")
}

func ignoreHasEntry(content, name string) bool {
	wanted := ignoreAliases(name)
	for _, line := range strings.Split(content, "\n") {
		trim := strings.TrimSpace(line)
		if trim == "" || strings.HasPrefix(trim, "#") {
			continue
		}
		for _, alias := range wanted {
			if trim == alias {
				return true
			}
		}
	}
	return false
}

func ignoreAliases(name string) []string {
	switch name {
	case "mcp.json":
		return []string{"mcp.json", "/mcp.json", "./mcp.json"}
	case "backups/":
		return []string{"backups/", "/backups/", "./backups/"}
	case "merge-drafts/":
		return []string{"merge-drafts/", "/merge-drafts/", "./merge-drafts/"}
	default:
		return []string{name}
	}
}
