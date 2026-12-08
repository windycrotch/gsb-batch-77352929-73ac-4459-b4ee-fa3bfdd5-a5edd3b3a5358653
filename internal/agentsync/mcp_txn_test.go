package agentsync

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// txnFixture builds an isolated MCP-only configuration with the given number
// of installed runtime targets, each holding its own pre-sync content.
type txnFixture struct {
	dir      string
	cfg      Config
	paths    []string
	contents map[string]string
}

func newTxnFixture(t *testing.T, targetCount int) *txnFixture {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("AGENTSYNC_CONFIG_HOME", filepath.Join(dir, "config"))
	if err := os.MkdirAll(filepath.Join(dir, "config"), 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Source:     filepath.Join(dir, "AGENTS.md"),
		MCPSource:  filepath.Join(dir, "config", "mcp.json"),
		MCPTargets: []MCPTarget{},
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	fx := &txnFixture{dir: dir, cfg: cfg, contents: map[string]string{}}
	for i := 0; i < targetCount; i++ {
		detect := filepath.Join(dir, "runtime", string(rune('a'+i)))
		if err := os.MkdirAll(detect, 0o755); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(detect, "mcp.json")
		original := txnTargetContent("old-"+string(rune('a'+i)), "old-cmd")
		if err := os.WriteFile(path, []byte(original), 0o644); err != nil {
			t.Fatal(err)
		}
		fx.cfg.MCPTargets = append(fx.cfg.MCPTargets, MCPTarget{
			Name:    "tool-" + string(rune('a'+i)),
			Path:    path,
			Detect:  detect,
			Dialect: "cursor",
			Format:  "json",
			Mode:    "file",
		})
		fx.paths = append(fx.paths, path)
		fx.contents[path] = original
	}
	txnWriteCanonical(t, fx.cfg.MCPSource, "shared", "new-cmd")
	return fx
}

func txnWriteCanonical(t *testing.T, path, serverName, command string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			serverName: map[string]any{"type": "stdio", "command": command},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func txnTargetContent(serverName, command string) string {
	data, _ := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			serverName: map[string]any{"type": "stdio", "command": command},
		},
	})
	return string(append(data, '\n'))
}

func (fx *txnFixture) assertUntouched(t *testing.T) {
	t.Helper()
	for path, want := range fx.contents {
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("target %s disappeared: %v", path, err)
		}
		if string(got) != want {
			t.Fatalf("target %s changed during failed transaction\nwant %s\ngot  %s", path, want, got)
		}
	}
}

func (fx *txnFixture) assertAllContain(t *testing.T, serverName string) {
	t.Helper()
	for _, path := range fx.paths {
		servers, err := parseCanonicalFile(path)
		if err != nil {
			t.Fatalf("target %s unreadable: %v", path, err)
		}
		if !hasServer(servers, serverName) {
			t.Fatalf("target %s missing server %q: %+v", path, serverName, servers)
		}
	}
}

// withFailingWrite installs a write hook that fails only for the given path
// for one invocation, and restores the default hook on cleanup.
func withFailingWrite(t *testing.T, failPath string, failErr error) {
	t.Helper()
	previous := mcpWriteFileHook
	mcpWriteFileHook = func(path string, data []byte, perm os.FileMode) error {
		if path == failPath {
			return failErr
		}
		return writeFileAtomic(path, data, perm)
	}
	t.Cleanup(func() { mcpWriteFileHook = previous })
}

func TestMCPTransactionRollsBackEarlierTargetsOnWriteFailure(t *testing.T) {
	fx := newTxnFixture(t, 4)
	// Fail the third target's write; the first two must be restored, the last
	// one must never be touched.
	failPath := fx.paths[2]
	withFailingWrite(t, failPath, errors.New("simulated disk failure"))

	_, _, err := syncMCP(fx.cfg, Options{})
	if err == nil {
		t.Fatal("expected syncMCP to fail when a target write fails")
	}
	if !strings.Contains(err.Error(), "all targets were restored") {
		t.Fatalf("error should report restoration, got: %v", err)
	}
	if !strings.Contains(err.Error(), failPath) {
		t.Fatalf("error should name the failing target, got: %v", err)
	}
	fx.assertUntouched(t)
}

func TestMCPTransactionFirstTargetFailureWritesNothing(t *testing.T) {
	fx := newTxnFixture(t, 3)
	withFailingWrite(t, fx.paths[0], errors.New("simulated disk failure"))
	if _, _, err := syncMCP(fx.cfg, Options{}); err == nil {
		t.Fatal("expected failure")
	}
	fx.assertUntouched(t)
}

func TestMCPTransactionLastTargetFailureRestoresAllEarlier(t *testing.T) {
	fx := newTxnFixture(t, 4)
	withFailingWrite(t, fx.paths[3], errors.New("simulated disk failure"))
	if _, _, err := syncMCP(fx.cfg, Options{}); err == nil {
		t.Fatal("expected failure")
	}
	fx.assertUntouched(t)
}

func TestMCPTransactionSuccessAppliesEveryTarget(t *testing.T) {
	fx := newTxnFixture(t, 8)
	results, backups, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatalf("syncMCP error = %v", err)
	}
	changed := 0
	for _, r := range results {
		if r.Path == fx.cfg.MCPSource || strings.HasSuffix(r.Path, ".gitignore") {
			continue
		}
		if r.Status != "replaced" && r.Status != "created" && r.Status != "ok" {
			t.Fatalf("unexpected status %q for %s", r.Status, r.Path)
		}
		if r.Status == "replaced" || r.Status == "created" {
			changed++
		}
	}
	if changed != len(fx.paths) {
		t.Fatalf("expected %d changed targets, got %d: %+v", len(fx.paths), changed, results)
	}
	if len(backups) != len(fx.paths) {
		t.Fatalf("expected %d backups, got %d", len(fx.paths), len(backups))
	}
	fx.assertAllContain(t, "shared")
}

func TestMCPTransactionIdempotentNoWritesNoBackups(t *testing.T) {
	fx := newTxnFixture(t, 4)
	if _, _, err := syncMCP(fx.cfg, Options{}); err != nil {
		t.Fatalf("first sync error = %v", err)
	}
	fx.assertAllContain(t, "shared")
	firstMTime := map[string]int64{}
	for _, path := range fx.paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		firstMTime[path] = info.ModTime().UnixNano()
	}
	stampsBefore, _ := listBackupStamps()

	results, backups, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatalf("second sync error = %v", err)
	}
	if len(backups) != 0 {
		t.Fatalf("idempotent sync created backups: %v", backups)
	}
	for _, r := range results {
		if r.Path == fx.cfg.MCPSource || strings.HasSuffix(r.Path, ".gitignore") {
			continue
		}
		if r.Status != "ok" {
			t.Fatalf("unchanged target should report ok, got %+v", r)
		}
	}
	stampsAfter, _ := listBackupStamps()
	if len(stampsAfter) != len(stampsBefore) {
		t.Fatalf("idempotent sync allocated a backup stamp: before=%v after=%v", stampsBefore, stampsAfter)
	}
	for _, path := range fx.paths {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.ModTime().UnixNano() != firstMTime[path] {
			t.Fatalf("target %s was rewritten on an unchanged sync", path)
		}
	}
}

func TestMCPTransactionBlockedTargetAbortsBeforeAnyWrite(t *testing.T) {
	// A crush target whose source contains shell substitution is blocked at
	// plan time. An earlier healthy target must never be written.
	dir := t.TempDir()
	configDir := filepath.Join(dir, "config")
	t.Setenv("AGENTSYNC_CONFIG_HOME", configDir)
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal(err)
	}
	healthyDir := filepath.Join(dir, "cursor")
	crushDir := filepath.Join(dir, "crush")
	for _, d := range []string{healthyDir, crushDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	healthyPath := filepath.Join(healthyDir, "mcp.json")
	crushPath := filepath.Join(crushDir, "crush.json")
	healthyOriginal := txnTargetContent("old", "old-cmd")
	crushOriginal := `{"model":"keep","mcp":{}}` + "\n"
	if err := os.WriteFile(healthyPath, []byte(healthyOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(crushPath, []byte(crushOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Source:    filepath.Join(dir, "AGENTS.md"),
		MCPSource: filepath.Join(dir, "config", "mcp.json"),
		MCPTargets: []MCPTarget{
			{Name: "cursor", Path: healthyPath, Detect: healthyDir, Dialect: "cursor", Format: "json", Mode: "file"},
			{Name: "crush", Path: crushPath, Detect: crushDir, Dialect: "crush", Format: "json", Mode: "key"},
		},
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Both source servers are new to the targets, so the healthy cursor target
	// would be rewritten if planning did not stop at the blocked crush target.
	data, err := json.Marshal(map[string]any{
		"mcpServers": map[string]any{
			"good": map[string]any{"type": "stdio", "command": "good-cmd"},
			"bad":  map[string]any{"type": "stdio", "command": "echo $(whoami)"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.MCPSource, data, 0o600); err != nil {
		t.Fatal(err)
	}
	results, _, err := syncMCP(cfg, Options{})
	if err != nil {
		t.Fatalf("blocked targets are reported in the result set, not as transport errors: %v", err)
	}
	foundBlocked := false
	for _, r := range results {
		if r.Path == crushPath && r.Status == "blocked" {
			foundBlocked = true
		}
	}
	if !foundBlocked {
		t.Fatalf("expected blocked result, got %+v", results)
	}
	// The transaction must abort before applying anything: both files stay
	// byte-identical to their pre-sync content even though the healthy target
	// had a pending "replaced" plan.
	if got, _ := os.ReadFile(healthyPath); string(got) != healthyOriginal {
		t.Fatalf("healthy target was written before the blocked target was detected: %s", got)
	}
	if got, _ := os.ReadFile(crushPath); string(got) != crushOriginal {
		t.Fatalf("blocked target was modified: %s", got)
	}
}

func TestMCPTransactionCheckModePlansWithoutWrites(t *testing.T) {
	fx := newTxnFixture(t, 3)
	before := storageTestSnapshot(t, fx.dir)
	results, backups, err := syncMCP(fx.cfg, Options{Check: true})
	if err != nil {
		t.Fatalf("check sync error = %v", err)
	}
	if len(backups) != 0 {
		t.Fatalf("check mode created backups: %v", backups)
	}
	for _, r := range results {
		if r.Status != "replaceable" && r.Status != "missing" && r.Status != "warning" {
			t.Fatalf("check mode should only preview, got %+v", r)
		}
	}
	assertStorageSnapshot(t, fx.dir, before)
}

func TestMCPTransactionReportsRollbackFailure(t *testing.T) {
	fx := newTxnFixture(t, 3)
	failPath := fx.paths[2]
	rollbackBroken := fx.paths[0]
	// The third target fails its write, triggering rollback. The first target's
	// restore is forced to fail through the restore seam, so the caller must
	// receive both the original failure and an honest "rollback also failed".
	previousWrite := mcpWriteFileHook
	mcpWriteFileHook = func(path string, data []byte, perm os.FileMode) error {
		if path == failPath {
			return errors.New("simulated disk failure")
		}
		return writeFileAtomic(path, data, perm)
	}
	previousRestore := mcpRestoreFileHook
	mcpRestoreFileHook = func(path string, data []byte, perm os.FileMode) error {
		if path == rollbackBroken {
			return errors.New("simulated restore failure")
		}
		return writeFileAtomic(path, data, perm)
	}
	t.Cleanup(func() {
		mcpWriteFileHook = previousWrite
		mcpRestoreFileHook = previousRestore
	})

	_, _, err := syncMCP(fx.cfg, Options{})
	if err == nil {
		t.Fatal("expected failure")
	}
	if !strings.Contains(err.Error(), "rollback also failed") {
		t.Fatalf("rollback failure must be reported honestly, got: %v", err)
	}
	if !strings.Contains(err.Error(), "simulated disk failure") {
		t.Fatalf("original write failure must be preserved, got: %v", err)
	}
	if !strings.Contains(err.Error(), "simulated restore failure") {
		t.Fatalf("restore failure detail must be preserved, got: %v", err)
	}
}

func TestMCPTransactionManualEmptySourceClearsTargets(t *testing.T) {
	fx := newTxnFixture(t, 3)
	if err := os.WriteFile(fx.cfg.MCPSource, []byte(`{"mcpServers":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := syncMCP(fx.cfg, Options{}); err != nil {
		t.Fatalf("manual empty sync error = %v", err)
	}
	for _, path := range fx.paths {
		servers, err := parseCanonicalFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if len(servers) != 0 {
			t.Fatalf("manual sync should clear target %s, got %+v", path, servers)
		}
	}
	// Repeating the empty sync is idempotent: no further writes or backups.
	stampsBefore, _ := listBackupStamps()
	results, backups, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(backups) != 0 {
		t.Fatalf("repeated empty sync created backups: %v", backups)
	}
	for _, r := range results {
		if r.Path != fx.cfg.MCPSource && !strings.HasSuffix(r.Path, ".gitignore") && r.Status != "ok" {
			t.Fatalf("empty target should be ok, got %+v", r)
		}
	}
	stampsAfter, _ := listBackupStamps()
	if len(stampsAfter) != len(stampsBefore) {
		t.Fatal("repeated empty sync allocated a backup stamp")
	}
}

func TestMCPTransactionWatchRejectsEmptySourceAndKeepsTargets(t *testing.T) {
	fx := newTxnFixture(t, 3)
	if err := os.WriteFile(fx.cfg.MCPSource, []byte(`{"mcpServers":{}}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := syncMCP(fx.cfg, Options{Watch: true})
	if err == nil || !strings.Contains(err.Error(), "refusing to apply empty mcp.json") {
		t.Fatalf("watch mode must reject an empty source, got: %v", err)
	}
	fx.assertUntouched(t)
}

func TestMCPTransactionOverlayRollbackRestoresJSONC(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AGENTSYNC_CONFIG_HOME", filepath.Join(dir, "config"))
	detect := filepath.Join(dir, "opencode")
	if err := os.MkdirAll(detect, 0o755); err != nil {
		t.Fatal(err)
	}
	jsonPath := filepath.Join(detect, "opencode.json")
	jsoncPath := filepath.Join(detect, "opencode.jsonc")
	jsonOriginal := `{"$schema":"https://opencode.ai/config.json","mcp":{}}` + "\n"
	jsoncOriginal := `{"// comment":true,"mcp":{"overlay-srv":{"type":"local","command":["x"]}}}` + "\n"
	if err := os.WriteFile(jsonPath, []byte(jsonOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(jsoncPath, []byte(jsoncOriginal), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Source:    filepath.Join(dir, "AGENTS.md"),
		MCPSource: filepath.Join(dir, "config", "mcp.json"),
		MCPTargets: []MCPTarget{{
			Name: "opencode", Path: jsonPath, Detect: detect,
			Dialect: "opencode", Format: "json", Mode: "key",
		}},
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	txnWriteCanonical(t, cfg.MCPSource, "new-srv", "new-cmd")

	// Force the main-file write to fail on its first attempt. The overlay plan
	// is only reached after the main write succeeds, so instead fail the overlay
	// write and check both files return to their snapshots via rollback.
	previous := mcpClearJSONCOverlayHook
	mcpClearJSONCOverlayHook = func(path string) error {
		if path == jsoncPath {
			return errors.New("simulated overlay failure")
		}
		return nil
	}
	t.Cleanup(func() { mcpClearJSONCOverlayHook = previous })

	_, _, err := syncMCP(cfg, Options{})
	if err == nil {
		t.Fatal("expected overlay failure to abort the transaction")
	}
	if got, _ := os.ReadFile(jsonPath); string(got) != jsonOriginal {
		t.Fatalf("main target was not rolled back: %s", got)
	}
	if got, _ := os.ReadFile(jsoncPath); string(got) != jsoncOriginal {
		t.Fatalf("jsonc overlay was not rolled back: %s", got)
	}
}

func TestMCPTransactionAbsentTargetIsCreatedThenRolledBack(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AGENTSYNC_CONFIG_HOME", filepath.Join(dir, "config"))
	firstDir := filepath.Join(dir, "a")
	secondDir := filepath.Join(dir, "b")
	for _, d := range []string{firstDir, secondDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	firstPath := filepath.Join(firstDir, "mcp.json")
	secondPath := filepath.Join(secondDir, "mcp.json")
	cfg := Config{
		Source:    filepath.Join(dir, "AGENTS.md"),
		MCPSource: filepath.Join(dir, "config", "mcp.json"),
		MCPTargets: []MCPTarget{
			{Name: "a", Path: firstPath, Detect: firstDir, Dialect: "cursor", Format: "json", Mode: "file"},
			{Name: "b", Path: secondPath, Detect: secondDir, Dialect: "cursor", Format: "json", Mode: "file"},
		},
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	txnWriteCanonical(t, cfg.MCPSource, "srv", "cmd")
	withFailingWrite(t, secondPath, errors.New("simulated disk failure"))
	if _, _, err := syncMCP(cfg, Options{}); err == nil {
		t.Fatal("expected failure")
	}
	if pathExists(firstPath) {
		t.Fatalf("created target should be removed by rollback: %s", firstPath)
	}
	if pathExists(secondPath) {
		t.Fatalf("failed target should not exist: %s", secondPath)
	}
}

func TestMCPTransactionSkippedRuntimeTakesNoPart(t *testing.T) {
	fx := newTxnFixture(t, 2)
	missing := filepath.Join(fx.dir, "runtime", "missing")
	fx.cfg.MCPTargets = append(fx.cfg.MCPTargets, MCPTarget{
		Name: "gone", Path: filepath.Join(missing, "mcp.json"), Detect: missing,
		Dialect: "cursor", Format: "json", Mode: "file",
	})
	results, _, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	foundSkipped := false
	for _, r := range results {
		if r.Status == "skipped" {
			foundSkipped = true
		}
	}
	if !foundSkipped {
		t.Fatalf("absent runtime should be skipped: %+v", results)
	}
	if pathExists(missing) {
		t.Fatal("skipped runtime directory was created")
	}
}

func TestMCPTransactionRestoresFileModeOnRollback(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits are not enforced on Windows")
	}
	fx := newTxnFixture(t, 2)
	target := fx.paths[0]
	if err := os.Chmod(target, 0o600); err != nil {
		t.Fatal(err)
	}
	fx.contents[target] = txnTargetContent("old-a", "old-cmd")
	withFailingWrite(t, fx.paths[1], errors.New("simulated disk failure"))
	if _, _, err := syncMCP(fx.cfg, Options{}); err == nil {
		t.Fatal("expected failure")
	}
	info, err := os.Stat(target)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("rollback changed file mode: got %o want 0600", info.Mode().Perm())
	}
}

// TestMCPTransactionDshSelfCheckBlockRollsBackEarlierTargets forces the dsh
// post-write self-check to fail after an earlier healthy target was already
// written. The dsh target must report blocked and the earlier target must be
// restored to its pre-sync snapshot.
func TestMCPTransactionDshSelfCheckBlockRollsBackEarlierTargets(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("AGENTSYNC_CONFIG_HOME", filepath.Join(dir, "config"))

	healthyDir := filepath.Join(dir, "cursor")
	if err := os.MkdirAll(healthyDir, 0o755); err != nil {
		t.Fatal(err)
	}
	healthyPath := filepath.Join(healthyDir, "mcp.json")
	healthyOriginal := txnTargetContent("old", "old-cmd")
	if err := os.WriteFile(healthyPath, []byte(healthyOriginal), 0o644); err != nil {
		t.Fatal(err)
	}

	dshHome := setupDshHome(t, true)
	dshTarget := MCPTarget{
		Name: "dsh", Path: dshPatchPath(), Detect: dshHome,
		Dialect: "dsh", Format: "yaml", Mode: "patch",
	}
	cfg := Config{
		Source:    filepath.Join(dir, "AGENTS.md"),
		MCPSource: filepath.Join(dir, "config", "mcp.json"),
		MCPTargets: []MCPTarget{
			{Name: "cursor", Path: healthyPath, Detect: healthyDir, Dialect: "cursor", Format: "json", Mode: "file"},
			dshTarget,
		},
	}
	if err := os.MkdirAll(filepath.Dir(cfg.MCPSource), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Valid dsh server names so planning succeeds; the failure is injected only
	// at the post-write self-check.
	txnWriteCanonical(t, cfg.MCPSource, "web", "new-cmd")

	previous := dshValidatePatchFunc
	dshValidatePatchFunc = func() (string, bool) { return "", false }
	t.Cleanup(func() { dshValidatePatchFunc = previous })

	results, _, err := syncMCP(cfg, Options{})
	if err != nil {
		t.Fatalf("a post-write block is reported via blocked status, not a transport error: %v", err)
	}
	foundBlocked := false
	for _, r := range results {
		if r.Status == "blocked" && strings.Contains(r.Detail, "dsh self-check") {
			foundBlocked = true
		}
	}
	if !foundBlocked {
		t.Fatalf("expected dsh blocked result, got %+v", results)
	}
	// The earlier healthy target must have been rolled back after the dsh block.
	if got, _ := os.ReadFile(healthyPath); string(got) != healthyOriginal {
		t.Fatalf("earlier target not rolled back after dsh self-check failure: %s", got)
	}
}
