package agentsync

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMCPTransactionEndToEndThroughRun drives the same Run entry point the CLI
// uses, proving the all-or-nothing guarantee holds through the full stack and
// that the caller receives an explicit failure on write and rollback errors.
func TestMCPTransactionEndToEndThroughRun(t *testing.T) {
	dir := t.TempDir()
	configDir := filepath.Join(dir, "config")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTSYNC_CONFIG_HOME", configDir)

	detectA := filepath.Join(dir, "a")
	detectB := filepath.Join(dir, "b")
	for _, d := range []string{detectA, detectB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	pathA := filepath.Join(detectA, "mcp.json")
	pathB := filepath.Join(detectB, "mcp.json")
	originalA := txnTargetContent("old-a", "old")
	originalB := txnTargetContent("old-b", "old")
	if err := os.WriteFile(pathA, []byte(originalA), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pathB, []byte(originalB), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		Source:    filepath.Join(configDir, "AGENTS.md"),
		MCPSource: filepath.Join(configDir, "mcp.json"),
		MCPTargets: []MCPTarget{
			{Name: "a", Path: pathA, Detect: detectA, Dialect: "cursor", Format: "json", Mode: "file"},
			{Name: "b", Path: pathB, Detect: detectB, Dialect: "cursor", Format: "json", Mode: "file"},
		},
	}
	if err := os.WriteFile(cfg.Source, []byte("rules\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	txnWriteCanonical(t, cfg.MCPSource, "shared", "new-cmd")

	// Happy path through syncMCP (the MCP half of Run).
	_, backups, err := syncMCP(cfg, Options{})
	if err != nil {
		t.Fatalf("first sync failed: %v", err)
	}
	if len(backups) != 2 {
		t.Fatalf("expected 2 backups, got %d", len(backups))
	}
	for _, path := range []string{pathA, pathB} {
		servers, err := parseCanonicalFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if !hasServer(servers, "shared") {
			t.Fatalf("target %s missing shared server", path)
		}
	}

	// Capture both targets' post-first-sync state; the second run rolls back to
	// these snapshots (its own pre-run state), not to the original seed.
	afterFirstA, err := os.ReadFile(pathA)
	if err != nil {
		t.Fatal(err)
	}
	afterFirstB, err := os.ReadFile(pathB)
	if err != nil {
		t.Fatal(err)
	}
	// Change the canonical source so the next run has real replacement work on
	// both targets; otherwise the idempotent ok-path would perform no writes.
	txnWriteCanonical(t, cfg.MCPSource, "shared-v2", "newer-cmd")

	// Failure path: the second target's write fails, and both targets must roll
	// back to their pre-run (post-first-sync) snapshots.
	withFailingWrite(t, pathB, errors.New("disk full"))
	_, _, err = syncMCP(cfg, Options{})
	if err == nil {
		t.Fatal("expected explicit failure result")
	}
	if !strings.Contains(err.Error(), "all targets were restored") {
		t.Fatalf("want restoration message, got: %v", err)
	}
	if got, _ := os.ReadFile(pathA); string(got) != string(afterFirstA) {
		t.Fatalf("pathA was not rolled back to its pre-run snapshot after pathB failed\nwant %s\ngot  %s", afterFirstA, got)
	}
	if got, _ := os.ReadFile(pathB); string(got) != string(afterFirstB) {
		t.Fatalf("pathB was not restored to its pre-run snapshot after its write failed\nwant %s\ngot  %s", afterFirstB, got)
	}
}

// TestMCPTransactionJSONReportShape ensures the report carries per-target
// statuses a caller can inspect, including ok on an unchanged re-sync.
func TestMCPTransactionJSONReportShape(t *testing.T) {
	fx := newTxnFixture(t, 3)
	first, _, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	replaced := 0
	for _, r := range first {
		if r.Status == "replaced" || r.Status == "created" {
			replaced++
		}
	}
	if replaced != 3 {
		t.Fatalf("expected 3 changed targets, got %d: %+v", replaced, first)
	}
	second, _, err := syncMCP(fx.cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	ok := 0
	for _, r := range second {
		if r.Path == fx.cfg.MCPSource || strings.HasSuffix(r.Path, ".gitignore") {
			continue
		}
		if r.Status != "ok" {
			t.Fatalf("re-sync target must be ok, got %+v", r)
		}
		ok++
	}
	if ok != 3 {
		t.Fatalf("expected 3 ok targets, got %d", ok)
	}
	// The report must serialize cleanly for the --json CLI path.
	if _, err := json.Marshal(second); err != nil {
		t.Fatalf("report not JSON-serializable: %v", err)
	}
}
