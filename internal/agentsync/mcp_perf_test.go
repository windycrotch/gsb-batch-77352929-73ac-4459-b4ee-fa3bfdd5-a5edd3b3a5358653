package agentsync

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// buildPerfSample creates the performance-budget fixture described in the
// synchronization requirements: 8 installed tool targets whose configs use
// distinct dialects/formats, plus a canonical source holding 40 MCP servers.
// Everything lives under one disposable root; no real installed tool or user
// configuration directory is ever touched.
func buildPerfSample(tb testing.TB) (Config, string) {
	tb.Helper()
	dir := tb.TempDir()
	configDir := filepath.Join(dir, "agentsync")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		tb.Fatal(err)
	}
	tb.Setenv("AGENTSYNC_CONFIG_HOME", configDir)

	source := filepath.Join(configDir, "mcp.json")
	servers := map[string]any{}
	for i := 0; i < 40; i++ {
		name := fmt.Sprintf("server-%02d", i)
		if i%4 == 0 {
			servers[name] = map[string]any{
				"type":    "http",
				"url":     fmt.Sprintf("https://example.com/%d/mcp", i),
				"headers": map[string]string{"Authorization": "Bearer token-" + name},
			}
			continue
		}
		entry := map[string]any{
			"type":    "stdio",
			"command": "npx",
			"args":    []string{"-y", "package-" + name},
		}
		if i%3 == 0 {
			entry["env"] = map[string]string{"LOG_LEVEL": "info", "TOKEN": "secret-" + name}
		}
		if i%5 == 0 {
			entry["cwd"] = filepath.Join(dir, "work", name)
		}
		servers[name] = entry
	}
	raw, err := json.MarshalIndent(map[string]any{"mcpServers": servers}, "", "  ")
	if err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(source, append(raw, '\n'), 0o600); err != nil {
		tb.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "AGENTS.md"), []byte("# Canonical\n"), 0o644); err != nil {
		tb.Fatal(err)
	}

	// Eight dialect-diverse targets, each gated on its own detect directory so
	// the sample behaves like eight independently installed runtimes.
	specs := []struct {
		name, dialect, format, mode, file string
	}{
		{"tool-a", "cursor", "json", "file", "mcp.json"},
		{"tool-b", "claude", "json", "key", ".claude.json"},
		{"tool-c", "opencode", "json", "key", "opencode.json"},
		{"tool-d", "gemini", "json", "key", "settings.json"},
		{"tool-e", "windsurf", "json", "file", "mcp_config.json"},
		{"tool-f", "zed", "json", "key", "settings.json"},
		{"tool-g", "crush", "json", "key", "crush.json"},
		{"tool-h", "goose", "yaml", "key", "config.yaml"},
	}
	cfg := Config{
		Source:    filepath.Join(configDir, "AGENTS.md"),
		MCPSource: source,
	}
	for _, spec := range specs {
		detect := filepath.Join(dir, "runtimes", spec.name)
		if err := os.MkdirAll(detect, 0o755); err != nil {
			tb.Fatal(err)
		}
		path := filepath.Join(detect, spec.file)
		// Seed each target with a distinct stale server so the first sync has
		// real replacement work on all eight targets.
		seed := map[string]any{
			"mcpServers": map[string]any{
				"stale-" + spec.name: map[string]any{"type": "stdio", "command": "stale-cmd"},
			},
		}
		seedRaw, err := json.Marshal(seed)
		if err != nil {
			tb.Fatal(err)
		}
		if err := os.WriteFile(path, append(seedRaw, '\n'), 0o644); err != nil {
			tb.Fatal(err)
		}
		cfg.MCPTargets = append(cfg.MCPTargets, MCPTarget{
			Name: spec.name, Path: path, Detect: detect,
			Dialect: spec.dialect, Format: spec.format, Mode: spec.mode,
		})
	}
	return cfg, dir
}

// BenchmarkMCPTransactionColdSync measures a full synchronization over the
// 8-target / 40-server sample. The budget is P95 <= 300ms. Fixture
// construction is excluded from the timed region: each iteration only resets
// the eight target files to a stale seed (the same cheap write a real
// out-of-band runtime edit would produce) and then synchronizes.
func BenchmarkMCPTransactionColdSync(b *testing.B) {
	cfg, _ := buildPerfSample(b)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		for i, target := range cfg.MCPTargets {
			seed, err := json.Marshal(map[string]any{
				"mcpServers": map[string]any{
					"stale": map[string]any{"type": "stdio", "command": fmt.Sprintf("stale-%d", i)},
				},
			})
			if err != nil {
				b.Fatal(err)
			}
			if err := os.WriteFile(target.Path, append(seed, '\n'), 0o644); err != nil {
				b.Fatal(err)
			}
		}
		// Mirror runOnce: each synchronization owns one backup session.
		if _, err := beginBackupSession(); err != nil {
			b.Fatal(err)
		}
		if _, _, err := syncMCP(cfg, Options{}); err != nil {
			_ = endBackupSession()
			b.Fatal(err)
		}
		if err := endBackupSession(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkMCPTransactionNoopRepeat measures the unchanged re-sync path: no
// file writes and no backups should happen. Budget: P95 <= 120ms.
func BenchmarkMCPTransactionNoopRepeat(b *testing.B) {
	cfg, _ := buildPerfSample(b)
	if _, _, err := syncMCP(cfg, Options{}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		results, backups, err := syncMCP(cfg, Options{})
		if err != nil {
			b.Fatal(err)
		}
		if len(backups) != 0 {
			b.Fatalf("noop sync created backups: %v", backups)
		}
		for _, r := range results {
			if r.Status == "replaced" || r.Status == "created" {
				b.Fatalf("noop sync rewrote a target: %+v", r)
			}
		}
	}
}

// TestPerfSampleShape guards the fixture itself: eight installed targets and
// a forty-server canonical source.
func TestPerfSampleShape(t *testing.T) {
	cfg, _ := buildPerfSample(t)
	if len(cfg.MCPTargets) != 8 {
		t.Fatalf("want 8 targets, got %d", len(cfg.MCPTargets))
	}
	servers, err := parseCanonicalFile(cfg.MCPSource)
	if err != nil {
		t.Fatal(err)
	}
	if len(servers) != 40 {
		t.Fatalf("want 40 servers, got %d", len(servers))
	}
}
