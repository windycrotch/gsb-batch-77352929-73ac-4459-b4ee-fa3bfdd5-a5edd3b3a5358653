package main

import (
	"github.com/x0c/agentsync/internal/agentsync"
)

// runSync translates the synthetic sample into a library Config and runs one
// MCP synchronization in-process. Running in the same process is what makes
// the resident-memory growth measurement meaningful: a subprocess harness
// could not observe retained heap between iterations.
func runSync(paths samplePaths) ([]string, error) {
	cfg := agentsync.Config{
		Source:    paths.configDir + "/AGENTS.md",
		MCPSource: paths.source,
	}
	for i, path := range paths.targets {
		spec := targetSpecs[i]
		cfg.MCPTargets = append(cfg.MCPTargets, agentsync.MCPTarget{
			Name:    spec.name,
			Path:    path,
			Detect:  paths.targetDirs[i],
			Dialect: spec.dialect,
			Format:  spec.format,
			Mode:    spec.mode,
		})
	}
	_, backups, err := agentsync.SyncMCPForPerf(cfg)
	return backups, err
}
