package agentsync

import "errors"

// SyncMCPForPerf runs the transactional MCP synchronization for the supplied
// configuration and returns the produced target results and backup paths. It
// is the in-process entry point used by cmd/perfcheck so memory growth is
// measured inside one process; ordinary CLI and watch flows use Run.
//
// The run is wrapped in a backup session exactly like runOnce, so all backups
// created by one synchronization share a single stamp instead of allocating a
// stamp directory per target file.
func SyncMCPForPerf(cfg Config) (results []TargetResult, backups []string, err error) {
	if _, beginErr := beginBackupSession(); beginErr != nil {
		return nil, nil, beginErr
	}
	defer func() {
		err = errors.Join(err, endBackupSession())
	}()
	return syncMCP(cfg, Options{})
}
