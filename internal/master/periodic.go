// periodic.go runs background maintenance tasks for the master: periodic state
// backup and registry housekeeping.
//
// Instance lifecycle transitions are owned exclusively by the per-instance
// controllers in lifecycle.go, so the periodic loop must never start or stop
// child processes itself. In particular, an instance in "error" status stays in
// that stable state until the operator explicitly starts it again; there is no
// background auto-restart that could fight with concurrent operations.
package master

import (
	"fmt"
	"time"

	"github.com/NodePassProject/nodepass/internal/common"
)

// StartPeriodicTasks starts the periodic maintenance tasks loop for backups.
//
// Runs indefinitely at an interval defined by common.ReloadInterval. On each
// tick, executes PerformPeriodicBackup (a state-file backup copy) and
// PerformPeriodicCleanup (defensive registry housekeeping). Returns when the
// PeriodicDone channel is closed (signaling master shutdown).
func (m *Master) StartPeriodicTasks() {
	ticker := time.NewTicker(common.ReloadInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.PerformPeriodicBackup()
			m.PerformPeriodicCleanup()
		case <-m.PeriodicDone:
			ticker.Stop()
			return
		}
	}
}

// PerformPeriodicBackup creates a backup of the current master state to disk.
//
// Saves a copy of the instance registry to a backup file (StatePath + ".backup") using
// the same GOB format as the main state file. This provides a recovery point in case
// the primary state file becomes corrupted. Errors are logged but do not prevent
// other periodic tasks from continuing. The backup runs at regular intervals
// (common.ReloadInterval) to ensure recent data can be recovered.
func (m *Master) PerformPeriodicBackup() {
	backupPath := fmt.Sprintf("%s.backup", m.StatePath)

	if err := m.SaveStateToPath(backupPath); err != nil {
		m.Logger.Error("PerformPeriodicBackup: backup state failed: %v", err)
	} else {
		m.Logger.Info("State backup saved: %v", backupPath)
	}
}

// PerformPeriodicCleanup is defensive housekeeping for the instance registry.
//
// With the per-instance controller design each ID maps to exactly one Instance
// and one controller, so duplicates cannot arise through normal operation. This
// routine therefore only verifies that invariant; it never starts or stops
// processes (that would race with the controllers). If a duplicate is somehow
// observed, the extra entry is logged for diagnosis rather than mutated out of
// band, keeping all process ownership inside the lifecycle layer.
func (m *Master) PerformPeriodicCleanup() {
	seen := make(map[string]struct{})
	m.Instances.Range(func(key, value any) bool {
		id := key.(string)
		if id == APIKeyID {
			return true
		}
		if _, ok := seen[id]; ok {
			m.Logger.Warn("PerformPeriodicCleanup: duplicate registry entry detected [%v]", id)
			return true
		}
		seen[id] = struct{}{}
		return true
	})
}
