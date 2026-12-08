// state.go handles persistence of master state: saving and loading the instance
// registry to/from disk using GOB serialization for crash recovery.
//
// Persistence is built from detached InstanceSnapshot values so encoding never
// races with concurrent in-memory mutations. On load, the desired (last
// persisted) status is restored verbatim: instances that were running when the
// master stopped are started again, and instances the operator stopped remain
// stopped after the master comes back.
package master

import (
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func init() {
	// Preserve wire compatibility with state files written by earlier
	// versions, which encoded the concrete Instance type. InstanceSnapshot
	// carries the identical exported field set, so registering it under the
	// old gob name lets both old streams decode into snapshots and new
	// streams remain readable by older field-aware decoders.
	gob.RegisterName("github.com/NodePassProject/nodepass/internal/master.Instance", InstanceSnapshot{})
	gob.RegisterName("github.com/NodePassProject/nodepass/internal/master.Meta", Meta{})
	gob.RegisterName("github.com/NodePassProject/nodepass/internal/master.Peer", Peer{})
}

// SaveState saves the current master state to disk using GOB serialization.
//
// Delegates to SaveStateToPath using the master's configured state file path.
// This is a convenience wrapper that centralizes state file management.
func (m *Master) SaveState() error {
	return m.SaveStateToPath(m.StatePath)
}

// snapshotRegistry returns a detached, lock-free copy of every instance in
// the registry. The API key entry is included.
func (m *Master) snapshotRegistry() map[string]*InstanceSnapshot {
	persistentData := make(map[string]*InstanceSnapshot)
	m.Instances.Range(func(key, value any) bool {
		instance := value.(*Instance)
		persistentData[key.(string)] = instance.Snapshot()
		return true
	})
	return persistentData
}

// SaveStateToPath saves the master state to a specific file path with atomic write semantics.
// It uses a temporary file to ensure data integrity during the save operation.
//
// Extracts all instances from the sync.Map and encodes detached snapshots using
// GOB format. If the instance map is empty, removes the state file (if it exists).
// Otherwise, creates the directory structure if needed, writes to a temporary
// file first, then atomically renames it to the target path. This prevents
// corruption if the process crashes during write. The StateMu mutex ensures
// exclusive access during the save operation.
//
// Parameters:
//   - filePath: Full path where the state file should be saved
//
// Returns an error if any step of the save process fails.
func (m *Master) SaveStateToPath(filePath string) error {
	m.StateMu.Lock()
	defer m.StateMu.Unlock()

	persistentData := m.snapshotRegistry()

	if len(persistentData) == 0 {
		if _, err := os.Stat(filePath); err == nil {
			return os.Remove(filePath)
		}
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		return fmt.Errorf("SaveStateToPath: mkdirAll failed: %w", err)
	}

	tempFile, err := os.CreateTemp(filepath.Dir(filePath), "np-*.tmp")
	if err != nil {
		return fmt.Errorf("SaveStateToPath: createTemp failed: %w", err)
	}
	tempPath := tempFile.Name()

	removeTemp := func() {
		if _, err := os.Stat(tempPath); err == nil {
			os.Remove(tempPath)
		}
	}

	encoder := gob.NewEncoder(tempFile)
	if err := encoder.Encode(persistentData); err != nil {
		tempFile.Close()
		removeTemp()
		return fmt.Errorf("SaveStateToPath: encode failed: %w", err)
	}

	if err := tempFile.Close(); err != nil {
		removeTemp()
		return fmt.Errorf("SaveStateToPath: close temp file failed: %w", err)
	}

	if err := os.Rename(tempPath, filePath); err != nil {
		removeTemp()
		return fmt.Errorf("SaveStateToPath: rename temp file failed: %w", err)
	}

	return nil
}

// SaveStateSnapshot writes an externally prepared snapshot map (used during
// shutdown to persist pre-shutdown desired states).
func (m *Master) SaveStateSnapshot(filePath string, data map[string]*InstanceSnapshot) error {
	m.StateMu.Lock()
	defer m.StateMu.Unlock()

	if len(data) == 0 {
		if _, err := os.Stat(filePath); err == nil {
			return os.Remove(filePath)
		}
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		return fmt.Errorf("SaveStateSnapshot: mkdirAll failed: %w", err)
	}

	tempFile, err := os.CreateTemp(filepath.Dir(filePath), "np-*.tmp")
	if err != nil {
		return fmt.Errorf("SaveStateSnapshot: createTemp failed: %w", err)
	}
	tempPath := tempFile.Name()
	removeTemp := func() {
		if _, err := os.Stat(tempPath); err == nil {
			os.Remove(tempPath)
		}
	}

	encoder := gob.NewEncoder(tempFile)
	if err := encoder.Encode(data); err != nil {
		tempFile.Close()
		removeTemp()
		return fmt.Errorf("SaveStateSnapshot: encode failed: %w", err)
	}
	if err := tempFile.Close(); err != nil {
		removeTemp()
		return fmt.Errorf("SaveStateSnapshot: close temp file failed: %w", err)
	}
	if err := os.Rename(tempPath, filePath); err != nil {
		removeTemp()
		return fmt.Errorf("SaveStateSnapshot: rename temp file failed: %w", err)
	}
	return nil
}

// LoadState loads the master state from disk, initializes instance runtime
// fields, and restores the desired lifecycle state.
//
// First cleans up any leftover temporary files (*.tmp) from previous failed
// saves. If the state file does not exist, returns silently (no instances to
// restore). Otherwise, opens the state file and decodes instance snapshots
// using GOB format. Each snapshot is turned into a fresh Instance with all
// runtime (non-persisted) fields initialized and a per-instance controller
// registered. Instances whose persisted status is "running" are re-submitted
// as start operations so they converge back to the pre-shutdown desired
// state; "stopped"/"error" instances stay put and can be started manually.
// A brief delay between auto-starts mirrors the original behavior.
func (m *Master) LoadState() {
	if tmpFiles, _ := filepath.Glob(filepath.Join(filepath.Dir(m.StatePath), "np-*.tmp")); tmpFiles != nil {
		for _, f := range tmpFiles {
			os.Remove(f)
		}
	}

	if _, err := os.Stat(m.StatePath); os.IsNotExist(err) {
		return
	}

	file, err := os.Open(m.StatePath)
	if err != nil {
		m.Logger.Error("LoadState: open file failed: %v", err)
		return
	}
	defer file.Close()

	var persistentData map[string]*InstanceSnapshot
	decoder := gob.NewDecoder(file)
	if err := decoder.Decode(&persistentData); err != nil {
		m.Logger.Error("LoadState: decode file failed: %v", err)
		return
	}

	// First pass: publish every instance with clean runtime state and a
	// controller, so no API request can observe an uninitialized instance.
	var toStart []*Instance
	for id, snap := range persistentData {
		instance := &Instance{ID: snap.ID}
		instance.initRuntime()
		instance.applySnapshot(snap)
		if instance.Meta.Tags == nil {
			instance.Meta.Tags = make(map[string]string)
		}
		if instance.Config == "" && instance.ID != APIKeyID {
			instance.Config = m.GenerateConfigURL(instance)
		}

		m.Instances.Store(id, instance)
		if id != APIKeyID {
			m.ensureController(instance)
		}

		if id != APIKeyID && snap.Status == "running" {
			toStart = append(toStart, instance)
		}
	}

	// Second pass: restore desired running state through the serialized
	// worker path (no duplicate processes, same convergence guarantees as
	// operator-driven starts).
	for _, instance := range toStart {
		m.Logger.Info("Auto-starting instance: %v [%v]", instance.URL, instance.ID)
		if err := m.submit(instance, opStart, false); err != nil {
			m.Logger.Error("LoadState: auto-start failed: %v [%v]", err, instance.ID)
		}
		time.Sleep(BaseDuration)
	}

	m.Logger.Info("Loaded %v instances from %v", len(persistentData), m.StatePath)
}
