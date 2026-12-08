package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// convergenceSettings builds a valid runtime configuration with a unique
// marker in the default upstream host so a test can tell which save won.
func convergenceSettings(marker string, global, perIP int) runtimeSettings {
	s := validRuntimeSettings()
	s.DefaultUpstream = "https://" + marker + ".example.com"
	s.AllowedUpstreams = ""
	s.MaxConcurrentRequests = global
	s.MaxConcurrentPerIP = perIP
	return s
}

func runtimePercentile(xs []time.Duration, p float64) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), xs...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func runtimeDurationMax(xs []time.Duration) time.Duration {
	var max time.Duration
	for _, x := range xs {
		if x > max {
			max = x
		}
	}
	return max
}

func runtimeDurationAvg(xs []time.Duration) time.Duration {
	if len(xs) == 0 {
		return 0
	}
	var sum time.Duration
	for _, x := range xs {
		sum += x
	}
	return sum / time.Duration(len(xs))
}

// TestRuntimeConfigSaveConvergesPanelDiskAndRestart verifies A1: after a
// successful save the panel view, the durable file and a fresh startup load
// all describe exactly the same canonical configuration, and the hot-apply
// callback receives the normalized Config.
func TestRuntimeConfigSaveConvergesPanelDiskAndRestart(t *testing.T) {
	dir := t.TempDir()
	base := testConfig()
	base.MaxConcurrent = 256
	base.MaxConcurrentPerIP = 64
	base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")

	var appliedMu sync.Mutex
	var applied []Config
	manager := newRuntimeConfigManager(base)
	manager.onApply = func(next Config) {
		appliedMu.Lock()
		applied = append(applied, next)
		appliedMu.Unlock()
	}

	first := convergenceSettings("marker-one", 300, 50)
	view1, err := manager.Save(first)
	if err != nil {
		t.Fatalf("first save: %v", err)
	}
	if view1.Revision != 1 {
		t.Fatalf("revision after first save=%d, want 1", view1.Revision)
	}
	if view1.DefaultUpstream != "https://marker-one.example.com" || view1.MaxConcurrentRequests != 300 || view1.MaxConcurrentPerIP != 50 {
		t.Fatalf("unexpected first view: %+v", view1.runtimeSettings)
	}

	// Panel read through the same View the HTTP handler uses.
	panel := manager.View(false)
	if !reflect.DeepEqual(panel.runtimeSettings, view1.runtimeSettings) {
		t.Fatalf("panel view differs from save response:\npanel=%+v\nview =%+v", panel.runtimeSettings, view1.runtimeSettings)
	}
	if panel.Revision != 1 {
		t.Fatalf("panel revision=%d, want 1", panel.Revision)
	}

	// Disk primary contains exactly the canonical saved settings.
	disk, err := readRuntimeSettings(base.RuntimeConfigPath)
	if err != nil {
		t.Fatalf("read primary: %v", err)
	}
	if !reflect.DeepEqual(disk, view1.runtimeSettings) {
		t.Fatalf("disk config differs from committed view:\ndisk=%+v\nview=%+v", disk, view1.runtimeSettings)
	}

	// Hot-apply callback ran with the normalized Config.
	appliedMu.Lock()
	if len(applied) != 1 {
		appliedMu.Unlock()
		t.Fatalf("onApply calls=%d, want 1", len(applied))
	}
	got := applied[0]
	appliedMu.Unlock()
	if got.MaxConcurrent != 300 || got.MaxConcurrentPerIP != 50 || got.DefaultUpstream == nil || got.DefaultUpstream.String() != "https://marker-one.example.com" {
		t.Fatalf("onApply config not applied: concurrency=%d/%d upstream=%v", got.MaxConcurrent, got.MaxConcurrentPerIP, got.DefaultUpstream)
	}

	// Simulate restart: LoadConfig's fallback loader rebuilds the Config and
	// a new manager (as NewChecked would receive it) publishes the same values.
	reloaded := loadRuntimeConfigWithFallback(base)
	if reloaded.MaxConcurrent != 300 || reloaded.MaxConcurrentPerIP != 50 {
		t.Fatalf("restart config concurrency=%d/%d, want 300/50", reloaded.MaxConcurrent, reloaded.MaxConcurrentPerIP)
	}
	restarted := newRuntimeConfigManager(reloaded)
	restartView := restarted.View(false)
	if restartView.DefaultUpstream != view1.DefaultUpstream ||
		restartView.MaxConcurrentRequests != view1.MaxConcurrentRequests ||
		restartView.MaxConcurrentPerIP != view1.MaxConcurrentPerIP ||
		restartView.DNSCacheTTLSeconds != view1.DNSCacheTTLSeconds {
		t.Fatalf("restarted panel=%+v does not match saved view=%+v", restartView.runtimeSettings, view1.runtimeSettings)
	}

	// A second save advances the chain and the revision.
	second := convergenceSettings("marker-two", 400, 50)
	view2, err := manager.Save(second)
	if err != nil {
		t.Fatalf("second save: %v", err)
	}
	if view2.Revision != 2 {
		t.Fatalf("revision after second save=%d, want 2", view2.Revision)
	}
	panel2 := manager.View(false)
	if panel2.DefaultUpstream != "https://marker-two.example.com" || panel2.Revision != 2 {
		t.Fatalf("panel after second save=%+v rev=%d", panel2.runtimeSettings, panel2.Revision)
	}
	disk2, err := readRuntimeSettings(base.RuntimeConfigPath)
	if err != nil {
		t.Fatalf("read primary after second save: %v", err)
	}
	if disk2.DefaultUpstream != "https://marker-two.example.com" {
		t.Fatalf("disk after second save marker=%q", disk2.DefaultUpstream)
	}
	// The backup must be the previous committed configuration (marker-one).
	backup, err := readRuntimeSettings(base.RuntimeConfigPath + ".backup")
	if err != nil {
		t.Fatalf("read backup: %v", err)
	}
	if backup.DefaultUpstream != "https://marker-one.example.com" || backup.MaxConcurrentRequests != 300 {
		t.Fatalf("backup=%+v, want previous marker-one/300", backup)
	}
}

// TestRuntimeConfigSaveFailurePreservesState verifies A2: invalid input and
// injected persistence failures leave memory, primary and backup at the
// pre-save state (no half-new/half-old).
func TestRuntimeConfigSaveFailurePreservesState(t *testing.T) {
	t.Run("validation rejected before mutation", func(t *testing.T) {
		dir := t.TempDir()
		base := testConfig()
		base.MaxConcurrent = 256
		base.MaxConcurrentPerIP = 64
		base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
		manager := newRuntimeConfigManager(base)
		good := convergenceSettings("good-one", 256, 64)
		if _, err := manager.Save(good); err != nil {
			t.Fatal(err)
		}
		primaryBefore, _ := os.ReadFile(base.RuntimeConfigPath)
		backupBefore, _ := os.ReadFile(base.RuntimeConfigPath + ".backup")
		viewBefore := manager.View(false)

		invalid := good
		invalid.MaxConcurrentPerIP = invalid.MaxConcurrentRequests + 1
		_, err := manager.Save(invalid)
		if err == nil {
			t.Fatal("expected validation error")
		}
		var saveErr *runtimeConfigSaveError
		if !errors.As(err, &saveErr) || !saveErr.IsValidation() {
			t.Fatalf("expected typed validation error, got %T %v", err, err)
		}
		if got := manager.View(false); !reflect.DeepEqual(got.runtimeSettings, viewBefore.runtimeSettings) || got.Revision != viewBefore.Revision {
			t.Fatalf("memory changed after rejected save: before rev=%d after rev=%d", viewBefore.Revision, got.Revision)
		}
		primaryAfter, _ := os.ReadFile(base.RuntimeConfigPath)
		backupAfter, _ := os.ReadFile(base.RuntimeConfigPath + ".backup")
		if string(primaryAfter) != string(primaryBefore) || string(backupAfter) != string(backupBefore) {
			t.Fatal("files changed after rejected validation save")
		}
	})

	t.Run("backup write failure leaves primary and memory untouched", func(t *testing.T) {
		dir := t.TempDir()
		base := testConfig()
		base.MaxConcurrent = 256
		base.MaxConcurrentPerIP = 64
		base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
		manager := newRuntimeConfigManager(base)
		good := convergenceSettings("good-backup-step", 256, 64)
		viewGood, err := manager.Save(good)
		if err != nil {
			t.Fatal(err)
		}
		primaryBefore, err := os.ReadFile(base.RuntimeConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		// Replace the backup file with a directory so the atomic backup rename
		// cannot succeed.
		backupPath := base.RuntimeConfigPath + ".backup"
		if err := os.Remove(backupPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(backupPath, 0o700); err != nil {
			t.Fatal(err)
		}

		next := convergenceSettings("should-not-commit", 200, 40)
		_, err = manager.Save(next)
		if err == nil {
			t.Fatal("expected backup persistence failure")
		}
		var saveErr *runtimeConfigSaveError
		if !errors.As(err, &saveErr) || saveErr.IsValidation() {
			t.Fatalf("expected non-validation persistence error, got %v", err)
		}
		panel := manager.View(false)
		if panel.Revision != viewGood.Revision || panel.DefaultUpstream != good.DefaultUpstream {
			t.Fatalf("memory mutated by failed save: rev=%d marker=%q", panel.Revision, panel.DefaultUpstream)
		}
		primaryAfter, err := os.ReadFile(base.RuntimeConfigPath)
		if err != nil {
			t.Fatal(err)
		}
		if string(primaryAfter) != string(primaryBefore) {
			t.Fatal("primary file changed despite backup failure")
		}
	})

	t.Run("primary write failure keeps previous config recoverable", func(t *testing.T) {
		dir := t.TempDir()
		base := testConfig()
		base.MaxConcurrent = 256
		base.MaxConcurrentPerIP = 64
		base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
		manager := newRuntimeConfigManager(base)
		first := convergenceSettings("known-good", 300, 50)
		if _, err := manager.Save(first); err != nil {
			t.Fatal(err)
		}
		// Corrupt the primary path into a directory so the final atomic rename
		// for the new configuration fails after the backup refresh.
		primaryPath := base.RuntimeConfigPath
		if err := os.Remove(primaryPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(primaryPath, 0o700); err != nil {
			t.Fatal(err)
		}
		second := convergenceSettings("lost-update", 400, 50)
		if _, err := manager.Save(second); err == nil {
			t.Fatal("expected primary persistence failure")
		}
		if panel := manager.View(false); panel.DefaultUpstream != first.DefaultUpstream || panel.MaxConcurrentRequests != 300 {
			t.Fatalf("memory not rolled back to previous: %+v", panel.runtimeSettings)
		}
		// The refreshed backup must contain the previous committed config, and
		// startup fallback must recover it without manual intervention.
		backupSettings, err := readRuntimeSettings(primaryPath + ".backup")
		if err != nil {
			t.Fatalf("backup unreadable after failed primary write: %v", err)
		}
		if backupSettings.DefaultUpstream != first.DefaultUpstream || backupSettings.MaxConcurrentRequests != 300 {
			t.Fatalf("backup content=%+v, want known-good/300", backupSettings)
		}
		recovered := loadRuntimeConfigWithFallback(base)
		if recovered.MaxConcurrent != 300 || recovered.MaxConcurrentPerIP != 50 {
			t.Fatalf("fallback after failed save recovered %d/%d, want 300/50", recovered.MaxConcurrent, recovered.MaxConcurrentPerIP)
		}
	})
}

// TestRuntimeConfigConcurrentSavesConverge verifies A3 at the manager level
// under the race detector: every response echoes its own save, no save fails,
// and after the storm panel == disk == restart recovery for the single
// last-serialized winner.
func TestRuntimeConfigConcurrentSavesConverge(t *testing.T) {
	dir := t.TempDir()
	base := testConfig()
	base.MaxConcurrent = 256
	base.MaxConcurrentPerIP = 64
	base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
	manager := newRuntimeConfigManager(base)

	const workers, perWorker = 8, 10
	start := make(chan struct{})
	var wg sync.WaitGroup
	var failures atomic.Int64
	var echoMismatches atomic.Int64
	submitted := make(chan runtimeSettings, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for j := 0; j < perWorker; j++ {
				marker := fmt.Sprintf("w%02d-j%03d", worker, j)
				settings := convergenceSettings(marker, 64+(j%128), 32)
				submitted <- settings
				view, err := manager.Save(settings)
				if err != nil {
					failures.Add(1)
					t.Errorf("concurrent save %s failed: %v", marker, err)
					continue
				}
				if view.DefaultUpstream != settings.DefaultUpstream {
					echoMismatches.Add(1)
					t.Errorf("response for %s echoed %q", marker, view.DefaultUpstream)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()
	close(submitted)
	if failures.Load() != 0 || echoMismatches.Load() != 0 {
		t.Fatalf("failures=%d echoMismatches=%d", failures.Load(), echoMismatches.Load())
	}
	if got := manager.Revision(); got != uint64(workers*perWorker) {
		t.Fatalf("revision=%d, want %d (all successful saves serialized)", got, workers*perWorker)
	}

	panel := manager.View(false)
	markers := map[string]bool{}
	for s := range submitted {
		markers[strings.TrimPrefix(strings.TrimSuffix(s.DefaultUpstream, ".example.com"), "https://")] = true
	}
	winnerMarker := strings.TrimPrefix(strings.TrimSuffix(panel.DefaultUpstream, ".example.com"), "https://")
	if !markers[winnerMarker] {
		t.Fatalf("final panel marker %q is not any submitted save", panel.DefaultUpstream)
	}

	disk, err := readRuntimeSettings(base.RuntimeConfigPath)
	if err != nil {
		t.Fatalf("primary file corrupted after concurrent saves: %v", err)
	}
	if disk.DefaultUpstream != panel.DefaultUpstream ||
		disk.MaxConcurrentRequests != panel.MaxConcurrentRequests ||
		disk.MaxConcurrentPerIP != panel.MaxConcurrentPerIP {
		t.Fatalf("disk=%+v does not converge to panel=%+v", disk, panel.runtimeSettings)
	}
	reloaded := loadRuntimeConfigWithFallback(base)
	if reloaded.DefaultUpstream == nil || reloaded.DefaultUpstream.String() != panel.DefaultUpstream {
		t.Fatalf("restart recovery upstream=%v, want %q", reloaded.DefaultUpstream, panel.DefaultUpstream)
	}
	if reloaded.MaxConcurrent != panel.MaxConcurrentRequests || reloaded.MaxConcurrentPerIP != panel.MaxConcurrentPerIP {
		t.Fatalf("restart recovery concurrency=%d/%d, want %d/%d", reloaded.MaxConcurrent, reloaded.MaxConcurrentPerIP, panel.MaxConcurrentRequests, panel.MaxConcurrentPerIP)
	}

	// The backup must always be a parseable configuration (never a torn write).
	if backup, err := readRuntimeSettings(base.RuntimeConfigPath + ".backup"); err != nil {
		t.Fatalf("backup unparseable after concurrent saves: %v", err)
	} else if backup.DefaultUpstream == "" {
		t.Fatal("backup has empty upstream")
	}
}

// TestRuntimeConfigHTTPConcurrentSaveReadConvergence exercises the real admin
// HTTP handler (authentication, JSON, audit, manager) with concurrent saves
// and reads, verifying the API-visible convergence contract.
func TestRuntimeConfigHTTPConcurrentSaveReadConvergence(t *testing.T) {
	gateway := newAdminTestGateway(t)
	cookie := loginAdmin(t, gateway)

	baseline := convergenceSettings("http-baseline", 128, 32)
	if res := adminRequest(t, gateway, http.MethodPut, "/_admin/api/runtime-config", baseline, cookie, true); res.Code != http.StatusOK {
		t.Fatalf("baseline save status=%d body=%s", res.Code, res.Body.String())
	}

	const writers, writesPerWriter = 6, 6
	const readers, readsPerReader = 6, 12
	start := make(chan struct{})
	var wg sync.WaitGroup
	var putFailures atomic.Int64
	var getFailures atomic.Int64
	knownMarkers := make(map[string]struct{})
	var markersMu sync.Mutex
	recordMarker := func(marker string) {
		markersMu.Lock()
		knownMarkers[marker] = struct{}{}
		markersMu.Unlock()
	}
	recordMarker("http-baseline")

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for j := 0; j < writesPerWriter; j++ {
				marker := fmt.Sprintf("http-w%02d-j%02d", worker, j)
				settings := convergenceSettings(marker, 64+(j%64), 32)
				recordMarker(marker)
				res := adminRequest(t, gateway, http.MethodPut, "/_admin/api/runtime-config", settings, cookie, true)
				if res.Code != http.StatusOK {
					putFailures.Add(1)
					t.Errorf("PUT %s status=%d body=%s", marker, res.Code, res.Body.String())
					continue
				}
				var view runtimeSettingsView
				if err := json.Unmarshal(res.Body.Bytes(), &view); err != nil {
					t.Errorf("decode PUT response for %s: %v", marker, err)
					continue
				}
				if view.DefaultUpstream != settings.DefaultUpstream {
					t.Errorf("PUT response for %s echoed %q (stale response)", marker, view.DefaultUpstream)
				}
			}
		}(w)
	}
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < readsPerReader; i++ {
				res := adminRequest(t, gateway, http.MethodGet, "/_admin/api/runtime-config", nil, cookie, false)
				if res.Code != http.StatusOK {
					getFailures.Add(1)
					t.Errorf("GET status=%d body=%s", res.Code, res.Body.String())
					continue
				}
				var view runtimeSettingsView
				if err := json.Unmarshal(res.Body.Bytes(), &view); err != nil {
					t.Errorf("decode GET: %v", err)
					continue
				}
				marker := strings.TrimPrefix(strings.TrimSuffix(view.DefaultUpstream, ".example.com"), "https://")
				markersMu.Lock()
				_, known := knownMarkers[marker]
				markersMu.Unlock()
				if !known {
					t.Errorf("GET observed unknown marker %q", view.DefaultUpstream)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if putFailures.Load() != 0 || getFailures.Load() != 0 {
		t.Fatalf("putFailures=%d getFailures=%d", putFailures.Load(), getFailures.Load())
	}

	final := adminRequest(t, gateway, http.MethodGet, "/_admin/api/runtime-config", nil, cookie, false)
	if final.Code != http.StatusOK {
		t.Fatalf("final GET status=%d", final.Code)
	}
	var finalView runtimeSettingsView
	if err := json.Unmarshal(final.Body.Bytes(), &finalView); err != nil {
		t.Fatal(err)
	}
	disk, err := readRuntimeSettings(gateway.cfg.RuntimeConfigPath)
	if err != nil {
		t.Fatalf("disk unreadable: %v", err)
	}
	if disk.DefaultUpstream != finalView.DefaultUpstream {
		t.Fatalf("API final=%q disk=%q mismatch", finalView.DefaultUpstream, disk.DefaultUpstream)
	}
	live := gateway.runtime.View(gateway.restarting.Load())
	if live.DefaultUpstream != finalView.DefaultUpstream || live.Revision != finalView.Revision {
		t.Fatalf("manager View=%+v rev=%d != API view=%+v rev=%d", live.runtimeSettings, live.Revision, finalView.runtimeSettings, finalView.Revision)
	}
}

// TestRuntimeConfigCorruptMainFallsBackAndPanelMatches verifies A5/A8: when the
// primary file is corrupted at startup, the gateway serves and the panel shows
// the most recent usable backup (not defaults), with no manual intervention.
func TestRuntimeConfigCorruptMainFallsBackAndPanelMatches(t *testing.T) {
	gateway := newAdminTestGateway(t)
	sharedPath := gateway.cfg.RuntimeConfigPath

	backupCfg := convergenceSettings("good-backup", 300, 50)
	if _, err := gateway.runtime.Save(backupCfg); err != nil {
		t.Fatalf("save backup config: %v", err)
	}
	primaryCfg := convergenceSettings("latest-primary", 400, 50)
	if _, err := gateway.runtime.Save(primaryCfg); err != nil {
		t.Fatalf("save primary config: %v", err)
	}
	if err := os.WriteFile(sharedPath, []byte("{broken-json"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Reproduce the production startup sequence: LoadConfig applies the
	// fallback loader, then NewChecked builds the gateway from that Config.
	cfg2 := gateway.cfg
	cfg2.AdminDatabasePath = filepath.Join(t.TempDir(), "gateway-restart.db")
	recovered := loadRuntimeConfigWithFallback(cfg2)
	if recovered.MaxConcurrent != 300 || recovered.MaxConcurrentPerIP != 50 {
		t.Fatalf("fallback config=%d/%d, want backup 300/50", recovered.MaxConcurrent, recovered.MaxConcurrentPerIP)
	}
	if recovered.DefaultUpstream == nil || recovered.DefaultUpstream.Host != "good-backup.example.com" {
		t.Fatalf("fallback upstream=%v, want good-backup.example.com", recovered.DefaultUpstream)
	}

	restarted, err := NewChecked(recovered)
	if err != nil {
		t.Fatalf("restart NewChecked: %v", err)
	}
	t.Cleanup(restarted.Close)

	panel := restarted.runtime.View(false)
	if panel.DefaultUpstream != "https://good-backup.example.com" {
		t.Fatalf("panel after rollback shows %q, want good-backup", panel.DefaultUpstream)
	}
	if panel.MaxConcurrentRequests != 300 || panel.MaxConcurrentPerIP != 50 {
		t.Fatalf("panel concurrency=%d/%d, want 300/50", panel.MaxConcurrentRequests, panel.MaxConcurrentPerIP)
	}
	if global, perIP := restarted.limiter.Limits(); global != 300 || perIP != 50 {
		t.Fatalf("data-plane limiter=%d/%d, want 300/50 (panel/effective mismatch)", global, perIP)
	}

	// The admin API on the restarted process must present the effective config.
	cookie2 := loginAdmin(t, restarted)
	got := adminRequest(t, restarted, http.MethodGet, "/_admin/api/runtime-config", nil, cookie2, false)
	if got.Code != http.StatusOK {
		t.Fatalf("restarted GET status=%d body=%s", got.Code, got.Body.String())
	}
	var view runtimeSettingsView
	if err := json.Unmarshal(got.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	if view.DefaultUpstream != "https://good-backup.example.com" || view.MaxConcurrentRequests != 300 {
		t.Fatalf("API after rollback body=%s", got.Body.String())
	}

	// The self-healing repair restored the primary from the recovered backup.
	healed, err := readRuntimeSettings(sharedPath)
	if err != nil {
		t.Fatalf("primary not healed: %v", err)
	}
	if healed.DefaultUpstream != "https://good-backup.example.com" || healed.MaxConcurrentRequests != 300 {
		t.Fatalf("healed primary=%+v, want backup content", healed)
	}
}

// TestRuntimeConfigPerformanceBudgets checks the A6/A7 budgets on the manager
// chain: 2000 sequential saves with per-save persistence latency, resident
// heap growth, and a 64-goroutine mixed save/read workload for read
// percentiles.
func TestRuntimeConfigPerformanceBudgets(t *testing.T) {
	// The full 2000-save / 64-worker budget check is opt-in so the regular
	// suite and the repeated race probe stay fast; run it explicitly with
	// REFRACT_RUNTIME_PERF=1 (the benchmarks below cover the hot paths too).
	if testing.Short() || os.Getenv("REFRACT_RUNTIME_PERF") != "1" {
		t.Skip("set REFRACT_RUNTIME_PERF=1 to run the full performance budget check")
	}
	dir := t.TempDir()
	base := testConfig()
	base.MaxConcurrent = 256
	base.MaxConcurrentPerIP = 64
	base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
	manager := newRuntimeConfigManager(base)

	const saves = 2000
	saveLatencies := make([]time.Duration, saves)
	var memBefore runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&memBefore)
	for i := 0; i < saves; i++ {
		settings := convergenceSettings(fmt.Sprintf("mem-%04d", i), 64+(i%128), 32)
		start := time.Now()
		if _, err := manager.Save(settings); err != nil {
			t.Fatalf("save %d: %v", i, err)
		}
		saveLatencies[i] = time.Since(start)
	}
	var memAfter runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&memAfter)
	heapDelta := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	t.Logf("memory after %d saves: HeapAlloc delta=%+.2fMB (before=%d after=%d)", saves, float64(heapDelta)/(1<<20), memBefore.HeapAlloc, memAfter.HeapAlloc)
	saveP95 := runtimePercentile(saveLatencies, 0.95)
	saveP99 := runtimePercentile(saveLatencies, 0.99)
	t.Logf("save latency n=%d avg=%s p95=%s p99=%s max=%s", saves, runtimeDurationAvg(saveLatencies), saveP95, saveP99, runtimeDurationMax(saveLatencies))

	// 64 concurrent workers: mostly readers with a sustained saving minority,
	// mirroring the mixed pressure in the acceptance contract.
	const readers, readerOps = 48, 200
	const writers, writerOps = 16, 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	readLatencies := make([][]time.Duration, readers)
	writeLatencies := make([][]time.Duration, writers)
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			lat := make([]time.Duration, readerOps)
			for i := 0; i < readerOps; i++ {
				st := time.Now()
				_ = manager.View(false)
				lat[i] = time.Since(st)
			}
			readLatencies[idx] = lat
		}(r)
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			lat := make([]time.Duration, writerOps)
			for i := 0; i < writerOps; i++ {
				settings := convergenceSettings(fmt.Sprintf("mix-w%d-j%d", idx, i), 64+(i%64), 32)
				st := time.Now()
				if _, err := manager.Save(settings); err != nil {
					t.Errorf("mixed save w%d j%d: %v", idx, i, err)
				}
				lat[i] = time.Since(st)
			}
			writeLatencies[idx] = lat
		}(w)
	}
	close(start)
	wg.Wait()

	allReads := make([]time.Duration, 0, readers*readerOps)
	for _, lat := range readLatencies {
		allReads = append(allReads, lat...)
	}
	allWrites := make([]time.Duration, 0, writers*writerOps)
	for _, lat := range writeLatencies {
		allWrites = append(allWrites, lat...)
	}
	readP95 := runtimePercentile(allReads, 0.95)
	readP99 := runtimePercentile(allReads, 0.99)
	mixedSaveP95 := runtimePercentile(allWrites, 0.95)
	t.Logf("mixed reads n=%d p95=%s p99=%s max=%s", len(allReads), readP95, readP99, runtimeDurationMax(allReads))
	t.Logf("mixed saves (incl. queue wait) n=%d avg=%s p95=%s p99=%s max=%s", len(allWrites), runtimeDurationAvg(allWrites), mixedSaveP95, runtimePercentile(allWrites, 0.99), runtimeDurationMax(allWrites))

	// Collect every budget violation so a noisy host does not hide the other
	// measurements; the thresholds are the task contract.
	var violations []string
	if heapDelta > 32<<20 {
		violations = append(violations, fmt.Sprintf("heap grew by %d bytes (>32MiB) after %d saves", heapDelta, saves))
	}
	if saveP95 > 150*time.Millisecond {
		violations = append(violations, fmt.Sprintf("single save P95=%s exceeds 150ms budget", saveP95))
	}
	if readP95 > 200*time.Millisecond {
		violations = append(violations, fmt.Sprintf("read P95=%s exceeds 200ms under 64-worker mixed load", readP95))
	}
	if readP99 > 500*time.Millisecond {
		violations = append(violations, fmt.Sprintf("read P99=%s exceeds 500ms under 64-worker mixed load", readP99))
	}
	if len(violations) > 0 {
		t.Fatalf("performance budget violations:\n  - %s", strings.Join(violations, "\n  - "))
	}
}

// BenchmarkRuntimeConfigConvergenceSave measures the durable save transaction
// in isolation (the task's budget probe runs `-bench . -benchtime=2000x`).
func BenchmarkRuntimeConfigConvergenceSave(b *testing.B) {
	dir := b.TempDir()
	base := testConfig()
	base.MaxConcurrent = 256
	base.MaxConcurrentPerIP = 64
	base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
	manager := newRuntimeConfigManager(base)
	settings := convergenceSettings("bench-save", 256, 64)
	if _, err := manager.Save(settings); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := manager.Save(settings); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRuntimeConfigConvergenceView measures the panel read path.
func BenchmarkRuntimeConfigConvergenceView(b *testing.B) {
	dir := b.TempDir()
	base := testConfig()
	base.MaxConcurrent = 256
	base.MaxConcurrentPerIP = 64
	base.RuntimeConfigPath = filepath.Join(dir, "runtime-config.json")
	manager := newRuntimeConfigManager(base)
	if _, err := manager.Save(convergenceSettings("bench-view", 256, 64)); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = manager.View(false)
	}
}
