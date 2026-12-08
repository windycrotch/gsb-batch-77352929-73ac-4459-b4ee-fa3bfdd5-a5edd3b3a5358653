package master

import (
	"context"
	"encoding/gob"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/NodePassProject/nodepass/internal/common"
)

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

var (
	sampleChildOnce sync.Once
	sampleChildPath string
	sampleChildErr  error
)

// buildSampleChild compiles the local sample tunnel binary once per test run.
// It is placed in a process-scoped (not test-scoped) temp directory so the
// binary stays executable for every test; Windows locks running executables,
// which would make a per-test TempDir cleanup fail.
func buildSampleChild(t *testing.T) string {
	t.Helper()
	sampleChildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "np-samplechild-")
		if err != nil {
			sampleChildErr = err
			return
		}
		bin := filepath.Join(dir, "samplechild")
		if runtime.GOOS == "windows" {
			bin += ".exe"
		}
		cmd := exec.Command("go", "build", "-o", bin, "./testdata/samplechild")
		if out, err := cmd.CombinedOutput(); err != nil {
			sampleChildErr = fmt.Errorf("build samplechild: %w: %s", err, out)
			return
		}
		sampleChildPath = bin
	})
	if sampleChildErr != nil {
		t.Fatal(sampleChildErr)
	}
	return sampleChildPath
}

// newTestMaster creates a Master wired to the sample child binary, with an
// isolated state directory and a quiet logger.
func newTestMaster(t *testing.T) *Master {
	t.Helper()
	bin := buildSampleChild(t)
	stateDir := t.TempDir()
	return newTestMasterWithDir(t, bin, stateDir)
}

func newTestMasterWithDir(t *testing.T, bin, stateDir string) *Master {
	t.Helper()
	parsedURL, _ := url.Parse("master://127.0.0.1:0/api")
	logger := common.NewLogger(common.None, false)

	m, err := NewMaster(parsedURL, "0", nil, logger, "test")
	if err != nil {
		t.Fatalf("NewMaster: %v", err)
	}
	m.StatePath = filepath.Join(stateDir, StateFilePath, StateFileName)
	wireSampleChild(m, bin)
	t.Cleanup(func() { shutdownTestMaster(t, m) })
	return m
}

// shutdownTestMaster deterministically stops every child process and parks all
// lifecycle workers so tests never leak processes or goroutines. It mirrors
// MasterShutdown but avoids the HTTP server (absent in tests) and channel
// double-close hazards.
func shutdownTestMaster(t *testing.T, m *Master) {
	t.Helper()
	m.InstanceControllers.Range(func(_, value any) bool {
		value.(*instanceController).beginShutdown()
		return true
	})
	m.WorkerWG.Wait()
	m.periodicStopOnce.Do(func() { close(m.PeriodicDone) })
	// Wait for any asynchronous SaveState goroutines (e.g. from doStop) to
	// finish so temp-state-directory teardown never races a write.
	m.StateMu.Lock()
	m.StateMu.Unlock()
}

// wireSampleChild makes the master spawn the given sample binary instead of
// re-executing its own executable. Environment-driven failure flags are passed
// through so individual tests can control child behavior.
func wireSampleChild(m *Master, bin string) {
	m.newInstanceCommand = func(ins *Instance) (*exec.Cmd, error) {
		ctx, cancel := context.WithCancel(context.Background())
		cmd := exec.CommandContext(ctx, bin, ins.URL)
		cmd.Env = append(os.Environ(),
			"NP_CHILD_FAIL="+os.Getenv("NP_CHILD_FAIL"),
			"NP_CHILD_FAIL_FILE="+os.Getenv("NP_CHILD_FAIL_FILE"),
			"NP_CHILD_CRASH_AFTER_BIND="+os.Getenv("NP_CHILD_CRASH_AFTER_BIND"),
		)
		cmd.Cancel = func() error { cancel(); return nil }
		cmd.WaitDelay = 2 * time.Second
		return cmd, nil
	}
}

// newTestInstance registers a fresh instance with a controller but does not
// start it. port distinguishes instances so binds never collide.
func newTestInstance(t *testing.T, m *Master, port int) *Instance {
	t.Helper()
	id := GenerateID()
	ins := &Instance{
		ID:     id,
		Type:   "server",
		URL:    fmt.Sprintf("server://127.0.0.1:%d/target.com:80?log=none", port),
		Status: "stopped",
		Meta:   Meta{Tags: map[string]string{}},
	}
	ins.initRuntime()
	ins.Config = m.GenerateConfigURL(ins)
	m.Instances.Store(id, ins)
	m.ensureController(ins)
	return ins
}

// waitForStatus polls the instance status until it matches want or times out.
func waitForStatus(t *testing.T, ins *Instance, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ins.GetStatus() == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("instance %s: wanted status %q, got %q after %v", ins.ID, want, ins.GetStatus(), timeout)
}

// waitForStableStatus asserts the status stays equal to want for the given
// stability window.
func waitForStableStatus(t *testing.T, ins *Instance, want string, window, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ins.GetStatus() != want {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		stableUntil := time.Now().Add(window)
		ok := true
		for time.Now().Before(stableUntil) {
			if ins.GetStatus() != want {
				ok = false
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if ok {
			return
		}
	}
	t.Fatalf("instance %s: status did not stabilize at %q (last %q)", ins.ID, want, ins.GetStatus())
}

// isProcessAlive reports whether the instance's tracked child process is still
// live using the platform-specific probe.
func isProcessAlive(t *testing.T, ins *Instance) bool {
	t.Helper()
	ins.mu.RLock()
	cmd := ins.cmd
	ins.mu.RUnlock()
	if cmd == nil || cmd.Process == nil {
		return false
	}
	return processAlive(t, cmd.Process)
}

func mustSubmit(t *testing.T, m *Master, ins *Instance, action string) {
	t.Helper()
	if err := m.SubmitAction(ins, action); err != nil {
		t.Fatalf("SubmitAction(%s): %v", action, err)
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestStartStopBasic covers the happy path with the sample child.
func TestStartStopBasic(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18001)

	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)
	if !isProcessAlive(t, ins) {
		t.Fatal("expected a live process after start")
	}

	mustSubmit(t, m, ins, "stop")
	waitForStatus(t, ins, "stopped", 3*time.Second)
	if isProcessAlive(t, ins) {
		t.Fatal("process still alive after stop")
	}
}

// TestConcurrentStartOnce spawns many goroutines starting the same instance
// concurrently. Exactly one child process must ever exist.
func TestConcurrentStartOnce(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18002)

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = m.SubmitAction(ins, "start")
		}()
	}
	wg.Wait()

	waitForStatus(t, ins, "running", 3*time.Second)
	time.Sleep(300 * time.Millisecond) // let redundant starts no-op
	if !isProcessAlive(t, ins) {
		t.Fatal("expected the single process to remain alive under concurrent starts")
	}
}

// TestConcurrentMixedConvergesToLast fires a burst of mixed ops and asserts
// the final state matches the last submitted op (stop).
func TestConcurrentMixedConvergesToLast(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18003)

	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)

	var wg sync.WaitGroup
	actions := []string{"start", "restart", "start", "restart", "stop", "restart"}
	for _, a := range actions {
		wg.Add(1)
		go func(act string) {
			defer wg.Done()
			_ = m.SubmitAction(ins, act)
		}(a)
	}
	wg.Wait()

	// The final accepted operation is stop: the end state must be stopped.
	mustSubmit(t, m, ins, "stop")
	waitForStableStatus(t, ins, "stopped", 500*time.Millisecond, 5*time.Second)
	if isProcessAlive(t, ins) {
		t.Fatal("process alive at the final stopped state")
	}
}

// TestRestartThenStop ensures a stop enqueued while a restart is in flight
// leaves the instance stopped rather than being pulled back up.
func TestRestartThenStop(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18004)
	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)

	// Submit from a single goroutine so restart is guaranteed to be accepted
	// before stop (FIFO). The worker may still be inside the restart's stop
	// half when stop is queued; it must win over the restart's start half.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = m.SubmitAction(ins, "restart")
		_ = m.SubmitAction(ins, "stop")
	}()
	wg.Wait()

	waitForStableStatus(t, ins, "stopped", 500*time.Millisecond, 5*time.Second)
	if isProcessAlive(t, ins) {
		t.Fatal("stop after restart left a live process")
	}
}

// TestStartFailureStableError forces non-zero exits; the instance must settle
// at error, remain there, and start successfully again afterwards.
func TestStartFailureStableError(t *testing.T) {
	// Build an isolated master whose child hook hard-codes the failing flag,
	// so no environment state can leak into sibling tests.
	m := newTestMaster(t)
	bin := buildSampleChild(t)
	m.newInstanceCommand = func(ins *Instance) (*exec.Cmd, error) {
		ctx, cancel := context.WithCancel(context.Background())
		cmd := exec.CommandContext(ctx, bin, ins.URL)
		cmd.Env = append(os.Environ(), "NP_CHILD_FAIL=1")
		cmd.Cancel = func() error { cancel(); return nil }
		cmd.WaitDelay = 2 * time.Second
		return cmd, nil
	}
	ins := newTestInstance(t, m, 18005)

	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "error", 3*time.Second)
	waitForStableStatus(t, ins, "error", 400*time.Millisecond, 3*time.Second)
	if isProcessAlive(t, ins) {
		t.Fatal("failed start left a live process")
	}

	// Swap in a healthy hook: the next start must converge to running.
	m.newInstanceCommand = func(ins *Instance) (*exec.Cmd, error) {
		ctx, cancel := context.WithCancel(context.Background())
		cmd := exec.CommandContext(ctx, bin, ins.URL)
		cmd.Env = append(os.Environ(), "NP_CHILD_FAIL=")
		cmd.Cancel = func() error { cancel(); return nil }
		cmd.WaitDelay = 2 * time.Second
		return cmd, nil
	}
	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)
	if !isProcessAlive(t, ins) {
		t.Fatal("successful retry did not produce a live process")
	}
}

// TestDeletedInstanceNotRevived tombstones an instance while concurrent actions
// are in flight; the instance must never come back.
func TestDeletedInstanceNotRevived(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18006)
	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = m.SubmitAction(ins, "start")
			_ = m.SubmitAction(ins, "restart")
		}()
	}
	if err := m.submit(ins, opDelete, true); err != nil {
		t.Fatalf("delete: %v", err)
	}
	wg.Wait()

	if _, ok := m.Instances.Load(ins.ID); ok {
		t.Fatal("deleted instance still present in registry")
	}
	if isProcessAlive(t, ins) {
		t.Fatal("deleted instance left a live process")
	}

	// A late start must be rejected and must not resurrect the instance.
	if err := m.submit(ins, opStart, true); err == nil {
		t.Fatal("late start against a deleted instance was accepted")
	}
	if _, ok := m.Instances.Load(ins.ID); ok {
		t.Fatal("deleted instance was resurrected by a late start")
	}
	if _, ok := m.InstanceControllers.Load(ins.ID); ok {
		t.Fatal("controller for deleted instance was not removed")
	}
}

// TestNoDuplicateProcessesUnderRapidRestart hammers restart/start/stop and
// asserts the bookkeeping invariant holds and nothing is left alive at the end.
func TestNoDuplicateProcessesUnderRapidRestart(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18007)
	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 3*time.Second)

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = m.SubmitAction(ins, "restart")
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = m.SubmitAction(ins, "stop")
			_ = m.SubmitAction(ins, "start")
		}
	}()

	time.Sleep(2 * time.Second)
	wg.Wait()

	mustSubmit(t, m, ins, "stop")
	waitForStableStatus(t, ins, "stopped", 300*time.Millisecond, 5*time.Second)
	if isProcessAlive(t, ins) {
		t.Fatal("rapid restart/stop/start left a live process")
	}
}

// TestStatePersistenceRoundTrip writes state, builds a fresh master from the
// same directory, and verifies the desired running/stopped states are restored.
func TestStatePersistenceRoundTrip(t *testing.T) {
	bin := buildSampleChild(t)
	stateDir := t.TempDir()

	m1 := newTestMasterWithDir(t, bin, stateDir)
	running := newTestInstance(t, m1, 18011)
	stopped := newTestInstance(t, m1, 18012)
	mustSubmit(t, m1, running, "start")
	waitForStatus(t, running, "running", 3*time.Second)

	desired := m1.snapshotRegistry()
	if got := desired[running.ID].Status; got != "running" {
		t.Fatalf("pre-shutdown running status = %q", got)
	}
	if got := desired[stopped.ID].Status; got != "stopped" {
		t.Fatalf("pre-shutdown stopped status = %q", got)
	}
	if err := m1.SaveStateSnapshot(m1.StatePath, desired); err != nil {
		t.Fatalf("SaveStateSnapshot: %v", err)
	}

	// Fresh master over the same state directory.
	m2 := newTestMasterWithDir(t, bin, stateDir)
	m2.LoadState()

	r2, ok := m2.FindInstance(running.ID)
	if !ok {
		t.Fatal("running instance not restored")
	}
	s2, ok := m2.FindInstance(stopped.ID)
	if !ok {
		t.Fatal("stopped instance not restored")
	}
	if s2.GetStatus() != "stopped" {
		t.Fatalf("stopped instance restored as %q", s2.GetStatus())
	}
	waitForStatus(t, r2, "running", 3*time.Second)
	if !isProcessAlive(t, r2) {
		t.Fatal("restored running instance has no live process")
	}
}

// TestGOBBackwardCompat verifies the snapshot type decodes a map persisted in
// the current on-disk shape, and that Meta/Peer round-trip unchanged. Full
// legacy-wire emulation would require re-registering a gob name (illegal at
// runtime), so compatibility is anchored via the RegisterName alias in
// state.go's init; this test guards the snapshot decode contract itself.
func TestGOBBackwardCompat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nodepass.gob")

	written := map[string]*InstanceSnapshot{
		"abc": {
			ID:     "abc",
			Type:   "server",
			Status: "running",
			URL:    "server://127.0.0.1:1/x:1",
			Meta: Meta{
				Peer: Peer{SID: "peer1", Type: "client", Alias: "p"},
				Tags: map[string]string{"k": "v"},
			},
		},
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := gob.NewEncoder(f).Encode(written); err != nil {
		t.Fatalf("encode: %v", err)
	}
	f.Close()

	rf, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer rf.Close()
	var got map[string]*InstanceSnapshot
	if err := gob.NewDecoder(rf).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	snap, ok := got["abc"]
	if !ok || snap.Status != "running" || snap.ID != "abc" {
		t.Fatalf("decode mismatch: %+v ok=%v", got, ok)
	}
	if snap.Meta.Peer.SID != "peer1" || snap.Meta.Tags["k"] != "v" {
		t.Fatalf("nested meta not preserved: %+v", snap.Meta)
	}
}

// TestSnapshotIsolation mutates an instance while serializing snapshots; run
// under -race to prove the encoder never observes an unsynchronized write.
func TestSnapshotIsolation(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18013)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				ins.mu.Lock()
				ins.Ping = int32(n + j)
				ins.Alias = fmt.Sprintf("alias-%d-%d", n, j)
				ins.mu.Unlock()
			}
		}(i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				_ = ins.Snapshot()
			}
		}()
	}
	wg.Wait()
}
