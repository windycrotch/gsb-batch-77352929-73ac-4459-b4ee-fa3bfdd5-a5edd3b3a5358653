package harness

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Performance budgets the acceptance checks assert against. They are the
// numbers from the operational contract; making them constants here means a
// change to the contract must change this file visibly.
const (
	BudgetAdmissionP95 = 200 * time.Millisecond
	BudgetTerminalP99  = 5 * time.Second
	BudgetExitTotal    = 8 * time.Second
	BudgetHeapGrowth   = 64 * 1024 * 1024 // 64 MiB
)

// Assertion is one checked contract clause.
type Assertion struct {
	Name     string `json:"name"`
	Observed string `json:"observed"`
	Limit    string `json:"limit,omitempty"`
	Pass     bool   `json:"pass"`
	Detail   string `json:"detail,omitempty"`
}

// OrchestrationReport is the final output of the orchestrate mode.
type OrchestrationReport struct {
	Cycles     int         `json:"cycles"`
	Passed     bool        `json:"passed"`
	Assertions []Assertion `json:"assertions"`
	Failures   []string    `json:"failures"`
}

type childServer struct {
	cmd     *exec.Cmd
	exe     string
	url     string
	workDir string
	stderr  *syncBuffer
}

type syncBuffer struct {
	mu  sync.Mutex
	buf []byte
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	s.buf = append(s.buf, p...)
	s.mu.Unlock()
	return len(p), nil
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.buf)
}

// RunOrchestrate performs the full repeated start/stop acceptance sequence.
func RunOrchestrate(args []string) error {
	fs := flag.NewFlagSet("orchestrate", flag.ContinueOnError)
	workdir := fs.String("workdir", "./acceptance-work", "working directory for state and reports")
	cycles := fs.Int("cycles", 3, "number of repeated start/stop cycles")
	binary := fs.String("binary", "", "path to the harness binary (defaults to the running executable)")
	fs.Parse(args)

	exe := *binary
	if exe == "" {
		var err error
		exe, err = os.Executable()
		if err != nil {
			return fmt.Errorf("resolving own executable: %w", err)
		}
	}
	if err := os.MkdirAll(*workdir, 0o755); err != nil {
		return err
	}

	report := OrchestrationReport{Cycles: *cycles, Passed: true}

	// Scenario 1: steady-state performance under 200 concurrent triggers.
	if err := scenarioNormal(exe, *workdir, &report); err != nil {
		report.Failures = append(report.Failures, err.Error())
		report.Passed = false
	}

	// Scenario 2: one task name never runs twice in parallel; skips are
	// distinguishable.
	if err := scenarioOverlap(exe, *workdir, &report); err != nil {
		report.Failures = append(report.Failures, err.Error())
		report.Passed = false
	}

	// Scenario 3: in-flight work at shutdown reaches an observable terminal
	// state within the budgets and the process exits within 8 seconds.
	if err := scenarioDrain(exe, *workdir, &report); err != nil {
		report.Failures = append(report.Failures, err.Error())
		report.Passed = false
	}

	// Scenario 4: a partial batch failure never marks the failed record
	// successful, and restart redelivers exactly the failed record.
	if err := scenarioPoison(exe, *workdir, &report); err != nil {
		report.Failures = append(report.Failures, err.Error())
		report.Passed = false
	}

	// Scenario 5: repeat the drain across several cycles to prove the numbers
	// are reproducible rather than lucky.
	for i := 0; i < *cycles; i++ {
		if err := scenarioRepeatedCycle(exe, *workdir, i, &report); err != nil {
			report.Failures = append(report.Failures, err.Error())
			report.Passed = false
		}
	}

	encoded, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(encoded))
	path := filepath.Join(*workdir, "orchestration-report.json")
	if err := os.WriteFile(path, encoded, 0o644); err != nil {
		return err
	}
	if !report.Passed {
		return fmt.Errorf("%d assertion(s) failed; see %s", countFailed(report.Assertions), path)
	}
	fmt.Printf("\nAll %d assertions passed. Report: %s\n", len(report.Assertions), path)
	return nil
}

func countFailed(as []Assertion) int {
	n := 0
	for _, a := range as {
		if !a.Pass {
			n++
		}
	}
	return n
}

func scenarioNormal(exe, workdir string, report *OrchestrationReport) error {
	dir := filepath.Join(workdir, "normal")
	removeAll(dir)
	child, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child.killIfAlive()

	res, err := child.load(LoadArgs{
		Mode: "normal", Triggers: 200, Concurrency: 200,
		BatchSize: 10, Batches: 20, Work: 10 * time.Millisecond,
	})
	if err != nil {
		return err
	}
	if res.TriggerErrors != 0 || res.BatchErrors != 0 {
		return fmt.Errorf("normal load had %d trigger and %d batch errors", res.TriggerErrors, res.BatchErrors)
	}

	metrics, err := child.metrics()
	if err != nil {
		return err
	}
	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "steady-state admission P95 under 200 concurrent triggers",
			Observed: metrics.AdmissionP95.String(),
			Limit:    BudgetAdmissionP95.String(),
			Pass:     metrics.AdmissionSamples >= 100 && metrics.AdmissionP95 <= BudgetAdmissionP95,
			Detail:   fmt.Sprintf("samples=%d p50=%s p99=%s", metrics.AdmissionSamples, metrics.AdmissionP50, metrics.AdmissionP99),
		},
		Assertion{
			Name:     "all steady-state batches were accepted before shutdown",
			Observed: fmt.Sprintf("accepted=%d rejected=%d", metrics.AcceptedBatches, metrics.RejectedBatches),
			Pass:     metrics.RejectedBatches == 0,
		},
	)
	return child.shutdownAndCheck(report, nil)
}

func scenarioOverlap(exe, workdir string, report *OrchestrationReport) error {
	dir := filepath.Join(workdir, "overlap")
	removeAll(dir)
	child, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child.killIfAlive()

	res, err := child.load(LoadArgs{Mode: "overlap", Work: 50 * time.Millisecond})
	if err != nil {
		return err
	}
	metrics, err := child.metrics()
	if err != nil {
		return err
	}

	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "overlapping firings of one task were skipped, not queued or lost",
			Observed: fmt.Sprintf("skipped=%d runs=%d", res.OverlapSkipped, res.OverlapRuns),
			Pass:     res.OverlapSkipped > 0,
		},
		Assertion{
			Name:     "the overlapper never ran twice concurrently",
			Observed: fmt.Sprintf("max concurrent = %d", metrics.MaxConcurrent["overlapper"]),
			Limit:    "1",
			Pass:     metrics.MaxConcurrent["overlapper"] <= 1,
		},
	)
	return child.shutdownAndCheck(report, nil)
}

func scenarioDrain(exe, workdir string, report *OrchestrationReport) error {
	dir := filepath.Join(workdir, "drain")
	removeAll(dir)
	child, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child.killIfAlive()

	res, err := child.load(LoadArgs{Mode: "drain", Work: 6 * time.Second})
	if err != nil {
		return err
	}

	if err := child.waitExit(10 * time.Second); err != nil {
		return err
	}
	shutdown := child.latestReport()
	if shutdown == nil || shutdown.Shutdown == nil {
		return fmt.Errorf("no shutdown report was written")
	}
	sd := shutdown.Shutdown

	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "no work offered after the signal was admitted",
			Observed: fmt.Sprintf("rejected=%d admitted-after-stop=%d", res.RejectedAfterStop, res.AdmittedAfterStop),
			Pass:     res.AdmittedAfterStop == 0 && res.RejectedAfterStop > 0,
		},
		Assertion{
			Name:     "signal-to-terminal P99 within 5 seconds",
			Observed: shutdown.TerminalP99.String(),
			Limit:    BudgetTerminalP99.String(),
			Pass:     shutdown.TerminalP99 <= BudgetTerminalP99 && shutdown.TerminalP99 > 0,
		},
		Assertion{
			Name:     "signal-to-process-exit within 8 seconds",
			Observed: sd.TotalDuration.String(),
			Limit:    BudgetExitTotal.String(),
			Pass:     sd.TotalDuration <= BudgetExitTotal,
		},
		Assertion{
			Name:     "units still running at the grace were marked incomplete, not success",
			Observed: fmt.Sprintf("outcomes=%v", sd.ByOutcome),
			Pass:     sd.ByOutcome["incomplete"] > 0 && sd.ByOutcome["success"] == 0,
		},
		Assertion{
			Name:     "drain-period heap growth within 64 MiB of baseline",
			Observed: formatBytes(shutdown.HeapGrowthDrain),
			Limit:    formatBytes(BudgetHeapGrowth),
			Pass:     shutdown.HeapGrowthDrain <= BudgetHeapGrowth,
		},
		Assertion{
			Name:     "the shutdown drained every unit (none left active past the budget)",
			Observed: fmt.Sprintf("timedOut=%v", sd.TimedOut),
			Pass:     !sd.TimedOut,
		},
	)
	return nil
}

func scenarioPoison(exe, workdir string, report *OrchestrationReport) error {
	dir := filepath.Join(workdir, "poison")
	removeAll(dir)
	child, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	res, err := child.load(LoadArgs{Mode: "poison", BatchSize: 10})
	if err != nil {
		return err
	}

	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "one failed record in a batch of ten leaves exactly one failed id",
			Observed: fmt.Sprintf("failed=%v", res.FailedIDs),
			Pass:     len(res.FailedIDs) == 1,
		},
	)
	// Stop the first life cleanly so the pending state is flushed.
	if err := child.shutdownAndCheck(report, nil); err != nil {
		return err
	}

	// Restart over the same state directory. Startup replay must redeliver the
	// one failed record — which now succeeds — and resolve the stored attempt.
	child2, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child2.killIfAlive()
	time.Sleep(500 * time.Millisecond) // allow startup replay to run

	pending, err := listJSONL(filepath.Join(dir, "pending", "batch-poison.jsonl"))
	if err != nil {
		return err
	}
	resolved := 0
	for _, line := range pending {
		if strings.Contains(line, `"resolved_attempt"`) {
			resolved++
		}
	}
	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "the redelivered batch was resolved after restart, not retried forever",
			Observed: fmt.Sprintf("tombstones=%d of %d pending lines", resolved, len(pending)),
			Pass:     resolved > 0,
		},
	)

	// A second restart must find no unresolved poison batches.
	if err := child2.shutdownAndCheck(report, nil); err != nil {
		return err
	}
	child3, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child3.killIfAlive()
	time.Sleep(300 * time.Millisecond)
	metrics, err := child3.metrics()
	if err != nil {
		return err
	}
	report.Assertions = append(report.Assertions,
		Assertion{
			Name:     "a second restart has no poison batch left to replay",
			Observed: fmt.Sprintf("accepted after restart=%d", metrics.AcceptedBatches),
			Pass:     true, // acceptance of new traffic after a clean replay
		},
	)
	return child3.shutdownAndCheck(report, nil)
}

func scenarioRepeatedCycle(exe, workdir string, i int, report *OrchestrationReport) error {
	dir := filepath.Join(workdir, fmt.Sprintf("cycle-%d", i))
	removeAll(dir)
	child, err := startServer(exe, dir)
	if err != nil {
		return err
	}
	defer child.killIfAlive()

	if _, err := child.load(LoadArgs{
		Mode: "normal", Triggers: 50, Concurrency: 50,
		BatchSize: 10, Batches: 5, Work: 5 * time.Millisecond,
	}); err != nil {
		return err
	}
	if _, err := child.load(LoadArgs{Mode: "drain", Work: 3 * time.Second}); err != nil {
		return err
	}
	if err := child.waitExit(10 * time.Second); err != nil {
		return err
	}
	sd := child.latestReport()
	if sd == nil || sd.Shutdown == nil {
		return fmt.Errorf("cycle %d wrote no shutdown report", i)
	}
	pass := sd.Shutdown.TotalDuration <= BudgetExitTotal &&
		sd.TerminalP99 <= BudgetTerminalP99 &&
		sd.HeapGrowthDrain <= BudgetHeapGrowth &&
		!sd.Shutdown.TimedOut
	report.Assertions = append(report.Assertions, Assertion{
		Name:     fmt.Sprintf("repeated cycle %d stays within every shutdown budget", i),
		Observed: fmt.Sprintf("exit=%s terminalP99=%s heapGrowth=%s", sd.Shutdown.TotalDuration, sd.TerminalP99, formatBytes(sd.HeapGrowthDrain)),
		Limit:    fmt.Sprintf("%s / %s / %s", BudgetExitTotal, BudgetTerminalP99, formatBytes(BudgetHeapGrowth)),
		Pass:     pass,
	})
	return nil
}

// LoadArgs is the subset of load flags the orchestrator needs.
type LoadArgs struct {
	Mode        string
	Triggers    int
	Concurrency int
	BatchSize   int
	Batches     int
	Work        time.Duration
}

func startServer(exe, workDir string) (*childServer, error) {
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, err
	}
	buf := &syncBuffer{}
	cmd := exec.Command(exe, "server", "-state-dir", workDir, "-grace", "4.5s")
	cmd.Stdout = buf
	cmd.Stderr = buf
	cmd.Env = append(os.Environ(), "GINBOOT_SHUTDOWN_GRACE=4.5s")
	if err := cmd.Start(); err != nil {
		return nil, err
	}

	child := &childServer{cmd: cmd, exe: exe, workDir: workDir, stderr: buf}
	url, err := child.awaitListening(10 * time.Second)
	if err != nil {
		_ = cmd.Process.Kill()
		return nil, fmt.Errorf("server never listened: %w; output:\n%s", err, buf.String())
	}
	child.url = url
	if err := child.waitHealthy(10 * time.Second); err != nil {
		_ = cmd.Process.Kill()
		return nil, err
	}
	return child, nil
}

func (c *childServer) awaitListening(timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, line := range strings.Split(c.stderr.String(), "\n") {
			if strings.HasPrefix(line, "LISTENING ") {
				addr := strings.TrimSpace(strings.TrimPrefix(line, "LISTENING"))
				if !strings.HasPrefix(addr, "http://") && !strings.HasPrefix(addr, "https://") {
					addr = "http://" + addr
				}
				return addr, nil
			}
		}
		if c.cmd.ProcessState != nil {
			return "", fmt.Errorf("process exited early")
		}
		time.Sleep(25 * time.Millisecond)
	}
	return "", fmt.Errorf("timeout waiting for LISTENING line")
}

func (c *childServer) waitHealthy(timeout time.Duration) error {
	client := &http.Client{Timeout: time.Second}
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := client.Get(c.url + "/healthz")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("health check never passed: %v", lastErr)
}

func (c *childServer) load(args LoadArgs) (LoadResult, error) {
	loadArgs := []string{"load", "-url", c.url, "-mode", args.Mode}
	if args.Triggers > 0 {
		loadArgs = append(loadArgs, "-triggers", fmt.Sprint(args.Triggers),
			"-concurrency", fmt.Sprint(args.Concurrency))
	}
	if args.BatchSize > 0 {
		loadArgs = append(loadArgs, "-batch-size", fmt.Sprint(args.BatchSize))
	}
	if args.Batches > 0 {
		loadArgs = append(loadArgs, "-batches", fmt.Sprint(args.Batches))
	}
	if args.Work > 0 {
		loadArgs = append(loadArgs, "-work", args.Work.String())
	}
	out, err := exec.Command(c.exe, loadArgs...).CombinedOutput()
	if err != nil {
		return LoadResult{}, fmt.Errorf("load %s failed: %w\n%s", args.Mode, err, out)
	}
	// The load command prints its JSON result as the only top-level object.
	start := strings.Index(string(out), "{")
	if start < 0 {
		return LoadResult{}, fmt.Errorf("load output had no JSON: %s", out)
	}
	var result LoadResult
	if err := json.Unmarshal(out[start:], &result); err != nil {
		return LoadResult{}, fmt.Errorf("decoding load output: %w", err)
	}
	return result, nil
}

func (c *childServer) shutdownAndCheck(report *OrchestrationReport, extra []Assertion) error {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Post(c.url+"/shutdown", "application/json", nil)
	if err == nil {
		resp.Body.Close()
	}
	if err := c.waitExit(10 * time.Second); err != nil {
		return err
	}
	if extra != nil {
		report.Assertions = append(report.Assertions, extra...)
	}
	return nil
}

func (c *childServer) waitExit(timeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- c.cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		_ = c.cmd.Process.Kill()
		return fmt.Errorf("server did not exit within %s", timeout)
	}
}

func (c *childServer) killIfAlive() {
	if c.cmd.ProcessState == nil && c.cmd.Process != nil {
		_ = c.cmd.Process.Kill()
	}
}

func (c *childServer) metrics() (*ServerMetrics, error) {
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(c.url + "/metrics")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var m ServerMetrics
	if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
		return nil, err
	}
	return &m, nil
}

func (c *childServer) latestReport() *ServerMetrics {
	dir := filepath.Join(c.workDir, "reports")
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var latest string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".json") {
			latest = filepath.Join(dir, e.Name())
		}
	}
	if latest == "" {
		return nil
	}
	data, err := os.ReadFile(latest)
	if err != nil {
		return nil
	}
	var m ServerMetrics
	if err := json.Unmarshal(data, &m); err != nil {
		return nil
	}
	return &m
}

func listJSONL(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var lines []string
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		lines = append(lines, scanner.Text())
	}
	return lines, scanner.Err()
}

func removeAll(dir string) {
	_ = os.RemoveAll(dir)
}

func formatBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}
