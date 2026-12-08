package forward_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/adrianliechti/loop/pkg/forward"
)

// fakeForwarder is a minimal forward.PortForwarder with per-address failure
// injection and live-forward accounting.
type fakeForwarder struct {
	mu       sync.Mutex
	attempts map[string]int
	active   map[string]int
	fail     map[string]bool
}

func newFakeForwarder() *fakeForwarder {
	return &fakeForwarder{
		attempts: make(map[string]int),
		active:   make(map[string]int),
		fail:     make(map[string]bool),
	}
}

func (f *fakeForwarder) PodPortForward(ctx context.Context, _, _, address string, _ map[int]int, ready chan struct{}) error {
	f.mu.Lock()
	f.attempts[address]++
	f.active[address]++
	failing := f.fail[address]
	f.mu.Unlock()

	if failing {
		f.mu.Lock()
		f.active[address]--
		f.mu.Unlock()
		return errors.New("injected forward failure")
	}

	if ready != nil {
		close(ready)
	}

	<-ctx.Done()

	f.mu.Lock()
	f.active[address]--
	f.mu.Unlock()
	return ctx.Err()
}

func (f *fakeForwarder) Attempts(address string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempts[address]
}

func (f *fakeForwarder) ActiveTotal() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, n := range f.active {
		total += n
	}
	return total
}

// fakeAlias is a counting forward.AliasBackend.
type fakeAlias struct {
	mu         sync.Mutex
	held       map[string]bool
	adds       int
	removes    int
	doubleAdds []string
	events     []string
}

func newFakeAlias() *fakeAlias {
	return &fakeAlias{held: make(map[string]bool)}
}

func (a *fakeAlias) Alias(_ context.Context, address string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.adds++
	a.events = append(a.events, "add:"+address)

	if a.held[address] {
		a.doubleAdds = append(a.doubleAdds, address)
	}

	a.held[address] = true
	return nil
}

func (a *fakeAlias) Unalias(_ context.Context, address string) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.removes++
	a.events = append(a.events, "remove:"+address)
	delete(a.held, address)
	return nil
}

func (a *fakeAlias) HeldCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.held)
}

func (a *fakeAlias) IsHeld(address string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.held[address]
}

type target struct {
	addr string
	host string
	fail bool
}

// runner bundles a registry with the desired-state list the helper built.
type runner struct {
	reg   *forward.Registry
	list  forward.ListFunc
	alias *fakeAlias
	fwd   *fakeForwarder
	path  string
}

func newRunner(t *testing.T, targets []target) *runner {
	t.Helper()

	dir := t.TempDir()
	hostsPath := filepath.Join(dir, "hosts")

	if err := os.WriteFile(hostsPath, []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
		t.Fatalf("seed hosts: %v", err)
	}

	alias := newFakeAlias()
	fwd := newFakeForwarder()

	for _, tg := range targets {
		if tg.fail {
			fwd.fail[tg.addr] = true
		}
	}

	reg, err := forward.NewRegistryWithOptions(
		"Test Forward Section",
		forward.WithHostsPath(hostsPath),
		forward.WithStartConcurrency(4),
	)

	if err != nil {
		t.Fatalf("NewRegistryWithOptions: %v", err)
	}

	list := func(context.Context) ([]*forward.Tunnel, error) {
		tunnels := make([]*forward.Tunnel, 0, len(targets))

		for _, tg := range targets {
			tunnels = append(tunnels, forward.NewTunnel(
				fwd, "ns", "pod-"+tg.addr, tg.addr,
				map[int]int{8080: 80},
				[]string{tg.host},
				forward.WithAliasBackend(alias),
				forward.WithStartTimeout(time.Second),
			))
		}

		return tunnels, nil
	}

	return &runner{reg: reg, list: list, alias: alias, fwd: fwd, path: hostsPath}
}

func (r *runner) refresh(t *testing.T) *forward.Report {
	t.Helper()

	report, err := r.reg.Refresh(context.Background(), r.list)

	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}

	return report
}

func (r *runner) hostsText(t *testing.T) string {
	t.Helper()

	data, err := os.ReadFile(r.path)

	if err != nil {
		t.Fatalf("read hosts: %v", err)
	}

	return string(data)
}

// One failing target must not drag the round down: healthy targets are
// established and advertised, the failure is retried each round and never
// appears in hosts or holds an alias.
func TestRegistryPartialSuccessAndRetry(t *testing.T) {
	targets := []target{
		{addr: "127.1.0.1", host: "a.test"},
		{addr: "127.1.0.2", host: "b.test"},
		{addr: "127.1.0.3", host: "c.test", fail: true},
		{addr: "127.1.0.4", host: "d.test"},
		{addr: "127.1.0.5", host: "e.test", fail: true},
	}

	r := newRunner(t, targets)

	for round := 1; round <= 3; round++ {
		report := r.refresh(t)

		if report.Failed != 2 || report.Succeeded != 3 {
			t.Fatalf("round %d: succeeded=%d failed=%d, want 3/2 (report=%+v)", round, report.Succeeded, report.Failed, report)
		}

		if r.alias.HeldCount() != 3 {
			t.Fatalf("round %d: held aliases=%d, want 3", round, r.alias.HeldCount())
		}

		text := r.hostsText(t)

		for _, ok := range []string{"a.test", "b.test", "d.test"} {
			if !strings.Contains(text, ok) {
				t.Fatalf("round %d: hosts missing healthy %q:\n%s", round, ok, text)
			}
		}

		for _, bad := range []string{"c.test", "e.test"} {
			if strings.Contains(text, bad) {
				t.Fatalf("round %d: hosts must not advertise failed %q:\n%s", round, bad, text)
			}
		}

		if r.alias.IsHeld("127.1.0.3") || r.alias.IsHeld("127.1.0.5") {
			t.Fatalf("round %d: failed aliases still held", round)
		}
	}

	// Failed addresses were attempted once per round; healthy ones exactly
	// once (later rounds reuse the running tunnels).
	for _, addr := range []string{"127.1.0.3", "127.1.0.5"} {
		if got := r.fwd.Attempts(addr); got != 3 {
			t.Errorf("failed %s attempts=%d, want 3 retries", addr, got)
		}
	}

	for _, addr := range []string{"127.1.0.1", "127.1.0.2", "127.1.0.4"} {
		if got := r.fwd.Attempts(addr); got != 1 {
			t.Errorf("healthy %s attempts=%d, want 1 (reused)", addr, got)
		}
	}

	if len(r.alias.doubleAdds) != 0 {
		t.Fatalf("double alias acquisitions: %v", r.alias.doubleAdds)
	}

	statuses := r.reg.Status()

	var failedStatus *forward.AddressStatus

	for i := range statuses {
		if statuses[i].Address == "127.1.0.3" {
			failedStatus = &statuses[i]
		}
	}

	if failedStatus == nil || failedStatus.Active || failedStatus.Attempts != 3 || failedStatus.Failures != 3 {
		t.Fatalf("unexpected failure status: %+v", failedStatus)
	}

	if err := r.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if r.alias.HeldCount() != 0 || r.fwd.ActiveTotal() != 0 {
		t.Fatalf("after Close: aliases=%d active forwards=%d", r.alias.HeldCount(), r.fwd.ActiveTotal())
	}

	text := r.hostsText(t)

	if strings.Contains(text, "Test Forward Section") || strings.Contains(text, ".test") {
		t.Fatalf("hosts section not cleaned after Close:\n%s", text)
	}

	// Repeated cleanup must be a no-op success with no residue.
	if err := r.reg.Close(); err != nil {
		t.Fatalf("repeated Close returned error: %v", err)
	}

	if r.alias.HeldCount() != 0 || r.fwd.ActiveTotal() != 0 {
		t.Fatal("residue after repeated Close")
	}
}

// A descriptor change rebuilds the tunnel: the old alias is released before
// the new one is acquired, and the replacement is picked up.
func TestRegistryConfigChangeRebuilds(t *testing.T) {
	targets := []target{{addr: "127.2.0.1", host: "svc.test"}}
	r := newRunner(t, targets)

	if report := r.refresh(t); report.Started != 1 {
		t.Fatalf("first refresh: %+v", report)
	}

	// Reconcile with a changed descriptor: different pod, port mapping and
	// hostname on the same alias.
	report, err := r.reg.Refresh(context.Background(), func(context.Context) ([]*forward.Tunnel, error) {
		return []*forward.Tunnel{
			forward.NewTunnel(r.fwd, "ns", "pod-v2", "127.2.0.1",
				map[int]int{9090: 8080}, []string{"svc-v2.test"},
				forward.WithAliasBackend(r.alias), forward.WithStartTimeout(time.Second)),
		}, nil
	})

	if err != nil {
		t.Fatalf("change refresh: %v", err)
	}

	if report.Changed != 1 || report.Started != 1 || report.Succeeded != 1 {
		t.Fatalf("change report = %+v, want Changed=1 Started=1", report)
	}

	if got := r.fwd.Attempts("127.2.0.1"); got != 2 {
		t.Fatalf("attempts after change=%d, want 2", got)
	}

	if len(r.alias.doubleAdds) != 0 {
		t.Fatalf("alias shared across old/new tunnel: %v", r.alias.doubleAdds)
	}

	if !r.alias.IsHeld("127.2.0.1") {
		t.Fatal("new tunnel must hold the alias after rebuild")
	}

	text := r.hostsText(t)

	if !strings.Contains(text, "svc-v2.test") || strings.Contains(text, "svc.test ") {
		t.Fatalf("hosts not updated to new hostname:\n%s", text)
	}

	if err := r.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// Concurrent Refresh calls in one cycle coalesce into a single reconciliation:
// each address is established exactly once.
func TestRegistryConcurrentRefreshCoalesces(t *testing.T) {
	targets := make([]target, 0, 10)

	for i := 1; i <= 10; i++ {
		tg := target{
			addr: "127.3.0." + itoa(i),
			host: "c" + itoa(i) + ".test",
		}

		if i == 10 {
			tg.fail = true
		}

		targets = append(targets, tg)
	}

	r := newRunner(t, targets)

	const callers = 16

	start := make(chan struct{})
	var wg sync.WaitGroup

	errs := make(chan error, callers)

	for range callers {
		wg.Add(1)

		go func() {
			defer wg.Done()
			<-start

			_, err := r.reg.Refresh(context.Background(), r.list)
			errs <- err
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Refresh: %v", err)
		}
	}

	for i := 1; i <= 10; i++ {
		addr := "127.3.0." + itoa(i)

		if got := r.fwd.Attempts(addr); got != 1 {
			t.Errorf("%s attempted %d times under concurrent refresh, want exactly 1", addr, got)
		}
	}

	if r.alias.HeldCount() != 9 {
		t.Errorf("held aliases=%d, want 9", r.alias.HeldCount())
	}

	if err := r.reg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// A direct Tunnel start failure must roll its alias back; Stop afterwards is
// idempotent and does not remove the alias twice.
func TestTunnelStartFailureReleasesAlias(t *testing.T) {
	alias := newFakeAlias()
	fwd := newFakeForwarder()
	fwd.fail["127.4.0.1"] = true

	tun := forward.NewTunnel(fwd, "ns", "pod", "127.4.0.1", map[int]int{80: 8080}, []string{"x.test"},
		forward.WithAliasBackend(alias), forward.WithStartTimeout(time.Second))

	err := tun.Start(context.Background())

	if err == nil {
		t.Fatal("Start expected failure, got nil")
	}

	if alias.adds != 1 || alias.removes != 1 {
		t.Fatalf("alias add/remove=%d/%d, want 1/1 (rollback)", alias.adds, alias.removes)
	}

	if alias.IsHeld("127.4.0.1") {
		t.Fatal("failed Start left alias held")
	}

	if err := tun.Stop(); err != nil {
		t.Fatalf("Stop after failed Start: %v", err)
	}

	if alias.removes != 1 {
		t.Fatalf("Stop removed alias %d times, want 1", alias.removes)
	}

	if err := tun.Stop(); err != nil {
		t.Fatalf("repeated Stop: %v", err)
	}
}

// A successful tunnel's Stop cancels the forward, waits for exit and releases
// the alias exactly once; repeated Stop is a no-op.
func TestTunnelStopIsIdempotent(t *testing.T) {
	alias := newFakeAlias()
	fwd := newFakeForwarder()

	tun := forward.NewTunnel(fwd, "ns", "pod", "127.5.0.1", map[int]int{80: 8080}, []string{"y.test"},
		forward.WithAliasBackend(alias), forward.WithStartTimeout(time.Second))

	if err := tun.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if !alias.IsHeld("127.5.0.1") || fwd.ActiveTotal() != 1 {
		t.Fatal("tunnel should be live after Start")
	}

	if err := tun.Stop(); err != nil {
		t.Fatalf("first Stop: %v", err)
	}

	if alias.removes != 1 || alias.HeldCount() != 0 || fwd.ActiveTotal() != 0 {
		t.Fatalf("after Stop: removes=%d held=%d active=%d", alias.removes, alias.HeldCount(), fwd.ActiveTotal())
	}

	if err := tun.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}

	if alias.removes != 1 {
		t.Fatalf("alias removed %d times, want 1", alias.removes)
	}
}

// Run is timer-driven and must tear everything down when its context is
// cancelled: tunnels stop, aliases release and the hosts section is cleared.
func TestRegistryRunCancellationCleanup(t *testing.T) {
	targets := []target{
		{addr: "127.6.0.1", host: "run-ok.test"},
		{addr: "127.6.0.2", host: "run-bad.test", fail: true},
	}

	r := newRunner(t, targets)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)

	go func() {
		runDone <- r.reg.Run(ctx, r.list)
	}()

	if !waitFor(2*time.Second, func() bool { return r.alias.HeldCount() == 1 }) {
		t.Fatalf("healthy tunnel never came up (held=%d)", r.alias.HeldCount())
	}

	cancel()

	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run returned error after cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s of cancellation")
	}

	if r.alias.HeldCount() != 0 || r.fwd.ActiveTotal() != 0 {
		t.Fatalf("residue after Run cancel: aliases held=%d active forwards=%d", r.alias.HeldCount(), r.fwd.ActiveTotal())
	}

	text := r.hostsText(t)

	if strings.Contains(text, "run-ok.test") || strings.Contains(text, "run-bad.test") {
		t.Fatalf("managed hosts entries remain after cancellation:\n%s", text)
	}

	// Run's deferred Close already ran; another Close must be a no-op success.
	if err := r.reg.Close(); err != nil {
		t.Fatalf("Close after Run: %v", err)
	}

	if r.alias.HeldCount() != 0 || r.fwd.ActiveTotal() != 0 {
		t.Fatal("residue after repeated Close")
	}
}

func waitFor(timeout time.Duration, pred func() bool) bool {
	deadline := time.Now().Add(timeout)

	for time.Now().Before(deadline) {
		if pred() {
			return true
		}

		time.Sleep(2 * time.Millisecond)
	}

	return pred()
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}

	var buf [20]byte
	pos := len(buf)

	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}

	return string(buf[pos:])
}
