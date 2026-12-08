package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	adapter "github.com/NARUBROWN/spine/contract/http"
	"github.com/NARUBROWN/spine/core"
	spineRouter "github.com/NARUBROWN/spine/internal/router"
	"github.com/NARUBROWN/spine/pkg/boot"
	"github.com/NARUBROWN/spine/pkg/httpx"
)

// executeAdapter는 계약 Execute를 net/http 진입점으로 노출하는 최소 어댑터입니다.
type executeAdapter struct {
	handler http.Handler
	server  *http.Server
	stops   atomic.Int32
}

func newExecuteAdapter(config adapter.Config) (adapter.HTTPAdapter, error) {
	a := &executeAdapter{}
	a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := config.Execute(newProbeScope(r, w)); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
		}
	})
	a.server = &http.Server{Handler: a.handler}
	return a, nil
}

func (a *executeAdapter) StopAccepting()        { a.stops.Add(1) }
func (a *executeAdapter) Handler() http.Handler { return a.handler }
func (a *executeAdapter) Serve(listener net.Listener, _ ...adapter.ServeOption) error {
	err := a.server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) {
		return adapter.ErrServerClosed
	}
	return err
}
func (a *executeAdapter) Shutdown(ctx context.Context) error { return a.server.Shutdown(ctx) }

func executeFactory() *configurableFactory {
	return &configurableFactory{
		capabilities: adapter.Capabilities{ContractVersion: adapter.ContractVersion, NetHTTPHandler: true},
		newAdapter:   newExecuteAdapter,
	}
}

// probeScope는 Execute를 직접 구동하는 최소 HTTPContext입니다.
type probeScope struct {
	request *http.Request
	writer  *probeWriter
}

func newProbeScope(r *http.Request, w http.ResponseWriter) *probeScope {
	return &probeScope{request: r, writer: &probeWriter{writer: w}}
}

func (s *probeScope) Context() context.Context { return s.request.Context() }
func (s *probeScope) Method() string           { return s.request.Method }
func (s *probeScope) RawPath() string {
	if s.request.URL.RawPath != "" {
		return s.request.URL.RawPath
	}
	return s.request.URL.Path
}
func (s *probeScope) RawQuery() string             { return s.request.URL.RawQuery }
func (s *probeScope) Header(name string) string    { return s.request.Header.Get(name) }
func (s *probeScope) Headers() map[string][]string { return s.request.Header.Clone() }
func (s *probeScope) Body() io.Reader {
	if s.request.Body == nil {
		return http.NoBody
	}
	return s.request.Body
}
func (s *probeScope) Writer() adapter.ResponseWriter { return s.writer }

type probeWriter struct {
	writer    http.ResponseWriter
	committed bool
}

func (w *probeWriter) SetHeader(key, value string) { w.writer.Header().Set(key, value) }
func (w *probeWriter) AddHeader(key, value string) { w.writer.Header().Add(key, value) }
func (w *probeWriter) IsCommitted() bool           { return w.committed }
func (w *probeWriter) WriteStatus(status int) error {
	if !w.committed {
		w.writer.WriteHeader(status)
		w.committed = true
	}
	return nil
}
func (w *probeWriter) WriteJSON(status int, body json.RawMessage) error {
	if err := w.WriteStatus(status); err != nil {
		return err
	}
	_, err := w.writer.Write(body)
	return err
}
func (w *probeWriter) WriteString(status int, body string) error {
	if err := w.WriteStatus(status); err != nil {
		return err
	}
	_, err := io.WriteString(w.writer, body)
	return err
}
func (w *probeWriter) WriteBytes(status int, body []byte) error {
	if err := w.WriteStatus(status); err != nil {
		return err
	}
	_, err := w.writer.Write(body)
	return err
}

func assertProbe(t *testing.T, handler http.Handler, path string, status int, body string) {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
	if recorder.Code != status || recorder.Body.String() != body {
		t.Fatalf("GET %s = %d %q, want %d %q", path, recorder.Code, recorder.Body.String(), status, body)
	}
	if cache := recorder.Header().Get("Cache-Control"); cache != "no-cache" {
		t.Fatalf("GET %s Cache-Control = %q, want no-cache", path, cache)
	}
}

func TestHealthTrackerTransitions(t *testing.T) {
	tracker := newHealthTracker()
	if !tracker.live() || tracker.ready() {
		t.Fatal("준비 중에는 활성이지만 준비되지 않아야 합니다")
	}
	tracker.markReady()
	if !tracker.live() || !tracker.ready() {
		t.Fatal("준비 완료 뒤에는 활성이고 준비되어야 합니다")
	}
	tracker.markShuttingDown()
	if !tracker.live() || tracker.ready() {
		t.Fatal("종료 중에는 활성이지만 준비되지 않아야 합니다")
	}
	tracker.markClosed()
	if tracker.live() || tracker.ready() {
		t.Fatal("종료 뒤에는 활성도 준비도 아니어야 합니다")
	}
}

func TestHealthTrackerFailureIsTerminal(t *testing.T) {
	for _, readyFirst := range []bool{false, true} {
		tracker := newHealthTracker()
		if readyFirst {
			tracker.markReady()
		}
		tracker.markFailed()
		tracker.markReady()
		tracker.markShuttingDown()
		tracker.markClosed()
		if tracker.live() || tracker.ready() {
			t.Fatalf("실패는 종말 상태여야 합니다(readyFirst=%t)", readyFirst)
		}
	}
}

func TestHealthProbesReflectLifecycle(t *testing.T) {
	prepared, err := Prepare(context.Background(), Config{HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Close(context.Background()) })
	handler := preparationHandler(t, prepared)

	assertProbe(t, handler, "/healthz", http.StatusOK, `{"status":"ok"}`)
	assertProbe(t, handler, "/readyz", http.StatusOK, `{"status":"ok"}`)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodHead, "/readyz", nil))
	if recorder.Code != http.StatusOK || recorder.Body.Len() != 0 {
		t.Fatalf("HEAD /readyz = %d %q", recorder.Code, recorder.Body.String())
	}

	// 프로브가 아닌 메서드와 경로는 pipeline으로 전달합니다.
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/readyz", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("POST /readyz = %d, want pipeline 404", recorder.Code)
	}
	recorder = httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/unknown", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("GET /unknown = %d, want 404", recorder.Code)
	}
}

func TestHealthProbesStayUnreadyDuringAndAfterShutdown(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	prepared, err := Prepare(context.Background(), Config{
		HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
		ShutdownHooks:   []any{func(context.Context) error { close(started); <-release; return nil }},
		ShutdownTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := preparationHandler(t, prepared)
	closeDone := make(chan error, 1)
	go func() { closeDone <- prepared.Close(context.Background()) }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("종료 훅이 시작되지 않았습니다")
	}
	// 종료 중 도착한 프로브는 오류가 아니라 안정적인 미준비 응답을 반환합니다.
	assertProbe(t, handler, "/readyz", http.StatusServiceUnavailable, `{"status":"unavailable"}`)
	assertProbe(t, handler, "/healthz", http.StatusOK, `{"status":"ok"}`)
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	assertProbe(t, handler, "/readyz", http.StatusServiceUnavailable, `{"status":"unavailable"}`)
	assertProbe(t, handler, "/healthz", http.StatusServiceUnavailable, `{"status":"unavailable"}`)
	// 반복 Close는 같은 결과를 유지합니다.
	if err := prepared.Close(context.Background()); err != nil {
		t.Fatalf("repeated Close: %v", err)
	}
}

func TestConcurrentCloseRunsCleanupOnce(t *testing.T) {
	var hooks, publishers atomic.Int32
	prepared, err := Prepare(context.Background(), Config{
		HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
		ShutdownHooks: []any{func(context.Context) error { hooks.Add(1); time.Sleep(10 * time.Millisecond); return nil }},
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared.publishers = append(prepared.publishers, publisherCloser{name: "test", close: func(context.Context) error { publishers.Add(1); return nil }})
	const callers = 32
	errs := make([]error, callers)
	var waits sync.WaitGroup
	for i := range errs {
		waits.Add(1)
		go func(i int) {
			defer waits.Done()
			errs[i] = prepared.Close(context.Background())
		}(i)
	}
	waits.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("Close[%d]: %v", i, err)
		}
	}
	if hooks.Load() != 1 || publishers.Load() != 1 {
		t.Fatalf("동시 Close는 훅과 발행기 정리를 한 번만 실행해야 합니다: %d/%d", hooks.Load(), publishers.Load())
	}
	assertProbe(t, preparationHandler(t, prepared), "/readyz", http.StatusServiceUnavailable, `{"status":"unavailable"}`)
}

func TestShutdownHooksRunInRegistrationOrderBeforePublisherClose(t *testing.T) {
	var mu sync.Mutex
	var order []string
	record := func(name string) func(context.Context) error {
		return func(context.Context) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, name)
			return nil
		}
	}
	prepared, err := Prepare(context.Background(), Config{
		HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
		ShutdownHooks: []any{record("first"), record("second"), record("third")},
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared.publishers = append(prepared.publishers, publisherCloser{name: "test", close: record("publisher")})
	if err := prepared.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "first,second,third,publisher" {
		t.Fatalf("정리 순서 = %v", order)
	}
}

func TestShutdownTimeoutStillReleasesResources(t *testing.T) {
	never := make(chan struct{})
	var hooks, publishers atomic.Int32
	prepared, err := Prepare(context.Background(), Config{
		HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
		ShutdownHooks:   []any{func(context.Context) error { hooks.Add(1); <-never; return nil }},
		ShutdownTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared.publishers = append(prepared.publishers, publisherCloser{name: "test", close: func(context.Context) error { publishers.Add(1); return nil }})
	start := time.Now()
	err = prepared.Close(context.Background())
	elapsed := time.Since(start)
	if !errors.Is(err, ErrShutdownTimeout) {
		t.Fatalf("기한 초과 원인을 보고해야 합니다: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("정리가 기한을 크게 초과했습니다: %v", elapsed)
	}
	if publishers.Load() != 1 {
		t.Fatal("기한 초과 뒤에도 발행기 닫기를 시도해야 합니다")
	}
	// 기한을 넘긴 훅은 이미 호출됐으므로 남은 정리에서 다시 실행하지 않습니다.
	time.Sleep(50 * time.Millisecond)
	if hooks.Load() != 1 {
		t.Fatalf("기한 초과 훅 호출 = %d, want 1", hooks.Load())
	}
}

func TestIdleShutdownStaysWithinTimeoutBudget(t *testing.T) {
	var stopped atomic.Int32
	transport := callbackTransport{stop: func(context.Context) error { stopped.Add(1); return nil }}
	prepared, err := Prepare(context.Background(), Config{
		HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
		CustomTransports: []core.CustomTransport{transport},
		ShutdownTimeout:  time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := prepared.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 1200*time.Millisecond {
		t.Fatalf("유휴 종료가 기한의 1.2배를 초과했습니다: %v", elapsed)
	}
	if stopped.Load() != 1 {
		t.Fatal("transport 정리가 실행되어야 합니다")
	}
}

func TestRunContextProbesAndShutdownBudget(t *testing.T) {
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := reserved.Addr().String()
	if err := reserved.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- RunContext(ctx, Config{
			Address: address, HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory(),
			EnableGracefulShutdown: true, ShutdownTimeout: time.Second,
		})
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		response, getErr := http.Get("http://" + address + "/readyz")
		if getErr == nil {
			_ = response.Body.Close()
			if response.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("준비 프로브가 준비됨을 보고하지 않았습니다")
		}
		time.Sleep(10 * time.Millisecond)
	}
	start := time.Now()
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("취소 뒤 RunContext: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("RunContext가 종료 예산 안에 반환하지 않았습니다")
	}
	if elapsed := time.Since(start); elapsed > 1200*time.Millisecond {
		t.Fatalf("유휴 종료가 기한의 1.2배를 초과했습니다: %v", elapsed)
	}
	reused, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("종료 뒤 주소를 다시 사용할 수 있어야 합니다: %v", err)
	}
	_ = reused.Close()
}

func TestReadinessProbeLatencyUnderConcurrency(t *testing.T) {
	prepared, err := Prepare(context.Background(), Config{HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Close(context.Background()) })
	handler := preparationHandler(t, prepared)

	const workers = 200
	const maxSamplesPerWorker = 20000
	latencies := make([][]time.Duration, workers)
	stop := time.Now().Add(1500 * time.Millisecond)
	var waits sync.WaitGroup
	for w := range workers {
		waits.Add(1)
		go func(w int) {
			defer waits.Done()
			request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
			for time.Now().Before(stop) {
				recorder := httptest.NewRecorder()
				start := time.Now()
				handler.ServeHTTP(recorder, request)
				elapsed := time.Since(start)
				if recorder.Code != http.StatusOK {
					t.Errorf("준비 프로브 = %d", recorder.Code)
					return
				}
				if len(latencies[w]) < maxSamplesPerWorker {
					latencies[w] = append(latencies[w], elapsed)
				}
			}
		}(w)
	}
	waits.Wait()
	var all []time.Duration
	for _, samples := range latencies {
		all = append(all, samples...)
	}
	if len(all) == 0 {
		t.Fatal("표본이 없습니다")
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	percentile := func(p float64) time.Duration {
		return all[int(p*float64(len(all)-1))]
	}
	p95, p99 := percentile(0.95), percentile(0.99)
	t.Logf("준비 프로브 지연: samples=%d p95=%v p99=%v", len(all), p95, p99)
	if p95 > 20*time.Millisecond {
		t.Fatalf("준비 프로브 P95 = %v, 20ms 이하여야 합니다", p95)
	}
	if p99 > 50*time.Millisecond {
		t.Fatalf("준비 프로브 P99 = %v, 50ms 이하여야 합니다", p99)
	}
}

func TestHealthProbePathValidation(t *testing.T) {
	base := func() Config {
		return Config{HTTP: &boot.HTTPOptions{}, HTTPAdapterFactory: executeFactory()}
	}
	config := base()
	config.HTTP.Health.LivenessPath = "healthz"
	if err := Validate(config); err == nil || !strings.Contains(err.Error(), "HEALTH_PATH_INVALID") {
		t.Fatalf("상대 프로브 경로를 거부해야 합니다: %v", err)
	}
	config = base()
	config.HTTP.Health.LivenessPath = "/same"
	config.HTTP.Health.ReadinessPath = "/same"
	if err := Validate(config); err == nil || !strings.Contains(err.Error(), "HEALTH_PATH_CONFLICT") {
		t.Fatalf("같은 프로브 경로를 거부해야 합니다: %v", err)
	}
	config = base()
	config.Routes = []spineRouter.RouteSpec{{Method: "GET", Path: "/healthz", Handler: (*testController).Handle}}
	if err := Validate(config); err == nil || !strings.Contains(err.Error(), "HEALTH_PATH_CONFLICT") {
		t.Fatalf("앱 경로와의 충돌을 보고해야 합니다: %v", err)
	}
	config.HTTP.Health.Disabled = true
	if err := Validate(config); err != nil {
		t.Fatalf("프로브를 끄면 앱이 같은 경로를 사용할 수 있습니다: %v", err)
	}
}

func TestHealthProbeCustomAndDisabledPaths(t *testing.T) {
	prepared, err := Prepare(context.Background(), Config{
		HTTP:               &boot.HTTPOptions{Health: boot.HealthOptions{LivenessPath: "/live", ReadinessPath: "/ready"}},
		HTTPAdapterFactory: executeFactory(),
	})
	if err != nil {
		t.Fatal(err)
	}
	handler := preparationHandler(t, prepared)
	assertProbe(t, handler, "/live", http.StatusOK, `{"status":"ok"}`)
	assertProbe(t, handler, "/ready", http.StatusOK, `{"status":"ok"}`)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("기본 경로는 제공하지 않아야 합니다: %d", recorder.Code)
	}
	_ = prepared.Close(context.Background())
}

type healthUserController struct{}

func (*healthUserController) Home() httpx.Binary {
	return httpx.Binary{ContentType: "text/plain", Data: []byte("user health")}
}

func TestHealthProbeDisabledAllowsUserRoute(t *testing.T) {
	prepared, err := Prepare(context.Background(), Config{
		HTTP:               &boot.HTTPOptions{Health: boot.HealthOptions{Disabled: true}},
		HTTPAdapterFactory: executeFactory(),
		Constructors:       []any{func() *healthUserController { return &healthUserController{} }},
		Routes:             []spineRouter.RouteSpec{{Method: "GET", Path: "/healthz", Handler: (*healthUserController).Home}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = prepared.Close(context.Background()) })
	recorder := httptest.NewRecorder()
	preparationHandler(t, prepared).ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusOK || recorder.Body.String() != "user health" {
		t.Fatalf("사용자 경로가 응답해야 합니다: %d %q", recorder.Code, recorder.Body.String())
	}
}
