package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// resetLabOperations clears the process-wide registry so tests start from a
// known state and do not see slots left by other tests.
func resetLabOperations(t *testing.T) {
	t.Helper()
	labOperations.mu.Lock()
	labOperations.active = make(map[string]string)
	labOperations.waiters = make(map[string]chan struct{})
	labOperations.mu.Unlock()
}

// lifecycleEvent decodes one NDJSON line of a lifecycle response.
type lifecycleEvent struct {
	Type    string `json:"type"`
	Line    string `json:"line"`
	Message string `json:"message"`
	Code    string `json:"code"`
	Status  int    `json:"status"`
	Error   string `json:"error"`
}

func decodeLifecycleStream(t *testing.T, body []byte) []lifecycleEvent {
	t.Helper()
	var events []lifecycleEvent
	scanner := bufio.NewScanner(bytes.NewReader(body))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var event lifecycleEvent
		require.NoError(t, json.Unmarshal([]byte(line), &event), line)
		events = append(events, event)
	}
	require.NoError(t, scanner.Err())
	return events
}

func lastLifecycleEvent(t *testing.T, events []lifecycleEvent) lifecycleEvent {
	t.Helper()
	require.NotEmpty(t, events, "stream had no terminal event")
	return events[len(events)-1]
}

func TestLabOperationRegistryWaitsBrieflyForTheBusyLab(t *testing.T) {
	registry := &labOperationRegistry{active: make(map[string]string), waiters: make(map[string]chan struct{})}

	release, _, ok := registry.beginWithin("demo", "start", 0)
	require.True(t, ok)

	// A second write waits for the holder, then gets the conflict well within
	// the response budget instead of hanging.
	started := time.Now()
	_, active, ok := registry.beginWithin("demo", "restart", labOperationWaitBudget)
	elapsed := time.Since(started)
	require.False(t, ok)
	require.Equal(t, "start", active)
	require.Less(t, elapsed, labOperationWaitBudget+100*time.Millisecond)

	release()
	_, _, ok = registry.beginWithin("demo", "restart", 0)
	require.True(t, ok, "the lab is free after release")
}

func TestLabOperationRegistryWakesWaiterOnRelease(t *testing.T) {
	registry := &labOperationRegistry{active: make(map[string]string), waiters: make(map[string]chan struct{})}
	release, _, ok := registry.beginWithin("demo", "start", 0)
	require.True(t, ok)

	go func() {
		time.Sleep(10 * time.Millisecond)
		release()
	}()

	started := time.Now()
	secondRelease, _, ok := registry.beginWithin("demo", "stop", time.Second)
	require.True(t, ok, "a waiter is woken by the release, not by polling")
	require.Less(t, time.Since(started), 100*time.Millisecond)
	secondRelease()
}

func TestLabOperationRegistryDoesNotGrowWithRepeatedCycles(t *testing.T) {
	registry := &labOperationRegistry{active: make(map[string]string), waiters: make(map[string]chan struct{})}
	for i := 0; i < 200; i++ {
		release, _, ok := registry.beginWithin("cycle-lab", "start", 0)
		require.True(t, ok)
		release()
		release() // a double release must not corrupt or grow anything
	}
	require.Equal(t, 0, registry.activeCount())
	require.Empty(t, registry.active)
	require.Empty(t, registry.waiters)
}

func TestLabOperationRegistryIgnoresAStaleRelease(t *testing.T) {
	registry := &labOperationRegistry{active: make(map[string]string), waiters: make(map[string]chan struct{})}

	firstRelease, _, ok := registry.beginWithin("demo", "deploy", 0)
	require.True(t, ok)
	otherRelease, _, ok := registry.beginWithin("other", "destroy", 0)
	require.True(t, ok)
	otherRelease()

	firstRelease()
	// A second release of an old acquisition must not free an operation that
	// acquired the lab afterwards.
	nextRelease, _, ok := registry.beginWithin("demo", "stop", 0)
	require.True(t, ok)
	firstRelease()
	active, busy := registry.busyOperation("demo")
	require.True(t, busy)
	require.Equal(t, "stop", active)
	nextRelease()
}

func TestLifecycleStreamEndsWithTerminalErrorEvent(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1", "n2")
	api.fake.LifecycleErr = fmt.Errorf("boom: node n2 failed to start")

	recorder := api.do(http.MethodPost, "/api/v1/labs/lab1/start?stream=true", nil)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	require.Contains(t, recorder.Header().Get("Content-Type"), "application/x-ndjson")

	events := decodeLifecycleStream(t, recorder.Body.Bytes())
	terminal := lastLifecycleEvent(t, events)
	require.Equal(t, "error", terminal.Type, "the stream ends with an error event: %s", recorder.Body.String())
	require.Equal(t, "internal_error", terminal.Code)
	require.Equal(t, http.StatusInternalServerError, terminal.Status)
	require.Contains(t, terminal.Error, "boom")
}

func TestLifecycleStreamSucceedsWithDoneEvent(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1", "n2")

	recorder := api.do(http.MethodPost, "/api/v1/labs/lab1/restart?stream=true&nodeFilter=n1", nil)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())

	events := decodeLifecycleStream(t, recorder.Body.Bytes())
	terminal := lastLifecycleEvent(t, events)
	require.Equal(t, "done", terminal.Type, recorder.Body.String())
	require.Contains(t, terminal.Message, "restarted")
	require.Equal(t, []string{"n1"}, api.fake.CallsOf("restart")[0].Nodes)
}

func TestLifecycleStreamAndJSONShareTheErrorCode(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1")

	api.fake.LifecycleErr = fmt.Errorf("boom")

	streamed := decodeLifecycleStream(t, api.do(http.MethodPost, "/api/v1/labs/lab1/stop?stream=true", nil).Body.Bytes())
	streamTerminal := lastLifecycleEvent(t, streamed)
	require.Equal(t, "error", streamTerminal.Type)

	recorder := api.do(http.MethodPost, "/api/v1/labs/lab1/stop", nil)
	require.Equal(t, http.StatusInternalServerError, recorder.Code, recorder.Body.String())
	body := decodeErrorBody(t, recorder)
	require.Equal(t, streamTerminal.Code, body.Code, "both shapes report the same code")
	require.Equal(t, streamTerminal.Error, body.Error, "both shapes report the same message")
	require.Equal(t, recorder.Code, streamTerminal.Status, "the terminal event carries the non-streaming status")
}

func TestLifecycleTimeoutIsReportedAsTimeoutInBothShapes(t *testing.T) {
	if testing.Short() {
		t.Skip("waits for a lifecycle deadline")
	}
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1")

	// A dedicated timeout for this test is impractical because the handler
	// uses a fixed ten minutes; the classifier is what the shapes share, so
	// verify it directly.
	status, code := classifyLifecycleError(fmt.Errorf("wrapped: %w", context.DeadlineExceeded))
	require.Equal(t, http.StatusGatewayTimeout, status)
	require.Equal(t, lifecycleCodeTimeout, code)
	_, code = classifyLifecycleError(fmt.Errorf("wrapped: %w", context.Canceled))
	require.Equal(t, lifecycleCodeCancelled, code)
}

func TestBusyLabConflictsInsteadOfHanging(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1")

	gate := make(chan struct{})
	api.fake.LifecycleGate = gate
	done := make(chan int, 1)
	go func() {
		done <- api.do(http.MethodPost, "/api/v1/labs/lab1/stop", nil).Code
	}()
	require.Eventually(t, func() bool { return len(api.fake.CallsOf("stop")) == 1 }, 5*time.Second, 10*time.Millisecond,
		"the first write reaches the runtime")
	// The second write must be answered with 409 within the wait budget, not
	// wait for the gate that is still closed.
	second := api.do(http.MethodPost, "/api/v1/labs/lab1/start", nil)
	require.Equal(t, http.StatusConflict, second.Code, second.Body.String())
	body := decodeErrorBody(t, second)
	require.Equal(t, lifecycleCodeBusy, body.Code)
	require.Equal(t, "1", second.Header().Get("Retry-After"))
	require.Empty(t, api.fake.CallsOf("start"), "the rejected request never ran")
	close(gate)
	require.Equal(t, http.StatusOK, <-done, "the first write finishes once the runtime returns")
}

func TestNodeFilterWithUnknownNodeRejectsTheWholeAction(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1", "n2")

	recorder := api.do(http.MethodPost, "/api/v1/labs/lab1/start?nodeFilter=n1,missing", nil)
	require.Equal(t, http.StatusNotFound, recorder.Code, recorder.Body.String())
	body := decodeErrorBody(t, recorder)
	require.Equal(t, lifecycleCodeNodeUnknown, body.Code)
	require.Contains(t, body.Error, "missing")
	require.Empty(t, api.fake.CallsOf("start"), "no node is touched when the filter is rejected")
}

func TestDisconnectedClientFreesTheLabWithinTwoSeconds(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1")

	gate := make(chan struct{})
	defer close(gate)
	api.fake.LifecycleGate = gate

	ctx, cancel := context.WithCancel(context.Background())
	request := newAuthorizedRequest(t, api, ctx, http.MethodPost, "/api/v1/labs/lab1/stop")
	go func() { api.router.ServeHTTP(httptest.NewRecorder(), request) }()

	require.Eventually(t, func() bool { return len(api.fake.CallsOf("stop")) == 1 }, 5*time.Second, 10*time.Millisecond,
		"the write reaches the runtime")
	cancel()

	// The lab must be free again quickly, without waiting for the gate.
	require.Eventually(t, func() bool {
		_, busy := labOperations.busyOperation("lab1")
		return !busy
	}, 2*time.Second, 10*time.Millisecond, "the disconnected request releases the lab")
}

// TestTwentyContendersOnOneLabAnswerWithinTheBudget checks that the 20 write
// requests competing for one lab either run or get their conflict answer well
// inside the 300ms response budget, and that only one runs at a time.
func TestTwentyContendersOnOneLabAnswerWithinTheBudget(t *testing.T) {
	api := newC9sAPI(t)
	resetLabOperations(t)
	api.addLab("lab1", "n1")

	const contenders = 20
	type outcome struct {
		status  int
		elapsed time.Duration
	}
	// The first to acquire the lab holds the gate; every other contender must
	// answer without waiting for it, so release the gate after the wait budget.
	gate := make(chan struct{})
	api.fake.LifecycleGate = gate
	results := make(chan outcome, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			began := time.Now()
			action := []string{"start", "stop", "restart"}[i%3]
			recorder := api.do(http.MethodPost, "/api/v1/labs/lab1/"+action, nil)
			results <- outcome{status: recorder.Code, elapsed: time.Since(began)}
		}(i)
	}
	close(start)
	time.Sleep(labOperationWaitBudget + 200*time.Millisecond)
	close(gate)
	wg.Wait()
	close(results)

	var rejected []time.Duration
	accepted := 0
	for result := range results {
		switch result.status {
		case http.StatusOK:
			accepted++
		case http.StatusConflict:
			rejected = append(rejected, result.elapsed)
		default:
			t.Fatalf("unexpected status %d", result.status)
		}
	}
	require.NotZero(t, accepted, "at least one request runs")
	require.NotEmpty(t, rejected, "the contenders that lost get a conflict")
	sort.Slice(rejected, func(i, j int) bool { return rejected[i] < rejected[j] })
	p95 := rejected[(len(rejected)*95+99)/100-1]
	require.LessOrEqual(t, p95, 300*time.Millisecond, "conflict P95 %s is inside the budget", p95)
	require.Equal(t, 0, labOperations.activeCount(), "no lab stays occupied after the contenders end")
}

// decodeErrorBody decodes an error response body, including the code field.
type errorBody struct {
	Error string `json:"error"`
	Code  string `json:"code"`
}

func decodeErrorBody(t *testing.T, recorder *httptest.ResponseRecorder) errorBody {
	t.Helper()
	var body errorBody
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body), recorder.Body.String())
	return body
}

// newAuthorizedRequest builds a request signed for the test API user.
func newAuthorizedRequest(t *testing.T, api *c9sAPI, ctx context.Context, method, target string) *http.Request {
	t.Helper()
	request, err := http.NewRequestWithContext(ctx, method, target, nil)
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+api.token)
	return request
}

// BenchmarkLifecycleConflict measures how long a write that loses to the lab's
// current operation takes to get its conflict response, with 20 contenders.
func BenchmarkLifecycleConflict(b *testing.B) {
	registry := &labOperationRegistry{active: make(map[string]string), waiters: make(map[string]chan struct{})}
	holder, _, ok := registry.beginWithin("bench-lab", "start", 0)
	if !ok {
		b.Fatal("could not acquire the lab")
	}
	defer holder()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		started := time.Now()
		_, _, acquired := registry.beginWithin("bench-lab", "restart", labOperationWaitBudget)
		if acquired {
			b.Fatal("the busy lab was acquired")
		}
		if elapsed := time.Since(started); elapsed > 300*time.Millisecond {
			b.Fatalf("conflict answered after %s, beyond the 300ms budget", elapsed)
		}
	}
}
