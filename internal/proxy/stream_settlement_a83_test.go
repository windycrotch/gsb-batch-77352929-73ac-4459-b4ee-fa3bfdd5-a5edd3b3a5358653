package proxy

// 本文件是「流式转发中断后的用量结算与健康状态收敛」验收回归测试，覆盖：
//
//   - TestStreamCutGracefulSettlement / TestStreamCutResetSettlement：
//     上游发出若干帧（含 usage 帧）后优雅 EOF / 连接重置断流 → 客户端收到
//     合成的 data: [DONE]、无残缺 JSON 帧；用量按最后一帧 usage 结算且
//     成本非零；上游被记一次故障；流水恰好一条。
//   - TestStreamCompleteBaseline：完整流不回归（原生 [DONE] + usage + 成功健康）。
//   - TestStreamClientCancelNotFaultAndNoFailover：客户端中途取消 → 499 记账、
//     不计上游健康故障、不尝试第二个候选。
//   - TestStreamConcurrent50Cut20LedgerAndBudget：同一 Key 50 并发（20 个按
//     test_seq 脚本断流）→ 50 条流水与 50 个客户端结果按唯一 token 一一对应、
//     无重复记账；P95 <= 3s；进程 RSS 增量 <= 64MB；健康错误计数恰为 20。
//   - TestHealthRecoveryAfterCooldown：熔断冷却到期后上游自动重新进入候选，
//     恢复成功后健康态清零（无需重启）。
//   - BenchmarkStreamConcurrent：上述 50/20 批次的可重复压测入口
//     （对应 toolchainProbe: go test ./internal/proxy/ -bench BenchmarkStreamConcurrent）。
//
// 所有辅助标识符均以 a83 前缀命名，避免与外部注入的验收测试同包冲突。

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/erishen/tsm-hub/internal/quota"
	"github.com/erishen/tsm-hub/internal/router"
	"github.com/erishen/tsm-hub/internal/skills"
	"github.com/erishen/tsm-hub/internal/store"
)

// a83 断流模拟模式。
const (
	a83ModeFull        int32 = 0 // 完整流：内容帧 + usage + 原生 [DONE]
	a83ModeCutGraceful int32 = 1 // 发完帧后 handler 正常返回（优雅 EOF，无 [DONE]）
	a83ModeCutReset    int32 = 2 // 发完帧后 hijack 并关闭连接（连接重置）
	a83ModeSlow        int32 = 3 // 慢速持续推帧，供客户端中途取消
)

// a83Mock 是脚本化的 OpenAI 兼容 SSE 上游。
type a83Mock struct {
	mu         sync.Mutex
	hits       int
	mode       atomic.Int32
	cutSeq     map[int]bool // 批次脚本：这些 test_seq 优雅断流
	resetSeq   map[int]bool // 批次脚本：这些 test_seq 重置断流
	frameDelay time.Duration
	frames     int
}

func (m *a83Mock) setMode(mode int32) { m.mode.Store(mode) }

func (m *a83Mock) setCutSeq(seq map[int]bool) {
	m.mu.Lock()
	m.cutSeq = seq
	m.mu.Unlock()
}

func (m *a83Mock) hitCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hits
}

func (m *a83Mock) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req map[string]any
	_ = json.Unmarshal(body, &req)
	seq := 0
	if v, ok := req["test_seq"].(float64); ok {
		seq = int(v)
	}
	m.mu.Lock()
	m.hits++
	cutSeq := m.cutSeq
	resetSeq := m.resetSeq
	delay := m.frameDelay
	frames := m.frames
	m.mu.Unlock()
	if frames <= 0 {
		frames = 3
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	writeFrame := func(v any) bool {
		b, err := json.Marshal(v)
		if err != nil {
			return false
		}
		if _, err := io.WriteString(w, "data: "+string(b)+"\n\n"); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}
		return true
	}
	contentFrame := func() map[string]any {
		return map[string]any{"choices": []any{map[string]any{
			"delta": map[string]any{"content": "tok"},
		}}}
	}

	if m.mode.Load() == a83ModeSlow {
		// 首帧立即到达，之后按 delay 持续推流，直到连接被取消/写入失败。
		for i := 0; i < 200; i++ {
			if !writeFrame(contentFrame()) {
				return
			}
			if delay > 0 {
				time.Sleep(delay)
			}
		}
		return
	}

	for i := 0; i < frames; i++ {
		if !writeFrame(contentFrame()) {
			return
		}
		if delay > 0 {
			time.Sleep(delay)
		}
	}
	// 唯一 usage：token 数由 test_seq 派生，使每条流水可与客户端结果一一对应。
	pt, ct := 1000+seq, 100+seq
	usage := map[string]any{
		"choices": []any{},
		"usage": map[string]any{
			"prompt_tokens":     pt,
			"completion_tokens": ct,
			"total_tokens":      pt + ct,
		},
	}
	if !writeFrame(usage) {
		return
	}

	cut, reset := false, false
	switch m.mode.Load() {
	case a83ModeCutGraceful:
		cut = true
	case a83ModeCutReset:
		cut, reset = true, true
	case a83ModeFull:
		// 落到底下的完整 [DONE]
	}
	if !cut && cutSeq != nil && cutSeq[seq] {
		cut = true
	}
	if !cut && resetSeq != nil && resetSeq[seq] {
		cut, reset = true, true
	}
	if cut {
		if reset {
			// 模拟上游进程崩溃/中间设备 RST：hijack 后直接关连接。
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
		}
		// 优雅断流：handler 返回，net/http 结束响应流（对端读到 EOF，无 [DONE]）。
		return
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
}

// a83SSE 是对客户端实际收到的 SSE 字节的解析结果。
type a83SSE struct {
	gotDone    bool
	doneCount  int
	jsonFrames int
	badFrames  []string
	prompt     int
	completion int
	total      int
	sawUsage   bool
}

func parseA83SSE(data []byte) a83SSE {
	var out a83SSE
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			out.gotDone = true
			out.doneCount++
			continue
		}
		var chunk struct {
			Usage *usageObj `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			out.badFrames = append(out.badFrames, payload)
			continue
		}
		out.jsonFrames++
		if chunk.Usage != nil {
			out.sawUsage = true
			out.prompt = chunk.Usage.PromptTokens
			out.completion = chunk.Usage.CompletionTokens
			out.total = chunk.Usage.TotalTokens
			if out.total == 0 {
				out.total = out.prompt + out.completion
			}
		}
	}
	return out
}

// a83Harness 组装一套真实的 store/router/tracker/recorder/proxy + mock 上游。
type a83Harness struct {
	t        testing.TB
	dir      string
	usageDir string
	st       *store.Store
	rec      *quota.Recorder
	h        *router.Tracker
	rt       *router.Router
	p        *Proxy
	key      store.APIKey
	mock     *a83Mock
	up       *httptest.Server
}

func buildA83Harness(tb testing.TB, dir string, cleanup func(func()), threshold, cooldownSec int, mock *a83Mock) *a83Harness {
	tb.Helper()
	if mock == nil {
		mock = &a83Mock{}
	}
	st, err := store.New(filepath.Join(dir, "config.json"))
	if err != nil {
		tb.Fatalf("store: %v", err)
	}
	if err := st.Update(func(c *store.Config) error {
		c.Settings.DefaultTimeoutMS = 15000
		c.Settings.MaxBodyBytes = 1 << 20
		c.Settings.Pricing = map[string]store.Price{
			"m":       {InputPer1K: 0.001, OutputPer1K: 0.002},
			"default": {InputPer1K: 0.001, OutputPer1K: 0.002},
		}
		// 关闭网关 agent 循环与确定性快路径，直接走 Handle→attempt→streamResponse。
		c.Settings.Agent = store.AgentCfg{Disabled: true}
		c.Settings.Fastpath.Enabled = false
		return nil
	}); err != nil {
		tb.Fatalf("settings: %v", err)
	}
	up := httptest.NewServer(mock)
	cleanup(up.Close)
	if err := st.UpsertProvider(store.Provider{
		ID: "a83up", Name: "A83 Primary", BaseURL: up.URL + "/v1",
		APIKey: "sk-a83-up", Models: []string{"m"}, Enabled: true,
		Weight: 100, Priority: 1, TimeoutMS: 15000,
	}); err != nil {
		tb.Fatalf("upsert provider: %v", err)
	}
	if err := st.UpsertRoute(store.Route{
		Model: "m", Strategy: "failover",
		Targets: []store.RouteTarget{{ProviderID: "a83up", Model: "m", Priority: 1}},
	}); err != nil {
		tb.Fatalf("upsert route: %v", err)
	}
	usageDir := filepath.Join(dir, "usage")
	rec, err := quota.NewRecorder(usageDir)
	if err != nil {
		tb.Fatalf("recorder: %v", err)
	}
	cleanup(func() { _ = rec.Close() })
	h := router.NewTracker(threshold, cooldownSec)
	rt := router.New(st, h)
	p := New(st, rt, h, rec, skills.New(""))
	cleanup(p.Close)
	return &a83Harness{
		t: tb, dir: dir, usageDir: usageDir, st: st, rec: rec,
		h: h, rt: rt, p: p,
		key:  store.APIKey{ID: "k-a83", Name: "a83-key", Enabled: true},
		mock: mock, up: up,
	}
}

func newA83Harness(t *testing.T, threshold, cooldownSec int, mock *a83Mock) *a83Harness {
	t.Helper()
	return buildA83Harness(t, t.TempDir(), t.Cleanup, threshold, cooldownSec, mock)
}

// addA83Provider 追加一个候选并把路由改为 [a83up(prio1), id(prioPrio)]。
func (h *a83Harness) addA83Provider(id string, prio int, mock *a83Mock) *httptest.Server {
	h.t.Helper()
	up := httptest.NewServer(mock)
	h.t.Cleanup(up.Close)
	if err := h.st.UpsertProvider(store.Provider{
		ID: id, Name: id, BaseURL: up.URL + "/v1",
		APIKey: "sk-a83-" + id, Models: []string{"m"}, Enabled: true,
		Weight: 100, Priority: prio, TimeoutMS: 15000,
	}); err != nil {
		h.t.Fatalf("upsert %s: %v", id, err)
	}
	if err := h.st.UpsertRoute(store.Route{
		Model: "m", Strategy: "failover",
		Targets: []store.RouteTarget{
			{ProviderID: "a83up", Model: "m", Priority: 1},
			{ProviderID: id, Model: "m", Priority: prio},
		},
	}); err != nil {
		h.t.Fatalf("rewrite route: %v", err)
	}
	return up
}

func a83ChatBody(seq int) []byte {
	return []byte(fmt.Sprintf(`{"model":"m","stream":true,"test_seq":%d,"messages":[{"role":"user","content":"hi"}]}`, seq))
}

// a83HandleOnce 走完整 Proxy.Handle（内存 ResponseRecorder，真实 TCP 上游）。
func (h *a83Harness) a83HandleOnce(seq int) (*httptest.ResponseRecorder, Result) {
	h.t.Helper()
	body := a83ChatBody(seq)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
	rec := httptest.NewRecorder()
	res := h.p.Handle(rec, req, h.key, "/v1/chat/completions", body)
	return rec, res
}

// a83ReadLedger 读取 usage 目录下全部 JSONL 流水。
func a83ReadLedger(t *testing.T, usageDir string) []store.UsageRecord {
	t.Helper()
	entries, err := os.ReadDir(usageDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read usage dir: %v", err)
	}
	var rows []store.UsageRecord
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		f, err := os.Open(filepath.Join(usageDir, e.Name()))
		if err != nil {
			t.Fatalf("open ledger: %v", err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
		for sc.Scan() {
			var rec store.UsageRecord
			if err := json.Unmarshal(sc.Bytes(), &rec); err == nil {
				rows = append(rows, rec)
			}
		}
		_ = f.Close()
	}
	return rows
}

// a83ExpectedTotal 由 test_seq 派生的 usage total（与 mock 一致）。
func a83ExpectedTotal(seq int) int { return 1100 + 2*seq }

// TestStreamCutGracefulSettlement 验证「上游发帧后优雅断流（EOF 无 DONE）」：
// 补终止帧、按最后 usage 结算、记一次故障、一条流水、成本非零。
func TestStreamCutGracefulSettlement(t *testing.T) {
	mock := &a83Mock{}
	mock.setMode(a83ModeCutGraceful)
	h := newA83Harness(t, 3, 60, mock)

	rec, res := h.a83HandleOnce(7)
	if res.Status != http.StatusOK {
		t.Fatalf("res.Status = %d, want 200 (headers already committed)", res.Status)
	}
	if !res.ProviderFault || res.ClientAbort {
		t.Fatalf("outcome = ProviderFault=%v ClientAbort=%v Err=%q, want upstream fault",
			res.ProviderFault, res.ClientAbort, res.Err)
	}
	if !strings.Contains(res.Err, "without [DONE]") {
		t.Fatalf("Err = %q, want truncated-without-DONE classification", res.Err)
	}
	parsed := parseA83SSE(rec.Body.Bytes())
	if !parsed.gotDone {
		t.Fatalf("client stream missing terminal [DONE]; body=%q", rec.Body.String())
	}
	if len(parsed.badFrames) != 0 {
		t.Fatalf("client received malformed/partial JSON frames: %v", parsed.badFrames)
	}
	if parsed.total != a83ExpectedTotal(7) || parsed.prompt != 1007 || parsed.completion != 107 {
		t.Fatalf("settled usage = pt=%d ct=%d total=%d, want 1007/107/%d",
			parsed.prompt, parsed.completion, parsed.total, a83ExpectedTotal(7))
	}
	if res.TotalTokens != a83ExpectedTotal(7) {
		t.Fatalf("Result.TotalTokens = %d, want %d", res.TotalTokens, a83ExpectedTotal(7))
	}
	if mock.hitCount() != 1 {
		t.Fatalf("upstream hits = %d, want exactly 1 (no failover after frames)", mock.hitCount())
	}
	if got := h.h.Health("a83up").Errors; got != 1 {
		t.Fatalf("health errors = %d, want 1", got)
	}
	rows := a83ReadLedger(t, h.usageDir)
	if len(rows) != 1 {
		t.Fatalf("ledger rows = %d, want exactly 1 (no duplicate accounting)", len(rows))
	}
	r := rows[0]
	if r.KeyID != h.key.ID || r.ProviderID != "a83up" || !r.Stream {
		t.Fatalf("ledger row identity mismatch: %+v", r)
	}
	if r.Status != http.StatusOK || r.TotalTokens != a83ExpectedTotal(7) {
		t.Fatalf("ledger status/tokens = %d/%d, want 200/%d", r.Status, r.TotalTokens, a83ExpectedTotal(7))
	}
	if r.CostUSD <= 0 {
		t.Fatalf("cost = %.6f, want nonzero cost from received usage", r.CostUSD)
	}
	if r.Error == "" {
		t.Fatalf("ledger error empty; cut must be explainable in the usage stream")
	}
}

// TestStreamCutResetSettlement 验证「连接被重置」式断流同样收敛（hijack close）。
func TestStreamCutResetSettlement(t *testing.T) {
	mock := &a83Mock{}
	mock.setMode(a83ModeCutReset)
	h := newA83Harness(t, 3, 60, mock)

	rec, res := h.a83HandleOnce(11)
	if !res.ProviderFault || res.ClientAbort {
		t.Fatalf("outcome = ProviderFault=%v ClientAbort=%v Err=%q", res.ProviderFault, res.ClientAbort, res.Err)
	}
	parsed := parseA83SSE(rec.Body.Bytes())
	if !parsed.gotDone || len(parsed.badFrames) != 0 {
		t.Fatalf("reset cut: gotDone=%v bad=%v body=%q", parsed.gotDone, parsed.badFrames, rec.Body.String())
	}
	if parsed.total != a83ExpectedTotal(11) {
		t.Fatalf("usage total = %d, want %d", parsed.total, a83ExpectedTotal(11))
	}
	if got := h.h.Health("a83up").Errors; got != 1 {
		t.Fatalf("health errors = %d, want 1", got)
	}
	if rows := a83ReadLedger(t, h.usageDir); len(rows) != 1 || rows[0].TotalTokens != a83ExpectedTotal(11) {
		t.Fatalf("ledger = %+v, want one row with tokens %d", rows, a83ExpectedTotal(11))
	}
}

// TestStreamCompleteBaseline 保证完整流式行为不回归（A7）。
func TestStreamCompleteBaseline(t *testing.T) {
	mock := &a83Mock{}
	mock.setMode(a83ModeFull)
	h := newA83Harness(t, 3, 60, mock)

	rec, res := h.a83HandleOnce(3)
	if res.Status != http.StatusOK || res.Err != "" || res.ProviderFault || res.ClientAbort {
		t.Fatalf("complete stream outcome = %+v", res)
	}
	parsed := parseA83SSE(rec.Body.Bytes())
	if !parsed.gotDone || parsed.doneCount != 1 || len(parsed.badFrames) != 0 {
		t.Fatalf("complete stream parse: done=%d got=%v bad=%v", parsed.doneCount, parsed.gotDone, parsed.badFrames)
	}
	if parsed.total != a83ExpectedTotal(3) {
		t.Fatalf("usage = %d, want %d", parsed.total, a83ExpectedTotal(3))
	}
	hh := h.h.Health("a83up")
	if hh.Errors != 0 || hh.Failures != 0 || hh.Requests != 1 {
		t.Fatalf("health after success = %+v, want 0 errors/failures and 1 request", hh)
	}
	rows := a83ReadLedger(t, h.usageDir)
	if len(rows) != 1 || rows[0].Status != 200 || rows[0].Error != "" || rows[0].TotalTokens != a83ExpectedTotal(3) {
		t.Fatalf("ledger = %+v", rows)
	}
}

// TestStreamClientCancelNotFaultAndNoFailover 验证客户端主动取消（A3）：
// 健康上游不被记故障，且不会向第二个候选重试；流水记 499 且仅一条。
func TestStreamClientCancelNotFaultAndNoFailover(t *testing.T) {
	slow := &a83Mock{frameDelay: 50 * time.Millisecond}
	slow.setMode(a83ModeSlow)
	backup := &a83Mock{}
	backup.setMode(a83ModeFull)
	h := newA83Harness(t, 3, 60, slow)
	h.addA83Provider("a83backup", 2, backup)

	// 用真实 HTTP server 承载 p.Handle，使 r.Context() 随客户端断连取消。
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		h.p.Handle(w, r, h.key, "/v1/chat/completions", body)
	}))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/chat/completions",
		bytes.NewReader(a83ChatBody(0)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do streaming request: %v", err)
	}
	// 读到首个数据帧（说明网关已把首帧转给客户端）后主动取消。
	br := bufio.NewReader(resp.Body)
	gotFirst := false
	for i := 0; i < 100; i++ {
		line, err := br.ReadString('\n')
		if strings.HasPrefix(line, "data:") && strings.Contains(line, "tok") {
			gotFirst = true
			break
		}
		if err != nil {
			_ = resp.Body.Close()
			t.Fatalf("waiting first frame: %v (line=%q)", err, line)
		}
	}
	_ = resp.Body.Close()
	cancel()
	if !gotFirst {
		t.Fatal("client never received a frame before cancel")
	}

	// 等待唯一一条 499 流水落盘。
	deadline := time.Now().Add(5 * time.Second)
	var rows []store.UsageRecord
	for time.Now().Before(deadline) {
		rows = a83ReadLedger(t, h.usageDir)
		if len(rows) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(rows) != 1 {
		t.Fatalf("ledger rows = %d, want exactly 1 after client cancel", len(rows))
	}
	r := rows[0]
	if r.Status != 499 {
		t.Fatalf("cancel ledger status = %d, want 499", r.Status)
	}
	if !strings.Contains(strings.ToLower(r.Error), "client aborted") {
		t.Fatalf("cancel ledger error = %q, want client aborted", r.Error)
	}
	if r.ProviderID != "a83up" {
		t.Fatalf("cancel attributed to %q, want a83up (the candidate the client was on)", r.ProviderID)
	}
	// 给健康计数/上游命中一点收敛时间（Handle 在 cancel 后很快返回）。
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		hh := h.h.Health("a83up")
		if hh.Errors == 0 && hh.Failures == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	hh := h.h.Health("a83up")
	if hh.Errors != 0 || hh.Failures != 0 {
		t.Fatalf("client cancel was counted as upstream fault: health=%+v", hh)
	}
	if slow.hitCount() != 1 {
		t.Fatalf("primary upstream hits = %d, want 1", slow.hitCount())
	}
	if backup.hitCount() != 0 {
		t.Fatalf("backup candidate hits = %d, want 0 (client cancel must not failover)", backup.hitCount())
	}
}

// a83Outcome 是单个并发请求的客户端侧结果。
type a83Outcome struct {
	seq     int
	code    int
	res     Result
	parsed  a83SSE
	latency time.Duration
}

// runA83Batch 并发发起 n 个流式请求（同一 Key），cut 集合中的 seq 被上游断流。
func runA83Batch(tb testing.TB, h *a83Harness, cut map[int]bool, n int) []a83Outcome {
	tb.Helper()
	h.mock.setCutSeq(cut)
	outcomes := make([]a83Outcome, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			<-start // 所有 goroutine 就绪后同时放行，最大化并发
			body := a83ChatBody(seq)
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewReader(body))
			rec := httptest.NewRecorder()
			started := time.Now()
			res := h.p.Handle(rec, req, h.key, "/v1/chat/completions", body)
			outcomes[seq] = a83Outcome{
				seq:     seq,
				code:    rec.Code,
				res:     res,
				parsed:  parseA83SSE(rec.Body.Bytes()),
				latency: time.Since(started),
			}
		}(i)
	}
	close(start)
	wg.Wait()
	return outcomes
}

// p95Latency 最近秩法 P95。
func p95Latency(ls []time.Duration) time.Duration {
	sorted := append([]time.Duration(nil), ls...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*0.95+0.999) - 1 // ceil(0.95n)-1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// TestStreamConcurrent50Cut20LedgerAndBudget 是题面的核心并发验收（A4/A5）：
// 50 并发、20 断流；状态码与流水一一对应、无重复记账；P95<=3s；RSS 增量<=64MB。
func TestStreamConcurrent50Cut20LedgerAndBudget(t *testing.T) {
	mock := &a83Mock{}
	h := newA83Harness(t, 3, 60, mock)

	const n, cuts = 50, 20
	cut := make(map[int]bool, cuts)
	for i := 0; i < cuts; i++ {
		cut[i] = true // seq 0..19 断流，20..49 完整
	}

	runtimeGCAndRSS := func() int64 {
		runtime.GC()
		runtime.GC()
		return a83ProcessRSSBytes()
	}
	rssBefore := runtimeGCAndRSS()

	outcomes := runA83Batch(t, h, cut, n)

	rssAfter := runtimeGCAndRSS()
	if rssBefore > 0 && rssAfter > 0 {
		delta := rssAfter - rssBefore
		const mb = 1 << 20
		t.Logf("RSS before=%dMB after=%dMB delta=%.1fMB",
			rssBefore/mb, rssAfter/mb, float64(delta)/float64(mb))
		if delta > 64*mb {
			t.Fatalf("resident memory increment = %.1fMB, want <= 64MB", float64(delta)/float64(mb))
		}
	}

	latencies := make([]time.Duration, n)
	for _, o := range outcomes {
		latencies[o.seq] = o.latency
	}
	p95 := p95Latency(latencies)
	maxLat := latencies[0]
	for _, l := range latencies[1:] {
		if l > maxLat {
			maxLat = l
		}
	}
	t.Logf("batch of %d (cuts=%d): P95=%v max=%v", n, cuts, p95, maxLat)
	if p95 > 3*time.Second {
		t.Fatalf("end-to-end P95 = %v, want <= 3s", p95)
	}

	// 1) 每个客户端结果：200、收到终止帧、无残缺 JSON、usage 与 seq 唯一对应。
	for _, o := range outcomes {
		if o.code != http.StatusOK {
			t.Errorf("seq=%d client HTTP code=%d, want 200", o.seq, o.code)
		}
		if !o.parsed.gotDone {
			t.Errorf("seq=%d missing terminal [DONE]", o.seq)
		}
		if len(o.parsed.badFrames) != 0 {
			t.Errorf("seq=%d malformed frames: %v", o.seq, o.parsed.badFrames)
		}
		wantTotal := a83ExpectedTotal(o.seq)
		if o.parsed.total != wantTotal || o.res.TotalTokens != wantTotal {
			t.Errorf("seq=%d usage client=%d result=%d want %d",
				o.seq, o.parsed.total, o.res.TotalTokens, wantTotal)
		}
		if cut[o.seq] {
			if !o.res.ProviderFault || o.res.ClientAbort {
				t.Errorf("cut seq=%d outcome fault=%v abort=%v err=%q",
					o.seq, o.res.ProviderFault, o.res.ClientAbort, o.res.Err)
			}
		} else if o.res.ProviderFault || o.res.Err != "" {
			t.Errorf("full seq=%d unexpectedly failed: fault=%v err=%q",
				o.seq, o.res.ProviderFault, o.res.Err)
		}
	}

	// 2) 流水：恰好 50 条，按唯一 total token 与 seq 一一对应，无重复记账。
	rows := a83ReadLedger(t, h.usageDir)
	if len(rows) != n {
		t.Fatalf("ledger rows = %d, want %d (one per request, no duplicate)", len(rows), n)
	}
	bySeq := make(map[int]store.UsageRecord, n)
	for _, r := range rows {
		if r.KeyID != h.key.ID {
			t.Fatalf("unexpected key in ledger: %q", r.KeyID)
		}
		if (r.TotalTokens-1100)%2 != 0 {
			t.Fatalf("ledger total %d does not map to a test seq", r.TotalTokens)
		}
		seq := (r.TotalTokens - 1100) / 2
		if seq < 0 || seq >= n {
			t.Fatalf("ledger total %d maps to out-of-range seq %d", r.TotalTokens, seq)
		}
		if _, dup := bySeq[seq]; dup {
			t.Fatalf("duplicate ledger record for seq=%d (same request accounted twice)", seq)
		}
		bySeq[seq] = r
	}
	if len(bySeq) != n {
		t.Fatalf("unique seq records = %d, want %d", len(bySeq), n)
	}
	for seq, r := range bySeq {
		o := outcomes[seq]
		if r.Status != o.code {
			t.Errorf("seq=%d ledger status=%d != client status=%d", seq, r.Status, o.code)
		}
		if r.TotalTokens != o.parsed.total {
			t.Errorf("seq=%d ledger tokens=%d != client-observed usage=%d",
				seq, r.TotalTokens, o.parsed.total)
		}
		if cut[seq] {
			if r.Error == "" {
				t.Errorf("cut seq=%d ledger missing explanatory error", seq)
			}
		} else if r.Error != "" {
			t.Errorf("full seq=%d ledger has unexpected error %q", seq, r.Error)
		}
	}

	// 3) 内存聚合口径一致（Recorder 互斥累加，并发 Record 无丢失/重复）。
	agg := h.rec.Total(h.key.ID)
	if agg.Requests != n {
		t.Fatalf("recorder aggregate requests = %d, want %d", agg.Requests, n)
	}
	wantTokens := 0
	for i := 0; i < n; i++ {
		wantTokens += a83ExpectedTotal(i)
	}
	if int(agg.TotalTokens) != wantTokens {
		t.Fatalf("recorder total tokens = %d, want %d", agg.TotalTokens, wantTokens)
	}
	if agg.CostUSD <= 0 {
		t.Fatalf("aggregate cost = %.6f, want > 0", agg.CostUSD)
	}

	// 4) 健康：20 次断流恰好记 20 次上游故障；成功请求不计错误。
	if got := h.h.Health("a83up").Errors; got != cuts {
		t.Fatalf("provider health errors = %d, want %d", got, cuts)
	}
}

// TestHealthRecoveryAfterCooldown 验证冷却期结束后被降级上游自动重新参与
// 路由，且恢复成功后健康态清零，全程不重启进程（A6）。
func TestHealthRecoveryAfterCooldown(t *testing.T) {
	mock := &a83Mock{}
	mock.setMode(a83ModeCutGraceful)
	h := newA83Harness(t, 1, 1, mock) // 阈值 1、冷却 1s，加速时序验证

	rec, res := h.a83HandleOnce(0)
	if rec.Code != 200 || !res.ProviderFault {
		t.Fatalf("initial cut: code=%d fault=%v err=%q", rec.Code, res.ProviderFault, res.Err)
	}
	if h.h.Available("a83up") {
		t.Fatal("provider should be in cooldown immediately after a threshold-tripping failure")
	}
	if h.h.DownUntil("a83up").IsZero() {
		t.Fatal("DownUntil should be set after degradation")
	}

	// 等待冷却到期（Tracker.Available 基于时间惰性判定，无后台刷新也能恢复）。
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !h.h.Available("a83up") {
		time.Sleep(10 * time.Millisecond)
	}
	if !h.h.Available("a83up") {
		t.Fatal("provider did not become available after cooldown")
	}
	cands, err := h.rt.Pick("m", false)
	if err != nil || len(cands) == 0 {
		t.Fatalf("Pick after cooldown: cands=%v err=%v", cands, err)
	}
	if cands[0].ProviderID != "a83up" {
		t.Fatalf("first candidate = %q, want a83up rejoining routing", cands[0].ProviderID)
	}

	// 上游已恢复：切回完整流，下一次请求成功并上报成功，熔断计数清零。
	mock.setMode(a83ModeFull)
	rec2, res2 := h.a83HandleOnce(1)
	if rec2.Code != 200 || res2.Err != "" || res2.ProviderFault {
		t.Fatalf("recovery request failed: code=%d res=%+v", rec2.Code, res2)
	}
	if h.h.Failures("a83up") != 0 {
		t.Fatalf("failures after recovery success = %d, want 0", h.h.Failures("a83up"))
	}
	hh := h.h.Health("a83up")
	if !hh.Healthy || hh.HalfOpen {
		t.Fatalf("health after recovery = %+v, want healthy and not half-open", hh)
	}
	cands2, err := h.rt.Pick("m", false)
	if err != nil || len(cands2) == 0 || cands2[0].ProviderID != "a83up" || cands2[0].HalfOpen {
		t.Fatalf("Pick after full recovery = %+v err=%v", cands2, err)
	}
}

// BenchmarkStreamConcurrent 以 50 并发（20 断流）为一个迭代批次反复压测，
// 供 P95/内存预算的工具链探测使用（-benchtime=10x -count=3）。
func BenchmarkStreamConcurrent(b *testing.B) {
	mock := &a83Mock{}
	dir := b.TempDir()
	h := buildA83Harness(b, dir, b.Cleanup, 3, 60, mock)
	cut := make(map[int]bool, 20)
	for i := 0; i < 20; i++ {
		cut[i] = true
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		outs := runA83Batch(b, h, cut, 50)
		if len(outs) != 50 {
			b.Fatalf("batch outcomes = %d, want 50", len(outs))
		}
		for _, o := range outs {
			if !o.parsed.gotDone {
				b.Fatalf("iter %d seq %d missing terminal DONE", i, o.seq)
			}
		}
	}
}
