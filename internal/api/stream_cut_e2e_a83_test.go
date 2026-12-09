package api

// 本文件在真实 HTTP 栈（鉴权 + 限流 + logging/Flush 中间件 + api.Server）上
// 复现题面的并发验收：同一 Key 并发 50 个流式请求，其中 20 个被上游中途
// 断流。验证客户端收到的 SSE 终态、用量流水一一对应、健康错误计数与 P95。
//
// 与 internal/proxy/stream_settlement_a83_test.go 的区别：这里所有请求都经过
// net/http 客户端 → httptest.Server(srv.Handler()) → withRecovery/withLogging
// → handleOpenAI → authenticate/limiter → proxy.Handle 的完整生产入口。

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
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/erishen/tsm-hub/internal/auth"
	"github.com/erishen/tsm-hub/internal/proxy"
	"github.com/erishen/tsm-hub/internal/quota"
	"github.com/erishen/tsm-hub/internal/router"
	"github.com/erishen/tsm-hub/internal/store"
)

// a83CutUpstream 按请求体 test_seq 脚本化断流的 SSE 上游（seq<cutN 断流）。
type a83CutUpstream struct {
	mu    sync.Mutex
	hits  int
	cutN  int
	delay time.Duration
}

func (m *a83CutUpstream) hitCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hits
}

func (m *a83CutUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var req map[string]any
	_ = json.Unmarshal(body, &req)
	seq := 0
	if v, ok := req["test_seq"].(float64); ok {
		seq = int(v)
	}
	m.mu.Lock()
	m.hits++
	cutN, delay := m.cutN, m.delay
	m.mu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	send := func(v map[string]any) {
		b, _ := json.Marshal(v)
		_, _ = io.WriteString(w, "data: "+string(b)+"\n\n")
		if fl != nil {
			fl.Flush()
		}
	}
	for i := 0; i < 3; i++ {
		send(map[string]any{"choices": []any{map[string]any{
			"delta": map[string]any{"content": "tok"},
		}}})
		if delay > 0 {
			time.Sleep(delay)
		}
	}
	pt, ct := 1000+seq, 100+seq
	send(map[string]any{
		"choices": []any{},
		"usage":   map[string]any{"prompt_tokens": pt, "completion_tokens": ct, "total_tokens": pt + ct},
	})
	if seq < cutN {
		// 优雅断流：无 [DONE]，handler 返回 → 网关读到 EOF。
		return
	}
	_, _ = io.WriteString(w, "data: [DONE]\n\n")
	if fl != nil {
		fl.Flush()
	}
}

type a83HTTPOutcome struct {
	seq     int
	status  int
	gotDone bool
	badJSON int
	total   int
	latency time.Duration
	bodyLen int
}

func parseA83HTTPSSE(data []byte) (gotDone bool, bad int, total int) {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "[DONE]" {
			gotDone = true
			continue
		}
		var chunk struct {
			Usage *struct {
				Total int `json:"total_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			bad++
			continue
		}
		if chunk.Usage != nil && chunk.Usage.Total > 0 {
			total = chunk.Usage.Total
		}
	}
	return
}

// TestStreamCutConcurrent50OverHTTP 经完整 api.Server HTTP 入口验证 50/20 批次。
func TestStreamCutConcurrent50OverHTTP(t *testing.T) {
	dir := t.TempDir()
	st, err := store.New(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	if err := st.Update(func(c *store.Config) error {
		c.Settings.AdminToken = "test-admin"
		c.Settings.Pricing = map[string]store.Price{
			"m":       {InputPer1K: 0.001, OutputPer1K: 0.002},
			"default": {InputPer1K: 0.001, OutputPer1K: 0.002},
		}
		c.Settings.Fastpath.Enabled = false
		c.Settings.Agent.Disabled = true
		c.Settings.DefaultTimeoutMS = 15000
		return nil
	}); err != nil {
		t.Fatalf("settings: %v", err)
	}

	upMock := &a83CutUpstream{cutN: 20}
	upSrv := httptest.NewServer(upMock)
	t.Cleanup(upSrv.Close)
	if err := st.UpsertProvider(store.Provider{
		ID: "a83http", Name: "A83 HTTP", BaseURL: upSrv.URL + "/v1",
		APIKey: "sk-a83-http", Models: []string{"m"}, Enabled: true,
		Weight: 100, Priority: 1, TimeoutMS: 15000,
	}); err != nil {
		t.Fatalf("provider: %v", err)
	}
	if err := st.UpsertRoute(store.Route{
		Model: "m", Strategy: "failover",
		Targets: []store.RouteTarget{{ProviderID: "a83http", Model: "m", Priority: 1}},
	}); err != nil {
		t.Fatalf("route: %v", err)
	}

	usageDir := filepath.Join(dir, "usage")
	rec, err := quota.NewRecorder(usageDir)
	if err != nil {
		t.Fatalf("recorder: %v", err)
	}
	t.Cleanup(func() { _ = rec.Close() })
	limiter := quota.NewLimiter(rec)
	tracker := router.NewTracker(3, 60)
	rt := router.New(st, tracker)
	px := proxy.New(st, rt, tracker, rec, nil)
	t.Cleanup(px.Close)
	srv := New(Options{Store: st, Rec: rec, Limiter: limiter, Router: rt, Health: tracker, Proxy: px})
	t.Cleanup(srv.Close)
	gw := httptest.NewServer(srv.Handler())
	t.Cleanup(gw.Close)

	plaintext, hash, display, err := auth.Generate()
	if err != nil {
		t.Fatalf("auth generate: %v", err)
	}
	const keyID = "k-a83-http"
	if err := st.AddKey(store.APIKey{
		ID: keyID, Name: "a83-http", Prefix: display, Hash: hash, Enabled: true,
		Quota:     store.Quota{RPM: 1000},
		CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("add key: %v", err)
	}

	const n = 50
	outcomes := make([]a83HTTPOutcome, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	client := &http.Client{Timeout: 30 * time.Second}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			<-start
			body := []byte(fmt.Sprintf(
				`{"model":"m","stream":true,"test_seq":%d,"messages":[{"role":"user","content":"hi"}]}`, seq))
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
				gw.URL+"/v1/chat/completions", bytes.NewReader(body))
			if err != nil {
				outcomes[seq] = a83HTTPOutcome{seq: seq, status: -1}
				return
			}
			req.Header.Set("Authorization", "Bearer "+plaintext)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Llm-Router-Agent", "off")
			started := time.Now()
			resp, err := client.Do(req)
			if err != nil {
				outcomes[seq] = a83HTTPOutcome{seq: seq, status: -2, latency: time.Since(started)}
				return
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			done, bad, total := parseA83HTTPSSE(raw)
			outcomes[seq] = a83HTTPOutcome{
				seq: seq, status: resp.StatusCode, gotDone: done, badJSON: bad,
				total: total, latency: time.Since(started), bodyLen: len(raw),
			}
		}(i)
	}
	close(start)
	wg.Wait()

	// 客户端侧断言。
	latencies := make([]time.Duration, n)
	for _, o := range outcomes {
		latencies[o.seq] = o.latency
		if o.status != http.StatusOK {
			t.Errorf("seq=%d http status=%d (err outcome)", o.seq, o.status)
		}
		if !o.gotDone {
			t.Errorf("seq=%d client did not receive terminal [DONE]", o.seq)
		}
		if o.badJSON != 0 {
			t.Errorf("seq=%d client received %d malformed JSON frames", o.seq, o.badJSON)
		}
		wantTotal := 1100 + 2*o.seq
		if o.total != wantTotal {
			t.Errorf("seq=%d client usage total=%d want %d", o.seq, o.total, wantTotal)
		}
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted))*0.95+0.999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	p95 := sorted[idx]
	t.Logf("full HTTP stack batch: P95=%v max=%v upstream_hits=%d", p95, sorted[len(sorted)-1], upMock.hitCount())
	if p95 > 3*time.Second {
		t.Fatalf("HTTP end-to-end P95=%v, want <= 3s", p95)
	}

	// 流水一一对应。
	var rows []store.UsageRecord
	entries, _ := os.ReadDir(usageDir)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".jsonl") {
			continue
		}
		f, err := os.Open(filepath.Join(usageDir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
		for sc.Scan() {
			var r store.UsageRecord
			if json.Unmarshal(sc.Bytes(), &r) == nil {
				rows = append(rows, r)
			}
		}
		_ = f.Close()
	}
	if len(rows) != n {
		t.Fatalf("ledger rows=%d want %d", len(rows), n)
	}
	bySeq := map[int]store.UsageRecord{}
	for _, r := range rows {
		if r.KeyID != keyID {
			t.Fatalf("unexpected key %q", r.KeyID)
		}
		seq := (r.TotalTokens - 1100) / 2
		if _, dup := bySeq[seq]; dup {
			t.Fatalf("duplicate ledger row for seq=%d", seq)
		}
		bySeq[seq] = r
	}
	if len(bySeq) != n {
		t.Fatalf("unique ledger seq=%d want %d", len(bySeq), n)
	}
	for seq, r := range bySeq {
		if r.Status != 200 || r.TotalTokens != 1100+2*seq {
			t.Errorf("seq=%d ledger status=%d tokens=%d", seq, r.Status, r.TotalTokens)
		}
		if seq < 20 && r.Error == "" {
			t.Errorf("cut seq=%d ledger missing error", seq)
		}
		if seq >= 20 && r.Error != "" {
			t.Errorf("full seq=%d ledger unexpected error %q", seq, r.Error)
		}
	}
	if got := tracker.Health("a83http").Errors; got != 20 {
		t.Fatalf("tracker errors=%d want 20", got)
	}
	if upMock.hitCount() != n {
		t.Fatalf("upstream hits=%d want %d (each request exactly one candidate, no post-frame failover)",
			upMock.hitCount(), n)
	}
}
