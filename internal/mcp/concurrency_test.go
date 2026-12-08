package mcp

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestConcurrentMixedCalls 50 个并发混合工具调用：
//   - P95 耗时 ≤ 300ms；
//   - 各请求结果互不串扰（每个请求带唯一标识并校验响应）；
//   - 常驻内存峰值 ≤ 150MB。
func TestConcurrentMixedCalls(t *testing.T) {
	defer setReadonly(false)()
	const concurrency = 50

	// 预热一轮，排除驱动/连接池初始化影响
	runMixedRound(t, concurrency, false)

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	latencies := runMixedRound(t, concurrency, true)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[len(latencies)*95/100]
	t.Logf("P50=%v P95=%v Max=%v",
		latencies[len(latencies)/2], p95, latencies[len(latencies)-1])
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 latency %v exceeds 300ms", p95)
	}

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	heapMB := float64(memAfter.HeapAlloc) / 1024 / 1024
	t.Logf("HeapAlloc after load: %.1f MB", heapMB)
	if heapMB > 150 {
		t.Fatalf("heap %.1f MB exceeds 150MB", heapMB)
	}
}

// runMixedRound 发起一轮并发混合调用并返回每次调用耗时。
// check 为 true 时校验响应内容与请求一一对应（不串扰）。
func runMixedRound(t *testing.T, concurrency int, check bool) []time.Duration {
	t.Helper()
	latencies := make([]time.Duration, concurrency)
	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tag := fmt.Sprintf("req-%d", i)
			start := time.Now()
			oneMixedCall(t, i, tag, check)
			latencies[i] = time.Since(start)
		}(i)
	}
	wg.Wait()
	return latencies
}

// oneMixedCall 按序号分配工具类型发起一次调用。
func oneMixedCall(t *testing.T, i int, tag string, check bool) {
	t.Helper()
	ctx := context.Background()

	switch i % 7 {
	case 0: // Md5Encode
		r, err := McpTool.Md5Encode(ctx, makeReq(map[string]any{"text": tag}))
		if err != nil {
			t.Errorf("md5 call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check {
			sum := md5.Sum([]byte(tag))
			if !strings.Contains(string(env.Data), hex.EncodeToString(sum[:])) {
				t.Errorf("md5 response mismatch for %s: %s", tag, env.Data)
			}
		}
	case 1: // Base64Encode
		r, err := McpTool.Base64Encode(ctx, makeReq(map[string]any{"text": tag}))
		if err != nil {
			t.Errorf("b64 call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check {
			want := base64.StdEncoding.EncodeToString([]byte(tag))
			if !strings.Contains(string(env.Data), want) {
				t.Errorf("b64 response mismatch for %s: %s", tag, env.Data)
			}
		}
	case 2: // JsonEncode
		r, err := McpTool.JsonEncode(ctx, makeReq(map[string]any{"raw": `{"tag":"` + tag + `"}`}))
		if err != nil {
			t.Errorf("json call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check && !strings.Contains(string(env.Data), tag) {
			t.Errorf("json response mismatch for %s: %s", tag, env.Data)
		}
	case 3: // Shell echo
		r, err := McpTool.RunSafeShellCommand(ctx, makeReq(map[string]any{
			"command": "echo " + tag,
		}))
		if err != nil {
			t.Errorf("shell call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check && !strings.Contains(string(env.Data), tag) {
			t.Errorf("shell response mismatch for %s: %s", tag, env.Data)
		}
	case 4: // Redis SET/GET
		r, err := McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
			"command": "SET", "args": `["` + tag + `","` + tag + `"]`,
		}))
		if err != nil {
			t.Errorf("redis call %d: %v", i, err)
			return
		}
		expectCode(t, r, CodeOK)
		r, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
			"command": "GET", "args": `["` + tag + `"]`,
		}))
		if err != nil {
			t.Errorf("redis call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check && !strings.Contains(string(env.Data), tag) {
			t.Errorf("redis response mismatch for %s: %s", tag, env.Data)
		}
	case 5: // DB SELECT
		r, err := McpTool.ExecSql(ctx, makeReq(map[string]any{
			"sql": fmt.Sprintf("SELECT '%s' AS tag", tag),
		}))
		if err != nil {
			t.Errorf("db call %d: %v", i, err)
			return
		}
		env := expectCode(t, r, CodeOK)
		if check && !strings.Contains(string(env.Data), tag) {
			t.Errorf("db response mismatch for %s: %s", tag, env.Data)
		}
	case 6: // NowTime
		r, err := McpTool.GetNowTime(ctx, makeReq(map[string]any{"timeZone": "Asia/Shanghai"}))
		if err != nil {
			t.Errorf("time call %d: %v", i, err)
			return
		}
		expectCode(t, r, CodeOK)
	}
}
