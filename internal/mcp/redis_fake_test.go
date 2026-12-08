package mcp

import (
	"context"
	"strings"
	"testing"
)

// TestRedisReadonlyEnforcement 只读模式下 Redis 写命令在下发前被拒绝。
func TestRedisReadonlyEnforcement(t *testing.T) {
	defer setReadonly(true)()
	ctx := context.Background()

	before := len(testRedisSrv.receivedCmds())

	// 写命令：必须被拒绝且未下发
	res, err := McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "SET", "args": `["ro_key","v"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeRejectedReadonly)

	res, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "DEL", "args": `["ro_key"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeRejectedReadonly)

	// 被拒绝的命令不应到达后端
	after := testRedisSrv.receivedCmds()
	for _, c := range after[before:] {
		if c == "SET" || c == "DEL" {
			t.Fatalf("rejected command %s reached backend", c)
		}
	}

	// 读命令正常执行
	res, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "GET", "args": `["ro_key"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeOK)
}

// TestRedisNormalOps 非只读模式下读写正常。
func TestRedisNormalOps(t *testing.T) {
	defer setReadonly(false)()
	ctx := context.Background()

	res, err := McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "SET", "args": `["k1","v1"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeOK)

	res, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "GET", "args": `["k1"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	env := expectCode(t, res, CodeOK)
	if !strings.Contains(string(env.Data), "v1") {
		t.Fatalf("GET should return v1, got %s", env.Data)
	}
}

// TestRedisErrorClassification 区分参数错误 / 后端执行失败 / 后端不可用。
func TestRedisErrorClassification(t *testing.T) {
	defer setReadonly(false)()
	ctx := context.Background()

	// 参数错误：args 不是合法 JSON 数组
	res, err := McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "GET", "args": `not-json`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeInvalidArgument)

	// 后端执行失败：假 Redis 返回 -ERR
	res, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "BOGUSCMD",
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeExecFailed)

	// 后端不可用：假 Redis 模拟故障
	redisDown.set(true)
	res, err = McpTool.ExecRedisCommand(ctx, makeReq(map[string]any{
		"command": "GET", "args": `["k1"]`,
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeBackendDown)
	redisDown.set(false)
	waitRedisRecovered()
}
