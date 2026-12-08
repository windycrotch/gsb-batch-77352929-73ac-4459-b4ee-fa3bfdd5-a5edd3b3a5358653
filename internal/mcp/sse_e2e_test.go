package mcp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mark3labs/mcp-go/client"
	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

// TestSSEEndToEnd 端到端冒烟：真实启动 SSE 服务、真实 MCP 客户端调用，
// 验证「准入拒绝与执行失败可区分」在完整链路上成立。
func TestSSEEndToEnd(t *testing.T) {
	defer setReadonly(true)()

	// 启动真实 SSE 服务（与 main.go 相同的注册路径）
	s := server.NewMCPServer("test", "1.0.0")
	for _, item := range McpHandler.GetList() {
		item := item
		s.AddTool(mcp.NewTool(item.Name,
			append([]mcp.ToolOption{
				mcp.WithDescription(item.Description),
			}, item.ToolOptions...)...,
		), McpHandler.GetMcpFn(&item))
	}
	sse := server.NewSSEServer(s)
	mux := http.NewServeMux()
	mux.Handle("/sse", sse.SSEHandler())
	mux.Handle("/message", sse.MessageHandler())
	ts := httptest.NewServer(mux)
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	c, err := client.NewSSEMCPClient(ts.URL + "/sse")
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	defer c.Close()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("client start: %v", err)
	}

	initReq := mcp.InitializeRequest{}
	initReq.Params.ProtocolVersion = mcp.LATEST_PROTOCOL_VERSION
	initReq.Params.ClientInfo = mcp.Implementation{Name: "e2e-test", Version: "1.0"}
	if _, err := c.Initialize(ctx, initReq); err != nil {
		t.Fatalf("initialize: %v", err)
	}

	call := func(name string, args map[string]any) *mcp.CallToolResult {
		t.Helper()
		req := mcp.CallToolRequest{}
		req.Params.Name = name
		req.Params.Arguments = args
		res, err := c.CallTool(ctx, req)
		if err != nil {
			t.Fatalf("call %s: %v", name, err)
		}
		return res
	}

	// 1. 普通工具成功
	res := call("Md5Encode", map[string]any{"text": "hello"})
	expectCode(t, res, CodeOK)

	// 2. 只读模式下注释伪装的写语句被拒绝（未执行），与执行失败可区分
	res = call("SQL_Actuator", map[string]any{"sql": "-- 注释\nINSERT INTO t VALUES (1)"})
	expectCode(t, res, CodeRejectedReadonly)

	// 3. 执行失败（表不存在）是另一类别
	res = call("SQL_Actuator", map[string]any{"sql": "SELECT * FROM no_such_table"})
	expectCode(t, res, CodeExecFailed)

	// 4. 危险命令准入拒绝
	res = call("RunSafeShellCommand", map[string]any{"command": "rm -rf /tmp/x"})
	expectCode(t, res, CodeRejectedUnsafe)

	// 5. 正常 SQL 查询成功
	res = call("SQL_Actuator", map[string]any{"sql": "SELECT 1 AS one"})
	expectCode(t, res, CodeOK)
}
