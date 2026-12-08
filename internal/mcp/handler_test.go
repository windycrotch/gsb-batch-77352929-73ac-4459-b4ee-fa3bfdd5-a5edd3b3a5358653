package mcp

import (
	"context"
	"testing"

	"ai-mcp/internal/model"

	"github.com/mark3labs/mcp-go/mcp"
)

// TestHandlerPanicIsolation 工具 panic 被隔离在单次调用内，返回 INTERNAL 错误结果。
func TestHandlerPanicIsolation(t *testing.T) {
	reg := &model.McpReg{
		Name: "boom",
		Fn: func(ctx context.Context, request mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			panic("boom")
		},
	}
	fn := McpHandler.GetMcpFn(reg)
	res, err := fn(context.Background(), makeReq(nil))
	if err != nil {
		t.Fatalf("panic should be converted to error result, got err: %v", err)
	}
	expectCode(t, res, CodeInternal)

	// panic 后其他调用不受影响
	reg2 := &model.McpReg{Name: "ok", Fn: McpTool.Md5Encode}
	res2, err := McpHandler.GetMcpFn(reg2)(context.Background(),
		makeReq(map[string]any{"text": "x"}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res2, CodeOK)
}

// TestHandlerNilFn 未定义处理函数时返回 INTERNAL 而不是 panic。
func TestHandlerNilFn(t *testing.T) {
	reg := &model.McpReg{Name: "nilfn"}
	res, err := McpHandler.GetMcpFn(reg)(context.Background(), makeReq(nil))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeInternal)
}
