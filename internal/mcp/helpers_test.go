package mcp

import (
	"encoding/json"
	"testing"

	"github.com/mark3labs/mcp-go/mcp"
)

// makeReq 构造一个工具调用请求。
func makeReq(args map[string]any) mcp.CallToolRequest {
	var req mcp.CallToolRequest
	req.Params.Arguments = args
	return req
}

// envelope 是工具返回的统一信封（与 result.go 中 toolEnvelope 对应）。
type envelope struct {
	Status  string          `json:"status"`
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

// decodeEnvelope 解析工具返回，要求其为合法的信封 JSON。
func decodeEnvelope(t *testing.T, res *mcp.CallToolResult) envelope {
	t.Helper()
	if res == nil {
		t.Fatal("result is nil")
	}
	if len(res.Content) == 0 {
		t.Fatal("result content is empty")
	}
	tc, ok := res.Content[0].(mcp.TextContent)
	if !ok {
		t.Fatalf("content[0] is not TextContent: %T", res.Content[0])
	}
	var env envelope
	if err := json.Unmarshal([]byte(tc.Text), &env); err != nil {
		t.Fatalf("result text is not a valid envelope: %v\ntext: %s", err, tc.Text)
	}
	return env
}

// expectCode 断言返回码与 IsError 标志。
func expectCode(t *testing.T, res *mcp.CallToolResult, code string) envelope {
	t.Helper()
	env := decodeEnvelope(t, res)
	if env.Code != code {
		t.Fatalf("expect code %s, got %s (message: %s)", code, env.Code, env.Message)
	}
	if code == CodeOK {
		if res.IsError {
			t.Fatalf("code is OK but IsError=true")
		}
	} else if !res.IsError {
		t.Fatalf("code is %s but IsError=false", code)
	}
	return env
}

// setReadonly 设置只读模式并返回恢复函数。
func setReadonly(on bool) func() {
	old := constsDbReadonly()
	setConstsDbReadonly(on)
	return func() { setConstsDbReadonly(old) }
}
