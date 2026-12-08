package mcp

import (
	"context"
	"strings"
	"time"

	"ai-mcp/internal/consts"

	"github.com/gogf/gf/v2/encoding/gjson"
	"github.com/mark3labs/mcp-go/mcp"
)

// 工具调用结果状态码。
// 调用方依据 code 即可区分「准入拒绝（未执行）」「参数错误」「后端不可用」
// 「后端执行失败」「超时」「被取消」等不同结局，不再只有一段文本。
const (
	CodeOK               = "OK"                  // 执行成功
	CodeInvalidArgument  = "INVALID_ARGUMENT"    // 参数错误（调用方问题）
	CodeRejectedReadonly = "READONLY_REJECTED"   // 只读模式准入拒绝，语句未执行
	CodeRejectedUnsafe   = "UNSAFE_COMMAND"      // 命令安全准入拒绝，命令未执行
	CodeBackendDown      = "BACKEND_UNAVAILABLE" // 数据库/Redis 等后端不可用
	CodeExecFailed       = "EXECUTION_FAILED"    // 请求已送达后端，但执行失败
	CodeTimeout          = "TIMEOUT"             // 超过时限被终止
	CodeCanceled         = "CANCELED"            // 客户端取消
	CodeInternal         = "INTERNAL"            // 服务内部错误（如 panic）
)

// toolEnvelope 是所有工具返回的统一信封。
// Status 为 "ok" 或 "error"；error 时 Code 标识失败类别，IsError 置 true。
type toolEnvelope struct {
	Status  string `json:"status"`
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	Data    any    `json:"data,omitempty"`
}

// okResult 构造成功结果（IsError=false）。
func okResult(data any) *mcp.CallToolResult {
	return mcp.NewToolResultText(gjson.MustEncodeString(toolEnvelope{
		Status: "ok",
		Code:   CodeOK,
		Data:   data,
	}))
}

// errResult 构造失败结果（IsError=true），code 区分失败类别。
func errResult(code, message string) *mcp.CallToolResult {
	return errResultWithData(code, message, nil)
}

// errResultWithData 构造携带部分输出（如超时前已产生的 stdout）的失败结果。
func errResultWithData(code, message string, data any) *mcp.CallToolResult {
	res := mcp.NewToolResultError(gjson.MustEncodeString(toolEnvelope{
		Status:  "error",
		Code:    code,
		Message: message,
		Data:    data,
	}))
	return res
}

// toolTimeoutCtx 为单次工具调用派生带时限的上下文。
// 时限来自配置 mcp-server.toolTimeoutSeconds，默认 30 秒。
// Shell 工具有自己的 timeoutSeconds 参数，不使用该默认值。
func toolTimeoutCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	sec := 30
	if consts.Config != nil && consts.Config.McpServer != nil &&
		consts.Config.McpServer.ToolTimeoutSeconds > 0 {
		sec = consts.Config.McpServer.ToolTimeoutSeconds
	}
	return context.WithTimeout(ctx, time.Duration(sec)*time.Second)
}

// classifyCtxErr 在调用失败时优先识别超时/客户端取消。
// 返回 "" 表示与上下文无关，应继续按后端错误分类。
func classifyCtxErr(ctx, toolCtx context.Context) string {
	if toolCtx != nil && toolCtx.Err() == context.DeadlineExceeded {
		return CodeTimeout
	}
	if ctx != nil && ctx.Err() == context.Canceled {
		return CodeCanceled
	}
	return ""
}

// isBackendUnavailableErr 判断错误是否属于「后端不可用」（连接失败、网络错误等），
// 与「语句/命令本身执行失败」区分开。
func isBackendUnavailableErr(err error) bool {
	if err == nil {
		return false
	}
	s := strings.ToLower(err.Error())
	patterns := []string{
		"connection refused", "connectex", "no such host", "dial tcp", "dial udp",
		"connection reset", "broken pipe", "network is unreachable", "no route to host",
		"i/o timeout", "connection timed out", "too many connections",
		"server closed", "connection pool", "eof", "can't connect", "unable to connect",
		"driver: bad connection", "invalid connection",
		// Windows 套接字错误
		"wsarecv", "wsasend", "wsaconn", "was aborted", "forcibly closed",
	}
	for _, p := range patterns {
		if strings.Contains(s, p) {
			return true
		}
	}
	return false
}
