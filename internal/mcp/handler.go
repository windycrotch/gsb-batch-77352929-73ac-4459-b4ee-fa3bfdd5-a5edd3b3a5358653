package mcp

import (
	"ai-mcp/internal/consts"
	"ai-mcp/internal/model"
	"context"
	"fmt"

	"github.com/mark3labs/mcp-go/mcp"
	"github.com/mark3labs/mcp-go/server"
)

type sMcpTool struct{}

type sMcpHandler struct{}

var (
	McpTool    = &sMcpTool{}
	McpHandler = &sMcpHandler{}
)

func (s *sMcpHandler) GetList() []model.McpReg {
	return []model.McpReg{
		{
			Name:        "RunSafeShellCommand",
			Description: "Execute a terminal command safely with blacklist, operator bans and timeout; supports limited pipes (|)",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("command",
					mcp.Required(),
					mcp.Description("The terminal command to execute (supports up to 3 pipes, no redirects/logic ops)"),
				),
				mcp.WithString("timeoutSeconds",
					mcp.Description("Timeout seconds (default 10, max 60)"),
				),
				mcp.WithString("cwd",
					mcp.Description("Optional working directory"),
				),
			},
			Fn: McpTool.RunSafeShellCommand,
		},
		{
			Name:        "Md5Encode",
			Description: "Calculate MD5 (hex lower-case) for a given text",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("text",
					mcp.Required(),
					mcp.Description("The text to hash"),
				),
			},
			Fn: McpTool.Md5Encode,
		},
		{
			Name:        "Base64Encode",
			Description: "Encode text to Base64",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("text",
					mcp.Required(),
					mcp.Description("Plain text to encode"),
				),
			},
			Fn: McpTool.Base64Encode,
		},
		{
			Name:        "Base64Decode",
			Description: "Decode Base64 string to text",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("data",
					mcp.Required(),
					mcp.Description("Base64-encoded data"),
				),
			},
			Fn: McpTool.Base64Decode,
		},
		{
			Name:        "JwtParse",
			Description: "Parse a JWT without verifying signature; returns header and payload",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("token",
					mcp.Required(),
					mcp.Description("The JWT token"),
				),
			},
			Fn: McpTool.JwtParse,
		},
		{
			Name:        "JsonEncode",
			Description: "Validate and compact a JSON string",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("raw",
					mcp.Required(),
					mcp.Description("Raw JSON string to validate and compact"),
				),
			},
			Fn: McpTool.JsonEncode,
		},
		{
			Name:        "SQL_Actuator",
			Description: "Convert the user's requirements into SQL statements, execute the SQL statements, and return the execution results",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("sql",
					mcp.Required(),
					mcp.Description("The SQL statement to be executed"),
				),
			},
			Fn: McpTool.ExecSql,
		},
		{
			Name:        "NowTime",
			Description: "Obtain the current time information，Return the timestamp and date time in the specified time zone",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("timeZone",
					mcp.Required(),
					mcp.Description("The time zone to be used (e.g. 'Asia/Shanghai')"),
				),
			},
			Fn: McpTool.GetNowTime,
		},
		{
			Name:        "TimestampToDateTime",
			Description: "Convert a timestamp to a date and time",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("timestamp",
					mcp.Required(),
					mcp.Description("The timestamp to be converted"),
				),
			},
			Fn: McpTool.TimestampToDateTime,
		},
		{
			Name:        "GetCalendarDays",
			Description: "Get all days of a specified year and month",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("year",
					mcp.Required(),
					mcp.Description("The year (e.g. 2024)"),
				),
				mcp.WithString("month",
					mcp.Required(),
					mcp.Description("The month (1-12)"),
				),
			},
			Fn: McpTool.GetCalendarDays,
		},
		{
			Name:        "GetDatabaseInfo",
			Description: "Get database information including type, name, and connection details",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("dbname",
					mcp.Description("The database name to query (optional, uses default if not provided)"),
				),
			},
			Fn: McpTool.GetDatabaseInfo,
		},
		{
			Name:        "ExecRedisCommand",
			Description: "Execute a Redis command and return the result",
			ToolOptions: []mcp.ToolOption{
				mcp.WithString("command",
					mcp.Required(),
					mcp.Description("The Redis command to execute (e.g., 'GET', 'SET', 'HGETALL', 'KEYS')"),
				),
				mcp.WithString("args",
					mcp.Description("Command arguments as JSON array (e.g., '[\"key\"]', '[\"key\", \"value\"]')"),
				),
			},
			Fn: McpTool.ExecRedisCommand,
		},
	}
}

// GetMcpFn 把工具处理函数包装为带生命周期的执行通道：
//   - 每次调用独立执行，无共享可变状态，并发调用互不串扰；
//   - panic 被隔离在单次调用内，返回 INTERNAL 错误结果，不影响其他调用；
//   - 上下文（超时/客户端取消）原样透传给工具函数。
func (s *sMcpHandler) GetMcpFn(item *model.McpReg) (fn server.ToolHandlerFunc) {
	toolFn := item.Fn
	toolName := item.Name
	return func(ctx context.Context, request mcp.CallToolRequest) (result *mcp.CallToolResult, err error) {
		defer func() {
			if r := recover(); r != nil {
				consts.Logger.Printf(ctx, "工具 %s Panic: %+v", toolName, r)
				result = errResult(CodeInternal, fmt.Sprintf("工具内部错误: %v", r))
				err = nil
			}
		}()
		consts.Logger.Printf(ctx, "使用工具 %s 请求内容 %+v", toolName, request.Params.Arguments)
		if toolFn == nil {
			return errResult(CodeInternal, "处理函数未定义"), nil
		}
		return toolFn(ctx, request)
	}
}
