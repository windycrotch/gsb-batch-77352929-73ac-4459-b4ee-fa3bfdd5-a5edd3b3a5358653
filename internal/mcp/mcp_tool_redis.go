package mcp

import (
	"ai-mcp/internal/consts"
	"context"
	"fmt"
	"strings"

	"github.com/gogf/gf/v2/encoding/gjson"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/mark3labs/mcp-go/mcp"
)

// ExecRedisCommand 执行Redis命令
func (s *sMcpTool) ExecRedisCommand(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	// 获取命令和参数
	command := request.GetString("command", "")
	if command == "" {
		return errResult(CodeInvalidArgument, "command is required"), nil
	}

	// 只读模式准入：写/管理类命令在下发前被拒绝
	if consts.Config.DbConfig != nil && consts.Config.DbConfig.Readonly {
		if isRedisWriteCommand(command) {
			consts.Logger.Warningf(ctx, "只读模式拒绝 Redis 命令: %s", command)
			return errResult(CodeRejectedReadonly,
				fmt.Sprintf("只读模式拒绝执行（命令未下发）: %s 为写/管理类命令", strings.ToUpper(command))), nil
		}
	}

	// 获取命令参数
	argsStr := request.GetString("args", "")
	var args []interface{}
	if argsStr != "" {
		var argsArray []string
		if jErr := gjson.Unmarshal([]byte(argsStr), &argsArray); jErr != nil {
			return errResult(CodeInvalidArgument, "args 参数解析失败（应为 JSON 字符串数组）: "+jErr.Error()), nil
		}
		// 转换为 interface{} 切片
		args = make([]interface{}, len(argsArray))
		for i, v := range argsArray {
			args[i] = v
		}
	}

	// 单次调用时限，超时自动取消
	ctxTimeout, cancel := toolTimeoutCtx(ctx)
	defer cancel()

	// 获取 Redis 连接（每次调用独立获取，用完归还连接池，调用间无共享状态）
	conn, cErr := g.Redis().Conn(ctxTimeout)
	if cErr != nil {
		if code := classifyCtxErr(ctx, ctxTimeout); code != "" {
			return errResult(code, "Redis 调用被终止: "+cErr.Error()), nil
		}
		consts.Logger.Error(ctx, "Redis 连接失败: "+cErr.Error())
		return errResult(CodeBackendDown, "Redis 连接失败（后端不可用）: "+cErr.Error()), nil
	}
	// 用不带取消信号的上下文归还连接，避免调用被取消时连接泄漏
	defer func() {
		_ = conn.Close(context.WithoutCancel(ctx))
	}()

	// 执行 Redis 命令
	result, dErr := conn.Do(ctxTimeout, command, args...)
	if dErr != nil {
		if code := classifyCtxErr(ctx, ctxTimeout); code != "" {
			return errResult(code, "Redis 调用被终止: "+dErr.Error()), nil
		}
		if isBackendUnavailableErr(dErr) {
			consts.Logger.Error(ctx, "Redis 后端不可用: "+dErr.Error())
			return errResult(CodeBackendDown, "Redis 后端不可用: "+dErr.Error()), nil
		}
		consts.Logger.Error(ctx, "Redis 命令执行失败: "+dErr.Error())
		return errResult(CodeExecFailed, "Redis 命令执行失败: "+dErr.Error()), nil
	}

	// 格式化返回结果
	resultStr := formatRedisResult(command, result)
	return okResult(g.Map{"result": resultStr, "raw": result}), nil
}

// formatRedisResult 格式化Redis命令的返回结果
func formatRedisResult(command string, result interface{}) string {
	if result == nil {
		return "(Nil)"
	}

	cmd := strings.ToUpper(command)

	switch v := result.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	case int64:
		return fmt.Sprintf("%d", v)
	case []interface{}:
		// 对于列表类型的返回值
		if len(v) == 0 {
			return "(empty list or set)"
		}

		var builder strings.Builder
		// 特殊处理 HGETALL 等返回 key-value 对的命令
		if cmd == "HGETALL" || cmd == "HKEYS" || cmd == "HVALS" {
			if cmd == "HGETALL" && len(v)%2 == 0 {
				// HGETALL 返回的是 key-value 对
				builder.WriteString("Hash fields:\n")
				for i := 0; i < len(v); i += 2 {
					key := fmt.Sprintf("%v", v[i])
					val := fmt.Sprintf("%v", v[i+1])
					builder.WriteString(fmt.Sprintf("%s: %s\n", key, val))
				}
				return strings.TrimRight(builder.String(), "\n")
			}
		}

		// 普通列表
		builder.WriteString(fmt.Sprintf("Total: %d items\n", len(v)))
		for i, item := range v {
			builder.WriteString(fmt.Sprintf("%d) %v\n", i+1, item))
		}
		return strings.TrimRight(builder.String(), "\n")
	case map[string]interface{}:
		// 对于 map 类型的返回值
		if len(v) == 0 {
			return "(empty)"
		}
		var builder strings.Builder
		builder.WriteString("Map data:\n")
		for key, val := range v {
			builder.WriteString(fmt.Sprintf("%s: %v\n", key, val))
		}
		return strings.TrimRight(builder.String(), "\n")
	default:
		// 其他类型，使用 gjson 格式化
		jsonStr, err := gjson.EncodeString(result)
		if err != nil {
			return fmt.Sprintf("%v", result)
		}
		return jsonStr
	}
}
