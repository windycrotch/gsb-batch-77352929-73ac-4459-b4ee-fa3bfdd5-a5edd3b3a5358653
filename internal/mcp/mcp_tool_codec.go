package mcp

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"strings"

	"github.com/gogf/gf/v2/encoding/gjson"
	"github.com/gogf/gf/v2/frame/g"
	"github.com/mark3labs/mcp-go/mcp"
)

// Md5Encode 对输入字符串计算 MD5（十六进制小写）
func (s *sMcpTool) Md5Encode(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	text := request.GetString("text", "")
	if text == "" {
		return errResult(CodeInvalidArgument, "text is required"), nil
	}
	sum := md5.Sum([]byte(text))
	return okResult(g.Map{
		"md5": hex.EncodeToString(sum[:]),
	}), nil
}

// Base64Encode 对输入字符串进行 Base64 编码
func (s *sMcpTool) Base64Encode(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	text := request.GetString("text", "")
	if text == "" {
		return errResult(CodeInvalidArgument, "text is required"), nil
	}
	return okResult(g.Map{
		"base64": base64.StdEncoding.EncodeToString([]byte(text)),
	}), nil
}

// Base64Decode 对输入 Base64 字符串进行解码
func (s *sMcpTool) Base64Decode(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	data := request.GetString("data", "")
	if data == "" {
		return errResult(CodeInvalidArgument, "data is required"), nil
	}
	decodedBytes, decErr := base64.StdEncoding.DecodeString(data)
	if decErr != nil {
		return errResult(CodeInvalidArgument, "invalid base64: "+decErr.Error()), nil
	}
	return okResult(g.Map{
		"text": string(decodedBytes),
	}), nil
}

// JwtParse 解析 JWT（不校验签名），输出 header/payload/rawHeader/rawPayload/rawSignature
func (s *sMcpTool) JwtParse(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	token := request.GetString("token", "")
	if token == "" {
		return errResult(CodeInvalidArgument, "token is required"), nil
	}

	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return errResult(CodeInvalidArgument, "invalid jwt format"), nil
	}

	headerBytes, errH := base64.RawURLEncoding.DecodeString(parts[0])
	payloadBytes, errP := base64.RawURLEncoding.DecodeString(parts[1])
	// 第三段是签名，保持原样
	if errH != nil || errP != nil {
		return errResult(CodeInvalidArgument, "invalid jwt base64 segments"), nil
	}

	// 解析为 JSON 对象（如果是 JSON）
	headerJson, _ := gjson.DecodeToJson(headerBytes)
	payloadJson, _ := gjson.DecodeToJson(payloadBytes)

	return okResult(g.Map{
		"rawHeader":    parts[0],
		"rawPayload":   parts[1],
		"rawSignature": parts[2],
		"header":       headerJson,  // 可能为 nil
		"payload":      payloadJson, // 可能为 nil
	}), nil
}

// JsonEncode 将任意 JSON 解析为紧凑字符串输出（输入可以是 JSON 字符串）
func (s *sMcpTool) JsonEncode(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	raw := request.GetString("raw", "")
	if raw == "" {
		return errResult(CodeInvalidArgument, "raw is required"), nil
	}
	j, jErr := gjson.LoadContent([]byte(raw))
	if jErr != nil {
		return errResult(CodeInvalidArgument, "invalid json: "+jErr.Error()), nil
	}
	// 紧凑输出；如需 pretty，可扩展参数
	return okResult(g.Map{
		"json": j.MustToJsonString(),
	}), nil
}
