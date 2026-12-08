package mcp

import (
	"context"
	"errors"
	"os/exec"
	"strings"
	"time"

	"github.com/gogf/gf/v2/frame/g"
	"github.com/gogf/gf/v2/util/gconv"
	"github.com/mark3labs/mcp-go/mcp"
)

// RunSafeShellCommand 执行安全受限的终端命令。
//
// 生命周期：
//   - 准入：validateSafeCommand 拒绝危险命令（UNSAFE_COMMAND，未执行）；
//   - 执行：独立子进程，受 timeoutSeconds 与客户端取消约束；
//   - 终止：超时/取消时杀掉整棵进程树，WaitDelay 兜底，1 秒内释放。
func (s *sMcpTool) RunSafeShellCommand(ctx context.Context, request mcp.CallToolRequest) (out *mcp.CallToolResult, err error) {
	command := request.GetString("command", "")
	if command == "" {
		return errResult(CodeInvalidArgument, "command is required"), nil
	}

	// 超时（秒），默认 10 秒，最大 60 秒
	timeoutSeconds := gconv.Int(request.GetString("timeoutSeconds", "10"))
	if timeoutSeconds <= 0 {
		timeoutSeconds = 10
	}
	if timeoutSeconds > 60 {
		timeoutSeconds = 60
	}

	// 可选工作目录
	cwd := request.GetString("cwd", "")

	// 准入校验：拒绝即返回，不占用任何后端资源
	if vErr := validateSafeCommand(command); vErr != nil {
		return errResult(CodeRejectedUnsafe, vErr.Error()), nil
	}

	ctxTimeout, cancel := context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	defer cancel()

	cmd := newShellCmd(ctxTimeout, command)
	if cwd != "" {
		cmd.Dir = cwd
	}

	stdoutBytes := &strings.Builder{}
	stderrBytes := &strings.Builder{}
	cmd.Stdout = stdoutBytes
	cmd.Stderr = stderrBytes

	start := time.Now()
	runErr := cmd.Run()
	durationMs := time.Since(start).Milliseconds()

	// 限制输出大小，防止过大返回
	stdout := trimLong(stdoutBytes.String(), 64*1024)
	stderr := trimLong(stderrBytes.String(), 32*1024)

	result := g.Map{
		"stdout":         stdout,
		"stderr":         stderr,
		"durationMs":     durationMs,
		"timeoutSeconds": timeoutSeconds,
		"workingDir":     cmd.Dir,
		"command":        command,
	}

	// 超时：进程树已被杀死并回收
	if ctxTimeout.Err() == context.DeadlineExceeded {
		result["killedByTimeout"] = true
		return errResultWithData(CodeTimeout, "命令执行超时被终止", result), nil
	}
	// 客户端取消：进程树已被杀死并回收
	if ctx.Err() == context.Canceled {
		result["canceled"] = true
		return errResultWithData(CodeCanceled, "调用被客户端取消，子进程已终止", result), nil
	}

	// 退出码
	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if errors.As(runErr, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			// 启动失败（如 shell 不存在、cwd 不存在）
			return errResultWithData(CodeExecFailed, "命令启动失败: "+runErr.Error(), result), nil
		}
	}
	result["exitCode"] = exitCode
	result["killedByTimeout"] = false

	// 非零退出码属于「命令已执行、命令本身失败」，通过 exitCode 字段区分
	return okResult(result), nil
}

// validateSafeCommand 黑名单规则与操作符禁用
func validateSafeCommand(command string) error {
	normalized := strings.ToLower(strings.TrimSpace(command))

	// 禁用危险操作符与特性（避免复合执行、重定向、替换等）。放开 | 管道符。
	bannedOperators := []string{
		"||", "&&", ";", ">", ">>", "<", "<<", "`", "$(", "&", "2>", "2>>",
	}
	for _, op := range bannedOperators {
		if strings.Contains(normalized, op) {
			return errors.New("命令包含被禁用的操作符: " + op)
		}
	}

	// 允许使用 |，对每个分段分别做首 token 校验
	segments := strings.Split(normalized, "|")
	if len(segments) > 1 {
		// 最多允许 3 个管道（4 个分段）
		if len(segments)-1 > 3 {
			return errors.New("管道分段过多：最多允许 3 个管道")
		}
		for _, seg := range segments {
			segTrim := strings.TrimSpace(seg)
			if segTrim == "" {
				return errors.New("无效的空管道分段")
			}
			if err := validateFirstToken(segTrim); err != nil {
				return err
			}
		}
	} else {
		if err := validateFirstToken(normalized); err != nil {
			return err
		}
	}

	// 禁用高危命令片段
	bannedFragments := []string{
		"rm -rf", ":(){:|:&};:", "mkfs.", "/dev/", "/etc/passwd",
	}
	for _, frag := range bannedFragments {
		if strings.Contains(normalized, frag) {
			return errors.New("命令包含危险片段: " + frag)
		}
	}

	return nil
}

func validateFirstToken(cmd string) error {
	// 禁用高危命令（匹配首 token）
	bannedCommands := []string{
		"rm", "rmdir", "mkfs", "dd", "chmod", "chown", "mv", "shutdown", "reboot",
		"halt", "poweroff", "init", "service", "systemctl", "mount", "umount", "kill",
		"pkill", "killall", "crontab", "useradd", "userdel", "usermod", "groupadd",
		"groupdel", "visudo", "sudo", "su",
	}

	// 仅检查首 token，避免误杀比如 "echo rm"
	firstToken := firstTokenOf(cmd)
	for _, b := range bannedCommands {
		if firstToken == b {
			return errors.New("命令被禁用: " + b)
		}
	}
	return nil
}

func firstTokenOf(s string) string {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func trimLong(s string, max int) string {
	if len(s) <= max {
		return s
	}
	// 截断并标记
	suffix := "\n...[truncated]"
	if max > len(suffix) {
		return s[:max-len(suffix)] + suffix
	}
	return s[:max]
}
