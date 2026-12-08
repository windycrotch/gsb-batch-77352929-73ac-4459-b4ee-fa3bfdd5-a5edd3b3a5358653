package mcp

import (
	"context"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"
)

// longSleepCmd 返回一个约 30 秒的阻塞命令（平台相关）。
func longSleepCmd() string {
	if runtime.GOOS == "windows" {
		return "ping -n 30 127.0.0.1"
	}
	return "sleep 30"
}

// sleepProcName 返回阻塞命令的子进程名，用于检查子进程是否被释放。
func sleepProcName() string {
	if runtime.GOOS == "windows" {
		return "ping.exe"
	}
	return "sleep"
}

// countSleepProcs 统计阻塞命令子进程数量。
func countSleepProcs() int {
	var out []byte
	var err error
	if runtime.GOOS == "windows" {
		out, err = exec.Command("tasklist", "/FI", "IMAGENAME eq ping.exe", "/NH").Output()
	} else {
		out, err = exec.Command("pgrep", "-x", "sleep").Output()
	}
	if err != nil {
		return 0
	}
	n := 0
	for _, line := range strings.Split(string(out), "\n") {
		if strings.Contains(line, sleepProcName()) {
			n++
		}
	}
	return n
}

// TestShellCancel 客户端取消后，调用应在 1 秒内结束并释放子进程。
func TestShellCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	res, err := McpTool.RunSafeShellCommand(ctx, makeReq(map[string]any{
		"command":        longSleepCmd(),
		"timeoutSeconds": "60",
	}))
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeCanceled)
	if elapsed > 1200*time.Millisecond {
		t.Fatalf("canceled call took %v, want <= ~1s", elapsed)
	}

	// 子进程应已被杀死并回收
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if countSleepProcs() == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("child process %s still alive after cancel", sleepProcName())
}

// TestShellTimeout 超时后进程树被杀死，调用及时返回。
func TestShellTimeout(t *testing.T) {
	start := time.Now()
	res, err := McpTool.RunSafeShellCommand(context.Background(), makeReq(map[string]any{
		"command":        longSleepCmd(),
		"timeoutSeconds": "1",
	}))
	elapsed := time.Since(start)

	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeTimeout)
	if elapsed > 3*time.Second {
		t.Fatalf("timed-out call took %v, want <= ~2s", elapsed)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if countSleepProcs() == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("child process %s still alive after timeout", sleepProcName())
}

// TestShellReject 危险命令在准入阶段被拒绝，不占用后端资源。
func TestShellReject(t *testing.T) {
	res, err := McpTool.RunSafeShellCommand(context.Background(), makeReq(map[string]any{
		"command": "rm -rf /tmp/x",
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	expectCode(t, res, CodeRejectedUnsafe)
}

// TestShellNormal 正常命令执行成功，输出透传。
func TestShellNormal(t *testing.T) {
	res, err := McpTool.RunSafeShellCommand(context.Background(), makeReq(map[string]any{
		"command": "echo hello-mcp",
	}))
	if err != nil {
		t.Fatalf("call failed: %v", err)
	}
	env := expectCode(t, res, CodeOK)
	if !strings.Contains(string(env.Data), "hello-mcp") {
		t.Fatalf("stdout should contain echo output, got %s", env.Data)
	}
}
