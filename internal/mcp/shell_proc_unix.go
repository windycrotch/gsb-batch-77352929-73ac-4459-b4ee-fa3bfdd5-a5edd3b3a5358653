//go:build !windows

package mcp

import (
	"os/exec"
	"sync/atomic"
	"syscall"
)

// shellInvocation 类 Unix 下使用 /bin/sh 非交互执行（不依赖 zsh 是否存在）。
func shellInvocation(command string) (string, []string) {
	return "/bin/sh", []string{"-c", command}
}

// configureShellProc 让子进程独立成进程组，便于整组杀死。
func configureShellProc(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// shellKiller 通过进程组管理进程树：向整个进程组发送 SIGKILL。
type shellKiller struct {
	pid atomic.Int32
}

// bind 在进程 Start 后调用，记录进程组 ID（即首进程 PID）。
func (k *shellKiller) bind(cmd *exec.Cmd) {
	if cmd.Process != nil {
		k.pid.Store(int32(cmd.Process.Pid))
	}
}

// kill 向整个进程组发送 SIGKILL，整棵树立即终止。幂等。
func (k *shellKiller) kill() {
	pid := int(k.pid.Load())
	if pid == 0 {
		return
	}
	// 先杀进程组，失败（组不存在）时兜底杀单进程
	if err := syscall.Kill(-pid, syscall.SIGKILL); err != nil {
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// release 类 Unix 下无需额外释放。
func (k *shellKiller) release() {}
