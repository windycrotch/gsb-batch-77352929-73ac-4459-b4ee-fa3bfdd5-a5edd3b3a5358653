package mcp

import (
	"context"
	"os/exec"
	"time"
)

// shellWaitDelay 是进程被杀死后等待管道排空（孙进程释放句柄）的上限。
// 超过该时间 Wait 不再等待，保证「取消后 1 秒内返回」。
const shellWaitDelay = 800 * time.Millisecond

// shellCmd 包装 exec.Cmd 与其进程树的生命周期管理：
//   - 进程启动后立即绑定到平台级的进程树控制结构
//     （Windows: KILL_ON_JOB_CLOSE Job Object；Unix: 独立进程组）；
//   - ctx 完成（超时/客户端取消）时立即杀掉整棵进程树；
//   - WaitDelay 兜底，避免孙进程持有管道导致 Wait 阻塞。
type shellCmd struct {
	*exec.Cmd
	killer *shellKiller
	done   chan struct{}
}

// newShellCmd 构造平台相关的 shell 命令。
func newShellCmd(ctx context.Context, command string) *shellCmd {
	shell, args := shellInvocation(command)
	cmd := exec.Command(shell, args...)
	configureShellProc(cmd)
	cmd.WaitDelay = shellWaitDelay

	sc := &shellCmd{
		Cmd:    cmd,
		killer: &shellKiller{},
		done:   make(chan struct{}),
	}

	// 生命周期看守：ctx 完成即杀进程树
	go func() {
		select {
		case <-ctx.Done():
			sc.killer.kill()
			// 兜底：进程可能尚未 Start 或 killer 绑定失败
			if p := sc.Cmd.Process; p != nil {
				_ = p.Kill()
			}
		case <-sc.done:
		}
	}()
	return sc
}

// Run 启动命令并等待结束；进程树在 Start 后立即纳入管理。
func (sc *shellCmd) Run() error {
	defer close(sc.done)
	defer sc.killer.release()
	if err := sc.Cmd.Start(); err != nil {
		return err
	}
	sc.killer.bind(sc.Cmd)
	return sc.Cmd.Wait()
}
