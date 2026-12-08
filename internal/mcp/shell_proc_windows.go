//go:build windows

package mcp

import (
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// shellInvocation Windows 下使用 cmd.exe 非交互执行。
func shellInvocation(command string) (string, []string) {
	return "cmd.exe", []string{"/c", command}
}

// configureShellProc 隐藏子进程窗口。
func configureShellProc(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}

// x/sys/windows 未封装 AssignProcessToJobObject，这里手动声明。
var procAssignProcessToJobObject = windows.NewLazySystemDLL("kernel32.dll").NewProc("AssignProcessToJobObject")

func assignProcessToJobObject(job, process windows.Handle) error {
	r, _, err := procAssignProcessToJobObject.Call(uintptr(job), uintptr(process))
	if r == 0 {
		return err
	}
	return nil
}

// shellKiller 通过 Job Object 管理进程树：
// 进程启动后立即加入带 KILL_ON_JOB_CLOSE 限制的 Job，
// 关闭 Job 句柄即由内核即时终止整棵进程树（含孙进程），
// 比 taskkill /T 更快，且即使本进程崩溃句柄也会自动关闭、不残留子进程。
type shellKiller struct {
	mu  sync.Mutex
	job windows.Handle
}

// bind 在进程 Start 后调用，把进程纳入 Job。
func (k *shellKiller) bind(cmd *exec.Cmd) {
	if cmd.Process == nil {
		return
	}
	// AssignProcessToJobObject 需要 PROCESS_SET_QUOTA | PROCESS_TERMINATE 权限
	ph, err := windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE,
		false,
		uint32(cmd.Process.Pid),
	)
	if err != nil {
		return
	}
	defer func() { _ = windows.CloseHandle(ph) }()

	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return
	}
	if err := assignProcessToJobObject(job, ph); err != nil {
		_ = windows.CloseHandle(job)
		return
	}

	k.mu.Lock()
	k.job = job
	k.mu.Unlock()
}

// kill 关闭 Job 句柄，内核立即终止树内所有进程。幂等。
func (k *shellKiller) kill() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.job != 0 {
		_ = windows.CloseHandle(k.job)
		k.job = 0
	}
}

// release 命令正常结束后释放 Job 句柄；此时若仍有孙进程存活，
// KILL_ON_JOB_CLOSE 会一并清理，保证资源不残留。
func (k *shellKiller) release() {
	k.kill()
}
