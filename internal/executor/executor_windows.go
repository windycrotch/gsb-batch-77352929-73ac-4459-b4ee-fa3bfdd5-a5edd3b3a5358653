//go:build windows

package executor

import (
	"os/exec"
	"strconv"
	"syscall"
)

// Windows process control uses a Job Object rather than taskkill: a job groups
// the shell and every descendant it spawns, so cancellation is a single fast
// TerminateJobObject call (taskkill /T can take seconds on a busy machine) and
// no descendant can escape once it has been assigned. Assignment happens right
// after the process starts; the tiny window before assignment is covered by
// killing the direct child plus a background taskkill tree sweep.

var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")

	procCreateJobObjectW         = kernel32.NewProc("CreateJobObjectW")
	procAssignProcessToJobObject = kernel32.NewProc("AssignProcessToJobObject")
	procTerminateJobObject       = kernel32.NewProc("TerminateJobObject")
	procCloseHandle              = kernel32.NewProc("CloseHandle")
	procOpenProcess              = kernel32.NewProc("OpenProcess")
)

const (
	processSetQuota  = 0x0100
	processTerminate = 0x0001
)

// execHandle owns the platform resources guarding one running command.
type execHandle struct {
	cmd *exec.Cmd
	job uintptr
}

// newExecHandle creates the per-command handle and must be called before
// Start. A job object is created when possible; if not, the handle falls back
// to the direct-child kill and background tree sweep.
func newExecHandle(c *exec.Cmd) *execHandle {
	job, _, _ := procCreateJobObjectW.Call(0, 0)
	return &execHandle{cmd: c, job: job}
}

// configureProcessKill wires context cancellation to the handle. Note that on
// Windows os.Process.Pid holds the process handle, which is what
// AssignProcessToJobObject needs.
func configureProcessKill(c *exec.Cmd, h *execHandle) {
	c.Cancel = func() error {
		h.terminate()
		if c.Process != nil {
			// Keeps stopping the shell promptly even when the job could not be
			// created or assigned.
			_ = c.Process.Kill()
		}
		return nil
	}
}

// afterStart associates the running process with the job so every descendant
// is contained and can be terminated at once. Best effort: assignment can fail
// when the process already belongs to a job.
func (h *execHandle) afterStart() {
	if h.job == 0 || h.cmd.Process == nil {
		return
	}
	// AssignProcessToJobObject needs a process handle, not a PID.
	ph, _, _ := procOpenProcess.Call(processSetQuota|processTerminate, 0, uintptr(h.cmd.Process.Pid))
	if ph == 0 {
		return
	}
	_, _, _ = procAssignProcessToJobObject.Call(h.job, ph)
	_, _, _ = procCloseHandle.Call(ph)
}

// afterWait releases the job. When the command was cut short (timeout or
// cancellation) any surviving descendants are terminated; on a normal
// completion they are left alone, matching previous behaviour.
func (h *execHandle) afterWait(ctxErr error) {
	if h.job == 0 {
		return
	}
	if ctxErr != nil {
		h.terminate()
	}
	_, _, _ = procCloseHandle.Call(h.job)
	h.job = 0
}

// terminate kills everything in the job immediately.
func (h *execHandle) terminate() {
	if h.job != 0 {
		_, _, _ = procTerminateJobObject.Call(h.job, 1)
	}
}

// killProcessTree is the fallback tree sweep used when job assignment was not
// possible. taskkill /T can block for seconds, so it is only ever run in the
// background.
func killProcessTree(c *exec.Cmd) {
	if c.Process == nil {
		return
	}
	kill := exec.Command("taskkill", "/F", "/T", "/PID", strconv.Itoa(c.Process.Pid))
	_ = kill.Run()
}

// sweepProcessTree is the post-Wait cleanup used for both timeouts and
// cancellations. Job termination above is the fast primary path; this is the
// best-effort backstop.
func sweepProcessTree(c *exec.Cmd) {
	if c.Process == nil {
		return
	}
	go killProcessTree(c)
}
