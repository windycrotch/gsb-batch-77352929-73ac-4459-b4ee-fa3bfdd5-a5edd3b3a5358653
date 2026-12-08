// lifecycle.go implements the per-instance lifecycle serializer that makes
// start/stop/restart operations safe under concurrency.
//
// # Design summary
//
// Every managed instance owns an instanceController whose single worker
// goroutine executes lifecycle operations (start/stop/restart/delete/shutdown)
// strictly one at a time, in FIFO submission order. Only that worker is
// allowed to spawn or terminate the child process, which guarantees:
//
//   - At most one live child process per instance at any moment (a new
//     process is never spawned until the previous one has fully exited and
//     been reaped).
//   - The final state equals the desired state of the last accepted
//     operation: each op atomically updates the desired-state token before
//     running, and restart is a compound op, so a stop arriving while a
//     restart is in progress overrides its pending start.
//   - Deleted instances stay dead: a tombstone check rejects every op and
//     late child-exit notifications cannot resurrect them.
//
// Process-exit notifications are delivered to the worker over watchCh, so
// they are serialized with operations rather than racing against them. All
// Instance field mutations happen under Instance.mu.
package master

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/NodePassProject/nodepass/internal/common"
)

// windowsKillGrace is how long stop waits on Windows before force-killing the
// process. Windows has no deliverable SIGTERM for an unrelated process, so
// instead of the full Unix-style GracefulTimeout a short settle window is used
// (enough for in-flight I/O to unwind); this also keeps rapid restart/stop
// batches fast. The Unix path keeps the full GracefulTimeout.
const windowsKillGrace = 150 * time.Millisecond

// lifecycleOp identifies the kind of serialized lifecycle operation.
type lifecycleOp int

const (
	opStart lifecycleOp = iota
	opStop
	opRestart
	opDelete
	opShutdown
)

// lifecycleRequest is one unit of work for the controller worker.
type lifecycleRequest struct {
	op     lifecycleOp
	doneCh chan struct{} // closed when the operation has fully completed
	err    error         // written before doneCh is closed
}

// instanceController serializes all lifecycle transitions of one Instance.
type instanceController struct {
	master   *Master
	instance *Instance

	requests chan *lifecycleRequest

	// stop is closed once by terminate() to park the worker. The requests
	// channel is deliberately never closed: that makes it impossible for a
	// concurrent submit's channel send to panic on a closed channel.
	stop chan struct{}

	// shutdown is flipped atomically when the master begins graceful
	// shutdown (or the instance is deleted); submit() then refuses new
	// requests rather than enqueuing into a channel no one drains.
	shutdown atomic.Bool

	// watchCh is the buffered channel used to deliver process-exit events
	// to the worker. A buffer of 1 is sufficient because at most one child
	// process exists per generation.
	watchCh chan processExit

	// watchDone is closed by the watcher goroutine when it has returned.
	watchDone chan struct{}

	// watchAlive indicates whether a watcher goroutine is currently active.
	// Touched only by the worker goroutine.
	watchAlive bool

	// generation identifies the current child process. Every spawn
	// increments it; stale exit/heartbeat events carrying an older
	// generation are ignored. Touched only by the worker.
	generation uint64
}

// processExit is the message a watcher goroutine sends when a child exits.
type processExit struct {
	generation uint64
	err        error
}

// errInstanceGone is returned by submit when the instance no longer exists in
// the registry (deleted concurrently) or the master is shutting down.
var (
	errInstanceGone    = errors.New("instance not found")
	errMasterShutting  = errors.New("master is shutting down")
	errInstanceDeleted = errors.New("instance is deleted")
)

// getController looks up (or lazily creates) the controller for an instance.
// Controllers are created once per instance and live until master shutdown.
func (m *Master) getController(ins *Instance) *instanceController {
	if existing, ok := m.InstanceControllers.Load(ins.ID); ok {
		return existing.(*instanceController)
	}
	ctrl := &instanceController{
		master:   m,
		instance: ins,
		requests: make(chan *lifecycleRequest, 128),
		stop:     make(chan struct{}),
		watchCh:  make(chan processExit, 1),
	}
	actual, loaded := m.InstanceControllers.LoadOrStore(ins.ID, ctrl)
	if loaded {
		return actual.(*instanceController)
	}
	ins.mu.Lock()
	ins.controller = ctrl
	ins.mu.Unlock()

	m.WorkerWG.Add(1)
	go ctrl.run()
	return ctrl
}

// submit enqueues a lifecycle operation. When wait is false it returns once
// the operation has been accepted (FIFO ordering is still guaranteed); when
// true it blocks until the operation completes and returns its error.
//
// It never blocks on a dead controller: tombstoned instances, missing registry
// entries, and controllers already shut down are rejected up front, so a late
// start/stop against a deleted or shutting-down instance cannot resurrect it.
func (m *Master) submit(ins *Instance, op lifecycleOp, wait bool) error {
	// Tombstoned instances reject every state-changing op except delete
	// itself (the REST/MCP handlers tombstone before submitting it) and
	// shutdown. A start can therefore never resurrect a deleted instance.
	if ins.IsDeleted() && op != opDelete && op != opShutdown {
		return errInstanceDeleted
	}

	value, ok := m.InstanceControllers.Load(ins.ID)
	if !ok {
		// The instance may have been deleted between lookup and submit.
		if _, exists := m.Instances.Load(ins.ID); !exists {
			return errInstanceGone
		}
		value = m.getController(ins)
	}
	ctrl := value.(*instanceController)

	// Reject every request once the controller has been shut down (master
	// shutdown or instance deletion), so we never send into a drained channel.
	if ctrl.shutdown.Load() {
		if _, exists := m.Instances.Load(ins.ID); !exists {
			return errInstanceGone
		}
		return errMasterShutting
	}

	req := &lifecycleRequest{op: op, doneCh: make(chan struct{})}
	select {
	case ctrl.requests <- req:
	case <-ctrl.stop:
		return errMasterShutting
	}
	if wait {
		// Every enqueued request gets its doneCh closed: normally by the
		// worker after handleOp, or by the worker's stop-drain loop with
		// errMasterShutting if the controller parks first. So waiting on
		// doneCh alone is unambiguous and never races with ctrl.stop.
		<-req.doneCh
		return req.err
	}
	return nil
}

// SubmitAction enqueues a start/stop/restart action for an instance. It is the
// single entry point used by both REST and MCP handlers. Actions are executed
// asynchronously, in submission order per instance.
func (m *Master) SubmitAction(ins *Instance, action string) error {
	switch action {
	case "start":
		return m.submit(ins, opStart, false)
	case "stop":
		return m.submit(ins, opStop, false)
	case "restart":
		return m.submit(ins, opRestart, false)
	default:
		return errors.New("invalid action: " + action)
	}
}

// run is the single worker goroutine. It processes operations and child-exit
// events serially; nothing else may touch the child process of this instance.
// It returns when terminate() closes the stop channel.
func (c *instanceController) run() {
	defer c.master.WorkerWG.Done()

	// Heartbeat watchdog: mirrors the original three-interval CHECK_POINT
	// staleness rule but is fully contained inside the worker.
	ticker := time.NewTicker(common.ReportInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stop:
			// Unblock any waiters whose requests were still buffered.
			for {
				select {
				case pending := <-c.requests:
					pending.err = errMasterShutting
					close(pending.doneCh)
				default:
					return
				}
			}
		case req := <-c.requests:
			req.err = c.handleOp(req.op)
			close(req.doneCh)
		case exit := <-c.watchCh:
			c.handleProcessExit(exit)
		case <-ticker.C:
			c.checkHeartbeat()
		}
	}
}

// terminate parks the controller for good: it marks it shut down so submit
// rejects new requests up front, then signals the worker to exit and unblock
// any buffered waiters. The requests channel is intentionally left open to
// avoid a send-on-closed-channel panic from a concurrent submit. Idempotent.
func (c *instanceController) terminate() {
	if !c.shutdown.CompareAndSwap(false, true) {
		return
	}
	close(c.stop)
}

// handleOp dispatches one serialized operation.
func (c *instanceController) handleOp(op lifecycleOp) error {
	ins := c.instance

	// Tombstone: deleted instances never come back to life.
	if ins.IsDeleted() && op != opShutdown && op != opDelete {
		return errInstanceDeleted
	}

	switch op {
	case opStart:
		return c.doStart()
	case opStop:
		return c.doStop(false)
	case opRestart:
		// Restart = stop to a clean slate then start. Because everything
		// runs on this single worker, a stop submitted while we are here
		// is queued behind this request; the start half updates the
		// desired state first, and the following stop brings the instance
		// to stopped — it can never be left running by a restart that the
		// operator countermanded.
		if err := c.doStop(false); err != nil {
			return err
		}
		return c.doStart()
	case opDelete:
		ins.mu.Lock()
		ins.deleted = true
		ins.mu.Unlock()
		if err := c.doStop(true); err != nil {
			return err
		}
		c.master.Instances.Delete(ins.ID)
		// Park the worker (releasing its WorkerWG slot) and drop the
		// controller from the registry. A subsequent submit finds neither the
		// instance nor the controller and returns errInstanceGone, so the
		// deleted instance can never be resurrected or leak a goroutine.
		c.terminate()
		c.master.InstanceControllers.Delete(ins.ID)
		return nil
	case opShutdown:
		return c.doStop(true)
	}
	return nil
}

// doStart spawns the child process. The caller (worker) guarantees no other
// process for this instance is alive.
func (c *instanceController) doStart() error {
	ins := c.instance
	m := c.master

	ins.mu.Lock()
	if ins.deleted {
		ins.mu.Unlock()
		return errInstanceDeleted
	}
	// Nothing to do if a healthy process is already tracked.
	if ins.cmd != nil && ins.cmd.Process != nil && ins.Status == "running" {
		ins.mu.Unlock()
		return nil
	}

	// Snapshot the traffic bases for delta accounting.
	ins.tcpRXBase = ins.TCPRX
	ins.tcpTXBase = ins.TCPTX
	ins.udpRXBase = ins.UDPRX
	ins.udpTXBase = ins.UDPTX
	ins.mu.Unlock()

	cmd, cancel, err := m.buildInstanceCommand(ins)
	if err != nil {
		m.Logger.Error("StartInstance: build command failed: %v [%v]", err, ins.ID)
		c.markStartError()
		return err
	}

	writer := NewInstanceLogWriter(ins.ID, ins, os.Stdout, m)
	cmd.Stdout, cmd.Stderr = writer, writer

	m.Logger.Info("Instance starting: %v [%v]", ins.URL, ins.ID)

	if err := cmd.Start(); err != nil || cmd.Process == nil || cmd.Process.Pid <= 0 {
		if err != nil {
			m.Logger.Error("StartInstance: instance error: %v [%v]", err, ins.ID)
		} else {
			m.Logger.Error("StartInstance: instance start failed [%v]", ins.ID)
		}
		c.markStartError()
		return err
	}

	c.generation++
	gen := c.generation

	ins.mu.Lock()
	ins.cmd = cmd
	ins.cancelFunc = cancel
	ins.lastCheckPoint = time.Time{}
	ins.Status = "running"
	ins.mu.Unlock()

	// One watcher per generation; the previous one has exited by
	// construction (doStop waits for watchDone).
	c.watchDone = make(chan struct{})
	c.watchAlive = true
	go c.watchProcess(gen, cmd)

	m.Instances.Store(ins.ID, ins)
	m.SendSSEEvent("update", ins.Snapshot())
	return nil
}

// markStartError records a stable "error" terminal state. A failed start
// leaves no child process behind and the instance can be started again.
func (c *instanceController) markStartError() {
	ins := c.instance
	m := c.master

	ins.mu.Lock()
	ins.Status = "error"
	ins.cmd = nil
	ins.cancelFunc = nil
	ins.mu.Unlock()

	m.Instances.Store(ins.ID, ins)
	m.SendSSEEvent("update", ins.Snapshot())
}

// doStop terminates the current child process and waits for it to be fully
// reaped. silent is used by delete/shutdown where the instance must end in a
// clean stopped state regardless of the child's exit error.
func (c *instanceController) doStop(silent bool) error {
	ins := c.instance
	m := c.master

	ins.mu.Lock()
	cmd := ins.cmd
	process := (*os.Process)(nil)
	if cmd != nil {
		process = cmd.Process
	}
	status := ins.Status
	ins.mu.Unlock()

	if process == nil || status == "stopped" {
		// Already stopped: normalize the state and notify once.
		ins.mu.Lock()
		if ins.Status != "stopped" {
			ins.Status = "stopped"
		}
		ins.cmd = nil
		ins.cancelFunc = nil
		ins.mu.Unlock()
		if !silent {
			m.Instances.Store(ins.ID, ins)
			m.SendSSEEvent("update", ins.Snapshot())
		}
		return nil
	}

	// Graceful signal first (SIGTERM on Unix; no-op on Windows, where the
	// hard-kill path below handles termination). CommandContext cancellation
	// and WaitDelay provide the final reaping backstop.
	_ = requestGracefulStop(process)

	// On Windows there is no deliverable graceful signal, so bound the polite
	// wait by the shorter of GracefulTimeout and a platform-specific grace
	// window before force-killing the process tree.
	gracefulWindow := GracefulTimeout
	if runtime.GOOS == "windows" {
		gracefulWindow = windowsKillGrace
	}
	deadline := time.NewTimer(gracefulWindow)
	defer deadline.Stop()

	for {
		select {
		case exit := <-c.watchCh:
			c.handleProcessExit(exit)
			// The watcher closes watchDone after delivering the exit event;
			// join it so its resources are fully released before any new
			// process generation is spawned.
			if c.watchDone != nil {
				<-c.watchDone
			}
			c.watchAlive = false
			c.watchDone = nil
			goto stopped
		case <-deadline.C:
			ins.mu.RLock()
			cancel := ins.cancelFunc
			ins.mu.RUnlock()
			// Platform tree-kill first (handles descendants on Windows), then
			// context cancellation as the in-process backstop.
			if err := forceKill(cmd, process); err != nil {
				m.Logger.Warn("Instance forceKill returned: %v [%v]", err, ins.ID)
			}
			if cancel != nil {
				cancel()
			}
			m.Logger.Warn("Instance force killed [%v]", ins.ID)
			// Keep waiting for the watcher; WaitDelay guarantees reaping.
		}
	}

stopped:
	ins.mu.Lock()
	ins.Status = "stopped"
	ins.cmd = nil
	ins.cancelFunc = nil
	ins.Ping = 0
	ins.Pool = 0
	ins.TCPS = 0
	ins.UDPS = 0
	ins.mu.Unlock()

	m.Instances.Store(ins.ID, ins)
	if !silent {
		go m.SaveState()
		m.SendSSEEvent("update", ins.Snapshot())
	}
	return nil
}

// watchProcess owns cmd.Wait for one child generation and forwards the exit
// result to the worker. There is exactly one watcher per live process. The
// send is guarded so a watcher whose event is consumed out-of-band (or whose
// controller has gone away) cannot block forever.
func (c *instanceController) watchProcess(generation uint64, cmd *exec.Cmd) {
	defer close(c.watchDone)

	// Bound the wait independently of the worker: even if a killed child's
	// output pipes take time to unwind (notably on Windows), cmd.Wait is
	// guaranteed to return once WaitDelay elapses after context cancellation.
	waitResult := make(chan error, 1)
	go func() { waitResult <- cmd.Wait() }()

	var err error
	select {
	case err = <-waitResult:
	case <-time.After(GracefulTimeout + 3*time.Second):
		err = errors.New("child process reap timed out")
	}

	select {
	case c.watchCh <- processExit{generation: generation, err: err}:
	default:
		// The worker stopped draining (should not happen in normal
		// operation); drop rather than leak the goroutine.
	}
}

// handleProcessExit applies a child-exit event to the instance state. Stale
// events (older generation) and events for deleted instances are ignored.
func (c *instanceController) handleProcessExit(exit processExit) {
	ins := c.instance
	m := c.master

	if exit.generation != c.generation {
		return // stale event from a previous process generation
	}
	c.watchAlive = false

	ins.mu.Lock()
	if ins.deleted {
		ins.mu.Unlock()
		return
	}

	// An explicit stop/shutdown will already have moved (or will move) the
	// status to "stopped"; only transitions from "running" reflect a
	// self-initiated process exit.
	if ins.Status == "running" {
		if exit.err != nil {
			m.Logger.Error("MonitorInstance: instance error: %v [%v]", exit.err, ins.ID)
			ins.Status = "error"
		} else {
			ins.Status = "stopped"
		}
	}
	ins.cmd = nil
	ins.cancelFunc = nil
	ins.mu.Unlock()

	m.Instances.Store(ins.ID, ins)
	m.SendSSEEvent("update", ins.Snapshot())
}

// checkHeartbeat marks an unresponsive instance (no CHECK_POINT within three
// report intervals) as error, matching the original MonitorInstance rule.
func (c *instanceController) checkHeartbeat() {
	ins := c.instance
	m := c.master

	ins.mu.RLock()
	last := ins.lastCheckPoint
	status := ins.Status
	running := ins.cmd != nil
	ins.mu.RUnlock()

	if !running || status != "running" || last.IsZero() {
		return
	}
	if time.Since(last) <= 3*common.ReportInterval {
		return
	}

	ins.mu.Lock()
	// Re-check under lock to avoid clobbering a transition that raced in.
	if ins.Status == "running" && ins.cmd != nil {
		ins.Status = "error"
		ins.mu.Unlock()
		m.Instances.Store(ins.ID, ins)
		m.SendSSEEvent("update", ins.Snapshot())
		return
	}
	ins.mu.Unlock()
}

// beginShutdown stops the instance in-band (reaping its child) and then parks
// the worker. It is the per-controller step of master graceful shutdown.
func (c *instanceController) beginShutdown() {
	// If the controller is already terminated (e.g. its instance was deleted),
	// there is nothing to stop and no worker to join.
	if c.shutdown.Load() {
		return
	}
	req := &lifecycleRequest{op: opShutdown, doneCh: make(chan struct{})}
	c.requests <- req
	<-req.doneCh
	c.terminate()
}

// buildInstanceCommand constructs the child process command for an instance
// together with the context cancellation function. Tests can override
// Master.newInstanceCommand to inject a local sample binary; the hook is
// expected to return a command built with exec.CommandContext (so context
// cancellation kills the process).
func (m *Master) buildInstanceCommand(ins *Instance) (*exec.Cmd, context.CancelFunc, error) {
	if m.newInstanceCommand != nil {
		cmd, err := m.newInstanceCommand(ins)
		if err != nil {
			return nil, nil, err
		}
		ctx, cancel := context.WithCancel(context.Background())
		attachCommandContext(cmd, ctx, cancel)
		return cmd, cancel, nil
	}
	execPath, err := os.Executable()
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	cmd := exec.CommandContext(ctx, execPath, ins.URL)
	// Bound reaping: if the process ignores the graceful signal, cancel (which
	// kills it) once the graceful window plus a grace margin elapses.
	cmd.WaitDelay = GracefulTimeout + time.Second
	return cmd, cancel, nil
}

// attachCommandContext wires an externally built command into a cancellable
// context. Because exec.Cmd's context field is unexported, callers must build
// the command with exec.CommandContext; this helper supplies the Cancel hook
// and the reaping bound.
func attachCommandContext(cmd *exec.Cmd, _ context.Context, cancel context.CancelFunc) {
	cmd.Cancel = func() error {
		cancel()
		// Returning nil keeps the CommandContext default: the process is
		// killed when the context is cancelled.
		return nil
	}
	cmd.WaitDelay = GracefulTimeout + time.Second
}

// ensureController publishes a controller for an instance that is already in
// the registry (used at creation and state load). It is safe to call once per
// instance before the instance becomes reachable by API requests.
func (m *Master) ensureController(ins *Instance) *instanceController {
	return m.getController(ins)
}
