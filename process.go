package main

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// lifecycleState is the serialized state of a managed application's process
// generation. All transitions happen while holding Process.lifeMu; the actual
// process wait runs in MonitorProcess so a slow exit never blocks control.
type lifecycleState int32

const (
	// lcIdle means no live generation exists (never started, stopped, or
	// permanently crashed). Online carries 0 (offline) or 2 (crashed).
	lcIdle lifecycleState = iota
	// lcLive means the current generation was spawned successfully and has
	// not yet been observed to exit. Online is 1.
	lcLive
	// lcStopping means an explicit stop/kill/delete/config-restart is in
	// flight for the current generation.
	lcStopping
)

// maxAutoRestarts is the maximum number of consecutive automatic restarts
// after unexpected crashes. The crash that exceeds the budget leaves the app
// offline (status crashed) with the crash counter preserved.
const maxAutoRestarts = 3

// stopGracePeriod is how long a graceful stop waits for the application to
// exit before the system force-terminates its process tree. It is a package
// variable so tests can shorten it; production keeps the required 10s.
var stopGracePeriod = 10 * time.Second

// stopForceWait is how long we wait for the force-killed generation to be
// reaped before giving up on reconciliation.
const stopForceWait = 5 * time.Second

// ErrProcessRemoving is returned by Start when the application has been
// removed from configuration and its entry is being torn down.
var ErrProcessRemoving = errors.New("server is being removed")

// Process defines a process running in octyne.
//
// The exported fields and method signatures are preserved for API and
// compatibility reasons. Concurrency control is now centred on lifeMu and the
// per-generation exit/done channels: every start/stop/kill/delete decision is
// serialised, and each spawned command has exactly one waiter
// (MonitorProcess), eliminating the duplicate instances and lost wakeups of
// the previous implementation.
type Process struct {
	ServerConfigMutex sync.RWMutex
	ServerConfig
	Name         string
	CommandMutex sync.RWMutex
	Command      *exec.Cmd
	Online       atomic.Int32 // 0 for offline, 1 for online, 2 for failure/crashed
	Output       *io.PipeReader
	Input        *io.PipeWriter
	Stdin        io.WriteCloser // Synchronised by CommandMutex.
	Crashes      atomic.Int32
	Uptime       atomic.Int64
	ToDelete     atomic.Bool

	// hub fans console output out to WebSocket subscribers without blocking.
	hub *ConsoleHub
	// conn is the owning connector, used to remove the registry entry on delete.
	conn *Connector

	// lifeMu serialises all lifecycle decisions for this process.
	lifeMu sync.Mutex
	// lc is the current lifecycle state (guarded by lifeMu).
	lc lifecycleState
	// gen identifies the current process generation; it increments on every
	// successful spawn so stale exit events can be detected.
	gen uint64
	// exitCh is closed by MonitorProcess once the generation's Wait returns.
	exitCh chan struct{}
	// doneCh is closed after MonitorProcess has reconciled the exit.
	doneCh chan struct{}
	// intentional records generations whose exit was requested by Octyne
	// (stop/kill/delete/restart) and must not trigger crash restart.
	intentional map[uint64]bool
	// crashStreak counts consecutive unexpected exits; mirrored to Crashes.
	crashStreak int
	// deleteReq is sticky: once configuration removes the app, no further
	// Start may resurrect this Process instance.
	deleteReq bool
}

// infoPrintln writes a lifecycle/startup line through the configured info
// logger. It falls back to the standard logger when info has not been
// initialised, which happens when package tests exercise the lifecycle
// directly without running main.
func infoPrintln(v ...any) {
	if info != nil {
		info.Println(v...)
		return
	}
	log.Println(v...)
}

// NewProcess constructs a Process with its console pipe and hub but does not
// start anything.
func NewProcess(name string, config ServerConfig, connector *Connector) *Process {
	output, input := io.Pipe()
	return &Process{
		Name:         name,
		ServerConfig: config,
		Output:       output,
		Input:        input,
		hub:          NewConsoleHub(),
		conn:         connector,
		intentional:  make(map[uint64]bool),
		lc:           lcIdle,
	}
}

// CreateProcess creates, registers and (when enabled) starts a managed process.
// The ExposedProcess is registered before the process is spawned so the name is
// queryable as soon as CreateProcess returns.
func CreateProcess(name string, config ServerConfig, connector *Connector) *Process {
	process := NewProcess(name, config, connector)
	connector.AddProcess(process)
	// Run the command. StartProcess handles and logs errors itself.
	if config.Enabled {
		_ = process.StartProcess(connector)
	}
	return process
}

// splitCommand splits a command line into argv, respecting double-quoted
// arguments (so paths containing spaces work). Empty fields from repeated
// whitespace are discarded, unlike strings.Split(cmd, " ").
func splitCommand(command string) []string {
	var args []string
	var cur strings.Builder
	inQuotes := false
	hasToken := false
	flush := func() {
		if hasToken {
			args = append(args, cur.String())
		}
		cur.Reset()
		hasToken = false
	}
	for _, r := range command {
		switch {
		case r == '"':
			inQuotes = !inQuotes
			hasToken = true
		case (r == ' ' || r == '\t' || r == '\n' || r == '\r') && !inQuotes:
			flush()
		default:
			cur.WriteRune(r)
			hasToken = true
		}
	}
	flush()
	return args
}

// snapshotConfig returns the current ServerConfig under its read lock.
func (process *Process) snapshotConfig() ServerConfig {
	process.ServerConfigMutex.RLock()
	defer process.ServerConfigMutex.RUnlock()
	return process.ServerConfig
}

// getHub returns the console hub, lazily creating one for zero-value Process
// instances used by tests or alternative constructors.
func (process *Process) getHub() *ConsoleHub {
	if process.hub == nil {
		process.hub = NewConsoleHub()
	}
	return process.hub
}

// spawnLocked starts a new process generation. The caller must hold lifeMu.
// It returns the spawn error (if any); on success the lifecycle state is
// lcLive and a MonitorProcess goroutine owns cmd.Wait for this generation.
func (process *Process) spawnLocked(resetCrash bool) error {
	name := process.Name
	cfg := process.snapshotConfig()
	argv := splitCommand(cfg.Command)
	if len(argv) == 0 || strings.TrimSpace(argv[0]) == "" {
		process.lc = lcIdle
		process.Online.Store(2)
		return errors.New("server " + name + " has an empty command")
	}
	command := exec.Command(argv[0], argv[1:]...)
	command.Dir = cfg.Directory
	configureManagedCommand(command)

	// Wire stdin and the shared stdout/stderr pipe.
	stdin, err := command.StdinPipe()
	if err != nil {
		process.lc = lcIdle
		process.Online.Store(2)
		return fmt.Errorf("failed to create stdin pipe for %s: %w", name, err)
	}
	process.CommandMutex.Lock()
	if process.Stdin != nil {
		// Release the previous generation's stdin write end; its child has
		// already exited before a new generation is spawned.
		_ = process.Stdin.Close()
	}
	process.Stdin = stdin
	process.Command = command
	process.CommandMutex.Unlock()
	command.Stdout = process.Input
	command.Stderr = command.Stdout // Merge stderr into the same console pipe.

	if err := command.Start(); err != nil {
		log.Println("Failed to start server " + name + "! The following error occurred: " + err.Error())
		process.Online.Store(2)
		process.lc = lcIdle
		return err
	}

	process.gen++
	gen := process.gen
	exitCh := make(chan struct{})
	doneCh := make(chan struct{})
	process.exitCh = exitCh
	process.doneCh = doneCh
	process.intentional[gen] = false
	process.lc = lcLive
	process.Online.Store(1)
	process.Uptime.Store(time.Now().UnixNano())
	if resetCrash {
		process.crashStreak = 0
		process.Crashes.Store(0)
	}
	infoPrintln("Started server " + name + " with PID " + strconv.Itoa(command.Process.Pid))
	process.getHub().PublishLine("[Octyne] Started server " + name + " (PID " +
		strconv.Itoa(command.Process.Pid) + ")")
	// The supervisor receives this generation's immutable command and channels
	// as arguments, so it can never Wait on a newer generation's Cmd (which
	// would happen if it re-read the shared Process fields after scheduling
	// delays).
	go process.runGeneration(gen, command, exitCh, doneCh)
	return nil
}

// StartProcess starts the process if it is not already running. Concurrent
// and repeated calls are coalesced: only one generation is ever spawned and
// duplicate START requests produce no extra start records. A START that races
// an in-flight stop waits for the old generation to exit before spawning, so
// the final state matches the last intent and two instances never coexist.
func (process *Process) StartProcess(connector *Connector) error {
	process.lifeMu.Lock()
	// The connector is normally fixed at construction; accept it here too for
	// zero-value Process instances and keep the field synchronized.
	if process.conn == nil && connector != nil {
		process.conn = connector
	}
	if process.deleteReq {
		process.lifeMu.Unlock()
		return ErrProcessRemoving
	}
	if process.lc == lcLive {
		// Idempotent START while online: do nothing (no second instance, no
		// duplicate "Started" record).
		process.lifeMu.Unlock()
		return nil
	}
	if process.lc == lcStopping {
		exitCh, doneCh := process.exitCh, process.doneCh
		process.lifeMu.Unlock()
		process.waitGeneration(exitCh, doneCh, stopGracePeriod+stopForceWait+5*time.Second)
		process.lifeMu.Lock()
		if process.deleteReq {
			process.lifeMu.Unlock()
			return ErrProcessRemoving
		}
		if process.lc == lcLive {
			process.lifeMu.Unlock()
			return nil
		}
		// lc is lcIdle (or the stop reconciliation somehow left it stopping);
		// fall through and spawn the fresh generation.
	}
	err := process.spawnLocked(true)
	process.lifeMu.Unlock()
	if err != nil {
		log.Println("StartProcess failed for " + process.Name + ": " + err.Error())
	}
	return err
}

// waitGeneration waits for a generation's exit channel and its reconciliation
// done channel, bounded by timeout. It is used to serialise operations that
// must not spawn a successor before the old generation is fully gone.
func (process *Process) waitGeneration(exitCh, doneCh <-chan struct{}, timeout time.Duration) {
	if exitCh != nil {
		select {
		case <-exitCh:
		case <-time.After(timeout):
		}
	}
	if doneCh != nil {
		select {
		case <-doneCh:
		case <-time.After(timeout):
		}
	}
}

// StopProcess gracefully stops the process (SIGTERM / CTRL_BREAK to the whole
// process tree). If the application has not exited within stopGracePeriod
// (10s in production), the process tree is force-terminated and the state is
// marked offline. The call returns once the exit has been reconciled.
func (process *Process) StopProcess() {
	process.stop(false)
}

// KillProcess force-terminates the process tree immediately and marks the
// application offline.
func (process *Process) KillProcess() {
	process.stop(true)
}

// stop implements both graceful and forced stop with generation tracking and
// coalescing of concurrent stop requests.
func (process *Process) stop(force bool) {
	process.lifeMu.Lock()
	if process.lc == lcIdle {
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.lifeMu.Unlock()
		return
	}
	if process.lc == lcStopping {
		cmd := process.Command
		exitCh, doneCh := process.exitCh, process.doneCh
		process.lifeMu.Unlock()
		// A concurrent KILL must still escalate to an immediate tree kill
		// even if a graceful stop is already waiting out its grace period.
		if force {
			_ = forceTerminate(cmd)
		}
		process.waitGeneration(exitCh, doneCh, stopGracePeriod+stopForceWait+5*time.Second)
		return
	}
	gen := process.gen
	cmd := process.Command
	exitCh, doneCh := process.exitCh, process.doneCh
	process.lc = lcStopping
	process.intentional[gen] = true
	process.lifeMu.Unlock()

	if force {
		process.getHub().PublishLine("[Octyne] Killing server " + process.Name)
		if err := forceTerminate(cmd); err != nil {
			log.Println("Error force-killing server " + process.Name + ": " + err.Error())
		}
		select {
		case <-exitCh:
		case <-time.After(stopForceWait):
		}
	} else {
		process.getHub().PublishLine("[Octyne] Stopping server " + process.Name)
		if err := gracefulTerminate(cmd); err != nil {
			log.Println("Error signalling server " + process.Name + " for graceful stop: " + err.Error())
		}
		select {
		case <-exitCh:
		case <-time.After(stopGracePeriod):
			process.getHub().PublishLine("[Octyne] Server " + process.Name +
				" did not exit within " + stopGracePeriod.String() +
				"; force terminating its process tree.")
			if err := forceTerminate(cmd); err != nil {
				log.Println("Error force-killing server " + process.Name + ": " + err.Error())
			}
			select {
			case <-exitCh:
			case <-time.After(stopForceWait):
			}
		}
	}
	// Let MonitorProcess reconcile the exit (state transition, crash bookkeeping
	// and possible registry removal) before returning to the caller.
	select {
	case <-doneCh:
	case <-time.After(stopForceWait + 5*time.Second):
	}
}

// RequestDelete marks the application as removed from configuration and stops
// it. When the process is down (or after the stop sequence), the registry entry
// is deleted and all console connections receive a close notification. It is
// safe to call from a goroutine.
func (process *Process) RequestDelete() {
	process.lifeMu.Lock()
	process.deleteReq = true
	process.ToDelete.Store(true)
	live := process.lc == lcLive || process.lc == lcStopping
	process.lifeMu.Unlock()
	if live {
		// The exit reconciliation in MonitorProcess performs the removal.
		process.StopProcess()
	} else {
		process.completeRemoval()
	}
}

// ApplyServerConfig atomically swaps the configuration used for this app. It
// reports which run-affecting fields changed so the caller can decide whether
// a restart is required for the new directory/command to take effect.
func (process *Process) ApplyServerConfig(cfg ServerConfig) (runChanged bool, enabledChanged bool) {
	process.ServerConfigMutex.Lock()
	old := process.ServerConfig
	process.ServerConfig = cfg
	process.ServerConfigMutex.Unlock()
	runChanged = old.Directory != cfg.Directory || old.Command != cfg.Command
	enabledChanged = old.Enabled != cfg.Enabled
	return
}

// ReconcileConfig applies a configuration snapshot coming from a successful
// config save: it clears a pending deletion if the name was re-added and
// restarts/starts/stops the app so the new directory/command/enabled state
// takes effect. All actions are serialised by the lifecycle mutex.
func (process *Process) ReconcileConfig(cfg ServerConfig) {
	process.lifeMu.Lock()
	wasDeleting := process.deleteReq
	process.deleteReq = false
	process.ToDelete.Store(false)
	live := process.lc == lcLive || process.lc == lcStopping
	process.lifeMu.Unlock()

	runChanged, enabledChanged := process.ApplyServerConfig(cfg)
	switch {
	case wasDeleting:
		// A removal from an earlier save is still being torn down while a newer
		// save re-adds the same name. Ensure the app runs under the new config.
		if cfg.Enabled {
			go func() { _ = process.StartProcess(process.conn) }()
		}
	case runChanged && cfg.Enabled && live:
		// The running generation still has the old working directory/command;
		// restart it so the new configuration takes effect atomically for this
		// application.
		go process.RestartWithConfig()
	case (runChanged || (enabledChanged && cfg.Enabled)) && cfg.Enabled && !live:
		go func() { _ = process.StartProcess(process.conn) }()
	case enabledChanged && !cfg.Enabled && live:
		go process.StopProcess()
	}
}

// RestartWithConfig performs a stop followed by a start using the current
// ServerConfig. The two operations are individually serialised; no two
// generations ever overlap.
func (process *Process) RestartWithConfig() {
	process.StopProcess()
	_ = process.StartProcess(process.conn)
}

// completeRemoval deletes the process from the connector registry, closes all
// console subscriptions (with a final notice) and releases the console pipe so
// the pump goroutine exits.
func (process *Process) completeRemoval() {
	process.lifeMu.Lock()
	conn := process.conn
	name := process.Name
	process.lifeMu.Unlock()
	if conn != nil {
		if exposed, ok := conn.Processes.Load(name); ok && exposed != nil &&
			exposed.Process == process {
			conn.Processes.Delete(name)
		}
	}
	process.getHub().PublishLine("[Octyne] Server " + name + " was removed from the configuration.")
	process.getHub().CloseAll("server removed")
	if process.Input != nil {
		_ = process.Input.Close()
	}
}

// SendCommand sends an input line to the process's stdin.
func (process *Process) SendCommand(command string) {
	process.CommandMutex.RLock()
	defer process.CommandMutex.RUnlock()
	if process.Stdin != nil {
		_, _ = fmt.Fprintln(process.Stdin, command)
	}
}

// SendConsoleOutput injects a line into the console stream. It is delivered
// through the hub like process output and never blocks on subscribers.
func (process *Process) SendConsoleOutput(command string) {
	process.getHub().PublishLine(command)
}

// MonitorProcess is the exported compatibility entry point for supervising
// the process's current generation. The internal spawn path uses
// runGeneration with explicitly captured per-generation values to avoid
// races; callers going through StartProcess/CreateProcess already have a
// supervisor running, so this method is primarily preserved for API
// compatibility and direct (single-use) supervision.
func (process *Process) MonitorProcess(connector *Connector) error {
	if connector != nil {
		process.lifeMu.Lock()
		if process.conn == nil {
			process.conn = connector
		}
		gen, command, exitCh, doneCh := process.gen, process.Command, process.exitCh, process.doneCh
		process.lifeMu.Unlock()
		return process.runGeneration(gen, command, exitCh, doneCh)
	}
	process.lifeMu.Lock()
	gen, command, exitCh, doneCh := process.gen, process.Command, process.exitCh, process.doneCh
	process.lifeMu.Unlock()
	return process.runGeneration(gen, command, exitCh, doneCh)
}

// runGeneration waits exactly once for the given generation's command and
// reconciles its exit. All per-generation values are immutable arguments, so
// concurrent generations can never share a Wait target. Channels are closed
// exactly once even if Wait or reconciliation panics.
func (process *Process) runGeneration(gen uint64, command *exec.Cmd, exitCh, doneCh chan struct{}) (err error) {
	defer func() {
		if e := recover(); e != nil {
			log.Println("Recovered from panic in monitor for "+process.Name+" (gen "+
				strconv.FormatUint(gen, 10)+"):", e)
		}
	}()
	var closeExit, closeDone sync.Once
	defer closeDone.Do(func() {
		if doneCh != nil {
			close(doneCh)
		}
	})
	defer closeExit.Do(func() {
		if exitCh != nil {
			close(exitCh)
		}
	})

	if command == nil || command.Process == nil || exitCh == nil || doneCh == nil {
		return nil
	}

	// Wait for the command to finish execution. This is the single Wait call
	// for this generation.
	err = command.Wait()
	closeExit.Do(func() { close(exitCh) })

	needRemoval := process.handleGenerationExit(gen, err)
	if needRemoval {
		process.completeRemoval()
	}
	closeDone.Do(func() { close(doneCh) })
	return err
}

// handleGenerationExit applies the state-machine decision for a generation
// exit. It returns true when the process entry should be removed from the
// registry (configuration deletion).
func (process *Process) handleGenerationExit(gen uint64, waitErr error) bool {
	process.lifeMu.Lock()
	defer process.lifeMu.Unlock()

	if gen != process.gen {
		// Stale generation (a successor already took over); nothing to do.
		return false
	}
	intentional := process.intentional[gen]
	deleteRequested := process.deleteReq
	hub := process.hub

	if intentional {
		// Requested stop/kill/delete/config-restart: converge to offline and
		// reset the consecutive crash budget.
		process.lc = lcIdle
		process.Online.Store(0)
		process.Uptime.Store(0)
		process.crashStreak = 0
		process.Crashes.Store(0)
		delete(process.intentional, gen)
		infoPrintln("Server " + process.Name + " has stopped.")
		if hub != nil {
			hub.PublishLine("[Octyne] Server " + process.Name + " has stopped.")
		}
		return deleteRequested
	}

	// Unexpected exit: classify as a crash and maintain the consecutive count.
	process.lc = lcIdle
	process.Online.Store(2)
	process.Uptime.Store(0)
	process.crashStreak++
	process.Crashes.Store(int32(process.crashStreak))
	exitCode := -1
	if process.Command != nil && process.Command.ProcessState != nil {
		exitCode = process.Command.ProcessState.ExitCode()
	}
	infoPrintln("Server " + process.Name + " has crashed (exit code " +
		strconv.Itoa(exitCode) + ", consecutive crashes: " +
		strconv.Itoa(process.crashStreak) + ")!")
	if hub != nil {
		hub.PublishLine("[Octyne] Server " + process.Name + " has crashed (exit code " +
			strconv.Itoa(exitCode) + ")!")
	}

	if deleteRequested {
		// Removal was requested while the app was running; its crash is the
		// final exit, so complete the removal instead of restarting.
		return true
	}

	if process.crashStreak <= maxAutoRestarts {
		restartNumber := process.crashStreak
		if hub != nil {
			hub.PublishLine("[Octyne] Restarting server " + process.Name +
				" automatically (restart " + strconv.Itoa(restartNumber) +
				" of " + strconv.Itoa(maxAutoRestarts) + ").")
		}
		// Spawn the next generation inline. spawnLocked increments gen and
		// launches a fresh MonitorProcess; the crash streak is preserved.
		if err := process.spawnLocked(false); err != nil {
			log.Println("Automatic restart of " + process.Name + " failed: " + err.Error())
			process.Online.Store(2)
		}
		return false
	}

	// Budget exhausted: stay offline (crashed status) and preserve the crash
	// count for inspection. No further automatic restart is attempted.
	if hub != nil {
		hub.PublishLine("[Octyne] Server " + process.Name +
			" has crashed " + strconv.Itoa(process.crashStreak) +
			" times consecutively; the automatic restart limit (" +
			strconv.Itoa(maxAutoRestarts) + ") is reached. Staying offline; " +
			"the crash count is preserved.")
	}
	log.Println("Server " + process.Name + " exceeded the maximum consecutive " +
		"crash restarts; staying offline with crash count " +
		strconv.Itoa(process.crashStreak) + ".")
	return false
}

// StopAll gracefully stops every managed process concurrently and waits up to
// the stop grace period for all of them. Used during Octyne shutdown.
func (connector *Connector) StopAll() {
	connector.Processes.Range(func(_ string, ep *ExposedProcess) bool {
		go ep.StopProcess()
		return true
	})
	// Give the concurrent stop sequences time to finish; each already bounds
	// itself with the 10s grace + force kill.
	deadline := time.NewTimer(stopGracePeriod + stopForceWait + 2*time.Second)
	defer deadline.Stop()
	// Wait until no process is in a live/stopping state or the deadline lapses.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		allDown := true
		connector.Processes.Range(func(_ string, ep *ExposedProcess) bool {
			ep.lifeMu.Lock()
			state := ep.lc
			ep.lifeMu.Unlock()
			if state != lcIdle {
				allDown = false
			}
			return true
		})
		if allDown {
			return
		}
		select {
		case <-deadline.C:
			return
		case <-ticker.C:
		}
	}
}
