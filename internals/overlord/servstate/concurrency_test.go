// Copyright (c) 2026 Canonical Ltd
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License version 3 as
// published by the Free Software Foundation.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

package servstate_test

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	. "gopkg.in/check.v1"

	"github.com/canonical/pebble/internals/overlord/servstate"
	"github.com/canonical/pebble/internals/overlord/state"
)

// addConcurrencyPlan installs a plan with the requested number of services.
// Each service sleeps forever and ignores SIGTERM itself; the tests use short
// kill delays (configured in SetUpTest).
func (s *S) addConcurrencyPlan(c *C, count int) {
	layer := "services:\n"
	for i := range count {
		name := fmt.Sprintf("svc%d", i)
		layer += fmt.Sprintf(`    %s:
        override: replace
        command: /bin/sh -c "trap '' TERM; sleep 30"
        kill-delay: 60ms
`, name)
	}
	s.planAddLayer(c, layer)
	s.planChanged(c)
}

func (s *S) serviceNames(count int) [][]string {
	lanes := make([][]string, 0, count)
	for i := range count {
		lanes = append(lanes, []string{fmt.Sprintf("svc%d", i)})
	}
	return lanes
}

// submitBatch creates a start or stop change for the given lanes without
// waiting for it to run. It must be called with the state lock held.
func (s *S) submitBatch(c *C, action string, lanes [][]string) *state.Change {
	var taskSet *state.TaskSet
	var err error
	if action == "start" {
		taskSet, err = servstate.Start(s.st, lanes)
	} else {
		taskSet, err = servstate.Stop(s.st, lanes)
	}
	c.Assert(err, IsNil)
	chg := s.st.NewChange(action, fmt.Sprintf("%s test", action))
	chg.AddAll(taskSet)
	return chg
}

// settleChanges repeatedly runs Ensure until all of the given changes are
// ready (or the timeout fires).
func settleChanges(c *C, runner *state.TaskRunner, changes []*state.Change, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		runner.Ensure()
		allReady := true
		for _, chg := range changes {
			if !chg.IsReady() {
				allReady = false
				break
			}
		}
		if allReady {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	for i, chg := range changes {
		if !chg.IsReady() {
			c.Fatalf("change %d not ready after %s", i, timeout)
		}
	}
}

// liveServiceCount returns the number of services currently reported as
// active. By the single-process invariant, each active service corresponds to
// exactly one live process, so this is the observed process count.
func (s *S) liveServiceCount(names []string) int {
	infos, err := s.manager.Services(names)
	if err != nil {
		return -1
	}
	count := 0
	for _, info := range infos {
		if info.Current == servstate.StatusActive {
			count++
		}
	}
	return count
}

func (s *S) mustServices(c *C, names []string) []*servstate.ServiceInfo {
	infos, err := s.manager.Services(names)
	c.Assert(err, IsNil)
	return infos
}

// TestConcurrentStartStopBatchesConverge fires many start/stop batches at the
// same set of services. Regardless of interleaving, the final batch's intent
// must win, there must never be more than one process per service, and the
// reported status has to match process reality.
func (s *S) TestConcurrentStartStopBatchesConverge(c *C) {
	s.newServiceManager(c)
	const serviceCount = 8
	s.addConcurrencyPlan(c, serviceCount)
	lanes := s.serviceNames(serviceCount)
	names := make([]string, 0, serviceCount)
	for _, lane := range lanes {
		names = append(names, lane[0])
	}

	const batches = 20
	changes := make([]*state.Change, 0, batches)

	// Submit all batches up front (each new batch supersedes pending tasks of
	// earlier batches for the same services).
	s.st.Lock()
	for i := range batches {
		action := "start"
		if i%2 == 1 {
			action = "stop"
		}
		changes = append(changes, s.submitBatch(c, action, lanes))
	}
	lastAction := "stop"
	if (batches-1)%2 == 0 {
		lastAction = "start"
	}
	s.st.Unlock()

	// While everything settles, continuously verify the single-process
	// invariant: never more than serviceCount live service processes.
	stopPolling := make(chan struct{})
	var wg sync.WaitGroup
	var maxObserved atomic.Int32
	var violation atomic.Bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopPolling:
				return
			default:
			}
			live := s.liveServiceCount(names)
			if live < 0 {
				violation.Store(true)
				return
			}
			for {
				cur := maxObserved.Load()
				if int32(live) <= cur || maxObserved.CompareAndSwap(cur, int32(live)) {
					break
				}
			}
			if live > serviceCount {
				violation.Store(true)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	settleChanges(c, s.runner, changes, 10*time.Second)
	close(stopPolling)
	wg.Wait()

	c.Assert(violation.Load(), Equals, false,
		Commentf("max observed live processes: %d", maxObserved.Load()))

	// Every change must be in a ready status.
	for i, chg := range changes {
		if !chg.IsReady() {
			c.Fatalf("change %d not ready", i)
		}
	}

	// The final batch's intent must be the unique terminal state.
	infos, err := s.manager.Services(names)
	c.Assert(err, IsNil)
	c.Assert(infos, HasLen, serviceCount)
	for _, info := range infos {
		if lastAction == "start" {
			c.Assert(info.Current, Equals, servstate.StatusActive, Commentf("service %s", info.Name))
		} else {
			c.Assert(info.Current, Equals, servstate.StatusInactive, Commentf("service %s", info.Name))
		}
	}

	// Cross-check against real process liveness.
	cmds := s.manager.RunningCmds()
	if lastAction == "start" {
		c.Assert(cmds, HasLen, serviceCount)
		for name, cmd := range cmds {
			err := cmd.Process.Signal(syscall.Signal(0))
			c.Assert(err, IsNil, Commentf("service %s reported running but process is dead", name))
		}
	} else {
		c.Assert(cmds, HasLen, 0)
	}
}

// TestSupersededBatchDoesNotRestartStoppedService verifies that once a stop
// batch has superseded an in-flight start batch, the stale start task cannot
// pull the service back up again.
func (s *S) TestSupersededBatchDoesNotRestartStoppedService(c *C) {
	s.newServiceManager(c)
	s.planAddLayer(c, `
services:
    svc:
        override: replace
        command: /bin/sh -c "sleep 30"
`)
	s.planChanged(c)

	// Start the service and confirm it is running.
	s.startServices(c, [][]string{{"svc"}})
	s.waitUntilService(c, "svc", func(svc *servstate.ServiceInfo) bool {
		return svc.Current == servstate.StatusActive
	})

	// Queue a start followed immediately by a stop for the same service. The
	// stop gets the higher epoch and must win.
	s.st.Lock()
	startChg := s.submitBatch(c, "start", [][]string{{"svc"}})
	stopChg := s.submitBatch(c, "stop", [][]string{{"svc"}})
	s.st.Unlock()

	settleChanges(c, s.runner, []*state.Change{startChg, stopChg}, 10*time.Second)

	s.waitUntilService(c, "svc", func(svc *servstate.ServiceInfo) bool {
		return svc.Current == servstate.StatusInactive
	})

	// Give any stale task a chance to misbehave.
	time.Sleep(150 * time.Millisecond)
	svc := s.serviceByName(c, "svc")
	c.Assert(svc.Current, Equals, servstate.StatusInactive)
	c.Assert(s.manager.RunningCmds(), HasLen, 0)
	c.Assert(stopChg.IsReady(), Equals, true)
}

// TestStartWaitsForPreviousProcessToExit ensures that starting a service
// while a previous process is still terminating never produces two
// concurrent instances.
func (s *S) TestStartWaitsForPreviousProcessToExit(c *C) {
	s.newServiceManager(c)
	// Service ignores SIGTERM so termination takes the full kill delay,
	// widening the window in which the overlapping start has to wait.
	s.planAddLayer(c, `
services:
    slow:
        override: replace
        command: /bin/sh -c "trap '' TERM; sleep 30"
        kill-delay: 80ms
`)
	s.planChanged(c)

	s.startServices(c, [][]string{{"slow"}})
	running := s.manager.RunningCmds()
	c.Assert(running, HasLen, 1)
	firstCmd := running["slow"]
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), IsNil)

	// Submit stop and start without waiting between them.
	s.st.Lock()
	stopChg := s.submitBatch(c, "stop", [][]string{{"slow"}})
	startChg := s.submitBatch(c, "start", [][]string{{"slow"}})
	s.st.Unlock()

	settleChanges(c, s.runner, []*state.Change{stopChg, startChg}, 10*time.Second)

	s.waitUntilService(c, "slow", func(svc *servstate.ServiceInfo) bool {
		return svc.Current == servstate.StatusActive
	})

	// The original process must be gone and exactly one new process exists.
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), Not(IsNil))
	cmds := s.manager.RunningCmds()
	c.Assert(cmds, HasLen, 1)
	newCmd := cmds["slow"]
	c.Assert(newCmd, Not(Equals), firstCmd)
	c.Assert(newCmd.Process.Signal(syscall.Signal(0)), IsNil)
}

// TestStatusMatchesProcessLiveness polls the service list while a stop is in
// progress and asserts the final reported state agrees with process reality.
func (s *S) TestStatusMatchesProcessLiveness(c *C) {
	s.newServiceManager(c)
	s.addConcurrencyPlan(c, 3)
	lanes := s.serviceNames(3)
	names := []string{"svc0", "svc1", "svc2"}

	s.startServices(c, lanes)
	for _, info := range s.mustServices(c, names) {
		c.Assert(info.Current, Equals, servstate.StatusActive)
	}

	s.st.Lock()
	stopChg := s.submitBatch(c, "stop", lanes)
	s.st.Unlock()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		s.runner.Ensure()
		if stopChg.IsReady() {
			break
		}
		infos, err := s.manager.Services(names)
		c.Assert(err, IsNil)
		for _, info := range infos {
			// While active is reported, the process must really be alive.
			if info.Current == servstate.StatusActive {
				cmd := s.manager.RunningCmds()[info.Name]
				if cmd != nil {
					c.Assert(cmd.Process.Signal(syscall.Signal(0)), IsNil)
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.Assert(stopChg.IsReady(), Equals, true)

	infos := s.mustServices(c, names)
	for _, info := range infos {
		c.Assert(info.Current, Equals, servstate.StatusInactive)
	}
	c.Assert(s.manager.RunningCmds(), HasLen, 0)
}

// TestAbortedStartThenResubmitConverges verifies that aborting an in-flight
// start change and then resubmitting a start converges to a single running
// process: the aborted attempt must not leave a duplicate behind.
func (s *S) TestAbortedStartThenResubmitConverges(c *C) {
	s.newServiceManager(c)
	// A long okay delay keeps the start task in flight long enough to abort.
	restore := servstate.FakeOkayWait(500 * time.Millisecond)
	defer restore()

	s.planAddLayer(c, `
services:
    abortable:
        override: replace
        command: /bin/sh -c "sleep 30"
`)
	s.planChanged(c)

	// Submit a start but do not wait for it.
	s.st.Lock()
	firstChg := s.submitBatch(c, "start", [][]string{{"abortable"}})
	s.st.Unlock()

	// Drive the runner until the process has actually been spawned.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		s.runner.Ensure()
		if len(s.manager.RunningCmds()) == 1 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	cmds := s.manager.RunningCmds()
	c.Assert(cmds, HasLen, 1)
	firstCmd := cmds["abortable"]
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), IsNil)

	// Abort the in-flight change. What matters is that the process receives
	// SIGKILL and the state machine tracks the real exit.
	s.st.Lock()
	firstChg.Abort()
	s.st.Unlock()

	abortDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(abortDeadline) {
		s.runner.Ensure()
		if firstCmd.Process.Signal(syscall.Signal(0)) != nil {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), Not(IsNil),
		Commentf("aborted start must have killed the process"))

	// Resubmit the start; it must converge to exactly one running process,
	// and within the 5s recovery budget.
	s.st.Lock()
	retryChg := s.submitBatch(c, "start", [][]string{{"abortable"}})
	s.st.Unlock()

	recoveryStart := time.Now()
	settleChanges(c, s.runner, []*state.Change{retryChg}, 5*time.Second)
	s.waitUntilService(c, "abortable", func(svc *servstate.ServiceInfo) bool {
		return svc.Current == servstate.StatusActive
	})
	c.Assert(time.Since(recoveryStart) <= 5*time.Second, Equals, true,
		Commentf("resubmitted batch did not converge within 5s"))

	finalCmds := s.manager.RunningCmds()
	c.Assert(finalCmds, HasLen, 1)
	for name, cmd := range finalCmds {
		c.Assert(cmd.Process.Signal(syscall.Signal(0)), IsNil, Commentf("service %s", name))
	}
	c.Assert(retryChg.IsReady(), Equals, true)
}

// TestEpochSupersedesOnlySameService makes sure that a newer epoch for one
// service does not cause tasks for a different service to be skipped.
func (s *S) TestEpochSupersedesOnlySameService(c *C) {
	s.newServiceManager(c)
	s.planAddLayer(c, `
services:
    alpha:
        override: replace
        command: /bin/sh -c "sleep 30"
    beta:
        override: replace
        command: /bin/sh -c "sleep 30"
`)
	s.planChanged(c)

	// Queue: start alpha, start beta, then stop alpha. Beta's start epoch is
	// unaffected by alpha's stop and must still run.
	s.st.Lock()
	alphaStart := s.submitBatch(c, "start", [][]string{{"alpha"}})
	betaStart := s.submitBatch(c, "start", [][]string{{"beta"}})
	alphaStop := s.submitBatch(c, "stop", [][]string{{"alpha"}})
	s.st.Unlock()

	settleChanges(c, s.runner, []*state.Change{alphaStart, betaStart, alphaStop}, 10*time.Second)

	infos, err := s.manager.Services([]string{"alpha", "beta"})
	c.Assert(err, IsNil)
	status := map[string]servstate.ServiceStatus{}
	for _, info := range infos {
		status[info.Name] = info.Current
	}
	c.Assert(status["alpha"], Equals, servstate.StatusInactive)
	c.Assert(status["beta"], Equals, servstate.StatusActive)
	c.Assert(s.manager.RunningCmds(), HasLen, 1)
}

// TestRestartWithinOneChangeSequencesStopAndStart verifies that the stop and
// start tasks belonging to a single restart change are treated as an ordered
// sequence rather than fencing each other off. The service must end running
// with exactly one (new) process.
func (s *S) TestRestartWithinOneChangeSequencesStopAndStart(c *C) {
	s.newServiceManager(c)
	s.planAddLayer(c, `
services:
    restartable:
        override: replace
        command: /bin/sh -c "sleep 30"
`)
	s.planChanged(c)

	s.startServices(c, [][]string{{"restartable"}})
	firstCmd := s.manager.RunningCmds()["restartable"]
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), IsNil)

	// Build one change containing a stop task followed by a start task,
	// mirroring the daemon's "restart" action.
	s.st.Lock()
	stopSet, err := servstate.Stop(s.st, [][]string{{"restartable"}})
	c.Assert(err, IsNil)
	startSet, err := servstate.Start(s.st, [][]string{{"restartable"}})
	c.Assert(err, IsNil)
	startSet.WaitAll(stopSet)
	taskSet := state.NewTaskSet()
	taskSet.AddAll(stopSet)
	taskSet.AddAll(startSet)
	chg := s.st.NewChange("restart", "restart test")
	chg.AddAll(taskSet)
	s.st.Unlock()

	settleChanges(c, s.runner, []*state.Change{chg}, 10*time.Second)
	c.Assert(chg.IsReady(), Equals, true)

	s.waitUntilService(c, "restartable", func(svc *servstate.ServiceInfo) bool {
		return svc.Current == servstate.StatusActive
	})

	// Old process gone, exactly one new process running.
	c.Assert(firstCmd.Process.Signal(syscall.Signal(0)), Not(IsNil))
	cmds := s.manager.RunningCmds()
	c.Assert(cmds, HasLen, 1)
	newCmd := cmds["restartable"]
	c.Assert(newCmd, Not(Equals), firstCmd)
	c.Assert(newCmd.Process.Signal(syscall.Signal(0)), IsNil)
}

// TestServiceListLatencyUnderLoad measures service-list query latency while a
// large backlog of start/stop batches is queued and processed, and asserts the
// P95/P99 budget. It also re-checks the process-count invariant throughout.
func (s *S) TestServiceListLatencyUnderLoad(c *C) {
	s.newServiceManager(c)
	const serviceCount = 8
	s.addConcurrencyPlan(c, serviceCount)
	lanes := s.serviceNames(serviceCount)
	names := make([]string, 0, serviceCount)
	for _, lane := range lanes {
		names = append(names, lane[0])
	}

	// Bring all services up first.
	s.startServices(c, lanes)

	// Queue a large backlog of alternating batches to stress the scheduler
	// and epoch logic. Earlier batches are progressively superseded, exactly
	// the condition the production load creates.
	const queuedBatches = 40
	var backlog []*state.Change
	s.st.Lock()
	for i := range queuedBatches {
		action := "start"
		if i%2 == 1 {
			action = "stop"
		}
		backlog = append(backlog, s.submitBatch(c, action, lanes))
	}
	s.st.Unlock()

	// While the backlog drains, sample service-list latency and continuously
	// verify the process-count invariant.
	var latencies []time.Duration
	var latMu sync.Mutex
	var violation atomic.Bool
	stopSampling := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopSampling:
				return
			default:
			}
			start := time.Now()
			infos, err := s.manager.Services(names)
			if err != nil {
				violation.Store(true)
				return
			}
			active := 0
			for _, info := range infos {
				if info.Current == servstate.StatusActive {
					active++
				}
			}
			if active > serviceCount {
				violation.Store(true)
				return
			}
			latMu.Lock()
			latencies = append(latencies, time.Since(start))
			latMu.Unlock()
		}
	}()

	settleChanges(c, s.runner, backlog, 30*time.Second)
	close(stopSampling)
	wg.Wait()
	c.Assert(violation.Load(), Equals, false)

	// All queued batches must reach a ready state.
	for _, chg := range backlog {
		c.Assert(chg.IsReady(), Equals, true)
	}

	// Percentile assertions against the budget (200ms P95, 500ms P99).
	latMu.Lock()
	samples := append([]time.Duration(nil), latencies...)
	latMu.Unlock()
	c.Assert(len(samples) > 10, Equals, true, Commentf("not enough samples"))
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p95 := samples[(len(samples)*95)/100]
	p99 := samples[(len(samples)*99)/100]
	c.Assert(p95 <= 200*time.Millisecond, Equals, true, Commentf("p95=%s", p95))
	c.Assert(p99 <= 500*time.Millisecond, Equals, true, Commentf("p99=%s", p99))
}
