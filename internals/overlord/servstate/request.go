package servstate

import (
	"errors"
	"fmt"

	"github.com/canonical/pebble/internals/logger"
	"github.com/canonical/pebble/internals/overlord/state"
)

// serviceEpochKey is the state key under which per-service request epochs are
// persisted. Each time a new start/stop task is created for a service, its
// epoch is incremented. Together with the owning change id, the epoch lets a
// handler decide whether its intent has been superseded by a later batch.
const serviceEpochKey = "service-request-epochs"

// ServiceRequest holds the details required to perform service tasks.
type ServiceRequest struct {
	Name string

	// Epoch is the value of the service's request epoch at the time this
	// request was created. Fencing is change-scoped (see isSuperseded): a
	// request is only skipped when a different, later change has claimed the
	// service, so that stop+start pairs inside the same restart or replan
	// change remain an ordered sequence rather than competing requests.
	Epoch int
}

// readServiceEpochs returns the map of per-service request epochs held in the
// state. A missing key yields an empty map. It must be called with the state
// lock held.
func readServiceEpochs(s *state.State) map[string]int {
	epochs := map[string]int{}
	err := s.Get(serviceEpochKey, &epochs)
	if err != nil && !errors.Is(err, state.ErrNoState) {
		logger.Noticef("cannot read service request epochs: %v", err)
	}
	return epochs
}

// nextServiceEpoch increments and returns the current request epoch of the
// named service. It must be called with the state lock held.
func nextServiceEpoch(s *state.State, name string) int {
	epochs := readServiceEpochs(s)
	epochs[name]++
	s.Set(serviceEpochKey, epochs)
	return epochs[name]
}

// currentServiceEpoch returns the current request epoch of the named service
// (zero if no request has ever been recorded for it). It must be called with
// the state lock held.
func currentServiceEpoch(s *state.State, name string) int {
	return readServiceEpochs(s)[name]
}

// isSuperseded reports whether the intent represented by task has been
// overridden by a later batch for the same service.
//
// A task is superseded only when there is another start/stop task for the
// same service that:
//   - belongs to a different change (so a stop+start pair inside one restart
//     or replan change is treated as a sequence, not a conflict), and
//   - carries a strictly newer epoch.
//
// It must be called with the state lock held.
func isSuperseded(s *state.State, task *state.Task, request *ServiceRequest) bool {
	currentEpoch := currentServiceEpoch(s, request.Name)
	if request.Epoch >= currentEpoch {
		return false
	}
	ownChange := task.Change()
	for _, other := range s.Tasks() {
		if other == task {
			continue
		}
		if other.Kind() != "start" && other.Kind() != "stop" {
			continue
		}
		otherRequest, err := TaskServiceRequest(other)
		if err != nil || otherRequest.Name != request.Name {
			continue
		}
		if otherRequest.Epoch <= request.Epoch {
			continue
		}
		otherChange := other.Change()
		if ownChange != nil && otherChange != nil && otherChange.ID() == ownChange.ID() {
			// Same change: this is the ordered stop->start of a restart or
			// replan, not a competing batch.
			continue
		}
		return true
	}
	return false
}

// Start creates and returns a task set for starting the given services.
func Start(s *state.State, lanes [][]string) (*state.TaskSet, error) {
	var tasks []*state.Task
	for _, services := range lanes {
		lane := s.NewLane()
		for i, name := range services {
			task := s.NewTask("start", fmt.Sprintf("Start service %q", name))
			req := ServiceRequest{
				Name:  name,
				Epoch: nextServiceEpoch(s, name),
			}
			task.Set("service-request", &req)
			task.JoinLane(lane)
			// Wait for the previous task in the same lane.
			if i > 0 {
				task.WaitFor(tasks[len(tasks)-1])
			}
			tasks = append(tasks, task)
		}
	}
	return state.NewTaskSet(tasks...), nil
}

// Stop creates and returns a task set for stopping the given services.
func Stop(s *state.State, lanes [][]string) (*state.TaskSet, error) {
	var tasks []*state.Task
	for _, services := range lanes {
		lane := s.NewLane()
		for i, name := range services {
			task := s.NewTask("stop", fmt.Sprintf("Stop service %q", name))
			req := ServiceRequest{
				Name:  name,
				Epoch: nextServiceEpoch(s, name),
			}
			task.Set("service-request", &req)
			task.JoinLane(lane)
			// Wait for the previous task in the same lane.
			if i > 0 {
				task.WaitFor(tasks[len(tasks)-1])
			}
			tasks = append(tasks, task)
		}
	}
	return state.NewTaskSet(tasks...), nil
}

// StopRunning creates and returns a task set for stopping all running
// services. It returns a nil *TaskSet if there are no services to stop.
func StopRunning(s *state.State, m *ServiceManager) (*state.TaskSet, error) {
	lanes, err := servicesToStop(m)
	if err != nil {
		return nil, err
	}
	if len(lanes) == 0 {
		return nil, nil
	}

	// One change to stop them all.
	s.Lock()
	defer s.Unlock()
	taskSet, err := Stop(s, lanes)
	if err != nil {
		return nil, err
	}
	return taskSet, nil
}
