package api

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/srl-labs/clab-api-server/internal/clab"
	"github.com/srl-labs/clab-api-server/internal/models"
)

const (
	// labOperationWaitBudget bounds how long a write request waits for the lab's
	// current lifecycle operation before it receives its conflict response. The
	// wait is short so a rejected request answers well inside its response budget,
	// and a request that wins the wait starts without a noticeable delay.
	labOperationWaitBudget = 120 * time.Millisecond
	// labOperationReleaseGrace is how long a disconnected or timed out operation
	// may keep its lab after its request context ended before the lab is freed
	// regardless, so the next request enters within two seconds.
	labOperationReleaseGrace = time.Second
)

// labOperationRegistry tracks the one lifecycle operation a lab may run at a
// time. Waiters are woken through a per-lab channel, so a release reaches them
// without polling, and a stale release can never free a newer operation.
type labOperationRegistry struct {
	mu sync.Mutex
	// active maps a lab to the operation that currently owns it.
	active map[string]string
	// waiters holds one channel per active lab, closed when the lab is released.
	waiters map[string]chan struct{}
}

var labOperations = &labOperationRegistry{
	active:  make(map[string]string),
	waiters: make(map[string]chan struct{}),
}

// begin acquires the lab's write operation without waiting. It reports the
// operation that still holds the lab when the lab is busy.
func (r *labOperationRegistry) begin(labName, operation string) (func(), string, bool) {
	return r.beginWithin(labName, operation, 0)
}

// beginWithin acquires the lab's write operation, waiting at most `wait` for the
// current holder to finish. It returns the release function, the operation that
// still holds the lab (on conflict), and whether the lab was acquired. The
// release function is idempotent.
func (r *labOperationRegistry) beginWithin(labName, operation string, wait time.Duration) (func(), string, bool) {
	key := strings.TrimSpace(labName)
	if key == "" {
		return func() {}, "", true
	}

	op := strings.TrimSpace(operation)
	if op == "" {
		op = "unknown"
	}

	deadline := time.Now().Add(wait)
	for {
		r.mu.Lock()
		if r.active == nil {
			r.active = make(map[string]string)
		}
		if r.waiters == nil {
			r.waiters = make(map[string]chan struct{})
		}
		if active, busy := r.active[key]; busy {
			waiter := r.waiters[key]
			r.mu.Unlock()

			remaining := time.Until(deadline)
			if remaining <= 0 || waiter == nil {
				return nil, active, false
			}
			timer := time.NewTimer(remaining)
			select {
			case <-waiter:
				timer.Stop()
			case <-timer.C:
				timer.Stop()
				return nil, active, false
			}
			continue
		}

		waiter := make(chan struct{})
		r.active[key] = op
		r.waiters[key] = waiter
		r.mu.Unlock()

		var once sync.Once
		return func() {
			once.Do(func() { r.release(key, op, waiter) })
		}, "", true
	}
}

// release frees the lab only when it is still held by this acquisition, and
// wakes the waiters afterwards. It never removes another operation's slot, so
// retried and doubly released requests cannot corrupt the registry.
func (r *labOperationRegistry) release(key, op string, waiter chan struct{}) {
	r.mu.Lock()
	if r.active[key] != op || r.waiters[key] != waiter {
		r.mu.Unlock()
		return
	}
	delete(r.active, key)
	delete(r.waiters, key)
	r.mu.Unlock()

	close(waiter)
}

// busyOperation reports the operation holding the lab, if any.
func (r *labOperationRegistry) busyOperation(labName string) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	op, ok := r.active[strings.TrimSpace(labName)]
	return op, ok
}

// activeCount reports how many labs are currently occupied.
func (r *labOperationRegistry) activeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

// beginLabOperationOrConflict acquires the lab for a lifecycle write. A free lab
// is acquired at once; a busy lab is waited for briefly and then answered with
// 409 (code "lab_busy") instead of hanging. The request context is watched, so a
// disconnect or timeout frees the lab within labOperationReleaseGrace even when
// the underlying call is slow to unwind.
func beginLabOperationOrConflict(c *gin.Context, labName, operation string) (func(), bool) {
	release, active, ok := labOperations.beginWithin(labName, operation, labOperationWaitBudget)
	if !ok {
		c.Header("Retry-After", "1")
		c.JSON(http.StatusConflict, models.ErrorResponse{
			Code:  lifecycleCodeBusy,
			Error: fmt.Sprintf("Lab '%s' is busy with %s operation. Retry the request.", labName, active),
		})
		return nil, false
	}

	ctx := context.Background()
	if c.Request != nil {
		ctx = c.Request.Context()
	}

	stop := make(chan struct{})
	var once sync.Once
	releaseOnce := func() {
		once.Do(func() {
			close(stop)
			release()
		})
	}

	go func() {
		select {
		case <-stop:
			return
		case <-ctx.Done():
		}

		grace := time.NewTimer(labOperationReleaseGrace)
		defer grace.Stop()
		select {
		case <-stop:
		case <-grace.C:
			releaseOnce()
		}
	}()

	return releaseOnce, true
}

func ensureLabDestroyed(ctx context.Context, svc *clab.Service, username, labName string) error {
	containers, err := svc.ListContainers(ctx, clab.ListOptions{Username: username, LabName: labName, IncludeInternal: true})
	if err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "no containers found") ||
			strings.Contains(msg, "no containerlab labs found") ||
			strings.Contains(msg, "not found") {
			return nil
		}
		return fmt.Errorf("failed to verify lab '%s' destroy state: %w", labName, err)
	}

	names := make([]string, 0, len(containers))
	for _, container := range containers {
		info := clab.ContainerToClabContainerInfo(container)
		if info.LabName != labName {
			continue
		}
		if info.Name != "" {
			names = append(names, info.Name)
		} else if info.ContainerID != "" {
			names = append(names, info.ContainerID)
		}
	}

	if len(names) > 0 {
		return fmt.Errorf(
			"destroy verification failed for lab '%s': %d container(s) still exist: %s",
			labName,
			len(names),
			strings.Join(names, ", "),
		)
	}

	return nil
}
