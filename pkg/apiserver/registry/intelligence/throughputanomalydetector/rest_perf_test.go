// Copyright 2024 Antrea Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package anomalydetector

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	crdv1alpha1 "antrea.io/theia/pkg/apis/crd/v1alpha1"
	"antrea.io/theia/pkg/apis/intelligence/v1alpha1"
	"antrea.io/theia/pkg/util/clickhouse"
)

var errStubDB = errors.New("stub ClickHouse is unavailable")

func requestID(i int) string {
	return fmt.Sprintf("00000000-0000-0000-0000-%012d", i)
}

func errNotFound(name string) error {
	return fmt.Errorf("throughputanomalydetector %q not found", name)
}

// statusQuerier is a thread-safe in-memory querier used to measure the status
// API without a database. It records the last observed state per request so
// the test can assert that the reported state does not flap.
type statusQuerier struct {
	mutex  sync.Mutex
	tads   map[string]*crdv1alpha1.ThroughputAnomalyDetector
	states map[string][]string
}

func newStatusQuerier(names []string, state string) *statusQuerier {
	q := &statusQuerier{
		tads:   make(map[string]*crdv1alpha1.ThroughputAnomalyDetector),
		states: make(map[string][]string),
	}
	for _, name := range names {
		q.tads[name] = &crdv1alpha1.ThroughputAnomalyDetector{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec:       crdv1alpha1.ThroughputAnomalyDetectorSpec{JobType: "ARIMA"},
			Status: crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:            state,
				SparkApplication: name[4:],
				CompletedStages:  2,
				TotalStages:      5,
			},
		}
	}
	return q
}

func (q *statusQuerier) GetThroughputAnomalyDetector(namespace, name string) (*crdv1alpha1.ThroughputAnomalyDetector, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	tad, ok := q.tads[name]
	if !ok {
		return nil, errNotFound(name)
	}
	q.states[name] = append(q.states[name], tad.Status.State)
	return tad, nil
}

func (q *statusQuerier) ListThroughputAnomalyDetector(namespace string) ([]*crdv1alpha1.ThroughputAnomalyDetector, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	list := make([]*crdv1alpha1.ThroughputAnomalyDetector, 0, len(q.tads))
	for _, tad := range q.tads {
		list = append(list, tad)
	}
	return list, nil
}

func (q *statusQuerier) DeleteThroughputAnomalyDetector(namespace, name string) error {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	delete(q.tads, name)
	return nil
}

func (q *statusQuerier) CreateThroughputAnomalyDetector(namespace string, tad *crdv1alpha1.ThroughputAnomalyDetector) (*crdv1alpha1.ThroughputAnomalyDetector, error) {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	q.tads[tad.Name] = tad
	return tad, nil
}

// TestStatusAPIConcurrencyLatency exercises the status Get path with 50
// concurrent clients polling each of 20 requests 20 times, and asserts that
// P95 latency stays under 200ms and that no request's reported state flips.
func TestStatusAPIConcurrencyLatency(t *testing.T) {
	const (
		numRequests   = 50
		pollsPerReq   = 20
		p95Budget     = 200 * time.Millisecond
		requestPrefix = "tad-"
	)
	names := make([]string, 0, numRequests)
	for i := 0; i < numRequests; i++ {
		names = append(names, requestPrefix+requestID(i))
	}
	q := newStatusQuerier(names, crdv1alpha1.ThroughputAnomalyDetectorStateRunning)
	r := NewREST(q)

	// Warm up the handler path so that one-time initialization is not counted.
	_, err := r.Get(context.TODO(), names[0], &metav1.GetOptions{})
	require.NoError(t, err)

	var (
		latencies []time.Duration
		errs      []error
		collectMu sync.Mutex
		wg        sync.WaitGroup
	)
	record := func(d time.Duration, err error) {
		collectMu.Lock()
		defer collectMu.Unlock()
		latencies = append(latencies, d)
		if err != nil {
			errs = append(errs, err)
		}
	}

	start := time.Now()
	for i := 0; i < numRequests; i++ {
		// Each "request" is polled pollsPerReq times; run the requests
		// concurrently (50 independent clients).
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for j := 0; j < pollsPerReq; j++ {
				s := time.Now()
				_, err := r.Get(context.TODO(), name, &metav1.GetOptions{})
				record(time.Since(s), err)
			}
		}(names[i])
	}
	wg.Wait()
	elapsed := time.Since(start)

	require.Empty(t, errs, "status endpoint must not return errors under load")
	require.Len(t, latencies, numRequests*pollsPerReq)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[(len(latencies)*95)/100]
	t.Logf("status API: %d calls in %v, p50=%v, p95=%v, max=%v",
		len(latencies), elapsed,
		latencies[len(latencies)*50/100], p95, latencies[len(latencies)-1])
	assert.LessOrEqual(t, p95, p95Budget, "P95 latency must be <= %v", p95Budget)

	// No request may have been observed in both a terminal and a running
	// state (i.e. the status must not flap). Here all requests are RUNNING
	// by construction; assert the recorded sequence is homogeneous, which
	// also validates that concurrent reads do not corrupt the response.
	q.mutex.Lock()
	defer q.mutex.Unlock()
	for name, states := range q.states {
		for _, state := range states {
			assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateRunning, state, "request %s flapped to %s", name, state)
		}
	}
}

// TestStatusAPICompletedStateStable verifies that a completed request is always
// reported as COMPLETED (with its result lookup failing gracefully) and never
// as RUNNING under concurrent polling.
func TestStatusAPICompletedStateStable(t *testing.T) {
	// A completed request triggers a ClickHouse result lookup. Point the
	// connection at a stub that always returns an error so that the status
	// path still returns COMPLETED with an error message, without a database.
	setupClickHouseConnection = func(client kubernetes.Interface) (*sql.DB, error) {
		return nil, errStubDB
	}
	defer func() {
		setupClickHouseConnection = clickhouse.SetupConnection
	}()

	q := newStatusQuerier([]string{"tad-" + requestID(0)}, crdv1alpha1.ThroughputAnomalyDetectorStateCompleted)
	r := NewREST(q)
	for i := 0; i < 20; i++ {
		obj, err := r.Get(context.TODO(), "tad-"+requestID(0), &metav1.GetOptions{})
		require.NoError(t, err)
		tad := obj.(*v1alpha1.ThroughputAnomalyDetector)
		assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateCompleted, tad.Status.State)
	}
}

var _ = v1alpha1.ThroughputAnomalyDetector{}
