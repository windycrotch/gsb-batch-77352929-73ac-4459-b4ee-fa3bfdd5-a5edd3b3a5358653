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
	"os"
	"sync"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	apimachineryerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	apimachinerytypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"

	crdv1alpha1 "antrea.io/theia/pkg/apis/crd/v1alpha1"
	"antrea.io/theia/pkg/client/clientset/versioned"
	fakecrd "antrea.io/theia/pkg/client/clientset/versioned/fake"
	crdinformers "antrea.io/theia/pkg/client/informers/externalversions"
	controllerutil "antrea.io/theia/pkg/controller"
	sparkv1 "antrea.io/theia/third_party/sparkoperator/v1beta2"
)

const (
	lifecycleNamespace = "controller-lifecycle-test"
	// tadID is the UUID part of the TAD name used by the lifecycle tests.
	tadID = "1234abcd-1234-abcd-12ab-12345678abcd"
)

// lifecycleSparkClient is a tiny in-memory SparkApplication store which also
// counts create / delete invocations, so tests can assert that a recovered
// request does not create a second Spark job.
type lifecycleSparkClient struct {
	mutex     sync.Mutex
	apps      map[apimachinerytypes.NamespacedName]*sparkv1.SparkApplication
	created   int
	deleted   int
	createErr error
}

func newLifecycleSparkClient() *lifecycleSparkClient {
	return &lifecycleSparkClient{apps: make(map[apimachinerytypes.NamespacedName]*sparkv1.SparkApplication)}
}

func (f *lifecycleSparkClient) create(_ kubernetes.Interface, namespace string, app *sparkv1.SparkApplication) error {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if f.createErr != nil {
		return f.createErr
	}
	f.created++
	f.apps[apimachinerytypes.NamespacedName{Namespace: namespace, Name: app.Name}] = app
	return nil
}

func (f *lifecycleSparkClient) delete(_ kubernetes.Interface, name, namespace string) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.deleted++
	delete(f.apps, apimachinerytypes.NamespacedName{Namespace: namespace, Name: name})
}

func (f *lifecycleSparkClient) get(_ kubernetes.Interface, name, namespace string) (sparkv1.SparkApplication, error) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	app, ok := f.apps[apimachinerytypes.NamespacedName{Namespace: namespace, Name: name}]
	if !ok {
		return sparkv1.SparkApplication{}, notFoundSparkApp(name)
	}
	return *app, nil
}

func (f *lifecycleSparkClient) exists(name, namespace string) bool {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	_, ok := f.apps[apimachinerytypes.NamespacedName{Namespace: namespace, Name: name}]
	return ok
}

func (f *lifecycleSparkClient) setState(name, namespace string, state sparkv1.ApplicationStateType) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	if app, ok := f.apps[apimachinerytypes.NamespacedName{Namespace: namespace, Name: name}]; ok {
		app.Status.AppState.State = state
	}
}

func (f *lifecycleSparkClient) resetCounts() {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.created = 0
	f.deleted = 0
}

// notFoundSparkApp builds a Kubernetes NotFound error for a SparkApplication.
func notFoundSparkApp(name string) error {
	return apimachineryerrors.NewNotFound(
		schema.GroupResource{Group: "sparkoperator.k8s.io", Resource: "sparkapplications"}, name)
}

type lifecycleHarness struct {
	controller     *AnomalyDetectorController
	crdClient      versioned.Interface
	kubeClient     kubernetes.Interface
	factory        crdinformers.SharedInformerFactory
	sparkClient    *lifecycleSparkClient
	clickhouseDB   *sql.DB
	clickhouseMock sqlmock.Sqlmock
	stopCh         chan struct{}
	closeOnce      sync.Once
}

func newLifecycleHarness(t *testing.T) *lifecycleHarness {
	// Keep the Theia namespace aligned with the requests created by the tests;
	// several recovery helpers assume env.GetTheiaNamespace().
	old, hadOld := os.LookupEnv("POD_NAMESPACE")
	require.NoError(t, os.Setenv("POD_NAMESPACE", lifecycleNamespace))
	t.Cleanup(func() {
		if hadOld {
			os.Setenv("POD_NAMESPACE", old)
		} else {
			os.Unsetenv("POD_NAMESPACE")
		}
	})

	kubeClient := fake.NewSimpleClientset()
	clickhouseDB, clickhouseMock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	require.NoError(t, err)
	// ValidateCluster requires a running ClickHouse and spark-operator Pod.
	createPodForLifecycle(kubeClient, "clickhouse-pod", "app", "clickhouse")
	createPodForLifecycle(kubeClient, "spark-operator-pod", "app.kubernetes.io/name", "spark-operator")

	crdClient := fakecrd.NewSimpleClientset()
	factory := crdinformers.NewSharedInformerFactory(crdClient, informerDefaultResync)
	informer := factory.Crd().V1alpha1().ThroughputAnomalyDetectors()
	controller := NewAnomalyDetectorController(crdClient, kubeClient, informer)
	sparkClient := newLifecycleSparkClient()

	CreateSparkApplication = sparkClient.create
	DeleteSparkApplication = sparkClient.delete
	GetSparkApplication = sparkClient.get
	GetSparkMonitoringSvcDNS = func(id, namespace string, sparkPort int) string {
		// Only used by updateProgress, which is not exercised here.
		return ""
	}

	h := &lifecycleHarness{
		controller:     controller,
		crdClient:      crdClient,
		kubeClient:     kubeClient,
		factory:        factory,
		sparkClient:    sparkClient,
		clickhouseDB:   clickhouseDB,
		clickhouseMock: clickhouseMock,
		stopCh:         make(chan struct{}),
	}
	controller.clickhouseConnect = clickhouseDB

	factory.Start(h.stopCh)
	factory.WaitForCacheSync(h.stopCh)
	t.Cleanup(h.close)
	return h
}

func (h *lifecycleHarness) close() {
	h.closeOnce.Do(func() {
		close(h.stopCh)
		h.clickhouseDB.Close()
	})
}

// syncOnce runs a single reconciliation for the named request, bypassing the
// work queue so that tests do not depend on resync timing. Before syncing it
// waits for the informer cache to observe the latest API server version, since
// syncTADetector reads through the lister.
func (h *lifecycleHarness) syncOnce(t *testing.T, name string) {
	t.Helper()
	h.waitForCacheSync(t, name)
	err := h.controller.syncTADetector(apimachinerytypes.NamespacedName{Namespace: lifecycleNamespace, Name: name})
	assert.NoError(t, err)
	// Wait for the informer cache to observe the status written by the sync.
	h.waitForCacheSync(t, name)
}

func (h *lifecycleHarness) waitForCacheSync(t *testing.T, name string) {
	t.Helper()
	require.Eventually(t, func() bool {
		want, err := h.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(lifecycleNamespace).Get(context.TODO(), name, metav1.GetOptions{})
		if err != nil {
			return false
		}
		got, err := h.controller.GetThroughputAnomalyDetector(lifecycleNamespace, name)
		if err != nil {
			return false
		}
		return got.ResourceVersion == want.ResourceVersion
	}, 5*time.Second, 10*time.Millisecond, "informer cache did not catch up with the API server")
}

func (h *lifecycleHarness) createRequest(t *testing.T, status crdv1alpha1.ThroughputAnomalyDetectorStatus) {
	t.Helper()
	tad := &crdv1alpha1.ThroughputAnomalyDetector{
		ObjectMeta: metav1.ObjectMeta{Name: "tad-" + tadID, Namespace: lifecycleNamespace},
		Spec: crdv1alpha1.ThroughputAnomalyDetectorSpec{
			JobType:             "ARIMA",
			ExecutorInstances:   1,
			DriverCoreRequest:   "200m",
			DriverMemory:        "512M",
			ExecutorCoreRequest: "200m",
			ExecutorMemory:      "512M",
		},
		Status: status,
	}
	_, err := h.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(lifecycleNamespace).Create(context.TODO(), tad, metav1.CreateOptions{})
	require.NoError(t, err)
	// Wait for the informer cache to observe the new request so that
	// syncTADetector and the status read-modify-write can see it.
	require.Eventually(t, func() bool {
		_, err := h.controller.GetThroughputAnomalyDetector(lifecycleNamespace, "tad-"+tadID)
		return err == nil
	}, 5*time.Second, 10*time.Millisecond)
}

func (h *lifecycleHarness) getStatus(t *testing.T) crdv1alpha1.ThroughputAnomalyDetectorStatus {
	t.Helper()
	// Read through the API server so that assertions observe the latest write.
	tad, err := h.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(lifecycleNamespace).Get(context.TODO(), "tad-"+tadID, metav1.GetOptions{})
	require.NoError(t, err)
	return tad.Status
}

func createPodForLifecycle(client kubernetes.Interface, name, labelKey, labelValue string) {
	client.CoreV1().Pods(lifecycleNamespace).Create(context.TODO(), &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: lifecycleNamespace,
			Labels:    map[string]string{labelKey: labelValue},
		},
		Status: v1.PodStatus{Phase: v1.PodRunning},
	}, metav1.CreateOptions{})
}

func (h *lifecycleHarness) addSparkApp(state sparkv1.ApplicationStateType) {
	h.sparkClient.create(nil, lifecycleNamespace, &sparkv1.SparkApplication{
		ObjectMeta: metav1.ObjectMeta{Name: "tad-" + tadID, Namespace: lifecycleNamespace},
		Status:     sparkv1.SparkApplicationStatus{AppState: sparkv1.ApplicationState{State: state}},
	})
}

// TestLifecycleNormalCompletion verifies the happy path: NEW -> SCHEDULED ->
// RUNNING -> COMPLETED, that the terminal state records an EndTime and that
// the Spark Application is released.
func TestLifecycleNormalCompletion(t *testing.T) {
	h := newLifecycleHarness(t)
	h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{})

	h.syncOnce(t, "tad-"+tadID)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateScheduled, h.getStatus(t).State)
	assert.Equal(t, tadID, h.getStatus(t).SparkApplication)
	assert.Equal(t, 1, h.sparkClient.created, "Spark Application must be created exactly once")

	h.sparkClient.setState("tad-"+tadID, lifecycleNamespace, sparkv1.RunningState)
	h.syncOnce(t, "tad-"+tadID)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateRunning, h.getStatus(t).State)

	h.sparkClient.setState("tad-"+tadID, lifecycleNamespace, sparkv1.CompletedState)
	h.syncOnce(t, "tad-"+tadID)
	status := h.getStatus(t)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateCompleted, status.State)
	assert.False(t, status.EndTime.IsZero(), "COMPLETED status must record an EndTime")
	assert.False(t, h.sparkClient.exists("tad-"+tadID, lifecycleNamespace), "Spark Application must be released on completion")
}

// TestLifecycleSparkFailureConverges verifies that a Spark Application going
// to FAILED is reflected as FAILED, even when the controller previously
// observed the job as RUNNING.
func TestLifecycleSparkFailureConverges(t *testing.T) {
	h := newLifecycleHarness(t)
	h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{
		State:            crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
		SparkApplication: tadID,
	})
	h.addSparkApp(sparkv1.FailedState)

	h.syncOnce(t, "tad-"+tadID)
	status := h.getStatus(t)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateFailed, status.State)
	assert.Contains(t, status.ErrorMsg, "FAILED")
}

// TestLifecycleExternalSparkDeletionConverges verifies that a request whose
// Spark Application was deleted out-of-band converges to FAILED on the next
// reconciliation instead of staying RUNNING forever.
func TestLifecycleExternalSparkDeletionConverges(t *testing.T) {
	h := newLifecycleHarness(t)
	h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{
		State:            crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
		SparkApplication: tadID,
	})
	// No Spark Application exists (simulating external deletion).

	h.syncOnce(t, "tad-"+tadID)
	status := h.getStatus(t)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateFailed, status.State)
	assert.Contains(t, status.ErrorMsg, "deleted before reaching a terminal state")
}

// TestLifecycleTerminalStateIsIrreversible verifies that a terminal state is
// never overwritten by a later reconciliation, i.e. the status API cannot
// flap between terminal and running.
func TestLifecycleTerminalStateIsIrreversible(t *testing.T) {
	for _, terminal := range []string{
		crdv1alpha1.ThroughputAnomalyDetectorStateCompleted,
		crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
	} {
		t.Run(terminal, func(t *testing.T) {
			h := newLifecycleHarness(t)
			h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:            terminal,
				SparkApplication: tadID,
				EndTime:          metav1.NewTime(time.Now()),
			})
			// The Spark Application still reports RUNNING.
			h.addSparkApp(sparkv1.RunningState)

			for i := 0; i < 5; i++ {
				h.syncOnce(t, "tad-"+tadID)
				assert.Equal(t, terminal, h.getStatus(t).State, "terminal state must not be overwritten")
			}

			// Directly writing a transient status must be ignored as well.
			assert.NoError(t, h.controller.updateTADetectorStatus(
				&crdv1alpha1.ThroughputAnomalyDetector{ObjectMeta: metav1.ObjectMeta{Name: "tad-" + tadID, Namespace: lifecycleNamespace}},
				crdv1alpha1.ThroughputAnomalyDetectorStatus{State: crdv1alpha1.ThroughputAnomalyDetectorStateRunning},
			))
			assert.Equal(t, terminal, h.getStatus(t).State)
		})
	}
}

// TestLifecycleProgressIsMonotonic verifies that a progress update reporting
// fewer completed stages than already persisted does not make progress go
// backwards.
func TestLifecycleProgressIsMonotonic(t *testing.T) {
	h := newLifecycleHarness(t)
	h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{
		State:            crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
		SparkApplication: tadID,
		CompletedStages:  3,
		TotalStages:      5,
	})
	h.addSparkApp(sparkv1.RunningState)

	// A restarted Spark Monitoring Service reports stale (smaller) progress.
	assert.NoError(t, h.controller.updateTADetectorStatus(
		&crdv1alpha1.ThroughputAnomalyDetector{ObjectMeta: metav1.ObjectMeta{Name: "tad-" + tadID, Namespace: lifecycleNamespace}},
		crdv1alpha1.ThroughputAnomalyDetectorStatus{
			State:           crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
			CompletedStages: 1,
			TotalStages:     5,
		},
	))
	status := h.getStatus(t)
	assert.Equal(t, 3, status.CompletedStages, "CompletedStages must never regress")
	assert.Equal(t, 5, status.TotalStages)
}

// TestLifecycleRestartRecoversTracking verifies that a request which was
// SCHEDULED / RUNNING before a controller restart resumes being tracked
// without creating a duplicate Spark Application.
func TestLifecycleRestartRecoversTracking(t *testing.T) {
	for _, state := range []string{
		crdv1alpha1.ThroughputAnomalyDetectorStateScheduled,
		crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
	} {
		t.Run(state, func(t *testing.T) {
			h := newLifecycleHarness(t)
			h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:            state,
				SparkApplication: tadID,
			})
			// The Spark Application survived the controller restart.
			h.addSparkApp(sparkv1.RunningState)
			h.sparkClient.resetCounts()

			// Recovery is driven by the GC "AddResync" step, exactly like after
			// a manager restart.
			key, err := h.controller.handleStaleResources(controllerutil.GcKey{AddResync: true})
			require.NoError(t, err)
			assert.False(t, key.AddResync, "resync recovery must complete")

			h.controller.periodicResyncSetMutex.Lock()
			_, tracked := h.controller.periodicResyncSet[apimachinerytypes.NamespacedName{Namespace: lifecycleNamespace, Name: "tad-" + tadID}]
			h.controller.periodicResyncSetMutex.Unlock()
			assert.True(t, tracked, "request must be tracked again after restart")

			h.syncOnce(t, "tad-"+tadID)
			h.syncOnce(t, "tad-"+tadID)
			assert.Equal(t, 0, h.sparkClient.created, "recovery must not create a duplicate Spark Application")
			assert.Equal(t, tadID, h.getStatus(t).SparkApplication)
		})
	}
}

// TestLifecycleRecoveryAdoptsUnrecordedSparkApp verifies the crash window
// where the previous controller created the Spark Application but did not
// persist it in the status before stopping.
func TestLifecycleRecoveryAdoptsUnrecordedSparkApp(t *testing.T) {
	h := newLifecycleHarness(t)
	h.createRequest(t, crdv1alpha1.ThroughputAnomalyDetectorStatus{})
	h.addSparkApp(sparkv1.NewState)
	h.sparkClient.resetCounts()

	h.syncOnce(t, "tad-"+tadID)
	status := h.getStatus(t)
	assert.Equal(t, crdv1alpha1.ThroughputAnomalyDetectorStateScheduled, status.State)
	assert.Equal(t, tadID, status.SparkApplication)
	assert.Equal(t, 0, h.sparkClient.created, "an existing Spark Application must be adopted, not recreated")
}

// TestLifecycleCleanup verifies deletion releases the Spark Application and
// the ClickHouse result rows, with the mutation targeting the local table.
func TestLifecycleCleanup(t *testing.T) {
	h := newLifecycleHarness(t)
	h.clickhouseMock.ExpectExec("ALTER TABLE tadetector_local ON CLUSTER '{cluster}' DELETE WHERE id = (?);").
		WithArgs(tadID).WillReturnResult(sqlmock.NewResult(0, 1))

	h.addSparkApp(sparkv1.RunningState)
	require.NoError(t, h.controller.cleanupTADetector(lifecycleNamespace, tadID, true))
	assert.NoError(t, h.clickhouseMock.ExpectationsWereMet(), "ClickHouse cleanup mutation must be issued")
	assert.False(t, h.sparkClient.exists("tad-"+tadID, lifecycleNamespace), "Spark Application must be released on deletion")
}

// TestLifecycleDeleteNeverStartedIsNoop verifies that cleaning up a request
// which never got a Spark Application is a silent no-op: no database error,
// no stray mutation, and no other request's data touched.
func TestLifecycleDeleteNeverStartedIsNoop(t *testing.T) {
	h := newLifecycleHarness(t)
	require.NoError(t, h.controller.cleanupTADetector(lifecycleNamespace, "not-a-uuid", false))
	require.NoError(t, h.controller.cleanupTADetector(lifecycleNamespace, "", false))
	// Repeated deletion of an already-cleaned request must also be a no-op
	// apart from an idempotent (duplicate) ClickHouse mutation.
	h.clickhouseMock.ExpectExec("ALTER TABLE tadetector_local ON CLUSTER '{cluster}' DELETE WHERE id = (?);").
		WithArgs(tadID).WillReturnResult(sqlmock.NewResult(0, 1))
	h.clickhouseMock.ExpectExec("ALTER TABLE tadetector_local ON CLUSTER '{cluster}' DELETE WHERE id = (?);").
		WithArgs(tadID).WillReturnResult(sqlmock.NewResult(0, 0))
	require.NoError(t, h.controller.cleanupTADetector(lifecycleNamespace, tadID, true))
	require.NoError(t, h.controller.cleanupTADetector(lifecycleNamespace, tadID, true))
	assert.NoError(t, h.clickhouseMock.ExpectationsWereMet())
}

// keep wait and waitForState referenced for future timing-based assertions.
var _ = wait.PollImmediate
