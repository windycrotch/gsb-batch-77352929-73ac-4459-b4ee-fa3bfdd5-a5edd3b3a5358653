// Copyright 2023 Antrea Authors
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
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"time"

	apimachineryerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	apimachinerytypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"

	crdv1alpha1 "antrea.io/theia/pkg/apis/crd/v1alpha1"
	"antrea.io/theia/pkg/client/clientset/versioned"
	crdv1a1informers "antrea.io/theia/pkg/client/informers/externalversions/crd/v1alpha1"
	"antrea.io/theia/pkg/client/listers/crd/v1alpha1"
	controllerutil "antrea.io/theia/pkg/controller"
	"antrea.io/theia/pkg/util"
	"antrea.io/theia/pkg/util/clickhouse"
	"antrea.io/theia/pkg/util/env"
	sparkv1 "antrea.io/theia/third_party/sparkoperator/v1beta2"
)

const (
	controllerName = "AnomalyDetectorController"
	// Spark related parameters
	sparkAppFile = "local:///opt/spark/work-dir/anomaly_detection.py"
	// The ClickHouse tables holding the Throughput Anomaly Detection results.
	// Mutations must be issued against the local table (mutations on the
	// Distributed table are not supported by ClickHouse).
	tadResultLocalTable     = "tadetector_local"
	tadSparkApplicationName = "tad-"
)

var (
	// Spark Application CRUD functions, for unit tests
	CreateSparkApplication   = controllerutil.CreateSparkApplication
	DeleteSparkApplication   = controllerutil.DeleteSparkApplication
	GetSparkApplication      = controllerutil.GetSparkApplication
	GetSparkMonitoringSvcDNS = controllerutil.GetSparkMonitoringSvcDNS
	// For TAD in scheduled or running state, check its status periodically
	anomalyDetectorResyncPeriod = 10 * time.Second
	sparkAppLabelMap            = map[string]string{"app": "theia-tad"}
	sparkAppLabel               = "app=theia-tad"
)

// isTerminalState returns true for the states from which a Throughput
// Anomaly Detector must not transition back to a non-terminal state.
func isTerminalState(state string) bool {
	return state == crdv1alpha1.ThroughputAnomalyDetectorStateCompleted ||
		state == crdv1alpha1.ThroughputAnomalyDetectorStateFailed
}

type AnomalyDetectorController struct {
	crdClient  versioned.Interface
	kubeClient kubernetes.Interface

	anomalyDetectorInformer cache.SharedIndexInformer
	anomalyDetectorLister   v1alpha1.ThroughputAnomalyDetectorLister
	anomalyDetectorSynced   cache.InformerSynced
	// queue maintains the Service objects that need to be synced.
	queue                  workqueue.RateLimitingInterface
	deletionQueue          workqueue.RateLimitingInterface
	gcQueue                workqueue.RateLimitingInterface
	periodicResyncSetMutex sync.Mutex
	periodicResyncSet      map[apimachinerytypes.NamespacedName]struct{}
	clickhouseConnect      *sql.DB
}

type NamespacedId struct {
	Namespace string
	Id        string
	// DeleteResult is true when the Spark job was actually started, i.e. the
	// request may have result rows in ClickHouse. It is false for a request
	// which never started so that its deletion does not depend on (or wait
	// for) a ClickHouse connection.
	DeleteResult bool
}

func NewAnomalyDetectorController(
	crdClient versioned.Interface,
	kubeClient kubernetes.Interface,
	taDetectorInformer crdv1a1informers.ThroughputAnomalyDetectorInformer,
) *AnomalyDetectorController {
	c := &AnomalyDetectorController{
		crdClient:               crdClient,
		kubeClient:              kubeClient,
		queue:                   workqueue.NewNamedRateLimitingQueue(workqueue.NewItemExponentialFailureRateLimiter(controllerutil.MinRetryDelay, controllerutil.MaxRetryDelay), "taDetector"),
		deletionQueue:           workqueue.NewNamedRateLimitingQueue(workqueue.NewItemExponentialFailureRateLimiter(controllerutil.MinRetryDelay, controllerutil.MaxRetryDelay), "taDetectorCleanup"),
		gcQueue:                 workqueue.NewNamedRateLimitingQueue(workqueue.NewItemExponentialFailureRateLimiter(controllerutil.MinRetryDelay, controllerutil.MaxRetryDelay), "taDetectorGarbageCollection"),
		anomalyDetectorInformer: taDetectorInformer.Informer(),
		anomalyDetectorLister:   taDetectorInformer.Lister(),
		anomalyDetectorSynced:   taDetectorInformer.Informer().HasSynced,
		periodicResyncSet:       make(map[apimachinerytypes.NamespacedName]struct{}),
	}

	c.anomalyDetectorInformer.AddEventHandlerWithResyncPeriod(
		cache.ResourceEventHandlerFuncs{
			AddFunc:    c.addTADetector,
			UpdateFunc: c.updateTADetector,
			DeleteFunc: c.deleteTADetector,
		},
		controllerutil.ResyncPeriod,
	)

	return c
}

func (c *AnomalyDetectorController) addTADetector(obj interface{}) {
	newTAD, ok := obj.(*crdv1alpha1.ThroughputAnomalyDetector)
	if !ok {
		klog.ErrorS(nil, "fail to convert to Throughput Anomaly Detector", "object", obj)
		return
	}
	klog.V(2).InfoS("Processing Throughput Anomaly Detector ADD event", "name", newTAD.Name, "labels", newTAD.Labels)
	namespacedName := apimachinerytypes.NamespacedName{
		Namespace: newTAD.Namespace,
		Name:      newTAD.Name,
	}
	c.queue.Add(namespacedName)
}

func (c *AnomalyDetectorController) updateTADetector(_, new interface{}) {
	newTAD, ok := new.(*crdv1alpha1.ThroughputAnomalyDetector)
	if !ok {
		klog.ErrorS(nil, "fail to convert to Throughput Anomaly Detector", "object", new)
		return
	}
	klog.V(2).InfoS("Processing Throughput Anomaly Detector UPDATE event", "name", newTAD.Name, "labels", newTAD.Labels)
	namespacedName := apimachinerytypes.NamespacedName{
		Namespace: newTAD.Namespace,
		Name:      newTAD.Name,
	}
	c.queue.Add(namespacedName)
}

func (c *AnomalyDetectorController) deleteTADetector(old interface{}) {
	newTAD, ok := old.(*crdv1alpha1.ThroughputAnomalyDetector)
	if !ok {
		tombstone, ok := old.(cache.DeletedFinalStateUnknown)
		if !ok {
			klog.ErrorS(nil, "Error decoding object when deleting Throughput Anomaly Detector", "oldObject", old)
			return
		}
		newTAD, ok = tombstone.Obj.(*crdv1alpha1.ThroughputAnomalyDetector)
		if !ok {
			klog.ErrorS(nil, "Error decoding object tombstone when deleting Throughput Anomaly Detector", "tombstone", tombstone.Obj)
			return
		}
	}
	klog.V(2).InfoS("Processing Throughput Anomaly Detector DELETE event", "name", newTAD.Name, "labels", newTAD.Labels)
	// remove Throughput Anomaly Detector from periodic synchronization list in case it is deleted before completing
	c.stopPeriodicSync(apimachinerytypes.NamespacedName{
		Namespace: newTAD.Namespace,
		Name:      newTAD.Name,
	})
	// Add SparkApplication and Namespace information to deletionQueue for cleanup.
	//
	// The Spark Application id is derived from the request name when the status
	// has not recorded it yet (e.g. a delete that races the start of the job, or
	// a controller crash right after creating the Spark Application). This
	// ensures the Spark Application is released even in those windows; cleanup
	// is a no-op when nothing was created.
	sparkApplicationId := newTAD.Status.SparkApplication
	if sparkApplicationId == "" {
		sparkApplicationId = strings.TrimPrefix(newTAD.Name, tadSparkApplicationName)
	}
	if sparkApplicationId != "" {
		namespacedId := NamespacedId{
			Namespace:    newTAD.Namespace,
			Id:           sparkApplicationId,
			DeleteResult: newTAD.Status.SparkApplication != "",
		}
		c.deletionQueue.Add(namespacedId)
	}
}

// Run will create defaultWorkers workers (go routines) which will process the Service events from the
// workqueue.
func (c *AnomalyDetectorController) Run(stopCh <-chan struct{}) {
	defer c.queue.ShutDown()
	defer c.deletionQueue.ShutDown()
	defer c.gcQueue.ShutDown()

	klog.InfoS("Starting controller", "name", controllerName)
	defer klog.InfoS("Shutting down controller", "name", controllerName)

	if !cache.WaitForNamedCacheSync(controllerName, stopCh, c.anomalyDetectorSynced) {
		return
	}

	c.gcQueue.Add(controllerutil.GcKey{
		RemoveStaleDbEntries: true,
		RemoveStaleSparkApp:  true,
		AddResync:            true,
	})
	go c.gcworker(stopCh)

	go wait.Until(c.resyncTADetector, anomalyDetectorResyncPeriod, stopCh)

	go wait.Until(c.deletionworker, time.Second, stopCh)

	for i := 0; i < controllerutil.DefaultWorkers; i++ {
		go wait.Until(c.worker, time.Second, stopCh)
	}
	<-stopCh
}

func (c *AnomalyDetectorController) gcworker(stopCh <-chan struct{}) {
	wait.PollImmediateUntil(time.Second, func() (done bool, err error) {
		return !c.processNextGcWorkItem(), nil
	}, stopCh)
}

func (c *AnomalyDetectorController) processNextGcWorkItem() bool {
	obj, quit := c.gcQueue.Get()
	if quit {
		return false
	}
	defer c.gcQueue.Done(obj)

	if key, ok := obj.(controllerutil.GcKey); !ok {
		c.queue.Forget(obj)
		klog.ErrorS(nil, "Expected gcKey in work queue", "got", obj)
		return false
	} else if updatedKey, err := c.handleStaleResources(key); err == nil {
		c.gcQueue.Forget(key)
		return false
	} else {
		klog.ErrorS(err, "Error handling stale resources, requeuing it")
		c.gcQueue.AddRateLimited(updatedKey)
	}
	return true
}

// handleStaleResources handles the stale Spark Applications and database entries.
func (c *AnomalyDetectorController) handleStaleResources(key controllerutil.GcKey) (updatedKey controllerutil.GcKey, err error) {
	var errorList []error
	if key.AddResync {
		// Add scheduled/running TAD back to resync list
		tadList, err := c.ListThroughputAnomalyDetector(env.GetTheiaNamespace())
		if err != nil {
			errorList = append(errorList, fmt.Errorf("failed to list ThroughputAnomalyDetection: %v", err))
		} else {
			for _, tad := range tadList {
				switch tad.Status.State {
				case "", crdv1alpha1.ThroughputAnomalyDetectorStateNew:
					// A request that was never started before the restart must
					// be picked up again so that it is not stranded. Enqueueing
					// it is safe: it goes through the same idempotent startup
					// path and will adopt an existing Spark Application if one
					// was created before the previous process stopped.
					c.queue.Add(apimachinerytypes.NamespacedName{
						Namespace: tad.Namespace,
						Name:      tad.Name,
					})
				case crdv1alpha1.ThroughputAnomalyDetectorStateScheduled, crdv1alpha1.ThroughputAnomalyDetectorStateRunning:
					c.addPeriodicSync(apimachinerytypes.NamespacedName{
						Namespace: tad.Namespace,
						Name:      tad.Name,
					})
				}
			}
			key.AddResync = false
		}
	}
	if key.RemoveStaleDbEntries {
		err = controllerutil.HandleStaleDbEntries(
			c.clickhouseConnect, c.kubeClient, "tadetector", "tadetector_local", c.IfTADexists, "tad-")
		if err != nil {
			errorList = append(errorList, err)
		} else {
			key.RemoveStaleDbEntries = false
		}
	}

	if key.RemoveStaleSparkApp {
		err = controllerutil.HandleStaleSparkApp(c.kubeClient, sparkAppLabel, c.IfTADexists)
		if err != nil {
			errorList = append(errorList, err)
		} else {
			key.RemoveStaleSparkApp = false
		}
	}

	if len(errorList) > 0 {
		return key, fmt.Errorf("failed during garbage collection: %v", errorList)
	} else {
		return key, nil
	}
}

func (c *AnomalyDetectorController) IfTADexists(namespace, id string) error {
	_, err := c.GetThroughputAnomalyDetector(env.GetTheiaNamespace(), id)
	if err != nil {
		return err
	}
	return nil
}

func (c *AnomalyDetectorController) deletionworker() {
	for c.processNextDeletionWorkItem() {
	}
}

func (c *AnomalyDetectorController) processNextDeletionWorkItem() bool {
	obj, quit := c.deletionQueue.Get()
	if quit {
		return false
	}
	defer c.deletionQueue.Done(obj)
	if key, ok := obj.(NamespacedId); !ok {
		c.queue.Forget(obj)
		klog.ErrorS(nil, "Expected Spark Application namespaced id in work queue", "got", obj)
		return true
	} else if err := c.cleanupTADetector(key.Namespace, key.Id, key.DeleteResult); err == nil {
		// If no error occurs we forget this item so it does not get queued again until
		// another change happens.
		c.deletionQueue.Forget(key)
	} else {
		// Put the item back on the workqueue to handle any transient errors.
		c.deletionQueue.AddRateLimited(key)
		klog.ErrorS(err, "Error when cleaning Spark Application, requeuing", "key", key)
	}
	return true
}

// worker is a long-running function that will continually call the processNextWorkItem function in
// order to read and process a message on the workqueue.
func (c *AnomalyDetectorController) worker() {
	for c.processNextWorkItem() {
	}
}

func (c *AnomalyDetectorController) resyncTADetector() {
	c.periodicResyncSetMutex.Lock()
	tads := make([]apimachinerytypes.NamespacedName, 0, len(c.periodicResyncSet))
	for tadNamespacedName := range c.periodicResyncSet {
		tads = append(tads, tadNamespacedName)
	}
	c.periodicResyncSetMutex.Unlock()
	for _, tadNamespacedName := range tads {
		c.queue.Add(tadNamespacedName)
	}
}

func (c *AnomalyDetectorController) processNextWorkItem() bool {
	obj, quit := c.queue.Get()
	if quit {
		return false
	}
	defer c.queue.Done(obj)
	if key, ok := obj.(apimachinerytypes.NamespacedName); !ok {
		c.queue.Forget(obj)
		klog.ErrorS(nil, "Expected Throughput Anomaly Detector in work queue", "got", obj)
		return true
	} else if err := c.syncTADetector(key); err == nil {
		// If no error occurs we forget this item so it does not get queued again until
		// another change happens.
		c.queue.Forget(key)
	} else {
		// Put the item back on the workqueue to handle any transient errors.
		c.queue.AddRateLimited(key)
		klog.ErrorS(err, "Error when syncing Throughput Anomaly Detector, requeuing", "key", key)
	}
	return true
}

func (c *AnomalyDetectorController) syncTADetector(key apimachinerytypes.NamespacedName) error {
	startTime := time.Now()
	defer func() {
		klog.V(4).InfoS("Finished syncing Throughput Anomaly Detector", "key", key, "time", time.Since(startTime))
	}()

	newTAD, err := c.anomalyDetectorLister.ThroughputAnomalyDetectors(key.Namespace).Get(key.Name)
	if err != nil {
		// Throughput Anomaly Detector already deleted
		if apimachineryerrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	klog.V(4).Infof("Syncing Throughput Anomaly Detector", "newTAD", newTAD)

	// A terminal state is irreversible. Once a Throughput Anomaly Detector
	// reaches COMPLETED or FAILED, later synchronizations must never move it
	// back to a transient state (e.g. because a stale Spark Application
	// status is observed), which would make the status API flap between
	// terminal and running.
	if isTerminalState(newTAD.Status.State) {
		// No more periodic tracking is needed for a terminal request.
		c.stopPeriodicSync(key)
		if newTAD.Status.State == crdv1alpha1.ThroughputAnomalyDetectorStateCompleted {
			if newTAD.Status.EndTime.IsZero() {
				// The job reached COMPLETED in an earlier reconciliation; make
				// sure the completion bookkeeping (EndTime) is finished exactly
				// once. finishJob also releases the Spark Application (idempotent).
				return c.finishJob(newTAD)
			}
			// Reclaim the Spark Application in case an earlier attempt failed.
			// This is idempotent: deleting an already deleted / never created
			// Spark Application is a no-op.
			if newTAD.Status.SparkApplication != "" {
				DeleteSparkApplication(c.kubeClient, tadSparkApplicationName+newTAD.Status.SparkApplication, newTAD.Namespace)
			}
		}
		return err
	}

	switch newTAD.Status.State {
	case "", crdv1alpha1.ThroughputAnomalyDetectorStateNew:
		handled, ensureErr := c.ensureSparkApplication(newTAD)
		if ensureErr != nil {
			return ensureErr
		}
		// If a Spark Application was adopted (or the request was moved to a
		// terminal state), it must not be created again.
		if handled {
			return nil
		}
		err = c.startJob(newTAD)
	case crdv1alpha1.ThroughputAnomalyDetectorStateScheduled:
		_, err = c.checkSparkApplicationStatus(newTAD)
	case crdv1alpha1.ThroughputAnomalyDetectorStateRunning:
		err = c.updateProgress(newTAD)
	}
	return err
}

func (c *AnomalyDetectorController) cleanupTADetector(namespace string, sparkApplicationId string, deleteResult bool) error {
	// Delete the Spark Application if exists. DeleteSparkApplication is
	// best-effort and tolerates an already deleted / never created Spark
	// Application, so repeated deletion is safe.
	DeleteSparkApplication(c.kubeClient, tadSparkApplicationName+sparkApplicationId, namespace)
	// A request that never started has no result rows and nothing to clean in
	// ClickHouse; skipping the connection avoids blocking its deletion on an
	// unavailable database.
	if !deleteResult {
		return nil
	}
	// Delete the result from the ClickHouse.
	//
	// A request whose Spark Application was never successfully recorded has
	// nothing to clean in ClickHouse. Cleaning it anyway would either fail
	// (invalid/empty UUID literal) or, worse, delete unrelated rows, so only
	// issue the mutation when there is a valid job id.
	if !isValidTAJobID(sparkApplicationId) {
		return nil
	}
	if c.clickhouseConnect == nil {
		var err error
		c.clickhouseConnect, err = clickhouse.SetupConnection(c.kubeClient)
		if err != nil {
			return err
		}
	}
	// Mutations are not supported on the Distributed table: they must be
	// sent to the local table, otherwise the deletion is either rejected or
	// silently not propagated to the underlying data.
	query := "ALTER TABLE " + tadResultLocalTable + " ON CLUSTER '{cluster}' DELETE WHERE id = (?);"
	return controllerutil.RunClickHouseQuery(c.clickhouseConnect, query, sparkApplicationId, sparkApplicationId)
}

func (c *AnomalyDetectorController) finishJob(newTAD *crdv1alpha1.ThroughputAnomalyDetector) error {
	namespacedName := apimachinerytypes.NamespacedName{
		Name:      newTAD.Name,
		Namespace: newTAD.Namespace,
	}
	// Stop periodical job
	c.stopPeriodicSync(namespacedName)
	if newTAD.Status.SparkApplication == "" {
		return c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
				ErrorMsg: "Spark Application should be started before updating results",
			},
		)
	}
	// Delete related SparkApplication CR
	DeleteSparkApplication(c.kubeClient, tadSparkApplicationName+newTAD.Status.SparkApplication, newTAD.Namespace)
	// Re-assert the current state (COMPLETED) with the completion bookkeeping.
	// updateTADetectorStatus refuses to change a terminal state, but allows the
	// same terminal state to be re-written with its EndTime.
	return c.updateTADetectorStatus(
		newTAD,
		crdv1alpha1.ThroughputAnomalyDetectorStatus{
			State:   newTAD.Status.State,
			EndTime: metav1.NewTime(time.Now()),
		})
}

func (c *AnomalyDetectorController) updateProgress(newTAD *crdv1alpha1.ThroughputAnomalyDetector) error {
	// Check the status before checking the progress in case the job is failed or completed
	state, err := c.checkSparkApplicationStatus(newTAD)
	if err != nil {
		return err
	}
	if state != crdv1alpha1.ThroughputAnomalyDetectorStateRunning {
		return nil
	}
	endpoint := GetSparkMonitoringSvcDNS(newTAD.Status.SparkApplication, newTAD.Namespace, controllerutil.SparkPort)
	completedStages, totalStages, err := controllerutil.GetSparkAppProgress(endpoint)
	if err != nil {
		// The Spark Monitoring Service may not start or closed at this point due to the async
		// between Spark operator and this controller.
		// As we periodically check the progress, we do not need to requeue this failure.
		klog.V(4).ErrorS(err, "Failed to get the progress of the Throughput Anomaly Detector job")
		return nil
	}
	klog.V(4).InfoS("Got Spark Application progress", "completedStages", completedStages, "totalStages", totalStages, "ThroughputAnomalyDetector", newTAD.Name)
	// Report the progress monotonically: retried stages or a freshly restarted
	// Spark Monitoring Service may report fewer completed stages than what has
	// already been observed and persisted; that must not make progress go
	// backwards. The merge with the persisted status happens atomically in
	// updateTADetectorStatus.
	return c.updateTADetectorStatus(
		newTAD,
		crdv1alpha1.ThroughputAnomalyDetectorStatus{
			State:           crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
			CompletedStages: completedStages,
			TotalStages:     totalStages,
		},
	)
}

func (c *AnomalyDetectorController) checkSparkApplicationStatus(newTAD *crdv1alpha1.ThroughputAnomalyDetector) (string, error) {
	if newTAD.Status.SparkApplication == "" {
		return "", c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
				ErrorMsg: "Spark Application should be started before status checking",
			},
		)
	}

	state, errorMessage, err := getTADetectorStatus(c.kubeClient, newTAD.Status.SparkApplication, newTAD.Namespace)
	if err != nil {
		if apimachineryerrors.IsNotFound(err) {
			// The Spark Application disappeared before it reported a
			// terminal state, e.g. it was deleted out-of-band by an
			// administrator. There is no way for the job to complete
			// anymore, so converge to a terminal state instead of staying
			// in RUNNING/SCHEDULED forever.
			return crdv1alpha1.ThroughputAnomalyDetectorStateFailed, c.updateTADetectorStatus(
				newTAD,
				crdv1alpha1.ThroughputAnomalyDetectorStatus{
					State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
					ErrorMsg: "Spark Application was deleted before reaching a terminal state",
				},
			)
		}
		return state, err
	}
	klog.V(4).InfoS("Got Spark Application state", "state", state, "ThroughputAnomalyDetector", newTAD.Name)
	switch state {
	case "RUNNING", "SUCCEEDING":
		return crdv1alpha1.ThroughputAnomalyDetectorStateRunning, c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateRunning,
				ErrorMsg: errorMessage,
			},
		)
	case "COMPLETED":
		// Persist the terminal state together with EndTime in a single write
		// (so the status API immediately reflects a completed job), then
		// release the Spark Application. The Spark Application release is
		// idempotent and is retried by the terminal-state branch on later
		// reconciliations if it fails here.
		updateErr := c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateCompleted,
				ErrorMsg: errorMessage,
				EndTime:  metav1.NewTime(time.Now()),
			},
		)
		if updateErr != nil {
			return crdv1alpha1.ThroughputAnomalyDetectorStateCompleted, updateErr
		}
		c.stopPeriodicSync(apimachinerytypes.NamespacedName{Namespace: newTAD.Namespace, Name: newTAD.Name})
		if newTAD.Status.SparkApplication != "" {
			DeleteSparkApplication(c.kubeClient, tadSparkApplicationName+newTAD.Status.SparkApplication, newTAD.Namespace)
		}
		return crdv1alpha1.ThroughputAnomalyDetectorStateCompleted, nil
	case "FAILED", "SUBMISSION_FAILED", "FAILING", "INVALIDATING", "UNKNOWN":
		return crdv1alpha1.ThroughputAnomalyDetectorStateFailed, c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
				ErrorMsg: fmt.Sprintf("Throughput Anomaly Detector job failed, state: %s, error message: %v", state, errorMessage),
			},
		)
	}
	return state, nil
}

func (c *AnomalyDetectorController) startJob(newTAD *crdv1alpha1.ThroughputAnomalyDetector) error {
	// Validate Cluster readiness
	if err := controllerutil.ValidateCluster(c.kubeClient, newTAD.Namespace); err != nil {
		return err
	}
	err := c.startSparkApplication(newTAD)
	// Mark the ThroughputAnomalyDetector as failed and not retry if it failed due to illegal arguments in request
	if err != nil && reflect.TypeOf(err) == reflect.TypeOf(illeagelArguementError{}) {
		return c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
				ErrorMsg: fmt.Sprintf("error in creating AnomalyDetector: %v", err),
			},
		)
	}
	// Schedule periodical resync for successful starting
	if err == nil {
		c.addPeriodicSync(apimachinerytypes.NamespacedName{
			Name:      newTAD.Name,
			Namespace: newTAD.Namespace,
		})
	}
	return err
}

// ensureSparkApplication makes Spark Application creation idempotent across
// controller restarts. A request that is still marked as NEW after a restart
// may already have a Spark Application (created by the previous controller
// process right before it stopped, or created out-of-band). In that case the
// existing Spark Application is adopted instead of creating a second one,
// which would double-execute the job and corrupt its result.
//
// It returns handled=true when the request must not create a new Spark
// Application in this reconciliation (either because an existing one was
// adopted, or because the request was moved to a terminal state).
func (c *AnomalyDetectorController) ensureSparkApplication(newTAD *crdv1alpha1.ThroughputAnomalyDetector) (handled bool, err error) {
	jobID := newTAD.Status.SparkApplication
	if jobID == "" {
		// The controller may have crashed after creating the Spark
		// Application but before persisting it in the status. Adopt it
		// instead of creating a duplicate.
		if !strings.HasPrefix(newTAD.Name, tadSparkApplicationName) {
			return false, nil
		}
		jobID = strings.TrimPrefix(newTAD.Name, tadSparkApplicationName)
	}
	_, err = GetSparkApplication(c.kubeClient, tadSparkApplicationName+jobID, newTAD.Namespace)
	if err == nil {
		klog.V(2).InfoS("Adopting existing SparkApplication on recovery", "id", jobID, "ThroughputAnomalyDetector", newTAD.Name)
		// Make sure periodic tracking is resumed and the status reflects
		// SCHEDULED (the Spark Application already exists, so do not
		// recreate it).
		updateErr := c.updateTADetectorStatus(
			newTAD,
			crdv1alpha1.ThroughputAnomalyDetectorStatus{
				State:            crdv1alpha1.ThroughputAnomalyDetectorStateScheduled,
				SparkApplication: jobID,
			},
		)
		if updateErr != nil {
			return true, updateErr
		}
		c.addPeriodicSync(apimachinerytypes.NamespacedName{
			Name:      newTAD.Name,
			Namespace: newTAD.Namespace,
		})
		return true, nil
	}
	if apimachineryerrors.IsNotFound(err) {
		if newTAD.Status.SparkApplication != "" {
			// Spark Application recorded in the status no longer exists. The
			// request is still NEW, so it has not started running yet; converge
			// to FAILED instead of retrying forever against a deleted record.
			return true, c.updateTADetectorStatus(
				newTAD,
				crdv1alpha1.ThroughputAnomalyDetectorStatus{
					State:    crdv1alpha1.ThroughputAnomalyDetectorStateFailed,
					ErrorMsg: "Spark Application was deleted before reaching a terminal state",
				},
			)
		}
		// Nothing was ever created; proceed with creation.
		return false, nil
	}
	return true, err
}

func (c *AnomalyDetectorController) startSparkApplication(newTAD *crdv1alpha1.ThroughputAnomalyDetector) error {
	var newTADJobArgs []string
	if newTAD.Spec.JobType != "EWMA" && newTAD.Spec.JobType != "ARIMA" && newTAD.Spec.JobType != "DBSCAN" {
		return illeagelArguementError{fmt.Errorf("invalid request: Throughput Anomaly Detector algorithm type should be 'EWMA' or 'ARIMA' or 'DBSCAN'")}
	}
	newTADJobArgs = append(newTADJobArgs, "--algo", newTAD.Spec.JobType)

	if !newTAD.Spec.StartInterval.IsZero() {
		newTADJobArgs = append(newTADJobArgs, "--start_time", newTAD.Spec.StartInterval.Format(controllerutil.InputTimeFormat))
	}
	if !newTAD.Spec.EndInterval.IsZero() {
		endAfterStart := newTAD.Spec.EndInterval.After(newTAD.Spec.StartInterval.Time)
		if !endAfterStart {
			return illeagelArguementError{fmt.Errorf("invalid request: EndInterval should be after StartInterval")}
		}
		newTADJobArgs = append(newTADJobArgs, "--end_time", newTAD.Spec.EndInterval.Format(controllerutil.InputTimeFormat))
	}

	if len(newTAD.Spec.NSIgnoreList) > 0 {
		nsIgnoreListStr := strings.Join(newTAD.Spec.NSIgnoreList, "\",\"")
		nsIgnoreListStr = "[\"" + nsIgnoreListStr + "\"]"
		newTADJobArgs = append(newTADJobArgs, "--ns-ignore-list", nsIgnoreListStr)
	}

	if newTAD.Spec.AggregatedFlow != "" {
		switch newTAD.Spec.AggregatedFlow {
		case "pod":
			newTADJobArgs = append(newTADJobArgs, "--agg-flow", newTAD.Spec.AggregatedFlow)
			if newTAD.Spec.PodLabel != "" {
				newTADJobArgs = append(newTADJobArgs, "--pod-label", newTAD.Spec.PodLabel)
			}
			if newTAD.Spec.PodName != "" {
				newTADJobArgs = append(newTADJobArgs, "--pod-name", newTAD.Spec.PodName)
			}
			if newTAD.Spec.PodNameSpace != "" {
				if newTAD.Spec.PodName == "" && newTAD.Spec.PodLabel == "" {
					return illeagelArguementError{fmt.Errorf("invalid request: 'pod-namespace' argument can not be used alone, should be specified along pod-label or pod-name")}
				} else {
					newTADJobArgs = append(newTADJobArgs, "--pod-namespace", newTAD.Spec.PodNameSpace)
				}
			}
		case "external":
			newTADJobArgs = append(newTADJobArgs, "--agg-flow", newTAD.Spec.AggregatedFlow)
			if newTAD.Spec.ExternalIP != "" {
				newTADJobArgs = append(newTADJobArgs, "--external-ip", newTAD.Spec.ExternalIP)
			}
		case "svc":
			newTADJobArgs = append(newTADJobArgs, "--agg-flow", newTAD.Spec.AggregatedFlow)
			if newTAD.Spec.ServicePortName != "" {
				newTADJobArgs = append(newTADJobArgs, "--svc-port-name", newTAD.Spec.ServicePortName)
			}
		default:
			return illeagelArguementError{fmt.Errorf("invalid request: Throughput Anomaly Detector aggregated flow type should be 'pod' or 'external' or 'svc'")}
		}
	}

	sparkResourceArgs := struct {
		executorInstances   int32
		driverCoreRequest   string
		driverMemory        string
		executorCoreRequest string
		executorMemory      string
	}{}

	if newTAD.Spec.ExecutorInstances < 0 {
		return illeagelArguementError{fmt.Errorf("invalid request: ExecutorInstances should be an integer >= 0")}
	}
	sparkResourceArgs.executorInstances = int32(newTAD.Spec.ExecutorInstances)

	matchResult, err := regexp.MatchString(controllerutil.K8sQuantitiesReg, newTAD.Spec.DriverCoreRequest)
	if err != nil || !matchResult {
		return illeagelArguementError{fmt.Errorf("invalid request: DriverCoreRequest should conform to the Kubernetes resource quantity convention")}
	}
	sparkResourceArgs.driverCoreRequest = newTAD.Spec.DriverCoreRequest

	matchResult, err = regexp.MatchString(controllerutil.K8sQuantitiesReg, newTAD.Spec.DriverMemory)
	if err != nil || !matchResult {
		return illeagelArguementError{fmt.Errorf("invalid request: DriverMemory should conform to the Kubernetes resource quantity convention")}
	}
	sparkResourceArgs.driverMemory = newTAD.Spec.DriverMemory

	matchResult, err = regexp.MatchString(controllerutil.K8sQuantitiesReg, newTAD.Spec.ExecutorCoreRequest)
	if err != nil || !matchResult {
		return illeagelArguementError{fmt.Errorf("invalid request: ExecutorCoreRequest should conform to the Kubernetes resource quantity convention")}
	}
	sparkResourceArgs.executorCoreRequest = newTAD.Spec.ExecutorCoreRequest

	matchResult, err = regexp.MatchString(controllerutil.K8sQuantitiesReg, newTAD.Spec.ExecutorMemory)
	if err != nil || !matchResult {
		return illeagelArguementError{fmt.Errorf("invalid request: ExecutorMemory should conform to the Kubernetes resource quantity convention")}
	}
	sparkResourceArgs.executorMemory = newTAD.Spec.ExecutorMemory

	err = util.ParseADAlgorithmID(newTAD.Name)
	if err != nil {
		return illeagelArguementError{fmt.Errorf("invalid request: Throughput Anomaly Detector Querier job name is invalid: %s", err)}
	}
	taDetectorID := newTAD.Name[4:]
	newTADJobArgs = append(newTADJobArgs, "--id", taDetectorID)
	taDetectorApplication := &sparkv1.SparkApplication{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "sparkoperator.k8s.io/v1beta2",
			Kind:       "SparkApplication",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      newTAD.Name,
			Namespace: newTAD.Namespace,
			Labels:    sparkAppLabelMap,
		},
		Spec: sparkv1.SparkApplicationSpec{
			Type:                "Python",
			SparkVersion:        controllerutil.SparkVersion,
			Mode:                "cluster",
			Image:               controllerutil.ConstStrToPointer(controllerutil.SparkImage),
			ImagePullPolicy:     controllerutil.ConstStrToPointer(controllerutil.SparkImagePullPolicy),
			MainApplicationFile: controllerutil.ConstStrToPointer(sparkAppFile),
			Arguments:           newTADJobArgs,
			Driver: sparkv1.DriverSpec{
				CoreRequest: &newTAD.Spec.DriverCoreRequest,
				SparkPodSpec: sparkv1.SparkPodSpec{
					Memory: &newTAD.Spec.DriverMemory,
					Labels: map[string]string{
						"version": controllerutil.SparkVersion,
					},
					EnvSecretKeyRefs: map[string]sparkv1.NameKey{
						"CH_USERNAME": {
							Name: "clickhouse-secret",
							Key:  "username",
						},
						"CH_PASSWORD": {
							Name: "clickhouse-secret",
							Key:  "password",
						},
					},
					ServiceAccount: controllerutil.ConstStrToPointer(controllerutil.SparkServiceAccount),
				},
			},
			Executor: sparkv1.ExecutorSpec{
				CoreRequest: &newTAD.Spec.ExecutorCoreRequest,
				SparkPodSpec: sparkv1.SparkPodSpec{
					Memory: &newTAD.Spec.ExecutorMemory,
					Labels: map[string]string{
						"version": controllerutil.SparkVersion,
					},
					EnvSecretKeyRefs: map[string]sparkv1.NameKey{
						"CH_USERNAME": {
							Name: "clickhouse-secret",
							Key:  "username",
						},
						"CH_PASSWORD": {
							Name: "clickhouse-secret",
							Key:  "password",
						},
					},
				},
				Instances: &sparkResourceArgs.executorInstances,
			},
		},
	}
	err = CreateSparkApplication(c.kubeClient, newTAD.Namespace, taDetectorApplication)
	if err != nil {
		return fmt.Errorf("failed to create Spark Application: %v", err)
	}
	klog.V(2).InfoS("Start SparkApplication", "id", taDetectorID, "ThroughputAnomalyDetector", newTAD.Name)

	return c.updateTADetectorStatus(
		newTAD,
		crdv1alpha1.ThroughputAnomalyDetectorStatus{
			State:            crdv1alpha1.ThroughputAnomalyDetectorStateScheduled,
			SparkApplication: taDetectorID,
			StartTime:        metav1.NewTime(time.Now()),
		},
	)
}

// updateTADetectorStatus persists a status transition. It is the single
// funnel for every status write and enforces the lifecycle invariants:
//
//   - Terminal states (COMPLETED / FAILED) are irreversible: once a request
//     has reached one, no later update may move it back to a transient state.
//   - Progress is monotonic: CompletedStages never decreases and TotalStages
//     only grows (so a stale / restarted Spark Monitoring Service cannot make
//     progress go backwards).
//   - The read-modify-write is retried on conflict, so that concurrent
//     reconciliations (e.g. a periodic resync racing an informer-driven
//     update) do not clobber each other.
func (c *AnomalyDetectorController) updateTADetectorStatus(newTAD *crdv1alpha1.ThroughputAnomalyDetector, status crdv1alpha1.ThroughputAnomalyDetectorStatus) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		// Read the latest version from the API server (not the informer
		// cache) so that the read-modify-write observes concurrent status
		// updates and the conflict retry below is effective.
		current, err := c.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(newTAD.Namespace).Get(context.TODO(), newTAD.Name, metav1.GetOptions{})
		if err != nil {
			if apimachineryerrors.IsNotFound(err) {
				// The request was deleted concurrently; there is nothing to
				// update and no error to report.
				return nil
			}
			return err
		}
		update := current.DeepCopy()

		// A terminal state must never be overwritten by a different state.
		if isTerminalState(current.Status.State) && status.State != current.Status.State {
			return nil
		}

		update.Status.State = status.State
		if status.SparkApplication != "" {
			update.Status.SparkApplication = status.SparkApplication
		}
		if status.CompletedStages != 0 {
			if current.Status.CompletedStages > status.CompletedStages {
				update.Status.CompletedStages = current.Status.CompletedStages
			} else {
				update.Status.CompletedStages = status.CompletedStages
			}
		}
		if status.TotalStages != 0 {
			if current.Status.TotalStages > status.TotalStages {
				update.Status.TotalStages = current.Status.TotalStages
			} else {
				update.Status.TotalStages = status.TotalStages
			}
		}
		if status.ErrorMsg != "" {
			update.Status.ErrorMsg = status.ErrorMsg
		} else if status.State != current.Status.State {
			// A transition to a different state without an explicit message
			// clears the stale error from an earlier attempt.
			update.Status.ErrorMsg = ""
		}
		if !status.StartTime.IsZero() {
			update.Status.StartTime = status.StartTime
		}
		if !status.EndTime.IsZero() {
			update.Status.EndTime = status.EndTime
		}
		_, err = c.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(newTAD.Namespace).UpdateStatus(context.TODO(), update, metav1.UpdateOptions{})
		return err
	})
}

func (c *AnomalyDetectorController) addPeriodicSync(key apimachinerytypes.NamespacedName) {
	c.periodicResyncSetMutex.Lock()
	defer c.periodicResyncSetMutex.Unlock()
	c.periodicResyncSet[key] = struct{}{}
}

func (c *AnomalyDetectorController) stopPeriodicSync(key apimachinerytypes.NamespacedName) {
	c.periodicResyncSetMutex.Lock()
	defer c.periodicResyncSetMutex.Unlock()
	delete(c.periodicResyncSet, key)
}

func (c *AnomalyDetectorController) GetThroughputAnomalyDetector(namespace, name string) (*crdv1alpha1.ThroughputAnomalyDetector, error) {
	return c.anomalyDetectorLister.ThroughputAnomalyDetectors(namespace).Get(name)
}

func (c *AnomalyDetectorController) ListThroughputAnomalyDetector(namespace string) ([]*crdv1alpha1.ThroughputAnomalyDetector, error) {
	return c.anomalyDetectorLister.ThroughputAnomalyDetectors(namespace).List(labels.Everything())
}

func (c *AnomalyDetectorController) DeleteThroughputAnomalyDetector(namespace, name string) error {
	return c.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(namespace).Delete(context.TODO(), name, metav1.DeleteOptions{})
}

func (c *AnomalyDetectorController) CreateThroughputAnomalyDetector(namespace string, ThroughputAnomalyDetector *crdv1alpha1.ThroughputAnomalyDetector) (*crdv1alpha1.ThroughputAnomalyDetector, error) {
	return c.crdClient.CrdV1alpha1().ThroughputAnomalyDetectors(namespace).Create(context.TODO(), ThroughputAnomalyDetector, metav1.CreateOptions{})
}

func getTADetectorStatus(client kubernetes.Interface, id string, namespace string) (state string, errorMessage string, err error) {
	sparkApplication, err := GetSparkApplication(client, tadSparkApplicationName+id, namespace)
	if err != nil {
		return state, errorMessage, err
	}
	state = strings.TrimSpace(string(sparkApplication.Status.AppState.State))
	errorMessage = strings.TrimSpace(string(sparkApplication.Status.AppState.ErrorMessage))

	return state, errorMessage, nil
}

// isValidTAJobID reports whether id is a syntactically valid Throughput
// Anomaly Detection job id (the UUID part of tad-<uuid>). It is used to
// avoid issuing ClickHouse mutations with an invalid or empty id literal,
// which would fail or risk matching unrelated rows.
func isValidTAJobID(id string) bool {
	return uuidRegexp.MatchString(id)
}

var uuidRegexp = regexp.MustCompile(`^[a-fA-F0-9]{8}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{4}-[a-fA-F0-9]{12}$`)

type illeagelArguementError struct {
	error
}
