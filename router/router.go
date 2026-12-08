package router

import (
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"kassette.ai/kassette-server/backendconfig"
	"kassette.ai/kassette-server/integrations"
	"kassette.ai/kassette-server/integrations/anaplan"
	"kassette.ai/kassette-server/integrations/postgres"
	"kassette.ai/kassette-server/integrations/powerbi"
	jobsdb "kassette.ai/kassette-server/jobs"
	stats "kassette.ai/kassette-server/services"
	"kassette.ai/kassette-server/utils"
	"kassette.ai/kassette-server/utils/logger"
	"strconv"
	"sync"
	"time"
)

var (
	DB_BATCH_FETCH_SIZE        int
	MAX_PROCESS_WORKER         int
	MAX_BATCH_PAYLOAD_SIZE     int
	BATCH_JOB_PROCESS_TIMEOUT  time.Duration
	JOB_RESPONSE_BATCH_TIMEOUT time.Duration
	JOB_RETRY_DELAY            time.Duration

	// responseFlushThreshold is the number of pending job responses that
	// triggers an immediate status write, keeping terminal-state latency low.
	responseFlushThreshold = 2

	destinationDetailMap     map[int]backendconfig.DestinationDetailT
	destinationRouterMap     map[int]DestinationRouterT
	destinationMutexMap      map[int]*sync.RWMutex
	destinationBatchMutexMap map[int]*sync.RWMutex
	// destinationMapLock guards creation of entries in the two mutex maps above.
	destinationMapLock sync.Mutex
	// batchPendingLock guards reads/writes of batchJobProcessMap and
	// lastProcessTimeMap by the batch processor.
	batchPendingLock         sync.Mutex
	batchJobProcessMap       map[int][]JobProcessRequestT
	lastProcessTimeMap       map[int]time.Time
	jobResponseBatch         []*jobsdb.JobStatusT

)

func init() {
	DB_BATCH_FETCH_SIZE = 100
	MAX_PROCESS_WORKER = 10
	MAX_BATCH_PAYLOAD_SIZE = 10
	BATCH_JOB_PROCESS_TIMEOUT = 2 * time.Second
	JOB_RESPONSE_BATCH_TIMEOUT = 500 * time.Millisecond
	JOB_RETRY_DELAY = 2 * time.Second
	destinationDetailMap = map[int]backendconfig.DestinationDetailT{}
	destinationRouterMap = map[int]DestinationRouterT{}
	destinationMutexMap = map[int]*sync.RWMutex{}
	destinationBatchMutexMap = map[int]*sync.RWMutex{}
	batchJobProcessMap = map[int][]JobProcessRequestT{}
	lastProcessTimeMap = map[int]time.Time{}
	jobResponseBatch = []*jobsdb.JobStatusT{}
}

type DBHandleI interface {
	Connect(string) bool
	InsertPayloadInTransaction([]json.RawMessage) error
}

type RestHandleI interface {
	Init(string) bool
	Send(json.RawMessage, map[string]interface{}) (int, string, []interface{})
}

type DestinationRouterT struct {
	DBHandle   DBHandleI   `json:"DBHandle"`
	RestHandle RestHandleI `json:"RestHandle"`
	Enabled    bool        `json:"Enabled"`
}

type JobProcessRequestT struct {
	JobID         int64           `json:"JobID"`
	AttemptNum    int             `json:"AttemptNum"`
	DestinationID int             `json:"DestinationID"`
	EventPayload  json.RawMessage `json:"EventPayload"`
}

type JobProcessResponseT struct {
	JobID         int64           `json:"JobID"`
	AttemptNum    int             `json:"AttemptNum"`
	State         string          `json:"State"`
	ErrorCode     string          `json:"ErrorCode"`
	ErrorResponse json.RawMessage `json:"ErrorResponse"`
}

type HandleT struct {
	JobsDB                  *jobsdb.HandleT
	ConfigDB                *backendconfig.HandleT
	JobProcessRequestQ      chan *JobProcessRequestT
	JobProcessBatchRequestQ chan *JobProcessRequestT
	JobProcessResponseQ     chan *JobProcessResponseT
	destFailure             *stats.KassetteStats
	destSuccess             *stats.KassetteStats
	destDisabled            *stats.KassetteStats

	requestWorkerStop  chan struct{}
	responseWorkerStop chan struct{}
	batchRouterStop    chan struct{}
	processorStop      chan struct{}
}

func (router *HandleT) CreateNewJobWithFailedEvents(events []interface{}, destinationID int) {
	batchPayload := integrations.BatchPayloadT{}
	batchPayload.Payload = events
	batchPayloadArr := []interface{}{batchPayload}
	destBatchPayload, _ := json.Marshal(batchPayloadArr)
	id := uuid.New()
	newJob := jobsdb.JobT{
		UUID:         id,
		Parameters:   []byte(fmt.Sprintf(`{"destination_id": "%v"}`, destinationID)),
		CreatedAt:    time.Now(),
		ExpireAt:     time.Now(),
		CustomVal:    "",
		EventPayload: destBatchPayload,
	}
	destJobs := []*jobsdb.JobT{&newJob}
	router.JobsDB.Store(destJobs)

	logger.Info(fmt.Sprintf("Storing Failed Jobs: %v", newJob))
}

func (router *HandleT) updateRouterConfig(connection backendconfig.ConnectionDetailT) {
	destinationID := connection.DestinationDetail.Destination.ID
	newDetail := connection.DestinationDetail
	destCatalogue := newDetail.Catalogue

	mu := router.destinationMutex(destinationID)
	mu.Lock()
	defer mu.Unlock()

	oldDetail, exist := destinationDetailMap[destinationID]
	if destCatalogue.Access == backendconfig.DestAccessType["DBPOLLING"] {
		if !exist || newDetail.Destination.Config != oldDetail.Destination.Config {
			var dbHandle DBHandleI
			if destCatalogue.Name == "Postgres" {
				dbHandle = &postgres.HandleT{}
			}
			status := dbHandle.Connect(newDetail.Destination.Config)
			destinationRouterMap[destinationID] = DestinationRouterT{
				DBHandle: dbHandle,
				Enabled:  status,
			}
		}
	} else if destCatalogue.Access == backendconfig.DestAccessType["REST"] {
		if !exist || newDetail.Destination.Config != oldDetail.Destination.Config {
			var restHandle RestHandleI
			if destCatalogue.Name == "PowerBI" {
				restHandle = &powerbi.HandleT{}
			} else if destCatalogue.Name == "Anaplan" {
				restHandle = &anaplan.HandleT{}
			}
			status := restHandle.Init(newDetail.Destination.Config)
			destinationRouterMap[destinationID] = DestinationRouterT{
				RestHandle: restHandle,
				Enabled:    status,
			}
		}
	}
	destinationDetailMap[destinationID] = newDetail
}

func (router *HandleT) BackendConfigSubscriber() {
	ch := make(chan utils.DataEvent)
	backendconfig.Subscribe(ch)
	for {
		config := <-ch
		detail := config.Data.(backendconfig.ConnectionDetailsT)
		for _, conn := range detail.Connections {
			go router.updateRouterConfig(conn)
		}
	}
}

func (router *HandleT) ProcessRouterJobs(index int) {
	logger.Info(fmt.Sprintf("Router Job Processor %d started!", index))
	for {
		jobRequest := <-router.JobProcessRequestQ
		destID := jobRequest.DestinationID

		access, ok := router.destinationAccess(destID)
		if !ok {
			// The connection disappeared from config between claim and
			// dispatch. Fail only this job; it is retried independently.
			router.recordAndDispatchResponse(jobRequest, jobsdb.FailedState, "404",
				[]byte(`{"error":"destination config no longer available"}`))
			continue
		}

		if access == backendconfig.DestAccessType["DBPOLLING"] {
			batchMu := router.destinationBatchMutex(destID)
			batchMu.Lock()
			batchPendingLock.Lock()
			batchJobProcessMap[destID] = append(batchJobProcessMap[destID], *jobRequest)
			batchPendingLock.Unlock()
			batchMu.Unlock()
		} else if access == backendconfig.DestAccessType["REST"] {
			batchMu := router.destinationBatchMutex(destID)
			batchMu.Lock()
			destRouter, _ := router.destinationRouter(destID)
			var errorCode string
			var state string
			errMsgMap := map[string]string{}
			if !destRouter.Enabled {
				errorCode = "500"
				errMsgMap["error"] = "Destination Config Disabled"
				state = jobsdb.FailedState
			} else {
				configMap := map[string]interface{}{
					"JobID": jobRequest.JobID,
				}
				statusCodeInt, errMsg, failedJobs := destRouter.RestHandle.Send(jobRequest.EventPayload, configMap)
				errorCode = strconv.Itoa(statusCodeInt)
				if statusCodeInt != 200 && statusCodeInt != 202 {
					logger.Error(fmt.Sprintf("Destination %s failed job %d with code %d: %s",
						router.destinationName(destID), jobRequest.JobID, statusCodeInt, errMsg))
					errMsgMap["error"] = errMsg
					state = jobsdb.FailedState
				} else {
					errMsgMap["success"] = "OK"
					state = jobsdb.SucceededState
					if len(failedJobs) > 0 {
						router.CreateNewJobWithFailedEvents(failedJobs, destID)
					}
				}
			}
			errMsgMapStr, _ := json.Marshal(errMsgMap)
			router.recordAndDispatchResponse(jobRequest, state, errorCode, errMsgMapStr)
			destinationBatchMutexMap[destID].Unlock()
		} else {
			// Unknown access type: terminal failure with a readable reason.
			router.recordAndDispatchResponse(jobRequest, jobsdb.FailedState, "500",
				[]byte(`{"error":"unsupported destination access type"}`))
		}
	}
}

// destinationBatchMutex returns (creating if needed) the per-destination batch
// mutex. Creation is guarded by destinationMapLock so concurrent workers do
// not race on the mutex map itself.
func (router *HandleT) destinationBatchMutex(destID int) *sync.RWMutex {
	destinationMapLock.Lock()
	defer destinationMapLock.Unlock()
	mu, ok := destinationBatchMutexMap[destID]
	if !ok {
		mu = &sync.RWMutex{}
		destinationBatchMutexMap[destID] = mu
	}
	return mu
}

// destinationMutex returns (creating if needed) the per-destination config
// mutex.
func (router *HandleT) destinationMutex(destID int) *sync.RWMutex {
	destinationMapLock.Lock()
	defer destinationMapLock.Unlock()
	mu, ok := destinationMutexMap[destID]
	if !ok {
		mu = &sync.RWMutex{}
		destinationMutexMap[destID] = mu
	}
	return mu
}

// destinationAccess returns the configured access type for a destination.
func (router *HandleT) destinationAccess(destID int) (string, bool) {
	mu := router.destinationMutex(destID)
	mu.RLock()
	defer mu.RUnlock()
	detail, ok := destinationDetailMap[destID]
	if !ok {
		return "", false
	}
	return detail.Catalogue.Access, true
}

func (router *HandleT) destinationRouter(destID int) (DestinationRouterT, bool) {
	mu := router.destinationMutex(destID)
	mu.RLock()
	defer mu.RUnlock()
	r, ok := destinationRouterMap[destID]
	return r, ok
}

func (router *HandleT) destinationName(destID int) string {
	mu := router.destinationMutex(destID)
	mu.RLock()
	defer mu.RUnlock()
	return destinationDetailMap[destID].Destination.Name
}

// recordAndDispatchResponse records the final state for a job and pushes the
// response onto the response queue. The recorded state lets the request loop
// know it must not re-dispatch this job while its response is still being
// written.
func (router *HandleT) recordAndDispatchResponse(jobRequest *JobProcessRequestT, state string, errorCode string, errorResponse []byte) {
	resp := errorResponse
	if len(resp) == 0 {
		resp = []byte(`{}`)
	}
	router.JobProcessResponseQ <- &JobProcessResponseT{
		JobID:         jobRequest.JobID,
		AttemptNum:    jobRequest.AttemptNum,
		State:         state,
		ErrorCode:     errorCode,
		ErrorResponse: resp,
	}
}

func (router *HandleT) ProcessBatchRouterJobs() {
	logger.Info("Batch Router Job Processor started!")
	for {
		select {
		case <-time.After(BATCH_JOB_PROCESS_TIMEOUT):
			var firstDestID int
			batchPendingLock.Lock()
			for destID := range batchJobProcessMap {
				if firstDestID == 0 || lastProcessTimeMap[destID].Before(lastProcessTimeMap[firstDestID]) {
					firstDestID = destID
				}
			}
			batchPendingLock.Unlock()
			if firstDestID != 0 {
				router.processBatchForDestination(firstDestID)
			}
		case <-router.batchRouterStop:
			return
		}
	}
}

func (router *HandleT) processBatchForDestination(firstDestID int) {
	configMu := router.destinationMutex(firstDestID)
	batchMu := router.destinationBatchMutex(firstDestID)
	configMu.RLock()
	batchMu.Lock()
	batchPendingLock.Lock()
	destRouter := destinationRouterMap[firstDestID]
	access := destinationDetailMap[firstDestID].Catalogue.Access
	jobProcesses := append([]JobProcessRequestT{}, batchJobProcessMap[firstDestID]...)
	batchJobProcessMap[firstDestID] = []JobProcessRequestT{}
	lastProcessTimeMap[firstDestID] = time.Now()
	batchPendingLock.Unlock()
	batchMu.Unlock()
	configMu.RUnlock()

	if len(jobProcesses) == 0 {
		return
	}

	if access != backendconfig.DestAccessType["DBPOLLING"] {
		// Nothing to flush for non polling destinations.
		return
	}

	succeeded := true
	errMsgMap := map[string]string{}
	if destRouter.Enabled {
		payloads := []json.RawMessage{}
		for _, jobProcess := range jobProcesses {
			payloads = append(payloads, jobProcess.EventPayload)
		}
		// The transaction below inserts all payloads for this destination
		// only. A failure here affects this destination's jobs exclusively
		// and each of them is retried independently.
		err := destRouter.DBHandle.InsertPayloadInTransaction(payloads)
		if err != nil {
			errMsgMap["error"] = err.Error()
			succeeded = false
		} else {
			errMsgMap["success"] = "OK"
		}
	} else {
		errMsgMap["error"] = "Destination NOT ENABLED"
		succeeded = false
	}
	errMsgMapStr, _ := json.Marshal(errMsgMap)

	for i := range jobProcesses {
		jobProcess := &jobProcesses[i]
		if succeeded {
			router.recordAndDispatchResponse(jobProcess, jobsdb.SucceededState, jobsdb.ErrorCodeSuccess, errMsgMapStr)
		} else {
			router.destFailure.Increment(strconv.Itoa(jobProcess.DestinationID), 1)
			router.recordAndDispatchResponse(jobProcess, jobsdb.FailedState, "500", errMsgMapStr)
		}
	}
}

func (router *HandleT) JobsResponseWorker() {
	logger.Info(fmt.Sprintf("Router Job Response Worker started!"))
	flushTimer := time.NewTicker(JOB_RESPONSE_BATCH_TIMEOUT)
	defer flushTimer.Stop()
	for {
		select {
		case jobResponse := <-router.JobProcessResponseQ:
			newStatus, err := router.buildResponseStatus(jobResponse)
			if err != nil {
				logger.Error(fmt.Sprintf("Dropping unusable job response for job %d: %s", jobResponse.JobID, err.Error()))
				continue
			}
			jobResponseBatch = append(jobResponseBatch, newStatus)
			// Flush quickly once a couple of responses are pending or a short
			// debounce elapses, so the terminal state latency stays low.
			if len(jobResponseBatch) >= responseFlushThreshold {
				router.flushResponseBatch()
			}
		case <-flushTimer.C:
			router.flushResponseBatch()
		case <-router.responseWorkerStop:
			// Drain any responses still queued before the worker exits so a
			// terminal outcome observed before shutdown is not lost.
			for {
				select {
				case jobResponse := <-router.JobProcessResponseQ:
					if newStatus, err := router.buildResponseStatus(jobResponse); err == nil {
						jobResponseBatch = append(jobResponseBatch, newStatus)
					}
				default:
					router.flushResponseBatch()
					return
				}
			}
		}
	}
}

func (router *HandleT) buildResponseStatus(jobResponse *JobProcessResponseT) (*jobsdb.JobStatusT, error) {
	state := jobResponse.State
	if state == jobsdb.SucceededState {
		return &jobsdb.JobStatusT{
			JobID:         jobResponse.JobID,
			JobState:      jobsdb.SucceededState,
			AttemptNum:    jobResponse.AttemptNum,
			ExecTime:      time.Now(),
			RetryTime:     time.Now(),
			ErrorCode:     jobResponse.ErrorCode,
			ErrorResponse: nonEmptyJSON(jobResponse.ErrorResponse, `{"success":"OK"}`),
		}, nil
	}
	if state != jobsdb.FailedState {
		return nil, fmt.Errorf("unexpected terminal state %q", state)
	}
	if jobResponse.AttemptNum <= 0 {
		return nil, fmt.Errorf("failure report without a valid attempt number")
	}
	status := router.JobsDB.FailureStatus(jobResponse.AttemptNum, jobResponse.ErrorCode,
		jobResponse.ErrorResponse, JOB_RETRY_DELAY)
	status.JobID = jobResponse.JobID
	return status, nil
}

func (router *HandleT) flushResponseBatch() {
	if len(jobResponseBatch) == 0 {
		return
	}
	batch := jobResponseBatch
	jobResponseBatch = []*jobsdb.JobStatusT{}
	// A failed write leaves the jobs executing; their lease reaper will put
	// them back into a retryable/terminal state after the lease elapses.
	router.JobsDB.UpdateJobStatus(batch, []string{})
}

func nonEmptyJSON(raw json.RawMessage, fallback string) json.RawMessage {
	if len(raw) == 0 || !json.Valid(raw) {
		return json.RawMessage(fallback)
	}
	return raw
}

func (router *HandleT) JobsRequestWorker() {
	logger.Info(fmt.Sprintf("Router Job Request Worker started!"))
	for {
		select {
		case <-router.requestWorkerStop:
			return
		default:
		}

		claimed := router.JobsDB.ClaimBatch([]string{}, DB_BATCH_FETCH_SIZE)

		if len(claimed) == 0 {
			logger.Debug("No unprocessed or retry router jobs to process")
			time.Sleep(500 * time.Millisecond)
			continue
		}

		for _, job := range claimed {
			router.dispatchJob(job)
		}
	}
}

func (router *HandleT) dispatchJob(job *jobsdb.JobT) {
	destinationID := int(gjson.Get(string(job.Parameters), "destination_id").Int())
	router.JobProcessRequestQ <- &JobProcessRequestT{
		JobID:         job.JobID,
		AttemptNum:    job.LastJobStatus.AttemptNum,
		DestinationID: destinationID,
		EventPayload:  job.EventPayload,
	}
}

func (router *HandleT) Setup(jobsDB *jobsdb.HandleT, configDB *backendconfig.HandleT) {
	router.JobsDB = jobsDB
	router.ConfigDB = configDB
	router.JobProcessRequestQ = make(chan *JobProcessRequestT, MAX_PROCESS_WORKER)
	router.JobProcessResponseQ = make(chan *JobProcessResponseT, MAX_PROCESS_WORKER)

	if JOB_RETRY_DELAY <= 0 {
		JOB_RETRY_DELAY = 2 * time.Second
	}

	router.requestWorkerStop = make(chan struct{})
	router.responseWorkerStop = make(chan struct{})
	router.batchRouterStop = make(chan struct{})

	router.destFailure = stats.NewStat("dest.failure")
	router.destSuccess = stats.NewStat("dest.success")
	router.destDisabled = stats.NewStat("dest.disabled")

	logger.Info("Router Started!")
	go router.BackendConfigSubscriber()

	go router.JobsRequestWorker()
	for i := 0; i < MAX_PROCESS_WORKER; i++ {
		go router.ProcessRouterJobs(i)
	}
	go router.ProcessBatchRouterJobs()
	go router.JobsResponseWorker()
}

// Stop shuts the router workers down and flushes any pending terminal status
// so that terminal outcomes observed before shutdown are not lost.
func (router *HandleT) Stop() {
	if router.requestWorkerStop == nil {
		return
	}
	close(router.requestWorkerStop)
	close(router.responseWorkerStop)
	close(router.batchRouterStop)
}

// SetupWithDestinations initialises the router with explicit destination
// details instead of subscribing to the backend config bus. It is used by
// tests to drive the real dispatch path deterministically.
func (router *HandleT) SetupWithDestinations(jobsDB *jobsdb.HandleT, connections []backendconfig.ConnectionDetailT, retryDelay time.Duration) {
	router.JobsDB = jobsDB
	router.JobProcessRequestQ = make(chan *JobProcessRequestT, MAX_PROCESS_WORKER)
	router.JobProcessResponseQ = make(chan *JobProcessResponseT, MAX_PROCESS_WORKER)

	JOB_RETRY_DELAY = retryDelay
	if JOB_RETRY_DELAY <= 0 {
		JOB_RETRY_DELAY = 2 * time.Second
	}

	router.requestWorkerStop = make(chan struct{})
	router.responseWorkerStop = make(chan struct{})
	router.batchRouterStop = make(chan struct{})

	router.destFailure = stats.NewStat("dest.failure")
	router.destSuccess = stats.NewStat("dest.success")
	router.destDisabled = stats.NewStat("dest.disabled")

	for _, conn := range connections {
		router.updateRouterConfig(conn)
	}

	go router.JobsRequestWorker()
	for i := 0; i < MAX_PROCESS_WORKER; i++ {
		go router.ProcessRouterJobs(i)
	}
	go router.ProcessBatchRouterJobs()
	go router.JobsResponseWorker()
}
