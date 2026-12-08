package processor

import (
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/araddon/dateparse"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"kassette.ai/kassette-server/backendconfig"
	"kassette.ai/kassette-server/gateway"
	"kassette.ai/kassette-server/integrations"
	"kassette.ai/kassette-server/integrations/anaplan"
	"kassette.ai/kassette-server/integrations/postgres"
	"kassette.ai/kassette-server/integrations/powerbi"
	jobsdb "kassette.ai/kassette-server/jobs"
	"kassette.ai/kassette-server/misc"
	"kassette.ai/kassette-server/sources"
	"kassette.ai/kassette-server/sources/camunda"
	srcpostgres "kassette.ai/kassette-server/sources/postgres"
	"kassette.ai/kassette-server/utils"
	"kassette.ai/kassette-server/utils/logger"
)

var (
	processSessions bool

	sessionThresholdInS    time.Duration
	sessionThresholdEvents int

	configSubscriberLock sync.RWMutex
	configInitialized    bool
	connectionMap        map[int]backendconfig.ConnectionDetailT
	rawDataDestinations  []string

	transformBatchSize int

	// processorBatchSize caps how many gateway jobs are claimed and
	// transformed in a single batch.
	processorBatchSize = 10

	// processorTransformRetryDelay is how long a gateway job waits before it
	// is retried after a transformation/destination fan-out failure.
	processorTransformRetryDelay = 2 * time.Second
)

type HandleT struct {
	gatewayDB      *jobsdb.HandleT
	routerDB       *jobsdb.HandleT
	batchRouterDB  *jobsdb.HandleT
	transformer    *transformerHandleT
	userJobListMap map[string][]*jobsdb.JobT
	userEventsMap  map[string][]interface{}
	userPQItemMap  map[string]*pqItemT
	userJobPQ      pqT
	userPQLock     sync.Mutex
	stopCh         chan struct{}
	stopOnce       sync.Once
}

func loadConfig() {
	processSessions = true
	rawDataDestinations = []string{"S3"}
	transformBatchSize = 10
}

// Setup initializes the module
func (proc *HandleT) Setup(gatewayDB *jobsdb.HandleT, routerDB *jobsdb.HandleT, batchRouterDB *jobsdb.HandleT) {
	loadConfig()

	proc.gatewayDB = gatewayDB
	proc.routerDB = routerDB
	proc.batchRouterDB = batchRouterDB
	proc.transformer = &transformerHandleT{}
	proc.userJobListMap = make(map[string][]*jobsdb.JobT)
	proc.userEventsMap = make(map[string][]interface{})
	proc.userPQItemMap = make(map[string]*pqItemT)
	proc.userJobPQ = make(pqT, 0)
	proc.stopCh = make(chan struct{})

	configInitialized = false

	proc.transformer.Setup()

	go backendConfigSubscriber()
	go proc.mainLoop()

	if processSessions {
		logger.Info("Starting session processor")
		go proc.createSessions()
	}
}

// Stop signals the processor loops to stop claiming new work.
func (proc *HandleT) Stop() {
	proc.stopOnce.Do(func() {
		if proc.stopCh != nil {
			close(proc.stopCh)
		}
	})
}

// SetupWithConnections initialises the processor with an explicit connection
// map instead of subscribing to the backend config bus. It is used by tests to
// drive the real processor loops deterministically.
func (proc *HandleT) SetupWithConnections(gatewayDB *jobsdb.HandleT, routerDB *jobsdb.HandleT,
	batchRouterDB *jobsdb.HandleT, connections []backendconfig.ConnectionDetailT) {
	loadConfig()

	proc.gatewayDB = gatewayDB
	proc.routerDB = routerDB
	proc.batchRouterDB = batchRouterDB
	proc.transformer = &transformerHandleT{}
	proc.userJobListMap = make(map[string][]*jobsdb.JobT)
	proc.userEventsMap = make(map[string][]interface{})
	proc.userPQItemMap = make(map[string]*pqItemT)
	proc.userJobPQ = make(pqT, 0)
	proc.stopCh = make(chan struct{})

	proc.transformer.Setup()

	configSubscriberLock.Lock()
	connectionMap = map[int]backendconfig.ConnectionDetailT{}
	for _, conn := range connections {
		connectionMap[conn.Connection.ID] = conn
	}
	configInitialized = true
	configSubscriberLock.Unlock()

	go proc.mainLoop()
	if processSessions {
		go proc.createSessions()
	}
}

// ProcessBatchForTest synchronously processes one already-claimed batch
// through the same fan-out path the processor loop uses.
func (proc *HandleT) ProcessBatchForTest(jobList []*jobsdb.JobT) {
	proc.processJobsForDest(jobList, nil)
}

func (proc *HandleT) mainLoop() {
	for {
		select {
		case <-proc.stopCh:
			logger.Info("Processor main loop stopped")
			return
		default:
		}

		if !configInitialized {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		batch := proc.gatewayDB.ClaimBatch([]string{gateway.CustomVal}, processorBatchSize)

		if len(batch) == 0 {
			logger.Debug("No unprocessed and retry jobs to process")
			time.Sleep(200 * time.Millisecond)
			continue
		}

		if processSessions {
			// The claim has already marked these jobs executing, so a
			// concurrent fetch cannot pick them up again.
			proc.addJobsToSessions(batch)
		} else {
			proc.processJobsForDest(batch, nil)
		}
	}
}

type connJobKey struct {
	connectionID int
	sourceJobID  int64
}

func (proc *HandleT) processJobsForDest(jobList []*jobsdb.JobT, parsedEventList [][]interface{}) {

	var destJobs []*jobsdb.JobT
	var destJobConnections []int
	var batchDestJobs []*jobsdb.JobT
	// eventsByDestConnJob groups fan-out payloads by (connection, gateway job)
	// so each resulting destination job is derivable from exactly one gateway
	// job.
	eventsByDestConnJob := make(map[connJobKey][]interface{})

	// Gateways jobs that were fanned out successfully...
	var succeededStatuses []*jobsdb.JobStatusT
	// ...and those whose fan-out failed for at least one connection.
	var failedStatuses []*jobsdb.JobStatusT

	// connectionFailure records, per connection, why its fan-out failed. Only
	// the connections that failed are affected; a job whose connections all
	// fanned out successfully is marked succeeded regardless of unrelated
	// connections failing in the same batch.
	var connectionFailure = make(map[int]string)
	jobConnections := make(map[int64][]int)
	// payloadParseFailure marks gateway jobs whose own payload could not be
	// parsed. Those jobs fail regardless of any connection.
	payloadParseFailure := make(map[int64]bool)

	totalEvents := 0

	for idx, batchEvent := range jobList {

		var eventList []interface{}
		var ok bool

		if parsedEventList == nil {
			eventList, ok = misc.ParseKassetteEventBatch(batchEvent.EventPayload)
		} else {
			eventList = parsedEventList[idx]
			ok = (eventList != nil)
		}

		requestIP := gjson.Get(string(batchEvent.EventPayload), "requestIP").Str
		connectionIDArr := gjson.Get(string(batchEvent.Parameters), "connection_id").Array()
		receivedAt := gjson.Get(string(batchEvent.EventPayload), "receivedAt").Time()

		if ok {
			for _, connectionIDResult := range connectionIDArr {
				connectionID := int(connectionIDResult.Int())
				configSubscriberLock.RLock()
				connection, exists := connectionMap[connectionID]
				configSubscriberLock.RUnlock()
				if !exists {
					connectionFailure[connectionID] = fmt.Sprintf("connection %d not found in backend config", connectionID)
					logger.Error(connectionFailure[connectionID])
					continue
				}
				if !connection.DestinationDetail.Destination.Enabled() {
					logger.Info(fmt.Sprintf("Destination %v is disabled.", connection.DestinationDetail.Destination.ID))
					continue
				}
				jobConnections[batchEvent.JobID] = append(jobConnections[batchEvent.JobID], connectionID)

				// Fan out each gateway job separately per connection so the
				// resulting destination job is derivable from that single
				// gateway job. This makes retries idempotent.
				connEvents := eventsByDestConnJob[connJobKey{connectionID, batchEvent.JobID}]

				//Iterate through all the events in the batch
				for _, singularEvent := range eventList {
					//We count this as one, not destination specific ones
					totalEvents++

					shallowEventCopy := make(map[string]interface{})
					singularEventMap, _ := singularEvent.(map[string]interface{})

					// set timestamp skew based on timestamp fields from SDKs
					originalTimestamp := getTimestampFromEvent(singularEventMap, "originalTimestamp")
					sentAt := getTimestampFromEvent(singularEventMap, "sentAt")

					shallowEventCopy["message"] = singularEventMap
					shallowEventCopy["request_ip"] = requestIP

					// set all timestamps in RFC3339 format
					shallowEventCopy["receivedAt"] = receivedAt.Format(time.RFC3339)
					shallowEventCopy["originalTimestamp"] = originalTimestamp.Format(time.RFC3339)
					shallowEventCopy["sentAt"] = sentAt.Format(time.RFC3339)
					shallowEventCopy["timestamp"] = receivedAt.Add(-sentAt.Sub(originalTimestamp)).Format(time.RFC3339)

					connEvents = append(connEvents, shallowEventCopy)
				}
				eventsByDestConnJob[connJobKey{connectionID, batchEvent.JobID}] = connEvents
			}
		} else {
			logger.Error(fmt.Sprintf("Error parsing event batch for job %d, possible invalid event list (empty or not JSON)", batchEvent.JobID))
			payloadParseFailure[batchEvent.JobID] = true
		}
	}

	//Now do the actual transformation. We call it in batches, once
	//per (connection, gateway job) pair.
	for key, destEventList := range eventsByDestConnJob {
		connectionID := key.connectionID
		//Call transform for this destination. Returns
		//the JSON we can send to the destination

		logger.Info(fmt.Sprintf("Transform input size: %d", len(destEventList)))
		configSubscriberLock.RLock()
		_, connExists := connectionMap[connectionID]
		if !connExists {
			configSubscriberLock.RUnlock()
			connectionFailure[connectionID] = fmt.Sprintf("connection %d no longer available", connectionID)
			continue
		}
		transformRule := connectionMap[connectionID].Connection.Transforms
		srcConfigData := connectionMap[connectionID].SourceDetail.Source.Config
		srcCatalogueName := connectionMap[connectionID].SourceDetail.Catalogue.Name
		destConfigData := connectionMap[connectionID].DestinationDetail.Destination.Config
		destCatalogueName := connectionMap[connectionID].DestinationDetail.Catalogue.Name

		var typeMapKassetteToDest map[string]string
		var destConverter integrations.TransformerHandleI
		var destSkipWithNoSchema bool
		var typeMapKassetteToSrc map[string]string
		var srcConverter sources.TransformerHandleI
		var srcSkipWithNoSchema bool

		switch destCatalogueName {
		case "Postgres":
			typeMapKassetteToDest = postgres.TypeMapKassetteToDest
			destConverter = &postgres.TransformerHandleT{}
			destSkipWithNoSchema = true
		case "PowerBI":
			typeMapKassetteToDest = powerbi.TypeMapKassetteToDest
			destConverter = &powerbi.TransformerHandleT{}
			destSkipWithNoSchema = false
		case "Anaplan":
			typeMapKassetteToDest = anaplan.TypeMapKassetteToDest
			destConverter = &anaplan.TransformerHandleT{}
			destSkipWithNoSchema = false
		}

		switch srcCatalogueName {
		case "Camunda":
			typeMapKassetteToSrc = sources.TypeMapKassetteToSrc
			srcConverter = &camunda.TransformerHandleT{}
			srcSkipWithNoSchema = false
		case "Camunda REST":
			typeMapKassetteToSrc = sources.TypeMapKassetteToSrc
			srcConverter = &camunda.TransformerHandleT{}
			srcSkipWithNoSchema = false
		case "Postgres":
			typeMapKassetteToSrc = sources.TypeMapKassetteToSrc
			srcConverter = &srcpostgres.TransformerHandleT{}
			srcSkipWithNoSchema = false
		}

		configSubscriberLock.RUnlock()
		response := proc.transformer.Transform(destEventList, transformRule, destConfigData, destConverter, typeMapKassetteToDest, destSkipWithNoSchema, srcConfigData, srcConverter, typeMapKassetteToSrc, srcSkipWithNoSchema, transformBatchSize)
		destTransformEventList := response.Events
		logger.Info(fmt.Sprintf("Transform output size: %d", len(response.Events)))

		if !response.Success {
			connectionFailure[connectionID] = "event transformation failed"
			logger.Error(fmt.Sprintf("Error in transformation for connection %v", connectionID))
			continue
		}

		destEventJSON, err := json.Marshal(destTransformEventList)
		if err != nil {
			connectionFailure[connectionID] = fmt.Sprintf("transformed event could not be marshalled: %s", err.Error())
			logger.Error(fmt.Sprintf("Error marshalling transformed event %v", err))
			continue
		}

		//Need to replace UUID his with messageID from client
		configSubscriberLock.RLock()
		destination := connectionMap[connectionID].DestinationDetail.Destination
		source := connectionMap[connectionID].SourceDetail.Source
		configSubscriberLock.RUnlock()
		// The job UUID is derived deterministically from the source gateway
		// job and the connection. If the gateway job is retried, the same
		// destination job UUID is produced and StoreWithDedup skips the
		// duplicate instead of inserting the events twice.
		id := fanoutJobUUID(key.sourceJobID, connectionID, source.ID, destination.ID)
		newJob := jobsdb.JobT{
			UUID:         id,
			Parameters:   []byte(fmt.Sprintf(`{"destination_id": "%v", "source_id": "%v"}`, destination.ID, source.ID)),
			CreatedAt:    time.Now(),
			ExpireAt:     time.Now(),
			CustomVal:    "",
			EventPayload: destEventJSON,
		}
		if misc.Contains(rawDataDestinations, newJob.CustomVal) {
			batchDestJobs = append(batchDestJobs, &newJob)
		} else {
			destJobs = append(destJobs, &newJob)
			destJobConnections = append(destJobConnections, connectionID)
		}
	}

	if len(destJobs) > 0 {
		// Deduplicated so that a retried gateway job does not fan out a
		// connection that already had its destination job stored.
		errorMessagesMap, _ := proc.routerDB.StoreWithDedup(destJobs)
		for i, job := range destJobs {
			if errMsg, ok := errorMessagesMap[job.UUID]; ok && errMsg != "" {
				connectionID := destJobConnections[i]
				connectionFailure[connectionID] = fmt.Sprintf("destination job could not be stored: %s", errMsg)
			}
		}
	}
	if len(batchDestJobs) > 0 {
		proc.batchRouterDB.StoreWithDedup(batchDestJobs)
	}

	// Build one status per gateway job, based solely on the connections that
	// job targeted. A failure on one connection never marks an unrelated
	// job failed.
	for _, batchEvent := range jobList {
		jobFailed := false
		failureReason := ""
		if payloadParseFailure[batchEvent.JobID] {
			jobFailed = true
			failureReason = "event payload could not be parsed"
		}
		for _, connectionID := range jobConnections[batchEvent.JobID] {
			if reason, bad := connectionFailure[connectionID]; bad {
				jobFailed = true
				failureReason = reason
				break
			}
		}

		if jobFailed {
			errBytes, _ := json.Marshal(map[string]interface{}{
				"error":  "failed to fan out events to all connections",
				"reason": failureReason,
			})
			status := proc.gatewayDB.FailureStatus(batchEvent.LastJobStatus.AttemptNum,
				"500", errBytes, processorTransformRetryDelay)
			status.JobID = batchEvent.JobID
			failedStatuses = append(failedStatuses, status)
		} else {
			status := proc.gatewayDB.FailureStatus(batchEvent.LastJobStatus.AttemptNum,
				"", nil, 0)
			status.JobState = jobsdb.SucceededState
			status.ErrorCode = jobsdb.ErrorCodeSuccess
			status.ErrorResponse = []byte(`{"success":"OK"}`)
			status.JobID = batchEvent.JobID
			succeededStatuses = append(succeededStatuses, status)
		}
	}

	statusList := append(succeededStatuses, failedStatuses...)
	logger.Info(fmt.Sprintf("Updating gateway job status for %d jobs (%d succeeded, %d failed)",
		len(statusList), len(succeededStatuses), len(failedStatuses)))
	proc.gatewayDB.UpdateJobStatus(statusList, []string{gateway.CustomVal})
}

// fanoutJobUUID derives a stable destination-job UUID from the source gateway
// job and the connection it is fanned out to. Determinism lets the router DB
// deduplicate a destination job when a gateway job is retried after a partial
// fan-out, instead of writing the same events twice.
func fanoutJobUUID(sourceJobID int64, connectionID int, sourceID, destinationID int) uuid.UUID {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("kassette-fanout:%d:%d:%d:%d", sourceJobID, connectionID, sourceID, destinationID)))
}

func getTimestampFromEvent(event map[string]interface{}, field string) time.Time {
	var timestamp time.Time
	var err error
	if _, ok := event[field]; ok {
		timestampStr, typecasted := event[field].(string)
		if typecasted {
			timestamp, err = dateparse.ParseAny(timestampStr)
		}
		if !typecasted || err != nil {
			timestamp = time.Now()
		}
	} else {
		timestamp = time.Now()
	}
	return timestamp
}

func (proc *HandleT) addJobsToSessions(jobList []*jobsdb.JobT) {

	logger.Debug(fmt.Sprintf("Adding %d jobs to sessions", len(jobList)))

	proc.userPQLock.Lock()

	//List of users whose jobs need to be processed
	processUserIDs := make(map[string]bool)

	for _, job := range jobList {
		//Append to job to list. If over threshold, just process them
		eventList, ok := misc.ParseKassetteEventBatch(job.EventPayload)
		if !ok {
			//bad event
			failedPayload, _ := job.EventPayload.MarshalJSON()
			logger.Error(fmt.Sprintf("Failed to parse event: %v", failedPayload))
			continue
		}
		userID, ok := misc.GetKassetteEventUserID(eventList)
		if !ok {
			//logger.Error("Failed to get userID for job")
			//continue
			logger.Info("Failed to get userID for job, setting to default")
			userID = "default"
		}
		_, ok = proc.userJobListMap[userID]
		if !ok {
			proc.userJobListMap[userID] = make([]*jobsdb.JobT, 0)
			proc.userEventsMap[userID] = make([]interface{}, 0)
		}
		//Add the job to the userID specific lists
		proc.userJobListMap[userID] = append(proc.userJobListMap[userID], job)
		proc.userEventsMap[userID] = append(proc.userEventsMap[userID], eventList...)
		//If we have enough events from that user, we process jobs
		if len(proc.userEventsMap[userID]) > sessionThresholdEvents {
			processUserIDs[userID] = true
		}
		pqItem, ok := proc.userPQItemMap[userID]
		if !ok {
			pqItem := &pqItemT{
				userID: userID,
				lastTS: time.Now(),
				index:  -1,
			}
			proc.userPQItemMap[userID] = pqItem
			proc.userJobPQ.Add(pqItem)
		} else {
			misc.Assert(pqItem.index != -1)
			proc.userJobPQ.Update(pqItem, time.Now())
		}
	}

	if len(processUserIDs) > 0 {
		userJobsToProcess := make(map[string][]*jobsdb.JobT)
		userEventsToProcess := make(map[string][]interface{})
		logger.Info("Post Add Processing")

		//We clear the data structure for these users
		for userID := range processUserIDs {
			userJobsToProcess[userID] = proc.userJobListMap[userID]
			userEventsToProcess[userID] = proc.userEventsMap[userID]
			delete(proc.userJobListMap, userID)
			delete(proc.userEventsMap, userID)
			proc.userJobPQ.Remove(proc.userPQItemMap[userID])
			delete(proc.userPQItemMap, userID)
		}
		logger.Info("Processing")
		proc.Print()
		//We release the block before actually processing
		proc.userPQLock.Unlock()
		proc.processUserJobs(userJobsToProcess, userEventsToProcess)
		return
	}
	proc.userPQLock.Unlock()
}

func backendConfigSubscriber() {
	ch := make(chan utils.DataEvent)
	backendconfig.Subscribe(ch)
	for {
		config := <-ch
		configSubscriberLock.Lock()
		detail := config.Data.(backendconfig.ConnectionDetailsT)
		connectionMap = map[int]backendconfig.ConnectionDetailT{}
		for _, conn := range detail.Connections {
			connection := conn.Connection
			connectionMap[connection.ID] = conn
		}
		configInitialized = true
		configSubscriberLock.Unlock()
	}
}

// Print the internal structure
func (proc *HandleT) Print() {

	log.Println("PriorityQueue")
	proc.userJobPQ.Print()
	log.Println("JobList")
	for k, v := range proc.userJobListMap {
		log.Println(k, ":", len(v))
	}
	log.Println("EventLength")
	for k, v := range proc.userEventsMap {
		log.Println(k, ":", len(v))
	}
	log.Println("PQItem")
	for k, v := range proc.userPQItemMap {
		log.Println(k, ":", *v)
	}
}

func (proc *HandleT) processUserJobs(userJobs map[string][]*jobsdb.JobT, userEvents map[string][]interface{}) {

	misc.Assert(len(userEvents) == len(userJobs))

	// Each gateway job is processed with its own payload. Earlier the events of
	// an entire user's session were merged onto the first job, which made a
	// retry of that single job silently drop the events that had belonged to
	// the other jobs in the session. Processing each job independently keeps
	// every event tied to the job that owns it, so retries and fan-out
	// deduplication stay correct.
	var allJobs []*jobsdb.JobT
	for userID := range userJobs {
		allJobs = append(allJobs, userJobs[userID]...)
	}
	sort.Slice(allJobs, func(i, j int) bool { return allJobs[i].JobID < allJobs[j].JobID })

	proc.processJobsForDest(allJobs, nil)
}

// We create sessions (of individul events) from set of input jobs  from a user
// Those sesssion events are transformed and we have a transformed set of
// events that must be processed further via destination specific transformations
// (in processJobsForDest). This function creates jobs from eventList
func createUserTransformedJobsFromEvents(transformUserEventList []interface{},
	userIDList []string, userJobs map[string][]*jobsdb.JobT) ([]*jobsdb.JobT, [][]interface{}) {

	transJobList := make([]*jobsdb.JobT, 0)
	transEventList := make([][]interface{}, 0)
	misc.Assert(len(transformUserEventList) == len(userIDList))
	for idx, userID := range userIDList {
		userEvents := transformUserEventList[idx]
		userEventsList, ok := userEvents.([]interface{})
		misc.Assert(ok)
		for idx, job := range userJobs[userID] {
			//We put all the transformed event on the first job
			//and empty out the remaining payloads
			transJobList = append(transJobList, job)
			if idx == 0 {
				transEventList = append(transEventList, userEventsList)
			} else {
				transEventList = append(transEventList, nil)
			}
		}
	}
	return transJobList, transEventList
}

func (proc *HandleT) createSessions() {

	for {
		proc.userPQLock.Lock()
		//Now jobs
		if proc.userJobPQ.Len() == 0 {
			proc.userPQLock.Unlock()
			time.Sleep(10 * time.Millisecond)
			continue
		}

		//Enough time hasn't transpired since last
		oldestItem := proc.userJobPQ.Top()
		if time.Since(oldestItem.lastTS) < time.Duration(sessionThresholdInS) {
			proc.userPQLock.Unlock()
			sleepTime := time.Duration(sessionThresholdInS) - time.Since(oldestItem.lastTS)
			logger.Debug(fmt.Sprint("Sleeping", sleepTime.String()))
			time.Sleep(sleepTime)
			continue
		}

		userJobsToProcess := make(map[string][]*jobsdb.JobT)
		userEventsToProcess := make(map[string][]interface{})
		//Find all jobs that need to be processed
		for {
			if proc.userJobPQ.Len() == 0 {
				break
			}
			oldestItem := proc.userJobPQ.Top()
			if time.Since(oldestItem.lastTS) > time.Duration(sessionThresholdInS) {
				userID := oldestItem.userID
				pqItem, ok := proc.userPQItemMap[userID]
				misc.Assert(ok && pqItem == oldestItem)
				userJobsToProcess[userID] = proc.userJobListMap[userID]
				userEventsToProcess[userID] = proc.userEventsMap[userID]
				//Clear from the map
				delete(proc.userJobListMap, userID)
				delete(proc.userEventsMap, userID)
				proc.userJobPQ.Remove(proc.userPQItemMap[userID])
				delete(proc.userPQItemMap, userID)
				continue
			}
			break
		}
		proc.userPQLock.Unlock()
		if len(userJobsToProcess) > 0 {
			proc.processUserJobs(userJobsToProcess, userEventsToProcess)
		} else {
			logger.Debug("No jobs to process")
		}
	}
}
