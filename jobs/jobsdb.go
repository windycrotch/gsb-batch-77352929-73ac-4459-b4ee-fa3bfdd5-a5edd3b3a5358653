package jobsdb

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"github.com/bugsnag/bugsnag-go"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"github.com/spf13/viper"
	"kassette.ai/kassette-server/utils/logger"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type JobT struct {
	UUID          uuid.UUID       `json:"UUID"`
	JobID         int64           `json:"JobID"`
	UserID        string          `json:"UserID"`
	CreatedAt     time.Time       `json:"CreatedAt"`
	ExpireAt      time.Time       `json:"ExpireAt"`
	CustomVal     string          `json:"CustomVal"`
	EventCount    int             `json:"EventCount"`
	EventPayload  json.RawMessage `json:"EventPayload"`
	PayloadSize   int64           `json:"PayloadSize"`
	LastJobStatus JobStatusT      `json:"LastJobStatus"`
	Parameters    json.RawMessage `json:"Parameters"`
	WorkspaceId   string          `json:"WorkspaceId"`
}

type JobStatusT struct {
	JobID         int64           `json:"JobID"`
	JobState      string          `json:"JobState"` // ENUM waiting, executing, succeeded, waiting_retry,  failed, aborted, migrating, migrated, wont_migrate
	AttemptNum    int             `json:"AttemptNum"`
	ExecTime      time.Time       `json:"ExecTime"`
	RetryTime     time.Time       `json:"RetryTime"`
	ErrorCode     string          `json:"ErrorCode"`
	ErrorResponse json.RawMessage `json:"ErrorResponse"`
	Parameters    json.RawMessage `json:"Parameters"`
	JobParameters json.RawMessage `json:"-"`
	WorkspaceId   string          `json:"WorkspaceId"`
}

type JobHealthT struct {
	SourceName        string          `json:"source_name"`
	DestinationName   string          `json:"destination_name"`
	AttemptNum        int             `json:"attempt_num"`
	DestinationConfig json.RawMessage `json:"destination_config"`
	ErrorResponse     json.RawMessage `json:"error_response"`
	Payload           json.RawMessage `json:"payload"`
	ExecTime          time.Time       `json:"exec_time"`
}

// constants for JobStatusT JobState
const (
	SucceededState    = "succeeded"
	FailedState       = "failed"
	ExecutingState    = "executing"
	AbortedState      = "aborted"
	WaitingState      = "waiting"
	WaitingRetryState = "waiting_retry"
	InternalState     = "NP"
)

// OwnerType for this jobsdb instance
type OwnerType string

const (
	// Read : Only Reader of this jobsdb instance
	Read OwnerType = "READ"
	// Write : Only Writer of this jobsdb instance
	Write OwnerType = "WRITE"
	// ReadWrite : Reader and Writer of this jobsdb instance
	ReadWrite OwnerType = ""
)

type HandleT struct {
	dbHandle         *sql.DB
	ownerType        OwnerType
	tablePrefix      string
	datasetList      []dataSetT
	datasetRangeList []dataSetRangeT

	MinDSRetentionPeriod time.Duration
	MaxDSRetentionPeriod time.Duration

	newDSCreationTime             time.Time
	isStatNewDSPeriodInitialized  bool
	dsDropTime                    time.Time
	isStatDropDSPeriodInitialized bool

	writeCapacity      chan struct{}
	readCapacity       chan struct{}
	enableWriterQueue  bool
	enableReaderQueue  bool
	clearAll           bool
	softDeletion       bool
	dsLimit            *int
	maxReaders         int
	maxWriters         int
	maxOpenConnections int
	analyzeThreshold   int
	MaxDSSize          *int
	maxDSJobs          int
	maxRetryNumber     int
	backgroundCancel   context.CancelFunc
	dsMigrationLock    sync.RWMutex

	maxBackupRetryTime time.Duration

	// skipSetupDBSetup is useful for testing as we mock the database client
	// TODO: Remove this flag once we have test setup that uses real database
	skipSetupDBSetup bool

	// TriggerAddNewDS, TriggerMigrateDS is useful for triggering addNewDS to run from tests.
	// TODO: Ideally we should refactor the code to not use this override.
	TriggerAddNewDS  func() <-chan time.Time
	TriggerMigrateDS func() <-chan time.Time
	migrateDSTimeout time.Duration

	TriggerRefreshDS func() <-chan time.Time
	refreshDSTimeout time.Duration

	lifecycle struct {
		mu      sync.Mutex
		started bool
	}

	// ExecutingLeaseTimeout bounds how long a job may stay in the executing
	// state before another process is allowed to take it over. Jobs left
	// executing by a crashed process are recovered when the process starts.
	ExecutingLeaseTimeout time.Duration

	// reaperCancel stops the background job-state reaper on shutdown.
	reaperCancel context.CancelFunc
	reaperWG     sync.WaitGroup

	// storeLock serializes Store calls so that the active dataset cannot be
	// swapped out from under a batch insert.
	storeLock sync.Mutex
}

// JobStateReasons are the stable, machine readable error codes written to the
// job status table when the state machine takes an autonomous decision.
const (
	ErrorCodeSuccess         = "200"
	ErrorCodeRetryExhausted  = "max_retries_exceeded"
	ErrorCodeLeaseExpired    = "executing_lease_expired"
	ErrorCodeConfigNotLoaded = "connection_config_unavailable"
)

// MaxRetryNumber is the number of attempts after which a job is moved to the
// terminal aborted state instead of being retried again.
func (jd *HandleT) MaxRetryNumber() int {
	if jd.maxRetryNumber <= 0 {
		return 10
	}
	return jd.maxRetryNumber
}

// IsTerminalState returns true for states after which a job will never be
// picked up again by the processor/router loops.
func IsTerminalState(state string) bool {
	return state == SucceededState || state == AbortedState
}

// FailureStatus converts a failed attempt into a job status. Once the attempt
// has reached the retry limit the job is moved to the terminal aborted state
// and the last error is preserved so that the reason is readable.
func (jd *HandleT) FailureStatus(attempt int, errorCode string, errorResponse json.RawMessage, retryDelay time.Duration) *JobStatusT {
	now := time.Now()
	retryTime := now.Add(retryDelay)
	if attempt >= jd.MaxRetryNumber() {
		reason := struct {
			Error        string          `json:"error"`
			Reason       string          `json:"reason"`
			Retryable    bool            `json:"retryable"`
			Attempts     int             `json:"attempts"`
			ErrorCode    string          `json:"error_code"`
			LastResponse json.RawMessage `json:"last_error_response"`
		}{
			Error:        "job exceeded the maximum number of attempts",
			Reason:       fmt.Sprintf("job was retried %d times (limit %d) and will not be retried again", attempt, jd.MaxRetryNumber()),
			Retryable:    false,
			Attempts:     attempt,
			ErrorCode:    errorCode,
			LastResponse: normalizeErrorResponse(errorResponse),
		}
		reasonBytes, _ := json.Marshal(reason)
		return &JobStatusT{
			JobState:      AbortedState,
			AttemptNum:    attempt,
			ExecTime:      now,
			RetryTime:     now,
			ErrorCode:     ErrorCodeRetryExhausted,
			ErrorResponse: reasonBytes,
		}
	}
	return &JobStatusT{
		JobState:      FailedState,
		AttemptNum:    attempt,
		ExecTime:      now,
		RetryTime:     retryTime,
		ErrorCode:     errorCode,
		ErrorResponse: normalizeErrorResponse(errorResponse),
	}
}

func normalizeErrorResponse(errorResponse json.RawMessage) json.RawMessage {
	if len(errorResponse) == 0 || !json.Valid(errorResponse) {
		return json.RawMessage(`{"error":"job processing failed"}`)
	}
	return errorResponse
}


// The struct fields need to be exposed to JSON package
type dataSetT struct {
	JobTable       string `json:"job"`
	JobStatusTable string `json:"status"`
	Index          string `json:"index"`
}

type dataSetRangeT struct {
	minJobID  int64
	maxJobID  int64
	startTime int64
	endTime   int64
	ds        dataSetT
}

/*
Setup is used to initialize the HandleT structure.
clearAll = True means it will remove all existing tables
tablePrefix must be unique and is used to separate
multiple users of JobsDB
dsRetentionPeriod = A DS is not deleted if it has some activity
in the retention time
*/
func (jd *HandleT) Setup(clearAll bool, tablePrefix string, retentionPeriod time.Duration, toBackup bool, softDeletion bool) {

	var err error
	psqlInfo := GetConnectionString()

	jd.tablePrefix = tablePrefix
	jd.softDeletion = softDeletion
	jd.maxRetryNumber = viper.GetInt("jobdb.maxRetryNumber")
	jd.ExecutingLeaseTimeout = viper.GetDuration("jobdb.executingLeaseTimeout")
	if jd.ExecutingLeaseTimeout <= 0 {
		jd.ExecutingLeaseTimeout = 30 * time.Second
	}
	//jd.dsRetentionPeriod = retentionPeriod
	//jd.toBackup = toBackup
	//jd.dsEmptyResultCache = map[dataSetT]map[string]map[string]bool{}

	jd.dbHandle, err = sql.Open("postgres", psqlInfo)
	if err != nil {
		logger.Fatal(fmt.Sprintf("Failed to open DB connection", err))
	}

	err = jd.dbHandle.Ping()
	if err != nil {
		logger.Fatal(fmt.Sprintf("Failed to ping DB. ", err, psqlInfo))
		bugsnag.Notify(err)
	} else {
		logger.Info("Connected to DB")
	}

	jd.setupEnumTypes(psqlInfo)

	jd.getDSList(true)

	//If no DS present, add one
	// this will be configurable in the future
	if len(jd.datasetList) == 0 {
		jd.addNewDS(true, dataSetT{}, 1)
		jd.getDSList(true)
	}

	jd.RecoverExecutingJobs()

	// If softDeletion flag is set to true,
	// this jobsDB is determined to be cleaned up regularly.
	if jd.softDeletion {
		jd.maxDSJobs = viper.GetInt("jobdb.maxDSJobs")
		go jd.clearProcessedJobs()
	}
}

func GetConnectionString() string {
	return fmt.Sprintf("host=%s port=%s user=%s "+
		"password=%s dbname=%s sslmode=disable",
		viper.GetString("database.host"),
		viper.GetString("database.port"),
		viper.GetString("database.user"),
		viper.GetString("database.password"),
		viper.GetString("database.name"))
}

// RecoverExecutingJobs converts jobs left in the executing state by a
// previous (crashed) process into a retryable or terminal state.
//
// Historically this function deleted the executing status row, which left the
// job with no status at all: it was then re-selected forever by
// GetUnprocessed and could never reach a terminal state. Instead of deleting
// anything, we append a proper status row:
//
//   - jobs that still have attempts left are put back into the failed state
//     with a retry time in the past, so they are immediately eligible for
//     pickup and are retried,
//   - jobs that already exhausted their retry budget are moved to the terminal
//     aborted state with a readable reason.
//
// This is safe at process start: it only runs while no processors are
// consuming the datasets yet.
func (jd *HandleT) RecoverExecutingJobs() {
	jd.dsMigrationLock.RLock()
	dsList := jd.getDSList(false)
	jd.dsMigrationLock.RUnlock()
	if len(dsList) == 0 {
		return
	}

	recovered := 0
	aborted := 0
	for _, ds := range dsList {
		rows, err := jd.dbHandle.Query(fmt.Sprintf(`SELECT job_id, attempt, exec_time, retry_time, error_code, error_response
			FROM %[1]s WHERE id IN (SELECT MAX(id) FROM %[1]s GROUP BY job_id) AND job_state = $1`,
			ds.JobStatusTable), ExecutingState)
		if err != nil {
			logger.Error(fmt.Sprintf("Failed to query executing jobs from %s. Error: %s", ds.JobStatusTable, err.Error()))
			continue
		}

		var statuses []*JobStatusT
		for rows.Next() {
			var jobID int64
			var attempt sql.NullInt64
			var execTime, retryTime sql.NullTime
			var errorCode sql.NullString
			var errorResponse json.RawMessage
			if err := rows.Scan(&jobID, &attempt, &execTime, &retryTime, &errorCode, &errorResponse); err != nil {
				logger.Error(fmt.Sprintf("Failed to scan executing job status. Error: %s", err.Error()))
				continue
			}
			attemptNum := int(attempt.Int64)
			if attemptNum <= 0 {
				attemptNum = 1
			}
			lastExecTime := execTime.Time
			if !execTime.Valid {
				lastExecTime = time.Now()
			}
			reason := struct {
				Error        string `json:"error"`
				Reason       string `json:"reason"`
				LastExecTime string `json:"last_exec_time"`
				Attempts     int    `json:"attempts"`
			}{
				Error:        "job was left executing after previous process exited",
				Reason:       "executing lease expired during process restart; job was re-queued for processing",
				LastExecTime: lastExecTime.UTC().Format(time.RFC3339),
				Attempts:     attemptNum,
			}
			reasonBytes, _ := json.Marshal(reason)

			if attemptNum >= jd.MaxRetryNumber() {
				aborted++
				statuses = append(statuses, &JobStatusT{
					JobID:         jobID,
					JobState:      AbortedState,
					AttemptNum:    attemptNum,
					ExecTime:      time.Now(),
					RetryTime:     time.Now(),
					ErrorCode:     ErrorCodeLeaseExpired,
					ErrorResponse: reasonBytes,
				})
			} else {
				recovered++
				statuses = append(statuses, &JobStatusT{
					JobID:         jobID,
					JobState:      FailedState,
					AttemptNum:    attemptNum,
					ExecTime:      time.Now(),
					RetryTime:     time.Now(),
					ErrorCode:     ErrorCodeLeaseExpired,
					ErrorResponse: reasonBytes,
				})
			}
		}
		rows.Close()

		if len(statuses) == 0 {
			continue
		}
		if err := jd.updateJobStatusDS(ds, statuses, nil); err != nil {
			logger.Error(fmt.Sprintf("Failed to recover executing jobs in %s. Error: %s", ds.JobStatusTable, err.Error()))
			continue
		}
	}
	logger.Info(fmt.Sprintf("Recovered %d executing jobs for retry and aborted %d jobs that exhausted retries", recovered, aborted))
}

// StartExecutingJobReaper starts a background loop that periodically reclaims
// jobs whose executing lease has expired. This bounds the time an in-flight
// job can remain in the executing state to ExecutingLeaseTimeout even if the
// owning worker never reports a terminal state.
func (jd *HandleT) StartExecutingJobReaper(interval time.Duration) {
	if jd.ExecutingLeaseTimeout <= 0 {
		jd.ExecutingLeaseTimeout = 30 * time.Second
	}
	if interval <= 0 {
		interval = jd.ExecutingLeaseTimeout / 3
		if interval < time.Second {
			interval = time.Second
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	jd.reaperCancel = cancel
	jd.reaperWG.Add(1)
	go func() {
		defer jd.reaperWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				jd.reapExpiredExecutingJobs()
			}
		}
	}()
}

// StopExecutingJobReaper stops the background reaper started by
// StartExecutingJobReaper. It is safe to call multiple times.
func (jd *HandleT) StopExecutingJobReaper() {
	if jd.reaperCancel != nil {
		jd.reaperCancel()
		jd.reaperWG.Wait()
		jd.reaperCancel = nil
	}
}

func (jd *HandleT) reapExpiredExecutingJobs() {
	jd.dsMigrationLock.RLock()
	dsList := jd.getDSList(false)
	jd.dsMigrationLock.RUnlock()
	if len(dsList) == 0 {
		return
	}
	cutoff := time.Now().Add(-jd.ExecutingLeaseTimeout)
	for _, ds := range dsList {
		rows, err := jd.dbHandle.Query(fmt.Sprintf(`SELECT job_id, attempt FROM %[1]s
			WHERE id IN (SELECT MAX(id) FROM %[1]s GROUP BY job_id) AND job_state = $1
			AND (exec_time IS NULL OR exec_time < $2)`, ds.JobStatusTable), ExecutingState, cutoff)
		if err != nil {
			logger.Error(fmt.Sprintf("Failed to query expired executing jobs from %s. Error: %s", ds.JobStatusTable, err.Error()))
			continue
		}
		var statuses []*JobStatusT
		for rows.Next() {
			var jobID int64
			var attempt sql.NullInt64
			if err := rows.Scan(&jobID, &attempt); err != nil {
				continue
			}
			attemptNum := int(attempt.Int64)
			if attemptNum <= 0 {
				attemptNum = 1
			}
			reasonBytes, _ := json.Marshal(map[string]interface{}{
				"error":    "executing lease expired",
				"reason":   fmt.Sprintf("job stayed executing for longer than %s and is being reclaimed", jd.ExecutingLeaseTimeout),
				"attempts": attemptNum,
			})
			state := FailedState
			code := ErrorCodeLeaseExpired
			if attemptNum >= jd.MaxRetryNumber() {
				state = AbortedState
				code = ErrorCodeRetryExhausted
			}
			statuses = append(statuses, &JobStatusT{
				JobID:         jobID,
				JobState:      state,
				AttemptNum:    attemptNum,
				ExecTime:      time.Now(),
				RetryTime:     time.Now(),
				ErrorCode:     code,
				ErrorResponse: reasonBytes,
			})
		}
		rows.Close()
		if len(statuses) == 0 {
			continue
		}
		if err := jd.updateJobStatusDS(ds, statuses, nil); err != nil {
			logger.Error(fmt.Sprintf("Failed to reap expired executing jobs in %s. Error: %s", ds.JobStatusTable, err.Error()))
		} else {
			logger.Info(fmt.Sprintf("Reclaimed %d jobs whose executing lease expired in %s", len(statuses), ds.JobStatusTable))
		}
	}
}

// DropAllTablesForTest removes every dataset table owned by this handle. It is
// only used by tests to clean up isolated namespaces.
func (jd *HandleT) DropAllTablesForTest() {
	jd.dsMigrationLock.Lock()
	defer jd.dsMigrationLock.Unlock()
	dsList := jd.getDSList(false)
	for _, ds := range dsList {
		jd.dbHandle.Exec(fmt.Sprintf("DROP TABLE IF EXISTS %s CASCADE", ds.JobStatusTable))
		jd.dbHandle.Exec(fmt.Sprintf("DROP TABLE IF EXISTS %s CASCADE", ds.JobTable))
	}
	jd.datasetList = nil
}

// SetExecutingLeaseTimeoutForTest overrides the executing lease timeout.
func (jd *HandleT) SetExecutingLeaseTimeoutForTest(timeout time.Duration) {
	jd.ExecutingLeaseTimeout = timeout
}

func (jd *HandleT) LatestJobStatesForTest() map[int64]JobStateForTest {
	jd.dsMigrationLock.RLock()
	dsList := jd.getDSList(false)
	jd.dsMigrationLock.RUnlock()

	out := make(map[int64]JobStateForTest)
	for _, ds := range dsList {
		rows, err := jd.dbHandle.Query(fmt.Sprintf(`SELECT job_id, job_state, attempt, error_code, error_response, exec_time
			FROM %[1]s WHERE id IN (SELECT MAX(id) FROM %[1]s GROUP BY job_id)`, ds.JobStatusTable))
		if err != nil {
			continue
		}
		for rows.Next() {
			var jobID int64
			var state, errorCode sql.NullString
			var attempt sql.NullInt64
			var errorResponse json.RawMessage
			var execTime sql.NullTime
			if err := rows.Scan(&jobID, &state, &attempt, &errorCode, &errorResponse, &execTime); err != nil {
				continue
			}
			out[jobID] = JobStateForTest{
				JobID:      jobID,
				State:      state.String,
				Attempt:    int(attempt.Int64),
				ErrorCode:  errorCode.String,
				ErrMessage: string(errorResponse),
				ExecTime:   execTime.Time,
			}
		}
		rows.Close()
	}
	return out
}

// LatestJobStatesByUUIDForTest returns the latest status of every job keyed by
// the job UUID, which lets tests correlate jobs they stored (whose row IDs are
// assigned by the database) with their terminal state.
func (jd *HandleT) LatestJobStatesByUUIDForTest() map[uuid.UUID]JobStateForTest {
	jd.dsMigrationLock.RLock()
	dsList := jd.getDSList(false)
	jd.dsMigrationLock.RUnlock()

	out := make(map[uuid.UUID]JobStateForTest)
	for _, ds := range dsList {
		rows, err := jd.dbHandle.Query(fmt.Sprintf(`SELECT j.job_id, j.uuid, s.job_state, s.attempt, s.error_code, s.error_response, s.exec_time, j.created_at
			FROM %[1]s j JOIN %[2]s s ON s.job_id = j.job_id
			WHERE s.id IN (SELECT MAX(id) FROM %[2]s GROUP BY job_id)`,
			ds.JobTable, ds.JobStatusTable))
		if err != nil {
			continue
		}
		for rows.Next() {
			var jobID int64
			var jobUUID uuid.UUID
			var state, errorCode sql.NullString
			var attempt sql.NullInt64
			var errorResponse json.RawMessage
			var execTime sql.NullTime
			var createdAt sql.NullTime
			if err := rows.Scan(&jobID, &jobUUID, &state, &attempt, &errorCode, &errorResponse, &execTime, &createdAt); err != nil {
				continue
			}
			out[jobUUID] = JobStateForTest{
				JobID:      jobID,
				UUID:       jobUUID,
				State:      state.String,
				Attempt:    int(attempt.Int64),
				ErrorCode:  errorCode.String,
				ErrMessage: string(errorResponse),
				ExecTime:   execTime.Time,
				CreatedAt:  createdAt.Time,
			}
		}
		rows.Close()
	}
	return out
}

type JobStateForTest struct {
	JobID      int64
	UUID       uuid.UUID
	State      string
	Attempt    int
	ErrorCode  string
	ErrMessage string
	ExecTime   time.Time
	CreatedAt  time.Time
}

// JobCountForTest returns the number of jobs (with or without status rows)
// stored in the active datasets. Used by tests that assert on fan-out dedup.
func (jd *HandleT) JobCountForTest() int {
	jd.dsMigrationLock.RLock()
	dsList := jd.getDSList(false)
	jd.dsMigrationLock.RUnlock()

	rows, err := jd.dbHandle.Query(fmt.Sprintf("SELECT job_id FROM %s", dsList[len(dsList)-1].JobTable))
	if err != nil {
		return 0
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	return count
}

func (jd *HandleT) setupEnumTypes(psqlInfo string) {

	dbHandle, err := sql.Open("postgres", psqlInfo)
	defer dbHandle.Close()

	sqlStatement := `DO $$ BEGIN
                                CREATE TYPE job_state_type
                                     AS ENUM(
                                              'waiting',
                                              'executing',
                                              'succeeded',
                                              'waiting_retry',
                                              'failed',
                                              'aborted');
                                     EXCEPTION
                                        WHEN duplicate_object THEN null;
                            END $$;`

	_, err = dbHandle.Exec(sqlStatement)
	if err != nil {
		logger.Fatal(fmt.Sprintf("Failed to setup enum types", err))
	}
}

/*
Function to return an ordered list of datasets and datasetRanges
Most callers use the in-memory list of dataset and datasetRanges
Caller must have the dsListLock readlocked
*/
func (jd *HandleT) getDSList(refreshFromDB bool) []dataSetT {

	if !refreshFromDB {
		return jd.datasetList
	}

	//At this point we MUST have write-locked dsListLock
	//since we are modiying the list

	//Reset the global list
	jd.datasetList = nil

	//Read the table names from PG
	tableNames := jd.getAllTableNames()

	//Tables are of form jobs_ and job_status_. Iterate
	//through them and sort them to produce and
	//ordered list of datasets

	jobNameMap := map[string]string{}
	jobStatusNameMap := map[string]string{}
	dnumList := []string{}

	for _, t := range tableNames {
		if strings.HasPrefix(t, jd.tablePrefix+"_jobs_") {
			dnum := t[len(jd.tablePrefix+"_jobs_"):]
			jobNameMap[dnum] = t
			dnumList = append(dnumList, dnum)
			continue
		}
		if strings.HasPrefix(t, jd.tablePrefix+"_job_status_") {
			dnum := t[len(jd.tablePrefix+"_job_status_"):]
			jobStatusNameMap[dnum] = t
			continue
		}
	}

	jd.sortDnumList(dnumList)

	//Create the structure
	for _, dnum := range dnumList {
		jobName, _ := jobNameMap[dnum]

		jobStatusName, _ := jobStatusNameMap[dnum]
		jd.datasetList = append(jd.datasetList,
			dataSetT{JobTable: jobName,
				JobStatusTable: jobStatusName, Index: dnum})
	}

	return jd.datasetList
}

// Function to get all table names form Postgres
func (jd *HandleT) getAllTableNames() []string {
	//Read the table names from PG
	stmt, _ := jd.dbHandle.Prepare(`SELECT tablename
                                        FROM pg_catalog.pg_tables
                                        WHERE schemaname != 'pg_catalog' AND
                                        schemaname != 'information_schema'`)

	defer stmt.Close()

	rows, _ := stmt.Query()
	defer rows.Close()

	tableNames := []string{}
	for rows.Next() {
		var tbName string
		_ = rows.Scan(&tbName)

		tableNames = append(tableNames, tbName)
	}

	return tableNames
}

func (jd *HandleT) createJobTableStatement(jobTableName string) string {
	return fmt.Sprintf(`CREATE TABLE %s (
		job_id BIGSERIAL PRIMARY KEY,
		uuid UUID NOT NULL,
		parameters JSONB NOT NULL,
		custom_val VARCHAR(64) NOT NULL,
		event_payload JSONB NOT NULL,
		created_at TIMESTAMP NOT NULL,
		expire_at TIMESTAMP NOT NULL);`, jobTableName)
}

func (jd *HandleT) createJobStatusTableStatement(jobTableName string, jobStatusTableName string) string {
	return fmt.Sprintf(`CREATE TABLE %s (
		id BIGSERIAL PRIMARY KEY,
		job_id INT REFERENCES %s(job_id),
		job_state job_state_type,
		attempt SMALLINT,
		exec_time TIMESTAMP,
		retry_time TIMESTAMP,
		error_code VARCHAR(32),
		error_response JSONB);
		CREATE INDEX IF NOT EXISTS %s_job_id_idx ON %s (job_id, id DESC);`,
		jobStatusTableName, jobTableName, jobStatusTableName, jobStatusTableName)
}

func (jd *HandleT) addNewDS(appendLast bool, insertBeforeDS dataSetT, startSequence int64) dataSetT {

	var newDS dataSetT
	var newDSIdx string

	dsList := jd.getDSList(false)
	if len(dsList) == 0 {
		newDSIdx = "1"
	} else {
		lastDS := dsList[len(dsList)-1]
		lastDSIdxInt, _ := strconv.Atoi(lastDS.Index)
		newDSIdx = strconv.Itoa(lastDSIdxInt + 1)
	}

	newDS.JobTable, newDS.JobStatusTable = jd.createTableNames(newDSIdx)
	newDS.Index = newDSIdx

	//Create the jobs and job_status tables
	sqlStatement := jd.createJobTableStatement(newDS.JobTable)

	_, _ = jd.dbHandle.Exec(sqlStatement)

	sqlStatement = jd.createJobStatusTableStatement(newDS.JobTable, newDS.JobStatusTable)

	//This is the migration case. We don't yet update the in-memory list till
	//we finish the migration
	_, _ = jd.dbHandle.Exec(sqlStatement)

	sqlStatement = fmt.Sprintf("ALTER SEQUENCE %s_job_id_seq RESTART WITH %d;", newDS.JobTable, startSequence)

	_, _ = jd.dbHandle.Exec(sqlStatement)

	return newDS
}

func (jd *HandleT) createTableNames(dsIdx string) (string, string) {
	jobTable := fmt.Sprintf("%s_jobs_%s", jd.tablePrefix, dsIdx)
	jobStatusTable := fmt.Sprintf("%s_job_status_%s", jd.tablePrefix, dsIdx)
	return jobTable, jobStatusTable
}

func (jd *HandleT) storeJobDS(ds dataSetT, job *JobT) (errorMessage string) {

	sqlStatement := fmt.Sprintf(`INSERT INTO %s (uuid, custom_val, parameters, event_payload, created_at, expire_at)
                                       VALUES ($1, $2, $3, $4, $5, $6) RETURNING job_id`, ds.JobTable)
	stmt, err := jd.dbHandle.Prepare(sqlStatement)

	defer stmt.Close()

	_, err = stmt.Exec(job.UUID, job.CustomVal, string(job.Parameters), string(job.EventPayload),
		job.CreatedAt, job.ExpireAt)
	if err == nil {
		return
	}
	pqErr := err.(*pq.Error)
	bugsnag.Notify(err)
	logger.Error(fmt.Sprintf("Failed to store job: %s", pqErr))
	return pqErr.Message
}

func (jd *HandleT) updateJobStatusDS(ds dataSetT, statusList []*JobStatusT, customValFilters []string) (err error) {

	if len(statusList) == 0 {
		return nil
	}

	txn, err := jd.dbHandle.Begin()
	if err != nil {
		bugsnag.Notify(err)
		return err
	}

	stmt, err := txn.Prepare(pq.CopyIn(ds.JobStatusTable, "job_id", "job_state", "attempt", "exec_time",
		"retry_time", "error_code", "error_response"))
	if err != nil {
		txn.Rollback()
		bugsnag.Notify(err)
		return err
	}

	for _, status := range statusList {
		//  Handle the case when google analytics returns gif in response
		if !utf8.ValidString(string(status.ErrorResponse)) {
			status.ErrorResponse, _ = json.Marshal("{}")
		}
		_, err = stmt.Exec(status.JobID, status.JobState, status.AttemptNum, status.ExecTime,
			status.RetryTime, status.ErrorCode, string(status.ErrorResponse))

	}
	_, err = stmt.Exec()
	stmt.Close()

	if err != nil {
		txn.Rollback()
		bugsnag.Notify(err)
		return err
	}

	err = txn.Commit()

	if err != nil {
		bugsnag.Notify(err)
		return err
	}

	//Get all the states and clear from empty cache
	stateFiltersMap := map[string]bool{}
	for _, st := range statusList {
		stateFiltersMap[st.JobState] = true
	}
	stateFilters := make([]string, 0, len(stateFiltersMap))
	for k := range stateFiltersMap {
		stateFilters = append(stateFilters, k)
	}

	return nil
}

func (jd *HandleT) GetToRetry(customValFilters []string, count int, sourceIDFilters ...string) []*JobT {
	return jd.GetProcessed([]string{FailedState}, customValFilters, count, sourceIDFilters...)
}

// ClaimBatch atomically selects jobs that are eligible for processing and
// records them as executing, returning the claimed jobs.
//
// The selection and the executing-state write happen in the same database
// transaction with row locks (FOR UPDATE SKIP LOCKED), so two workers calling
// ClaimBatch concurrently can never be handed the same job. This replaces the
// old pattern of "select then separately mark executing", which allowed a job
// to be picked up twice when more than one worker was fetching.
//
// A job is eligible when:
//   - it has no status row yet (never processed), or
//   - its latest status is failed, its attempt count is below the retry limit
//     and its retry_time has passed.
//
// Jobs whose latest state is executing, succeeded or aborted are never re-
// claimed here. Executing jobs are only recovered by the lease reaper after
// ExecutingLeaseTimeout.
func (jd *HandleT) ClaimBatch(customValFilters []string, count int) []*JobT {
	if count <= 0 {
		return nil
	}

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	outJobs := make([]*JobT, 0, count)
	for _, ds := range dsList {
		if count <= 0 {
			break
		}
		jobs, err := jd.claimJobsDS(ds, customValFilters, count)
		if err != nil {
			bugsnag.Notify(err)
			logger.Error(fmt.Sprintf("Error claiming jobs from ds %s: %s", ds.JobTable, err.Error()))
			continue
		}
		outJobs = append(outJobs, jobs...)
		count -= len(jobs)
	}
	return outJobs
}

func (jd *HandleT) claimJobsDS(ds dataSetT, customValFilters []string, count int) ([]*JobT, error) {

	maxRetry := jd.MaxRetryNumber()

	customValQuery := ""
	if len(customValFilters) > 0 {
		customValQuery = " AND " + jd.constructQuery(fmt.Sprintf("%s.custom_val", ds.JobTable), customValFilters, "OR")
	}

	txn, err := jd.dbHandle.Begin()
	if err != nil {
		return nil, err
	}
	defer txn.Rollback() // no-op after commit

	selectSQL := fmt.Sprintf(`SELECT
			%[1]s.job_id, %[1]s.uuid, %[1]s.parameters, %[1]s.custom_val, %[1]s.event_payload,
			%[1]s.created_at, %[1]s.expire_at,
			COALESCE(latest.job_state::text, ''), COALESCE(latest.attempt, 0),
			COALESCE(latest.exec_time, '1970-01-01'::timestamp),
			COALESCE(latest.retry_time, '1970-01-01'::timestamp),
			COALESCE(latest.error_code, ''), COALESCE(latest.error_response, '{}'::jsonb)
		FROM %[1]s
		LEFT JOIN (
			SELECT job_id, job_state, attempt, exec_time, retry_time, error_code, error_response
			FROM %[2]s WHERE id IN (SELECT MAX(id) FROM %[2]s GROUP BY job_id)
		) AS latest ON latest.job_id = %[1]s.job_id
		WHERE (
			latest.job_id IS NULL
			OR (latest.job_state = '%[3]s'
				AND COALESCE(latest.attempt, 0) < %[4]d
				AND (latest.retry_time IS NULL OR latest.retry_time <= $1))
		)%[5]s
		ORDER BY %[1]s.job_id
		LIMIT %[6]d
		FOR UPDATE OF %[1]s SKIP LOCKED`,
		ds.JobTable, ds.JobStatusTable, FailedState, maxRetry, customValQuery, count)

	rows, err := txn.Query(selectSQL, time.Now())
	if err != nil {
		return nil, err
	}

	var claimed []*JobT
	for rows.Next() {
		var job JobT
		if err := rows.Scan(&job.JobID, &job.UUID, &job.Parameters, &job.CustomVal,
			&job.EventPayload, &job.CreatedAt, &job.ExpireAt,
			&job.LastJobStatus.JobState, &job.LastJobStatus.AttemptNum,
			&job.LastJobStatus.ExecTime, &job.LastJobStatus.RetryTime,
			&job.LastJobStatus.ErrorCode, &job.LastJobStatus.ErrorResponse); err != nil {
			rows.Close()
			return nil, err
		}
		claimed = append(claimed, &job)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(claimed) == 0 {
		return nil, txn.Commit()
	}

	now := time.Now()
	statusList := make([]*JobStatusT, 0, len(claimed))
	for _, job := range claimed {
		statusList = append(statusList, &JobStatusT{
			JobID:         job.JobID,
			JobState:      ExecutingState,
			AttemptNum:    job.LastJobStatus.AttemptNum + 1,
			ExecTime:      now,
			RetryTime:     now,
			ErrorCode:     ErrorCodeSuccess,
			ErrorResponse: []byte(`{"success":"OK"}`),
		})
	}

	stmt, err := txn.Prepare(pq.CopyIn(ds.JobStatusTable, "job_id", "job_state", "attempt", "exec_time",
		"retry_time", "error_code", "error_response"))
	if err != nil {
		return nil, err
	}
	for _, status := range statusList {
		if _, err = stmt.Exec(status.JobID, status.JobState, status.AttemptNum, status.ExecTime,
			status.RetryTime, status.ErrorCode, string(status.ErrorResponse)); err != nil {
			stmt.Close()
			return nil, err
		}
	}
	if _, err = stmt.Exec(); err != nil {
		stmt.Close()
		return nil, err
	}
	stmt.Close()

	if err = txn.Commit(); err != nil {
		return nil, err
	}

	// Reflect the claimed (executing) state on the returned jobs so callers
	// report the right attempt number when they finalize the job.
	for i, job := range claimed {
		job.LastJobStatus = *statusList[i]
	}
	return claimed, nil
}

func (jd *HandleT) getNumberOfTotalJobs(ds dataSetT, migrationCheck bool) (int, error) {
	if migrationCheck {
		jd.dsMigrationLock.RLock()
		defer jd.dsMigrationLock.RUnlock()
	}
	var countQuery = fmt.Sprintf("SELECT count(*) from %s", ds.JobTable)
	var count int
	rows, err := jd.dbHandle.Query(countQuery)
	if err != nil {
		bugsnag.Notify(err)
		logger.Error(fmt.Sprintf("Failed to retrieve the number of total jobs in %s. Error: %s", ds.JobTable, err))
		return 0, err
	}
	for rows.Next() {
		err := rows.Scan(&count)
		if err != nil {
			bugsnag.Notify(err)
			logger.Error(fmt.Sprintf("Failed to retrieve the number of total jobs in %s. Error: %s", ds.JobTable, err))
			return 0, err
		}
	}
	return count, nil
}

func (jd *HandleT) getProcessedJobsDS(ds dataSetT, forMigration bool, getAll bool, stateFilters []string,
	customValFilters []string, limitCount int, sourceIDFilters ...string) ([]*JobT, error) {

	var stateQuery, customValQuery, limitQuery, sourceQuery string
	var maxRetryNumber = jd.maxRetryNumber

	if len(stateFilters) > 0 {
		stateQuery = " AND " + jd.constructQuery("job_state", stateFilters, "OR")
	} else {
		stateQuery = ""
	}
	if len(customValFilters) > 0 {

		customValQuery = " AND " +
			jd.constructQuery(fmt.Sprintf("%s.custom_val", ds.JobTable),
				customValFilters, "OR")
	} else {
		customValQuery = ""
	}

	if len(sourceIDFilters) > 0 {

		sourceQuery += " AND " + jd.constructJSONQuery(fmt.Sprintf("%s.parameters", ds.JobTable), "source_id",
			sourceIDFilters, "OR")
	} else {
		sourceQuery = ""
	}

	if limitCount > 0 {

		limitQuery = fmt.Sprintf(" LIMIT %d ", limitCount)
	} else {
		limitQuery = ""
	}

	if forMigration {
		maxRetryNumber = 100000
	}

	var rows *sql.Rows
	if getAll {
		sqlStatement := fmt.Sprintf(`SELECT
                                  %[1]s.job_id, %[1]s.uuid, %[1]s.parameters,  %[1]s.custom_val, %[1]s.event_payload,
                                  %[1]s.created_at, %[1]s.expire_at,
                                  job_latest_state.job_state, job_latest_state.attempt,
                                  job_latest_state.exec_time, job_latest_state.retry_time,
                                  job_latest_state.error_code, job_latest_state.error_response
                                 FROM
                                  %[1]s,
                                  (SELECT job_id, job_state, attempt, exec_time, retry_time,
                                    error_code, error_response FROM %[2]s WHERE id IN
                                    (SELECT MAX(id) from %[2]s GROUP BY job_id) %[3]s)
                                  AS job_latest_state
                                   WHERE %[1]s.job_id=job_latest_state.job_id AND job_latest_state.attempt < %[4]d`,
			ds.JobTable, ds.JobStatusTable, stateQuery, maxRetryNumber)
		var err error
		rows, err = jd.dbHandle.Query(sqlStatement)
		if err != nil {
			bugsnag.Notify(err)
			return nil, err
		}
		defer rows.Close()

	} else {
		sqlStatement := fmt.Sprintf(`SELECT
                                               %[1]s.job_id, %[1]s.uuid,  %[1]s.parameters, %[1]s.custom_val, %[1]s.event_payload,
                                               %[1]s.created_at, %[1]s.expire_at,
                                               job_latest_state.job_state, job_latest_state.attempt,
                                               job_latest_state.exec_time, job_latest_state.retry_time,
                                               job_latest_state.error_code, job_latest_state.error_response
                                            FROM
                                               %[1]s,
                                               (SELECT job_id, job_state, attempt, exec_time, retry_time,
                                                 error_code, error_response FROM %[2]s WHERE id IN
                                                   (SELECT MAX(id) from %[2]s GROUP BY job_id) %[3]s)
                                               AS job_latest_state
                                            WHERE %[1]s.job_id=job_latest_state.job_id
                                             %[4]s %[5]s
                                             AND job_latest_state.retry_time < $1 AND job_latest_state.attempt < %[7]d ORDER BY %[1]s.job_id %[6]s`,
			ds.JobTable, ds.JobStatusTable, stateQuery, customValQuery, sourceQuery, limitQuery, maxRetryNumber)
		// fmt.Println(sqlStatement)

		stmt, err := jd.dbHandle.Prepare(sqlStatement)

		if err != nil {
			bugsnag.Notify(err)
			return nil, err
		}

		defer stmt.Close()
		rows, err = stmt.Query(time.Now())
		defer rows.Close()
	}

	var jobList []*JobT
	for rows.Next() {
		var job JobT
		err := rows.Scan(&job.JobID, &job.UUID, &job.Parameters, &job.CustomVal,
			&job.EventPayload, &job.CreatedAt, &job.ExpireAt,
			&job.LastJobStatus.JobState, &job.LastJobStatus.AttemptNum,
			&job.LastJobStatus.ExecTime, &job.LastJobStatus.RetryTime,
			&job.LastJobStatus.ErrorCode, &job.LastJobStatus.ErrorResponse)

		if err != nil {
			bugsnag.Notify(err)
			return nil, err
		}

		jobList = append(jobList, &job)
	}

	return jobList, nil
}

/*
GetProcessed returns events of a given state. This does not update any state itself and
GetProcessed returns events of a given state. This does not update any state itself and
relises on the caller to update it. That means that successive calls to GetProcessed("failed")
can return the same set of events. It is the responsibility of the caller to call it from
one thread, update the state (to "waiting") in the same thread and pass on the the processors
*/
func (jd *HandleT) GetProcessed(stateFilter []string, customValFilters []string, count int, sourceIDFilters ...string) []*JobT {

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	outJobs := make([]*JobT, 0)

	if count == 0 {
		return outJobs
	}

	for _, ds := range dsList {
		jobs, err := jd.getProcessedJobsDS(ds, false, false, stateFilter, customValFilters, count, sourceIDFilters...)
		if err != nil {
			bugsnag.Notify(err)
			logger.Error(fmt.Sprintf("Error getting processed jobs from ds: %s", ds.JobTable))
			continue
		}

		outJobs = append(outJobs, jobs...)
		count -= len(jobs)

		if count == 0 {
			break
		}
	}

	return outJobs
}

func (jd *HandleT) GetUnprocessed(customValFilters []string, count int, sourceIDFilters ...string) []*JobT {

	//The order of lock is very important. The mainCheckLoop
	//takes lock in this order so reversing this will cause
	//deadlocks

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	outJobs := make([]*JobT, 0)

	if count == 0 {
		return outJobs
	}
	for _, ds := range dsList {

		jobs, err := jd.getUnprocessedJobsDS(ds, customValFilters, true, count)
		if err != nil {
			bugsnag.Notify(err)
			log.Fatal("Failed to get unprocessed jobs", err)
		}

		outJobs = append(outJobs, jobs...)
		count -= len(jobs)

		if count == 0 {
			break
		}
	}

	//Release lock
	return outJobs
}

/*
Store call is used to create new Jobs
*/
func (jd *HandleT) Store(jobList []*JobT) (map[uuid.UUID]string, bool) {
	if len(jobList) == 0 {
		return map[uuid.UUID]string{}, true
	}

	// Serialize stores so that clearProcessedJobsDS cannot swap the active
	// dataset (and drop it) between picking the dataset and inserting into it.
	jd.storeLock.Lock()
	defer jd.storeLock.Unlock()

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	if len(dsList) == 0 {
		return map[uuid.UUID]string{}, false
	}
	return jd.storeJobsDS(dsList[len(dsList)-1], false, true, jobList)
}

// StoreWithDedup stores jobs and skips any job whose UUID is already present
// in the active dataset. This makes fan-out idempotent: retrying a gateway job
// after a partial success does not insert the same destination job twice.
func (jd *HandleT) StoreWithDedup(jobList []*JobT) (map[uuid.UUID]string, bool) {
	if len(jobList) == 0 {
		return map[uuid.UUID]string{}, true
	}

	jd.storeLock.Lock()
	defer jd.storeLock.Unlock()

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	if len(dsList) == 0 {
		return map[uuid.UUID]string{}, false
	}
	ds := dsList[len(dsList)-1]

	existing := make(map[uuid.UUID]bool, len(jobList))
	uuids := make([]string, 0, len(jobList))
	for _, job := range jobList {
		uuids = append(uuids, job.UUID.String())
	}
	rows, err := jd.dbHandle.Query(fmt.Sprintf("SELECT uuid FROM %s WHERE uuid IN ('%s')",
		ds.JobTable, strings.Join(uuids, "','")))
	if err == nil {
		for rows.Next() {
			var existingUUID uuid.UUID
			if scanErr := rows.Scan(&existingUUID); scanErr == nil {
				existing[existingUUID] = true
			}
		}
		rows.Close()
	}

	errorMessagesMap := make(map[uuid.UUID]string)
	fresh := make([]*JobT, 0, len(jobList))
	for _, job := range jobList {
		if existing[job.UUID] {
			errorMessagesMap[job.UUID] = ""
			continue
		}
		fresh = append(fresh, job)
	}
	if len(fresh) == 0 {
		return errorMessagesMap, true
	}
	additionalErrors, success := jd.storeJobsDS(ds, false, true, fresh)
	for k, v := range additionalErrors {
		errorMessagesMap[k] = v
	}
	return errorMessagesMap, success
}

func (jd *HandleT) storeJobsDS(ds dataSetT, copyID bool, retryEach bool, jobList []*JobT) (errorMessagesMap map[uuid.UUID]string, success bool) {

	var stmt *sql.Stmt
	var err error

	//Using transactions for bulk copying
	txn, err := jd.dbHandle.Begin()

	errorMessagesMap = make(map[uuid.UUID]string)

	if copyID {
		stmt, err = txn.Prepare(pq.CopyIn(ds.JobTable, "job_id", "uuid", "parameters", "custom_val",
			"event_payload", "created_at", "expire_at"))

	} else {
		stmt, err = txn.Prepare(pq.CopyIn(ds.JobTable, "uuid", "parameters", "custom_val", "event_payload",
			"created_at", "expire_at"))
	}

	defer stmt.Close()
	for _, job := range jobList {
		if retryEach {
			errorMessagesMap[job.UUID] = ""
		}

		if copyID {
			_, err = stmt.Exec(job.JobID, job.UUID, string(job.Parameters), job.CustomVal,
				string(job.EventPayload), job.CreatedAt, job.ExpireAt)
		} else {
			_, err = stmt.Exec(job.UUID, string(job.Parameters), job.CustomVal, string(job.EventPayload),
				job.CreatedAt, job.ExpireAt)
		}

	}
	_, err = stmt.Exec()
	if err != nil && retryEach {
		bugsnag.Notify(err)
		txn.Rollback() // rollback started txn, to prevent dangling db connection
		for _, job := range jobList {
			errorMessage := jd.storeJobDS(ds, job)
			errorMessagesMap[job.UUID] = errorMessage
		}
	} else {
		err = txn.Commit()
		if err != nil {
			logger.Error(fmt.Sprint("Error committing txn: %s", err))
		}
	}
	return errorMessagesMap, err == nil
}

func (jd *HandleT) mapDSToLevel(ds dataSetT) (int, []int) {
	indexStr := strings.Split(ds.Index, "_")
	if len(indexStr) == 1 {
		indexLevel0, _ := strconv.Atoi(indexStr[0])

		return 1, []int{indexLevel0}
	}

	indexLevel0, _ := strconv.Atoi(indexStr[0])

	indexLevel1, _ := strconv.Atoi(indexStr[1])

	return 2, []int{indexLevel0, indexLevel1}
}

func (jd *HandleT) getUnprocessedJobsDS(ds dataSetT, customValFilters []string,
	order bool, count int, sourceIDFilters ...string) ([]*JobT, error) {

	var rows *sql.Rows

	var sqlStatement = fmt.Sprintf(`SELECT %[1]s.job_id, %[1]s.uuid, %[1]s.parameters, %[1]s.custom_val,
                                               %[1]s.event_payload, %[1]s.created_at,
                                               %[1]s.expire_at
                                             FROM %[1]s WHERE %[1]s.job_id NOT IN (SELECT DISTINCT(%[2]s.job_id)
                                             FROM %[2]s)`, ds.JobTable, ds.JobStatusTable)

	if len(customValFilters) > 0 {
		sqlStatement += " AND " + jd.constructQuery(fmt.Sprintf("%s.custom_val", ds.JobTable),
			customValFilters, "OR")
	}

	if len(sourceIDFilters) > 0 {
		sqlStatement += " AND " + jd.constructJSONQuery(fmt.Sprintf("%s.parameters", ds.JobTable), "source_id",
			sourceIDFilters, "OR")
	}

	if order {
		sqlStatement += fmt.Sprintf(" ORDER BY %s.job_id", ds.JobTable)
	}
	if count > 0 {
		sqlStatement += fmt.Sprintf(" LIMIT %d", count)
	}

	rows, err := jd.dbHandle.Query(sqlStatement)
	if err != nil {
		logger.Info(sqlStatement)
		logger.Error(fmt.Sprintf("HeyError: %v", err.Error()))
	}

	defer rows.Close()

	var jobList []*JobT
	for rows.Next() {
		var job JobT
		err := rows.Scan(&job.JobID, &job.UUID, &job.Parameters, &job.CustomVal,
			&job.EventPayload, &job.CreatedAt, &job.ExpireAt)
		if err != nil {
			bugsnag.Notify(err)
			return nil, err
		}
		jobList = append(jobList, &job)
	}

	if len(jobList) == 0 {
		//jd.markClearEmptyResult(ds, []string{"NP"}, customValFilters, true)
	}

	return jobList, nil
}

func (jd *HandleT) constructQuery(paramKey string, paramList []string, queryType string) string {

	var queryList []string
	for _, p := range paramList {
		queryList = append(queryList, "("+paramKey+"='"+p+"')")
	}
	return "(" + strings.Join(queryList, " "+queryType+" ") + ")"
}

func (jd *HandleT) constructJSONQuery(paramKey string, jsonKey string, paramList []string, queryType string) string {

	var queryList []string
	for _, p := range paramList {
		queryList = append(queryList, "("+paramKey+"@>'{"+fmt.Sprintf(`"%s"`, jsonKey)+":"+fmt.Sprintf(`"%s"`, p)+"}')")

	}
	return "(" + strings.Join(queryList, " "+queryType+" ") + ")"
}

/*
UpdateJobStatus updates the status of a batch of jobs
customValFilters[] is passed so we can efficiently mark empty cache
Later we can move this to query
*/
func (jd *HandleT) GetJobHealth() []JobHealthT {
	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	dsList := jd.getDSList(false)
	if len(dsList) == 0 {
		return []JobHealthT{}
	}
	ds := dsList[len(dsList)-1]

	var stateQuery string
	stateFilters := []string{FailedState}
	if len(stateFilters) > 0 {
		stateQuery = " WHERE " + jd.constructQuery("job_state", stateFilters, "OR")
	} else {
		stateQuery = ""
	}

	sqlStatement := fmt.Sprintf(`SELECT
							%[1]s.job_id, %[1]s.uuid, %[1]s.parameters,  %[1]s.custom_val, %[1]s.event_payload,
							%[1]s.created_at, %[1]s.expire_at,
							job_latest_state.job_state, job_latest_state.attempt,
							job_latest_state.exec_time, job_latest_state.retry_time,
							job_latest_state.error_code, job_latest_state.error_response
							FROM
							%[1]s,
							(SELECT job_id, job_state, attempt, exec_time, retry_time,
							error_code, error_response FROM %[2]s %[3]s)
							AS job_latest_state
							WHERE %[1]s.job_id=job_latest_state.job_id ORDER BY job_latest_state.exec_time desc`,
		ds.JobTable, ds.JobStatusTable, stateQuery)
	logger.Info(sqlStatement)
	rows, err := jd.dbHandle.Query(sqlStatement)
	defer rows.Close()
	if err != nil {
		return []JobHealthT{}
	}

	var parameterConfig map[string]string
	var jobHealthStatus JobHealthT
	var failedJob JobT
	jobHealthStatusSlice := []JobHealthT{}
	for rows.Next() {

		err := rows.Scan(&failedJob.JobID, &failedJob.UUID, &failedJob.Parameters, &failedJob.CustomVal,
			&failedJob.EventPayload, &failedJob.CreatedAt, &failedJob.ExpireAt,
			&failedJob.LastJobStatus.JobState, &failedJob.LastJobStatus.AttemptNum,
			&failedJob.LastJobStatus.ExecTime, &failedJob.LastJobStatus.RetryTime,
			&failedJob.LastJobStatus.ErrorCode, &failedJob.LastJobStatus.ErrorResponse)

		if err != nil {
			continue
		}

		var sourceName string
		var destinationName string
		var destinationConfig json.RawMessage
		err = json.Unmarshal(failedJob.Parameters, &parameterConfig)
		if err == nil {
			sourceID, exist := parameterConfig["source_id"]
			if exist {
				rows, _ := jd.dbHandle.Query(fmt.Sprintf("SELECT name FROM source where id = %s", sourceID))
				for rows.Next() {
					rows.Scan(&sourceName)
				}
			}
			destinationID, exist := parameterConfig["destination_id"]
			if exist {
				rows, _ := jd.dbHandle.Query(fmt.Sprintf("SELECT name, config FROM destination where id = %s", destinationID))
				for rows.Next() {
					rows.Scan(&destinationName, &destinationConfig)
				}
			}
		}
		jobHealthStatus.SourceName = sourceName
		jobHealthStatus.DestinationName = destinationName
		jobHealthStatus.DestinationConfig = destinationConfig
		jobHealthStatus.AttemptNum = failedJob.LastJobStatus.AttemptNum
		jobHealthStatus.ExecTime = failedJob.LastJobStatus.ExecTime
		jobHealthStatus.ErrorResponse = failedJob.LastJobStatus.ErrorResponse
		jobHealthStatus.Payload = failedJob.EventPayload
		jobHealthStatusSlice = append(jobHealthStatusSlice, jobHealthStatus)
	}
	return jobHealthStatusSlice
}

func (jd *HandleT) getJobStatusDS(ds dataSetT, jobIDFilters []string, customValFilters []string) []*JobStatusT {
	var jobStatus *JobStatusT
	jobStatusSlice := []*JobStatusT{}
	sql := "SELECT job_id, job_state, attempt, exec_time, retry_time, error_code, error_response FROM " + ds.JobStatusTable
	if len(jobIDFilters) > 0 {
		sql += " where job_id in ('" + strings.Join(jobIDFilters, "', '") + "')"
	} else {
		return jobStatusSlice
	}
	rows, _ := jd.dbHandle.Query(sql)
	for rows.Next() {
		jobStatus = &JobStatusT{}
		rows.Scan(&jobStatus.JobID, &jobStatus.JobState, &jobStatus.AttemptNum, &jobStatus.ExecTime, &jobStatus.RetryTime, &jobStatus.ErrorCode, &jobStatus.ErrorResponse)
		jobStatusSlice = append(jobStatusSlice, jobStatus)
	}
	return jobStatusSlice
}

func (jd *HandleT) UpdateJobStatus(statusList []*JobStatusT, customValFilters []string) {

	jd.dsMigrationLock.RLock()
	defer jd.dsMigrationLock.RUnlock()

	if len(statusList) == 0 {
		return
	}

	//First we sort by JobID
	sort.Slice(statusList, func(i, j int) bool {
		return statusList[i].JobID < statusList[j].JobID
	})

	//The order of lock is very important. The mainCheckLoop
	//takes lock in this order so reversing this will cause
	//deadlocks

	//We scan through the list of jobs and map them to DS
	var lastPos int
	dsRangeList := jd.getDSRangeList(true)
	for _, ds := range dsRangeList {
		//minID := ds.minJobID
		maxID := ds.maxJobID
		//We have processed upto (but excluding) lastPos on statusList.
		//Hence that element must lie in this or subsequent dataset's
		//range

		var i int
		for i = lastPos; i < len(statusList); i++ {
			//The JobID is outside this DS's range
			if statusList[i].JobID > maxID {
				if i > lastPos {

				}
				err := jd.updateJobStatusDS(ds.ds, statusList[lastPos:i], customValFilters)
				if err != nil {
					//We have already marked this as empty
					logger.Fatal(err.Error())
				}

				lastPos = i
				break
			}
		}
		//Reached the end. Need to process this range
		if i == len(statusList) && lastPos < i {

			err := jd.updateJobStatusDS(ds.ds, statusList[lastPos:i], customValFilters)
			if err != nil {
				//We have already marked this as empty
				logger.Fatal(err.Error())
			}

			lastPos = i
			break
		}
	}

	//The last (most active DS) might not have range element as it is being written to
	if lastPos < len(statusList) {
		//Make sure the last range is missing
		dsList := jd.getDSList(false)
		//Update status in the last element
		err := jd.updateJobStatusDS(dsList[len(dsList)-1], statusList[lastPos:], customValFilters)
		if err != nil {
			logger.Error(fmt.Sprintf("Error updating job status", err))
		}

	}

}

// Function must be called with read-lock held in dsListLock
func (jd *HandleT) getDSRangeList(refreshFromDB bool) []dataSetRangeT {

	var minID, maxID sql.NullInt64

	if !refreshFromDB {
		return jd.datasetRangeList
	}

	//At this point we must have write-locked dsListLock
	dsList := jd.getDSList(false)
	jd.datasetRangeList = nil

	for idx, ds := range dsList {

		sqlStatement := fmt.Sprintf(`SELECT MIN(job_id), MAX(job_id) FROM %s`, ds.JobTable)
		row := jd.dbHandle.QueryRow(sqlStatement)
		err := row.Scan(&minID, &maxID)
		if err != nil {
			logger.Fatal(fmt.Sprintf("Error getting min/max job_id", err))
			continue
		}

		//We store ranges EXCEPT for the last element
		//which is being actively written to.
		if idx < len(dsList)-1 {

			jd.datasetRangeList = append(jd.datasetRangeList,
				dataSetRangeT{minJobID: int64(minID.Int64),
					maxJobID: int64(maxID.Int64), ds: ds})

		}
	}
	return jd.datasetRangeList
}

/*
Function to sort table suffixes. We should not have any use case
for having > 2 len suffixes (e.g. 1_1_1 - see comment below)
but this sort handles the general case
*/
func (jd *HandleT) sortDnumList(dnumList []string) {
	sort.Slice(dnumList, func(i, j int) bool {
		srcInt, _ := strconv.Atoi(dnumList[i])
		dstInt, _ := strconv.Atoi(dnumList[j])
		return srcInt < dstInt
	})
}

func (jd *HandleT) dropDS(ds dataSetT) {
	jd.dbHandle.Exec(fmt.Sprintf("DROP TABLE %s CASCADE", ds.JobStatusTable))
	jd.dbHandle.Exec(fmt.Sprintf("DROP TABLE %s CASCADE", ds.JobTable))
}

func (jd *HandleT) clearProcessedJobs() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			ds := jd.getDSList(false)
			dsLastIndex := len(ds) - 1
			lastDS := ds[dsLastIndex]
			jd.clearProcessedJobsDS(lastDS)
		}
	}
}

func (jd *HandleT) clearProcessedJobsDS(ds dataSetT) {

	jd.dsMigrationLock.Lock()
	defer jd.dsMigrationLock.Unlock()

	unProcssedStateFilter := []string{
		FailedState,
		ExecutingState,
		AbortedState,
		WaitingState,
		WaitingRetryState,
	}

	totalJobs, err := jd.getNumberOfTotalJobs(ds, false)
	logger.Info(fmt.Sprintf("Number of Total Jobs: %d", totalJobs))
	if totalJobs < jd.maxDSJobs {
		logger.Info("The number of total jobs has not reached to the maximum limit yet.")
		return
	}

	unProcessedJobs, err := jd.getProcessedJobsDS(ds, true, true, unProcssedStateFilter, []string{}, 0, "")
	if err != nil {
		logger.Error(fmt.Sprintf("Failed to get unprocessed jobs from %v. Error: %s", ds, err))
		return
	}
	logger.Info(fmt.Sprintf("There are %v unprocessed jobs in %v", len(unProcessedJobs), ds))
	unProcessedJobIds := []string{}
	var maxJobID int64
	maxJobID = 0
	for _, job := range unProcessedJobs {
		if maxJobID < job.JobID {
			maxJobID = job.JobID
		}
		unProcessedJobIds = append(unProcessedJobIds, strconv.FormatInt(job.JobID, 10))
	}

	unProcessedJobStatus := jd.getJobStatusDS(ds, unProcessedJobIds, []string{})
	if err != nil {
		bugsnag.Notify(err)
		logger.Error(fmt.Sprintf("Failed to get job status from %v. Error: %s", ds, err))
		return
	}

	migrateToDS := jd.addNewDS(true, dataSetT{}, maxJobID+1)
	_, success := jd.storeJobsDS(migrateToDS, true, false, unProcessedJobs)
	err = jd.updateJobStatusDS(migrateToDS, unProcessedJobStatus, []string{})

	if !success || err != nil {
		jd.dropDS(migrateToDS)
	} else {
		jd.dropDS(ds)
	}
	jd.getDSList(true)
}
