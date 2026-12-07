package queryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/common/podname"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/lookout/repository"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

// JobStateMap is a mapping between database state and api Job states
var JobStateMap = map[int16]api.JobState{
	lookout.JobLeasedOrdinal:    api.JobState_LEASED,
	lookout.JobQueuedOrdinal:    api.JobState_QUEUED,
	lookout.JobPendingOrdinal:   api.JobState_PENDING,
	lookout.JobRunningOrdinal:   api.JobState_RUNNING,
	lookout.JobSucceededOrdinal: api.JobState_SUCCEEDED,
	lookout.JobFailedOrdinal:    api.JobState_FAILED,
	lookout.JobCancelledOrdinal: api.JobState_CANCELLED,
	lookout.JobPreemptedOrdinal: api.JobState_PREEMPTED,
	lookout.JobRejectedOrdinal:  api.JobState_REJECTED,
}

// JobRunStateMap is a mapping between database state and api Job Run states. It has every state that Lookout records for
// a run, as a run in a state that is not here is reported as RUN_STATE_UNKNOWN.
var JobRunStateMap = map[int16]api.JobRunState{
	lookout.JobRunLeasedOrdinal:           api.JobRunState_RUN_STATE_LEASED,
	lookout.JobRunPendingOrdinal:          api.JobRunState_RUN_STATE_PENDING,
	lookout.JobRunRunningOrdinal:          api.JobRunState_RUN_STATE_RUNNING,
	lookout.JobRunSucceededOrdinal:        api.JobRunState_RUN_STATE_SUCCEEDED,
	lookout.JobRunFailedOrdinal:           api.JobRunState_RUN_STATE_FAILED,
	lookout.JobRunCancelledOrdinal:        api.JobRunState_RUN_STATE_CANCELLED,
	lookout.JobRunPreemptedOrdinal:        api.JobRunState_RUN_STATE_PREEMPTED,
	lookout.JobRunLeaseExpiredOrdinal:     api.JobRunState_RUN_STATE_LEASE_EXPIRED,
	lookout.JobRunLeaseReturnedOrdinal:    api.JobRunState_RUNS_STATE_LEASE_RETURNED,
	lookout.JobRunTerminatedOrdinal:       api.JobRunState_RUN_STATE_TERMINATED,
	lookout.JobRunUnableToScheduleOrdinal: api.JobRunState_RUN_STATE_UNABLE_TO_SCHEDULE,
	lookout.JobRunMaxRunsExceededOrdinal:  api.JobRunState_RUN_STATE_MAX_RUNS_EXCEEDED,
}

type QueryApi struct {
	db                  QueryDB
	decompressorFactory func() compress.Decompressor
	maxQueryItems       int

	// For ListJobs, which reads jobs the way Lookout does, through the same db, so that it is mirrored with the rest.
	tables          *repository.LookoutTables
	jobs            *repository.SqlGetJobsRepository
	listJobsTimeout time.Duration
}

// Option changes how a QueryApi is made.
type Option func(*QueryApi)

// WithListJobsTimeout sets how long ListJobs may take, which is the time its query is given in the database. Without it,
// or if it is not positive, it is 30 seconds.
func WithListJobsTimeout(timeout time.Duration) Option {
	return func(q *QueryApi) {
		if timeout > 0 {
			q.listJobsTimeout = timeout
		}
	}
}

func New(db QueryDB, maxQueryItems int, decompressorFactory func() compress.Decompressor, opts ...Option) *QueryApi {
	tables := repository.NewTables()
	q := &QueryApi{
		db:                  db,
		maxQueryItems:       maxQueryItems,
		decompressorFactory: decompressorFactory,
		tables:              tables,
		jobs:                repository.NewSqlGetJobsRepositoryWithTables(db, tables),
		listJobsTimeout:     defaultListJobsTimeout,
	}
	for _, opt := range opts {
		opt(q)
	}
	return q
}

func (q *QueryApi) GetJobDetails(ctx context.Context, req *api.JobDetailsRequest) (*api.JobDetailsResponse, error) {
	if len(req.JobIds) > q.maxQueryItems {
		return nil, fmt.Errorf("request contained more than %d jobIds", q.maxQueryItems)
	}

	detailsById := make(map[string]*api.JobDetails)

	err := pgx.BeginTxFunc(ctx, q.db, pgx.TxOptions{
		IsoLevel:       pgx.ReadCommitted,
		AccessMode:     pgx.ReadOnly,
		DeferrableMode: pgx.Deferrable,
	}, func(tx pgx.Tx) error {
		return q.fillJobDetails(ctx, tx, req, detailsById)
	})

	return &api.JobDetailsResponse{
		JobDetails: detailsById,
	}, err
}

// fillJobDetails reads the details of the jobs of the request through tx, and adds them to detailsById. It is what
// GetJobDetails does in a transaction of its own, and what GetJob does in one that it shares with the listing of the job.
func (q *QueryApi) fillJobDetails(
	ctx context.Context,
	tx pgx.Tx,
	req *api.JobDetailsRequest,
	detailsById map[string]*api.JobDetails,
) error {
	queries := database.New(tx)

	// Fetch the Job Rows
	resultRows, err := queries.GetJobDetails(ctx, req.JobIds)
	if err != nil {
		return err
	}

	jobsWithRuns := make([]string, 0, len(resultRows))
	decompressor := q.decompressorFactory()
	for _, row := range resultRows {
		var jobSpec *api.Job = nil
		// A job that has no job spec stored has none to give, which is not a reason to fail the request for the
		// jobs that it was made for: nothing can be decompressed from nothing.
		if req.ExpandJobSpec && len(row.JobSpec) > 0 {
			jobSpec, err = protoutil.DecompressAndUnmarshall[*api.Job](row.JobSpec, &api.Job{}, decompressor)
			if err != nil {
				return err
			}
		}
		apiJobState, ok := JobStateMap[row.State]
		if !ok {
			apiJobState = api.JobState_UNKNOWN
		}
		detailsById[row.JobID] = &api.JobDetails{
			JobId:            row.JobID,
			Queue:            row.Queue,
			Jobset:           row.Jobset,
			Namespace:        NilStringToString(row.Namespace),
			State:            apiJobState,
			SubmittedTs:      DbTimeToTimestamp(row.Submitted),
			CancelTs:         DbTimeToTimestamp(row.Cancelled),
			CancelReason:     NilStringToString(row.CancelReason),
			CancelUser:       NilStringToString(row.CancelUser),
			LastTransitionTs: DbTimeToTimestamp(row.LastTransitionTime),
			LatestRunId:      NilStringToString(row.LatestRunID),
			JobSpec:          jobSpec,
		}
		if req.GetExpandJobRun() && row.LatestRunID != nil {
			jobsWithRuns = append(jobsWithRuns, row.JobID)
		}
	}
	// Fetch the Job run details in a separate query.
	// We do this because each job can have many runs and so we don;t want to duplicate the job data for each run
	if len(jobsWithRuns) > 0 {
		runResultRows, err := queries.GetJobRunsByJobIds(ctx, jobsWithRuns)
		if err != nil {
			return err
		}
		runsByJob := make(map[string][]*api.JobRunDetails, len(resultRows))
		runDecompressor := q.runDecompressor(req.ExpandDiagnostics)
		for _, row := range runResultRows {
			jobRuns, ok := runsByJob[row.JobID]
			if !ok {
				jobRuns = []*api.JobRunDetails{}
			}
			jobRunDetails, err := parseJobDetails(row, runDecompressor)
			if err != nil {
				return err
			}
			jobRuns = append(jobRuns, jobRunDetails)
			runsByJob[row.JobID] = jobRuns
		}

		for jobId, jobDetails := range detailsById {
			runs, ok := runsByJob[jobId]
			if ok {
				jobDetails.JobRuns = runs
			}
		}
	}
	if req.ExpandDiagnostics {
		return q.addRejectionReasons(ctx, queries, detailsById)
	}
	return nil
}

func (q *QueryApi) GetJobErrors(ctx context.Context, req *api.JobErrorsRequest) (*api.JobErrorsResponse, error) {
	if len(req.JobIds) > q.maxQueryItems {
		return nil, fmt.Errorf("request contained more than %d JobIds", q.maxQueryItems)
	}

	queries := database.New(q.db)
	queryResult, err := queries.GetJobErrorsByJobIds(ctx, req.JobIds)
	if err != nil {
		return nil, err
	}

	decompressor := q.decompressorFactory()
	errorsById := make(map[string]string, len(queryResult))
	for _, row := range queryResult {
		if len(row.Error) > 0 {
			decompressed, err := decompressor.Decompress(row.Error)
			if err != nil {
				return nil, err
			}
			errorsById[row.JobID] = string(decompressed)
		} else {
			errorsById[row.JobID] = ""
		}
	}
	return &api.JobErrorsResponse{
		JobErrors: errorsById,
	}, nil
}

func (q *QueryApi) GetJobRunDetails(ctx context.Context, req *api.JobRunDetailsRequest) (*api.JobRunDetailsResponse, error) {
	if len(req.RunIds) > q.maxQueryItems {
		return nil, fmt.Errorf("request contained more than %d RunIds", q.maxQueryItems)
	}

	queries := database.New(q.db)
	resultRows, err := queries.GetJobRunsByRunIds(ctx, req.RunIds)
	if err != nil {
		return nil, err
	}
	detailsById := make(map[string]*api.JobRunDetails, len(resultRows))
	decompressor := q.runDecompressor(req.ExpandDiagnostics)
	for _, row := range resultRows {
		jobRunDetails, err := parseJobDetails(row, decompressor)
		if err != nil {
			return nil, err
		}
		detailsById[row.RunID] = jobRunDetails
	}
	return &api.JobRunDetailsResponse{
		JobRunDetails: detailsById,
	}, nil
}

func (q *QueryApi) GetJobStatus(ctx context.Context, req *api.JobStatusRequest) (*api.JobStatusResponse, error) {
	if len(req.JobIds) > q.maxQueryItems {
		return nil, fmt.Errorf("request contained more than %d jobIds", q.maxQueryItems)
	}

	queries := database.New(q.db)
	queryResult, err := queries.GetJobStates(ctx, req.JobIds)
	if err != nil {
		return nil, err
	}
	dbStatusById := make(map[string]int16, len(queryResult))
	for _, dbRow := range queryResult {
		dbStatusById[dbRow.JobID] = dbRow.State
	}

	apiStatusById := make(map[string]api.JobState, len(queryResult))
	for _, jobId := range req.JobIds {
		dbStatus, ok := dbStatusById[jobId]
		if ok {
			apiStatusById[jobId] = parseDbJobStateToApi(dbStatus)
		} else {
			apiStatusById[jobId] = api.JobState_UNKNOWN // We don't know about this job
		}
	}

	return &api.JobStatusResponse{
		JobStates: apiStatusById,
	}, nil
}

func (q *QueryApi) GetJobStatusUsingExternalJobUri(ctx context.Context, req *api.JobStatusUsingExternalJobUriRequest) (*api.JobStatusResponse, error) {
	if req.ExternalJobUri == "" {
		return nil, fmt.Errorf("request must contain external job uri")
	}

	queries := database.New(q.db)
	queryResult, err := queries.GetJobStatesUsingExternalSystemUri(ctx, database.GetJobStatesUsingExternalSystemUriParams{
		Queue:          req.Queue,
		Jobset:         req.Jobset,
		ExternalJobUri: req.ExternalJobUri,
	})
	if err != nil {
		return nil, err
	}

	apiStatusById := make(map[string]api.JobState, len(queryResult))
	for _, dbRow := range queryResult {
		apiStatusById[dbRow.JobID] = parseDbJobStateToApi(dbRow.State)
	}

	return &api.JobStatusResponse{
		JobStates: apiStatusById,
	}, nil
}

func (q *QueryApi) GetActiveQueues(ctx context.Context, _ *api.GetActiveQueuesRequest) (*api.GetActiveQueuesResponse, error) {
	queries := database.New(q.db)
	activeQueues, err := queries.GetActiveQueuesByPool(ctx)
	if err != nil {
		return nil, fmt.Errorf("could not get active queues by pool")
	}
	queuesByPool := map[string]*api.ActiveQueues{}
	for _, result := range activeQueues {
		if result.Pool == nil {
			continue
		}

		pool := *result.Pool
		if _, ok := queuesByPool[pool]; !ok {
			queuesByPool[pool] = &api.ActiveQueues{
				Queues: []string{},
			}
		}
		queuesByPool[pool].Queues = append(queuesByPool[pool].Queues, result.Queue)
	}

	return &api.GetActiveQueuesResponse{
		ActiveQueuesByPool: queuesByPool,
	}, nil
}

func parseDbJobStateToApi(dbStatus int16) api.JobState {
	apiStatus, ok := JobStateMap[dbStatus]
	if !ok {
		apiStatus = api.JobState_UNKNOWN // We know about this job but we can't map its state
	}
	return apiStatus
}

// parseJobDetails makes the details of a run from its row. The diagnostics of the run, which are stored compressed and
// can be large, are only in the details when a decompressor is given.
func parseJobDetails(row database.JobRun, decompressor compress.Decompressor) (*api.JobRunDetails, error) {
	runState, ok := JobRunStateMap[row.JobRunState]
	if !ok {
		runState = api.JobRunState_RUN_STATE_UNKNOWN
	}
	ingressAddresses, err := parseIngressAddresses(row.IngressAddresses)
	if err != nil {
		return nil, fmt.Errorf("failed to parse ingress addresses for run %s: %w", row.RunID, err)
	}
	details := &api.JobRunDetails{
		RunId:              row.RunID,
		JobId:              row.JobID,
		State:              runState,
		Cluster:            row.Cluster,
		Node:               NilStringToString(row.Node),
		PodName:            podname.Resolve(row.JobID, row.PodName, row.Pending.Valid, row.Started.Valid),
		LeasedTs:           DbTimeToTimestamp(row.Leased),
		PendingTs:          DbTimeToTimestamp(row.Pending),
		StartedTs:          DbTimeToTimestamp(row.Started),
		FinishedTs:         DbTimeToTimestamp(row.Finished),
		IngressAddresses:   ingressAddresses,
		Pool:               NilStringToString(row.Pool),
		ExitCode:           int32Value(row.ExitCode),
		FailureCategory:    NilStringToString(row.FailureCategory),
		FailureSubcategory: NilStringToString(row.FailureSubcategory),
	}
	if decompressor == nil {
		return details, nil
	}
	if details.Error, err = decompressString(decompressor, row.Error); err != nil {
		return nil, fmt.Errorf("failed to decompress the error of run %s: %w", row.RunID, err)
	}
	if details.DebugMessage, err = decompressString(decompressor, row.Debug); err != nil {
		return nil, fmt.Errorf("failed to decompress the debug message of run %s: %w", row.RunID, err)
	}
	// This is stored as it is, as JSON, not compressed.
	details.SchedulerTerminationReason = string(row.SchedulerTerminationReason)
	return details, nil
}

// decompressString is what was stored compressed as a string, which is empty when nothing was stored.
func decompressString(decompressor compress.Decompressor, stored []byte) (string, error) {
	if len(stored) == 0 {
		return "", nil
	}
	decompressed, err := decompressor.Decompress(stored)
	if err != nil {
		return "", err
	}
	return string(decompressed), nil
}

// runDecompressor is what parseJobDetails needs to fill in the diagnostics of runs when they are asked for, and nil
// when they are not.
func (q *QueryApi) runDecompressor(expandDiagnostics bool) compress.Decompressor {
	if !expandDiagnostics {
		return nil
	}
	return q.decompressorFactory()
}

// addRejectionReasons fills in why each of the jobs that were rejected was. Only a rejected job has one: any other
// failure is recorded for a run.
func (q *QueryApi) addRejectionReasons(ctx context.Context, queries *database.Queries, details map[string]*api.JobDetails) error {
	var rejected []string
	for jobId, job := range details {
		if job.State == api.JobState_REJECTED {
			rejected = append(rejected, jobId)
		}
	}
	if len(rejected) == 0 {
		return nil
	}
	rows, err := queries.GetJobRejectionErrorsByJobIds(ctx, rejected)
	if err != nil {
		return err
	}
	decompressor := q.decompressorFactory()
	for _, row := range rows {
		reason, err := decompressString(decompressor, row.Error)
		if err != nil {
			return fmt.Errorf("failed to decompress the rejection reason of job %s: %w", row.JobID, err)
		}
		if job, ok := details[row.JobID]; ok {
			job.RejectionReason = reason
		}
	}
	return nil
}

func parseIngressAddresses(raw []byte) (map[int32]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var ingressAddresses map[int32]string
	if err := json.Unmarshal(raw, &ingressAddresses); err != nil {
		return nil, fmt.Errorf("unmarshal ingress addresses json: %w", err)
	}
	if len(ingressAddresses) == 0 {
		return nil, nil
	}
	return ingressAddresses, nil
}
