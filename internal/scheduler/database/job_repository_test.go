package database

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/database"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const defaultBatchSize = 1

func TestFetchInitialJobs(t *testing.T) {
	leasedJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	expectedLeasedJob := Job{
		JobID:          leasedJob.JobID,
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
		Serial:         1,
	}

	leasedJobRun := Run{
		RunID:       util.NewULID(),
		JobID:       leasedJob.JobID,
		JobSet:      "test-jobset",
		Executor:    "test-executor",
		Node:        "test-node-0",
		Running:     true,
		StopRequest: []byte("stop-request"),
	}

	expectedLeasedJobRun := Run{
		RunID:       leasedJobRun.RunID,
		JobID:       leasedJob.JobID,
		JobSet:      "test-jobset",
		Executor:    "test-executor",
		Node:        "test-node-0",
		Running:     true,
		Serial:      1,
		StopRequest: []byte("stop-request"),
	}

	queuedJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		Queued:         true,
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	expectedQueuedJob := Job{
		JobID:          queuedJob.JobID,
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		Queued:         true,
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
		Serial:         2,
	}

	cancelledJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		Cancelled:      true,
		SchedulingInfo: []byte{byte(0)},
	}

	cancelledJobRun := Run{
		RunID:     util.NewULID(),
		JobID:     cancelledJob.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Node:      "test-node-0",
		Cancelled: true,
	}

	failedJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		Failed:         true,
		SchedulingInfo: []byte{byte(0)},
	}

	failedJobRun := Run{
		RunID:    util.NewULID(),
		JobID:    failedJob.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Node:     "test-node-0",
		Failed:   true,
	}

	succeededJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		Queued:         false,
		QueuedVersion:  1,
		Succeeded:      true,
		SchedulingInfo: []byte{byte(0)},
	}

	succeededJobRun := Run{
		RunID:     util.NewULID(),
		JobID:     succeededJob.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Node:      "test-node-0",
		Succeeded: true,
	}

	var onlyTerminalJobsAndRunsSerial int64 = 3
	var onlyRunsExpectedMaxRunSerial int64 = 4

	tests := map[string]struct {
		dbJobs               []Job
		dbRuns               []Run
		expectedJobs         []Job
		expectedRuns         []Run
		expectedMaxJobSerial *int64
		expectedMaxRunSerial *int64
	}{
		"all jobs and runs": {
			dbJobs:       []Job{leasedJob, queuedJob, cancelledJob, failedJob, succeededJob},
			expectedJobs: []Job{expectedLeasedJob, expectedQueuedJob},
			dbRuns:       []Run{leasedJobRun, cancelledJobRun, failedJobRun, succeededJobRun},
			expectedRuns: []Run{expectedLeasedJobRun},
		},
		"only terminal jobs and runs": {
			dbJobs:               []Job{cancelledJob, failedJob, succeededJob},
			expectedJobs:         []Job{},
			dbRuns:               []Run{cancelledJobRun, failedJobRun, succeededJobRun},
			expectedRuns:         []Run{},
			expectedMaxJobSerial: &onlyTerminalJobsAndRunsSerial,
			expectedMaxRunSerial: &onlyTerminalJobsAndRunsSerial,
		},
		"only jobs": {
			dbJobs:       []Job{leasedJob, queuedJob, cancelledJob, failedJob, succeededJob},
			expectedJobs: []Job{expectedLeasedJob, expectedQueuedJob},
			expectedRuns: []Run{},
		},
		"only runs": {
			dbRuns:               []Run{leasedJobRun, cancelledJobRun, failedJobRun, succeededJobRun},
			expectedJobs:         []Job{},
			expectedRuns:         []Run{},
			expectedMaxRunSerial: &onlyRunsExpectedMaxRunSerial,
		},
		"empty db": {
			expectedJobs: []Job{},
			expectedRuns: []Run{},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)

				// Set up db
				err := upsertJobs(ctx, repo.db, tc.dbJobs)
				require.NoError(t, err)
				err = upsertRuns(ctx, repo.db, tc.dbRuns)
				require.NoError(t, err)

				// Fetch updates
				jobs, runs, maxJobSerial, maxRunSerial, err := repo.FetchInitialJobs(ctx)
				require.NoError(t, err)

				// Runs will have LastModified filled in- we don't want to compare this
				for i := range runs {
					runs[i].LastModified = time.Time{}
				}

				// Assert results
				assert.Equal(t, tc.expectedJobs, jobs)
				assert.Equal(t, tc.expectedRuns, runs)
				if tc.expectedMaxJobSerial == nil {
					assert.Nil(t, maxJobSerial)
				} else {
					assert.NotNil(t, maxJobSerial)
					assert.Equal(t, *tc.expectedMaxJobSerial, *maxJobSerial)
				}
				if tc.expectedMaxRunSerial == nil {
					assert.Nil(t, maxRunSerial)
				} else {
					assert.NotNil(t, maxRunSerial)
					assert.Equal(t, *tc.expectedMaxRunSerial, *maxRunSerial)
				}

				cancel()
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestFetchJobUpdates(t *testing.T) {
	dbJobs, expectedJobs := createTestJobs(10)
	dbRuns, expectedRuns := createTestRuns(10)

	tests := map[string]struct {
		dbJobs       []Job
		dbRuns       []Run
		jobsSerial   int64
		runsSerial   int64
		expectedJobs []Job
		expectedRuns []Run
	}{
		"all jobs": {
			dbJobs:       dbJobs,
			expectedJobs: expectedJobs,
			expectedRuns: []Run{},
			jobsSerial:   0,
		},
		"some jobs": {
			dbJobs:       dbJobs,
			expectedJobs: expectedJobs[5:],
			expectedRuns: []Run{},
			jobsSerial:   5,
		},
		"no jobs": {
			dbJobs:       dbJobs,
			expectedJobs: []Job{},
			expectedRuns: []Run{},
			jobsSerial:   10,
		},
		"all runs": {
			dbRuns:       dbRuns,
			expectedRuns: expectedRuns,
			expectedJobs: []Job{},
			jobsSerial:   0,
		},
		"some runs": {
			dbRuns:       dbRuns,
			expectedRuns: expectedRuns[5:],
			expectedJobs: []Job{},
			runsSerial:   5,
		},
		"no runs": {
			dbRuns:       dbRuns,
			expectedJobs: []Job{},
			expectedRuns: []Run{},
			runsSerial:   10,
		},
		"both jobs and runs": {
			dbJobs:       dbJobs,
			dbRuns:       dbRuns,
			expectedJobs: expectedJobs,
			expectedRuns: expectedRuns,
		},
		"empty db": {
			expectedJobs: []Job{},
			expectedRuns: []Run{},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)

				// Set up db
				err := upsertJobs(ctx, repo.db, tc.dbJobs)
				require.NoError(t, err)
				err = upsertRuns(ctx, repo.db, tc.dbRuns)
				require.NoError(t, err)

				// Fetch updates
				jobs, runs, err := repo.FetchJobUpdates(ctx, tc.jobsSerial, tc.runsSerial)
				require.NoError(t, err)

				// Runs will have LastModified filled in- we don't want to compare this
				for i := range runs {
					runs[i].LastModified = time.Time{}
				}

				// Assert results
				assert.Equal(t, tc.expectedJobs, jobs)
				assert.Equal(t, tc.expectedRuns, runs)
				cancel()
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestFetchJobRunErrors(t *testing.T) {
	const numErrors = 10

	dbErrors := make([]JobRunError, numErrors)
	expectedErrors := make([]*armadaevents.Error, numErrors)

	for i := 0; i < numErrors; i++ {
		runError := &armadaevents.Error{
			Terminal: true,
			Reason: &armadaevents.Error_PodError{
				PodError: &armadaevents.PodError{
					PodNumber: int32(i), // makes each error unique
				},
			},
		}
		expectedErrors[i] = runError
		dbErrors[i] = JobRunError{
			RunID: uuid.NewString(),
			JobID: util.NewULID(),
			Error: protoutil.MustMarshallAndCompress(runError, compress.NewThreadSafeZlibCompressor(1024)),
		}
	}

	tests := map[string]struct {
		errorsInDb  []JobRunError
		idsToLookup []string
		expected    map[string]*armadaevents.Error
		expectError bool
	}{
		"single error": {
			errorsInDb:  dbErrors,
			idsToLookup: []string{dbErrors[1].RunID},
			expected:    map[string]*armadaevents.Error{dbErrors[1].RunID: expectedErrors[1]},
		},
		"multiple errors": {
			errorsInDb:  dbErrors,
			idsToLookup: []string{dbErrors[1].RunID, dbErrors[4].RunID, dbErrors[5].RunID, dbErrors[7].RunID},
			expected: map[string]*armadaevents.Error{
				dbErrors[1].RunID: expectedErrors[1],
				dbErrors[4].RunID: expectedErrors[4],
				dbErrors[5].RunID: expectedErrors[5],
				dbErrors[7].RunID: expectedErrors[7],
			},
		},
		"some errors missing": {
			errorsInDb:  dbErrors,
			idsToLookup: []string{dbErrors[1].RunID, uuid.NewString(), uuid.NewString(), dbErrors[7].RunID},
			expected: map[string]*armadaevents.Error{
				dbErrors[1].RunID: expectedErrors[1],
				dbErrors[7].RunID: expectedErrors[7],
			},
		},
		"all errors missing": {
			errorsInDb:  dbErrors,
			idsToLookup: []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()},
			expected:    map[string]*armadaevents.Error{},
		},
		"emptyDb": {
			errorsInDb:  []JobRunError{},
			idsToLookup: []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()},
			expected:    map[string]*armadaevents.Error{},
		},
		"invalid data": {
			errorsInDb: []JobRunError{{
				RunID: dbErrors[0].RunID,
				JobID: dbErrors[0].JobID,
				Error: []byte{0x1, 0x4, 0x5}, // not a valid compressed proto
			}},
			idsToLookup: []string{dbErrors[0].RunID},
			expectError: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
				// Set up db
				err := database.UpsertWithTransaction(ctx, repo.db, "job_run_errors", tc.errorsInDb)
				require.NoError(t, err)

				// Fetch updates
				received, err := repo.FetchJobRunErrors(ctx, tc.idsToLookup)
				if tc.expectError {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, tc.expected, received)
				}
				cancel()
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestCountReceivedPartitions(t *testing.T) {
	tests := map[string]struct {
		numPartitions int
	}{
		"100 partitions": {
			numPartitions: 100,
		},
		"0 partitions": {
			numPartitions: 0,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)

				markers := make([]Marker, tc.numPartitions)
				groupId := uuid.New()
				for i := 0; i < tc.numPartitions; i++ {
					markers[i] = Marker{
						GroupID:     groupId,
						PartitionID: int32(i),
					}
				}

				// Set up db
				err := insertMarkers(ctx, markers, repo.db)
				require.NoError(t, err)

				// Fetch updates
				received, err := repo.CountReceivedPartitions(ctx, groupId)
				require.NoError(t, err)

				assert.Equal(t, uint32(tc.numPartitions), received)

				cancel()
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func createTestJobs(numJobs int) ([]Job, []Job) {
	dbJobs := make([]Job, numJobs)
	expectedJobs := make([]Job, numJobs)

	testCancelUser := "test-cancelling-user"

	for i := 0; i < numJobs; i++ {
		dbJobs[i] = Job{
			JobID:                   util.NewULID(),
			JobSet:                  "test-jobset",
			Queue:                   "test-queue",
			Submitted:               int64(i),
			Priority:                int64(i),
			Queued:                  false,
			QueuedVersion:           1,
			CancelRequested:         true,
			CancelUser:              &testCancelUser,
			Cancelled:               true,
			CancelByJobsetRequested: true,
			Succeeded:               true,
			Failed:                  true,
			SchedulingInfo:          []byte{byte(i)},
		}
	}

	for i, job := range dbJobs {
		expectedJobs[i] = Job{
			JobID:                   job.JobID,
			JobSet:                  job.JobSet,
			Queue:                   job.Queue,
			Submitted:               job.Submitted,
			Priority:                job.Priority,
			CancelRequested:         job.CancelRequested,
			CancelUser:              job.CancelUser,
			Queued:                  job.Queued,
			QueuedVersion:           job.QueuedVersion,
			CancelByJobsetRequested: true,
			Cancelled:               job.Cancelled,
			Succeeded:               job.Succeeded,
			Failed:                  job.Failed,
			SchedulingInfo:          job.SchedulingInfo,
			Serial:                  int64(i + 1),
		}
	}
	return dbJobs, expectedJobs
}

func createTestJobMetadata(jobs []Job) map[string]JobMetadatum {
	return armadamaps.FromSlice(
		jobs,
		func(job Job) string { return job.JobID },
		func(job Job) JobMetadatum {
			return JobMetadatum{
				JobID:         job.JobID,
				SubmitMessage: []byte("submit-" + job.JobID),
				Groups:        []byte("groups-" + job.JobID),
			}
		},
	)
}

func TestCheckExecutorRuns(t *testing.T) {
	const executor = "test-executor"
	runIds := make([]string, 3)
	for i := 0; i < len(runIds); i++ {
		runIds[i] = uuid.New().String()
	}
	stopRequest := []byte("stop request")
	stopTime := time.Now().UTC()
	stoppedRun := func(runId string) StoppedRun {
		return StoppedRun{RunId: runId, JobId: "job-" + runId, Queue: "queue", JobSet: "job-set"}
	}
	runWithStopRequest := func(runId string, executor string) Run {
		return Run{RunID: runId, JobID: "job-" + runId, Queue: "queue", JobSet: "job-set", Executor: executor, StopRequest: stopRequest}
	}

	tests := map[string]struct {
		dbRuns           []Run
		runsToCheck      []string
		expectedToCancel []string
		expectedStopped  []StoppedRun
	}{
		"empty database": {
			runsToCheck:      runIds,
			expectedToCancel: runIds,
		},
		"no run to cancel": {
			runsToCheck: runIds,
			dbRuns: []Run{
				{RunID: runIds[0]},
				{RunID: runIds[1]},
				{RunID: runIds[2]},
			},
			expectedToCancel: nil,
		},
		"terminated run": {
			runsToCheck: runIds,
			dbRuns: []Run{
				{RunID: runIds[0]},
				{RunID: runIds[1], Succeeded: true},
				{RunID: runIds[2]},
			},
			expectedToCancel: []string{runIds[1]},
		},
		"run missing": {
			runsToCheck: runIds,
			dbRuns: []Run{
				{RunID: runIds[0]},
				{RunID: runIds[2]},
			},
			expectedToCancel: []string{runIds[1]},
		},
		"a listed run with a stop request is cancelled and not stopped": {
			runsToCheck:      runIds[:1],
			dbRuns:           []Run{runWithStopRequest(runIds[0], executor)},
			expectedToCancel: runIds[:1],
		},
		"an unlisted run with a stop request on the executor is stopped": {
			dbRuns:          []Run{runWithStopRequest(runIds[0], executor)},
			expectedStopped: []StoppedRun{stoppedRun(runIds[0])},
		},
		"two unlisted runs with a stop request on the executor are both stopped": {
			runsToCheck:     runIds[2:],
			dbRuns:          []Run{runWithStopRequest(runIds[0], executor), runWithStopRequest(runIds[1], executor), {RunID: runIds[2], Executor: executor}},
			expectedStopped: []StoppedRun{stoppedRun(runIds[0]), stoppedRun(runIds[1])},
		},
		"an unlisted run with a stop request on another executor is not stopped": {
			dbRuns: []Run{runWithStopRequest(runIds[0], "other-executor")},
		},
		"an unlisted run with a stop request and a stop time is not stopped again": {
			dbRuns: []Run{func() Run {
				run := runWithStopRequest(runIds[0], executor)
				run.TerminatedTimestamp = &stopTime
				return run
			}()},
		},
		"an unlisted terminated run with a stop request is not stopped": {
			dbRuns: []Run{func() Run {
				run := runWithStopRequest(runIds[0], executor)
				run.Succeeded = true
				return run
			}()},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 500*time.Second)
				t.Cleanup(cancel)

				require.NoError(t, upsertRuns(ctx, repo.db, tc.dbRuns))

				runCheck, err := repo.CheckExecutorRuns(ctx, executor, tc.runsToCheck)
				require.NoError(t, err)
				expectedToCancel := slices.Clone(tc.expectedToCancel)
				slices.Sort(expectedToCancel)
				slices.Sort(runCheck.RunsToCancel)
				assert.Equal(t, expectedToCancel, runCheck.RunsToCancel)
				expectedStopped := slices.Clone(tc.expectedStopped)
				byRunId := func(a, b StoppedRun) int { return strings.Compare(a.RunId, b.RunId) }
				slices.SortFunc(expectedStopped, byRunId)
				slices.SortFunc(runCheck.StoppedRuns, byRunId)
				assert.Equal(t, expectedStopped, runCheck.StoppedRuns)
				return nil
			})
			require.NoError(t, err)
		})
	}
}

// TestCheckExecutorRuns_StopCheckCanUseTheAwaitingStopIndex turns off sequential scans, because the planner prefers
// them on a small table. The plan then shows that the stop check can use the partial index.
func TestCheckExecutorRuns_StopCheckCanUseTheAwaitingStopIndex(t *testing.T) {
	err := withJobRepository(func(repo *PostgresJobRepository) error {
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 500*time.Second)
		t.Cleanup(cancel)
		return pgx.BeginTxFunc(ctx, repo.db, pgx.TxOptions{}, func(tx pgx.Tx) error {
			tmpTable, err := insertRunIdsToTmpTable(ctx, tx, nil)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "SET LOCAL enable_seqscan = off")
			require.NoError(t, err)

			rows, err := tx.Query(ctx, "EXPLAIN "+fmt.Sprintf(stoppedRunsQuery, tmpTable), "test-executor")
			require.NoError(t, err)
			plan, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			assert.Contains(t, strings.Join(plan, "\n"), "idx_runs_awaiting_stop")
			return nil
		})
	})
	require.NoError(t, err)
}

func TestFetchJobRunLeases(t *testing.T) {
	const executorName = "testExecutor"
	dbJobs, _ := createTestJobs(5)
	jobMetadata := createTestJobMetadata(dbJobs)

	// first three runs can be picked up by executor
	// last three runs are not available
	dbRuns := []Run{
		{
			RunID:    uuid.NewString(),
			JobID:    dbJobs[0].JobID,
			JobSet:   "test-jobset",
			Executor: executorName,
			Pool:     "test-pool",
		},
		{
			RunID:    uuid.NewString(),
			JobID:    dbJobs[1].JobID,
			JobSet:   "test-jobset",
			Executor: executorName,
			Pool:     "test-pool-away",
		},
		{
			RunID:    uuid.NewString(),
			JobID:    dbJobs[2].JobID,
			JobSet:   "test-jobset",
			Executor: executorName,
			Pool:     "test-pool",
		},
		{
			RunID:    uuid.NewString(),
			JobID:    dbJobs[2].JobID,
			JobSet:   "test-jobset",
			Executor: executorName,
			Pool:     "test-pool",
			PodRequirementsOverlay: protoutil.MustMarshall(
				&schedulerobjects.PodRequirements{
					Tolerations: []*v1.Toleration{
						{
							Key:    "whale",
							Value:  "true",
							Effect: v1.TaintEffectNoSchedule,
						},
					},
				},
			),
		},
		{
			RunID:    uuid.NewString(),
			JobID:    dbJobs[0].JobID,
			JobSet:   "test-jobset",
			Executor: executorName,
			Pool:     "test-pool",
			Failed:   true, // should be ignored as terminal
		},
		{
			RunID:       uuid.NewString(),
			JobID:       dbJobs[1].JobID,
			JobSet:      "test-jobset",
			Executor:    executorName,
			Pool:        "test-pool",
			StopRequest: []byte("stop request"), // should be ignored, because it waits for its pod to stop
		},
	}
	expectedLeases := make([]*JobRunLease, 4)
	for i := range expectedLeases {
		jobID := dbRuns[i].JobID
		expectedLeases[i] = &JobRunLease{
			RunID:                  dbRuns[i].RunID,
			Queue:                  dbJobs[i].Queue,
			Pool:                   dbRuns[i].Pool,
			JobSet:                 dbJobs[i].JobSet,
			UserID:                 dbJobs[i].UserID,
			SubmitMessage:          jobMetadata[jobID].SubmitMessage,
			Groups:                 jobMetadata[jobID].Groups,
			PodRequirementsOverlay: dbRuns[i].PodRequirementsOverlay,
		}
	}
	tests := map[string]struct {
		dbRuns         []Run
		dbJobs         []Job
		excludedRuns   []string
		maxRowsToFetch uint
		executor       string
		expectedLeases []*JobRunLease
	}{
		"all runs": {
			dbJobs:         dbJobs,
			dbRuns:         dbRuns,
			excludedRuns:   nil,
			maxRowsToFetch: 100,
			executor:       executorName,
			expectedLeases: expectedLeases,
		},
		"limit rows": {
			dbJobs:         dbJobs,
			dbRuns:         dbRuns,
			excludedRuns:   nil,
			maxRowsToFetch: 2,
			executor:       executorName,
			expectedLeases: []*JobRunLease{expectedLeases[0], expectedLeases[1]},
		},
		"exclude one run": {
			dbJobs:         dbJobs,
			dbRuns:         dbRuns,
			excludedRuns:   []string{dbRuns[1].RunID},
			maxRowsToFetch: 100,
			executor:       executorName,
			expectedLeases: []*JobRunLease{expectedLeases[0], expectedLeases[2], expectedLeases[3]},
		},
		"exclude everything": {
			dbJobs:         dbJobs,
			dbRuns:         dbRuns,
			excludedRuns:   []string{dbRuns[0].RunID, dbRuns[1].RunID, dbRuns[2].RunID, dbRuns[3].RunID},
			maxRowsToFetch: 100,
			executor:       executorName,
			expectedLeases: nil,
		},
		"another executor": {
			dbJobs:         dbJobs,
			dbRuns:         dbRuns,
			excludedRuns:   nil,
			maxRowsToFetch: 100,
			executor:       "some other executor",
			expectedLeases: nil,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withJobRepository(func(repo *PostgresJobRepository) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)

				// Set up db
				err := upsertJobs(ctx, repo.db, tc.dbJobs)
				require.NoError(t, err)
				err = upsertJobMetadata(ctx, repo.db, maps.Values(jobMetadata))
				require.NoError(t, err)
				err = upsertRuns(ctx, repo.db, tc.dbRuns)
				require.NoError(t, err)

				leases, err := repo.FetchJobRunLeases(ctx, tc.executor, tc.maxRowsToFetch, tc.excludedRuns)
				require.NoError(t, err)
				leaseSort := func(a *JobRunLease, b *JobRunLease) int {
					if a.RunID > b.RunID {
						return -1
					} else if a.RunID < b.RunID {
						return 1
					} else {
						return 0
					}
				}
				slices.SortFunc(leases, leaseSort)
				slices.SortFunc(tc.expectedLeases, leaseSort)
				assert.Equal(t, tc.expectedLeases, leases)
				cancel()
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func createTestRuns(numRuns int) ([]Run, []Run) {
	dbRuns := make([]Run, numRuns)
	expectedRuns := make([]Run, numRuns)

	for i := 0; i < numRuns; i++ {
		dbRuns[i] = Run{
			RunID:       uuid.NewString(),
			JobID:       util.NewULID(),
			JobSet:      "test-jobset",
			Executor:    "test-executor",
			Node:        fmt.Sprintf("test-node-%d", i),
			Cancelled:   true,
			Running:     true,
			Succeeded:   true,
			Failed:      true,
			Returned:    true,
			StopRequest: []byte(fmt.Sprintf("stop-request-%d", i)),
		}
	}

	for i, run := range dbRuns {
		expectedRuns[i] = Run{
			RunID:       run.RunID,
			JobID:       run.JobID,
			JobSet:      run.JobSet,
			Executor:    run.Executor,
			Node:        fmt.Sprintf("test-node-%d", i),
			Cancelled:   run.Cancelled,
			Running:     run.Running,
			Succeeded:   run.Succeeded,
			Failed:      run.Failed,
			Returned:    run.Returned,
			Terminated:  true,
			Serial:      int64(i + 1),
			StopRequest: run.StopRequest,
		}
	}
	return dbRuns, expectedRuns
}

func TestSelectJobsByExecutorAndQueues(t *testing.T) {
	activeJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}
	otherQueueJob := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "other-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	activeRun := Run{
		RunID:    uuid.NewString(),
		JobID:    activeJob.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
	}
	terminatedRun := Run{
		RunID:     uuid.NewString(),
		JobID:     activeJob.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Cancelled: true,
	}
	otherQueueRun := Run{
		RunID:    uuid.NewString(),
		JobID:    otherQueueJob.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "other-queue",
	}
	preemptedRun := Run{
		RunID:     uuid.NewString(),
		JobID:     activeJob.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Preempted: true,
	}
	otherExecutorRun := Run{
		RunID:    uuid.NewString(),
		JobID:    activeJob.JobID,
		JobSet:   "test-jobset",
		Executor: "other-executor",
		Queue:    "test-queue",
	}

	tests := map[string]struct {
		dbJobs       []Job
		dbRuns       []Run
		executor     string
		queues       []string
		expectedJobs int
	}{
		"active run returned": {
			dbJobs:       []Job{activeJob},
			dbRuns:       []Run{activeRun},
			executor:     "test-executor",
			queues:       []string{"test-queue"},
			expectedJobs: 1,
		},
		"terminated run excluded": {
			dbJobs:       []Job{activeJob},
			dbRuns:       []Run{terminatedRun},
			executor:     "test-executor",
			queues:       []string{"test-queue"},
			expectedJobs: 0,
		},
		"preempted run excluded": {
			dbJobs:       []Job{activeJob},
			dbRuns:       []Run{preemptedRun},
			executor:     "test-executor",
			queues:       []string{"test-queue"},
			expectedJobs: 0,
		},
		"filters by queue": {
			dbJobs:       []Job{activeJob, otherQueueJob},
			dbRuns:       []Run{activeRun, otherQueueRun},
			executor:     "test-executor",
			queues:       []string{"test-queue"},
			expectedJobs: 1,
		},
		"filters by executor": {
			dbJobs:       []Job{activeJob},
			dbRuns:       []Run{activeRun, otherExecutorRun},
			executor:     "test-executor",
			queues:       []string{"test-queue"},
			expectedJobs: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := WithTestDb(func(queries *Queries, db *pgxpool.Pool) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
				t.Cleanup(cancel)

				err := upsertJobs(ctx, db, tc.dbJobs)
				require.NoError(t, err)
				err = upsertRuns(ctx, db, tc.dbRuns)
				require.NoError(t, err)

				jobs, err := queries.SelectJobsByExecutorAndQueues(ctx, SelectJobsByExecutorAndQueuesParams{
					Executor: tc.executor,
					Queues:   tc.queues,
				})
				require.NoError(t, err)
				assert.Equal(t, tc.expectedJobs, len(jobs))
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestSelectLeasedJobsByQueue(t *testing.T) {
	job := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	leasedRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
	}
	pendingRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Pending:  true,
	}
	runningRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Running:  true,
	}
	terminatedRun := Run{
		RunID:     uuid.NewString(),
		JobID:     job.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Cancelled: true,
	}
	preemptedRun := Run{
		RunID:     uuid.NewString(),
		JobID:     job.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Preempted: true,
	}

	tests := map[string]struct {
		dbRuns       []Run
		expectedJobs int
	}{
		"leased run returned": {
			dbRuns:       []Run{leasedRun},
			expectedJobs: 1,
		},
		"pending run excluded": {
			dbRuns:       []Run{pendingRun},
			expectedJobs: 0,
		},
		"running run excluded": {
			dbRuns:       []Run{runningRun},
			expectedJobs: 0,
		},
		"terminated run excluded": {
			dbRuns:       []Run{terminatedRun},
			expectedJobs: 0,
		},
		"preempted run excluded": {
			dbRuns:       []Run{preemptedRun},
			expectedJobs: 0,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := WithTestDb(func(queries *Queries, db *pgxpool.Pool) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
				t.Cleanup(cancel)

				err := upsertJobs(ctx, db, []Job{job})
				require.NoError(t, err)
				err = upsertRuns(ctx, db, tc.dbRuns)
				require.NoError(t, err)

				jobs, err := queries.SelectLeasedJobsByQueue(ctx, SelectLeasedJobsByQueueParams{Queue: []string{"test-queue"}})
				require.NoError(t, err)
				assert.Equal(t, tc.expectedJobs, len(jobs))
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestSelectPendingJobsByQueue(t *testing.T) {
	job := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	pendingRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Pending:  true,
	}
	leasedRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
	}
	terminatedPendingRun := Run{
		RunID:     uuid.NewString(),
		JobID:     job.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Pending:   true,
		Cancelled: true,
	}
	preemptedPendingRun := Run{
		RunID:     uuid.NewString(),
		JobID:     job.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Pending:   true,
		Preempted: true,
	}

	tests := map[string]struct {
		dbRuns       []Run
		expectedJobs int
	}{
		"pending run returned": {
			dbRuns:       []Run{pendingRun},
			expectedJobs: 1,
		},
		"leased run excluded": {
			dbRuns:       []Run{leasedRun},
			expectedJobs: 0,
		},
		"terminated pending run excluded": {
			dbRuns:       []Run{terminatedPendingRun},
			expectedJobs: 0,
		},
		"preempted pending run excluded": {
			dbRuns:       []Run{preemptedPendingRun},
			expectedJobs: 0,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := WithTestDb(func(queries *Queries, db *pgxpool.Pool) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
				t.Cleanup(cancel)

				err := upsertJobs(ctx, db, []Job{job})
				require.NoError(t, err)
				err = upsertRuns(ctx, db, tc.dbRuns)
				require.NoError(t, err)

				jobs, err := queries.SelectPendingJobsByQueue(ctx, SelectPendingJobsByQueueParams{Queue: []string{"test-queue"}})
				require.NoError(t, err)
				assert.Equal(t, tc.expectedJobs, len(jobs))
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func TestSelectRunningJobsByQueue(t *testing.T) {
	job := Job{
		JobID:          util.NewULID(),
		JobSet:         "test-jobset",
		Queue:          "test-queue",
		QueuedVersion:  1,
		SchedulingInfo: []byte{byte(0)},
	}

	runningRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Running:  true,
	}
	returnedRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Running:  true,
		Returned: true,
	}
	terminatedRunningRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
		Running:  true,
		Failed:   true,
	}
	preemptedRunningRun := Run{
		RunID:     uuid.NewString(),
		JobID:     job.JobID,
		JobSet:    "test-jobset",
		Executor:  "test-executor",
		Queue:     "test-queue",
		Running:   true,
		Preempted: true,
	}
	leasedRun := Run{
		RunID:    uuid.NewString(),
		JobID:    job.JobID,
		JobSet:   "test-jobset",
		Executor: "test-executor",
		Queue:    "test-queue",
	}

	tests := map[string]struct {
		dbRuns       []Run
		expectedJobs int
	}{
		"running run returned": {
			dbRuns:       []Run{runningRun},
			expectedJobs: 1,
		},
		"returned run excluded": {
			dbRuns:       []Run{returnedRun},
			expectedJobs: 0,
		},
		"terminated running run excluded": {
			dbRuns:       []Run{terminatedRunningRun},
			expectedJobs: 0,
		},
		"preempted running run excluded": {
			dbRuns:       []Run{preemptedRunningRun},
			expectedJobs: 0,
		},
		"leased run excluded": {
			dbRuns:       []Run{leasedRun},
			expectedJobs: 0,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := WithTestDb(func(queries *Queries, db *pgxpool.Pool) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
				t.Cleanup(cancel)

				err := upsertJobs(ctx, db, []Job{job})
				require.NoError(t, err)
				err = upsertRuns(ctx, db, tc.dbRuns)
				require.NoError(t, err)

				jobs, err := queries.SelectRunningJobsByQueue(ctx, SelectRunningJobsByQueueParams{Queue: []string{"test-queue"}})
				require.NoError(t, err)
				assert.Equal(t, tc.expectedJobs, len(jobs))
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func withJobRepository(action func(repository *PostgresJobRepository) error) error {
	return WithTestDb(func(_ *Queries, db *pgxpool.Pool) error {
		repo := NewPostgresJobRepository(db, defaultBatchSize)
		return action(repo)
	})
}

func upsertJobs(ctx *armadacontext.Context, db *pgxpool.Pool, jobs []Job) error {
	return database.UpsertWithTransaction(ctx, db, "jobs", jobs, database.WithExcludeColumns("terminated"))
}

func upsertJobMetadata(ctx *armadacontext.Context, db *pgxpool.Pool, metadata []JobMetadatum) error {
	return database.UpsertWithTransaction(ctx, db, "job_metadata", metadata)
}

func upsertRuns(ctx *armadacontext.Context, db *pgxpool.Pool, runs []Run) error {
	return database.UpsertWithTransaction(ctx, db, "runs", runs, database.WithExcludeColumns("terminated"))
}

func insertMarkers(ctx *armadacontext.Context, markers []Marker, db *pgxpool.Pool) error {
	for _, marker := range markers {
		_, err := db.Exec(ctx, "INSERT INTO markers VALUES ($1, $2)", marker.GroupID, marker.PartitionID)
		if err != nil {
			return errors.WithStack(err)
		}
	}
	return nil
}
