package queryapi

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

const (
	defaultMaxQueryItems = 100
)

var (
	baseTime, _          = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:05.000Z")
	baseTimestamp        = protoutil.ToTimestamp(baseTime)
	testDecompressor     = func() compress.Decompressor { return &compress.NoOpDecompressor{} }
	testIngressAddresses = map[int32]string{
		80:  "ingress.example.com",
		443: "ingress-backup.example.com",
	}
)

func TestGetJobDetails(t *testing.T) {
	job1 := newJob("job1", lookout.JobQueuedOrdinal, "")
	job2 := newJob("job2", lookout.JobRunningOrdinal, "")
	job2.LatestRunID = pointer.String("run1")

	testJobs := []database.Job{job1, job2}

	testJobRuns := []database.JobRun{
		newJobRun("job2", "run1", lookout.JobRunRunningOrdinal, baseTime, "", testIngressAddresses),
		newJobRun("job2", "run2", lookout.JobRunLeaseReturnedOrdinal, baseTime.Add(-1*time.Minute), "", nil),
	}

	// setup job db
	tests := map[string]struct {
		request          *api.JobDetailsRequest
		expectedResponse *api.JobDetailsResponse
	}{
		"single job": {
			request: &api.JobDetailsRequest{
				JobIds: []string{"job1"},
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{
					"job1": newJobDetails("job1", api.JobState_QUEUED, ""),
				},
			},
		},
		"multiple jobs": {
			request: &api.JobDetailsRequest{
				JobIds: []string{"job1", "job2"},
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{
					"job1": newJobDetails("job1", api.JobState_QUEUED, ""),
					"job2": newJobDetails("job2", api.JobState_RUNNING, "run1"),
				},
			},
		},
		"no jobs": {
			request: &api.JobDetailsRequest{
				JobIds: []string{},
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{},
			},
		},
		"non existent job": {
			request: &api.JobDetailsRequest{
				JobIds: []string{"this job doesn't exist!"},
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{},
			},
		},
		"ask for run but no run available": {
			request: &api.JobDetailsRequest{
				JobIds:       []string{"job1"},
				ExpandJobRun: true,
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{
					"job1": newJobDetails("job1", api.JobState_QUEUED, ""),
				},
			},
		},
		"ask for runs": {
			request: &api.JobDetailsRequest{
				JobIds:       []string{"job2"},
				ExpandJobRun: true,
			},
			expectedResponse: &api.JobDetailsResponse{
				JobDetails: map[string]*api.JobDetails{
					"job2": newJobDetails(
						"job2",
						api.JobState_RUNNING,
						"run1",
						newJobRunDetails("job2", "run1", api.JobRunState_RUN_STATE_RUNNING, baseTime, testIngressAddresses),
						newJobRunDetails("job2", "run2", api.JobRunState_RUNS_STATE_LEASE_RETURNED, baseTime.Add(-1*time.Minute), nil),
					),
				},
			},
		},
	}
	withQueryAPIs(t, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		err := dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, testJobs)
		require.NoError(t, err)
		err = dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, testJobRuns)
		require.NoError(t, err)
	}, func(queryAPIs []*QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				for _, queryApi := range queryAPIs {
					resp, err := queryApi.GetJobDetails(ctx, tc.request)
					require.NoError(t, err)
					assert.Equal(t, tc.expectedResponse, resp)
				}
			})
		}
	})
}

func TestGetJobRunDetails(t *testing.T) {
	testJobs := []database.Job{
		newJob("job1", lookout.JobRunningOrdinal, ""),
	}

	testJobRuns := []database.JobRun{
		newJobRun("job1", "run1", lookout.JobRunRunningOrdinal, baseTime, "", testIngressAddresses),
		newJobRun("job1", "run2", lookout.JobRunLeaseReturnedOrdinal, baseTime.Add(-1*time.Minute), "", nil),
	}

	// setup job db
	tests := map[string]struct {
		request          *api.JobRunDetailsRequest
		expectedResponse *api.JobRunDetailsResponse
	}{
		"single run": {
			request: &api.JobRunDetailsRequest{
				RunIds: []string{"run1"},
			},
			expectedResponse: &api.JobRunDetailsResponse{
				JobRunDetails: map[string]*api.JobRunDetails{
					"run1": newJobRunDetails("job1", "run1", api.JobRunState_RUN_STATE_RUNNING, baseTime, testIngressAddresses),
				},
			},
		},
		"multiple runs": {
			request: &api.JobRunDetailsRequest{
				RunIds: []string{"run1", "run2"},
			},
			expectedResponse: &api.JobRunDetailsResponse{
				JobRunDetails: map[string]*api.JobRunDetails{
					"run1": newJobRunDetails("job1", "run1", api.JobRunState_RUN_STATE_RUNNING, baseTime, testIngressAddresses),
					"run2": newJobRunDetails("job1", "run2", api.JobRunState_RUNS_STATE_LEASE_RETURNED, baseTime.Add(-1*time.Minute), nil),
				},
			},
		},
		"no runs": {
			request: &api.JobRunDetailsRequest{
				RunIds: []string{"not a valid run"},
			},
			expectedResponse: &api.JobRunDetailsResponse{
				JobRunDetails: map[string]*api.JobRunDetails{},
			},
		},
		"empty runs": {
			request: &api.JobRunDetailsRequest{
				RunIds: []string{},
			},
			expectedResponse: &api.JobRunDetailsResponse{
				JobRunDetails: map[string]*api.JobRunDetails{},
			},
		},
	}
	withQueryAPIs(t, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		err := dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, testJobs)
		require.NoError(t, err)
		err = dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, testJobRuns)
		require.NoError(t, err)
	}, func(queryAPIs []*QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				for _, queryApi := range queryAPIs {
					resp, err := queryApi.GetJobRunDetails(ctx, tc.request)
					require.NoError(t, err)
					assert.Equal(t, tc.expectedResponse, resp)
				}
			})
		}
	})
}

func TestGetJobStatus(t *testing.T) {
	testdata := []database.Job{
		newJob("leasedJob", lookout.JobLeasedOrdinal, ""),
		newJob("runningJob", lookout.JobRunningOrdinal, ""),
		newJob("succeededJob", lookout.JobSucceededOrdinal, ""),
	}
	// setup job db
	tests := map[string]struct {
		jobIds           []string
		expectedResponse *api.JobStatusResponse
	}{
		"leased job": {
			jobIds: []string{"leasedJob"},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"leasedJob": api.JobState_LEASED,
				},
			},
		},
		"running job": {
			jobIds: []string{"runningJob"},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"runningJob": api.JobState_RUNNING,
				},
			},
		},
		"succeeded job": {
			jobIds: []string{"succeededJob"},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"succeededJob": api.JobState_SUCCEEDED,
				},
			},
		},
		"multiple jobs": {
			jobIds: []string{"succeededJob", "runningJob"},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"succeededJob": api.JobState_SUCCEEDED,
					"runningJob":   api.JobState_RUNNING,
				},
			},
		},
		"missing job": {
			jobIds: []string{"missingJob"},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"missingJob": api.JobState_UNKNOWN,
				},
			},
		},
		"no jobs": {
			jobIds: []string{},
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{},
			},
		},
	}
	withQueryAPIs(t, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		err := dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, testdata)
		require.NoError(t, err)
	}, func(queryAPIs []*QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				for _, queryApi := range queryAPIs {
					resp, err := queryApi.GetJobStatus(ctx, &api.JobStatusRequest{JobIds: tc.jobIds})
					require.NoError(t, err)
					assert.Equal(t, tc.expectedResponse, resp)
				}
			})
		}
	})
}

func TestGetJobStatusUsingExternalJobUri(t *testing.T) {
	testdata := []database.Job{
		newJob("runningJob", lookout.JobRunningOrdinal, ""),
	}
	// setup job db
	tests := map[string]struct {
		externalJobUri   string
		expectedResponse *api.JobStatusResponse
	}{
		"running job": {
			externalJobUri: "external-job-uri",
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{
					"runningJob": api.JobState_RUNNING,
				},
			},
		},
		"no jobs": {
			externalJobUri: "external-job-uri-2",
			expectedResponse: &api.JobStatusResponse{
				JobStates: map[string]api.JobState{},
			},
		},
	}
	withQueryAPIs(t, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		err := dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, testdata)
		require.NoError(t, err)
	}, func(queryAPIs []*QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				for _, queryApi := range queryAPIs {
					resp, err := queryApi.GetJobStatusUsingExternalJobUri(ctx, &api.JobStatusUsingExternalJobUriRequest{
						Queue:          "testQueue",
						Jobset:         "testJobset",
						ExternalJobUri: tc.externalJobUri,
					})
					require.NoError(t, err)
					assert.Equal(t, tc.expectedResponse, resp)
				}
			})
		}
	})
}

func TestGetJobErrors(t *testing.T) {
	testJobs := []database.Job{
		newJob("job1", lookout.JobRunningOrdinal, ""),
		newJob("job2", lookout.JobRunningOrdinal, "run2"),
		newJob("job3", lookout.JobRunningOrdinal, ""),
	}

	testJobRuns := []database.JobRun{
		newJobRun("job1", "run1", lookout.JobRunRunningOrdinal, baseTime, "", testIngressAddresses),
		newJobRun("job2", "run2", lookout.JobRunLeaseReturnedOrdinal, baseTime.Add(-1*time.Minute), "expected-failure", nil),
	}

	testJobErrors := []database.JobError{
		{
			Error: []byte("expected-rejection"),
			JobID: "job3",
		},
	}

	// setup job db
	tests := map[string]struct {
		request          *api.JobErrorsRequest
		expectedResponse *api.JobErrorsResponse
	}{
		"multiple jobs": {
			request: &api.JobErrorsRequest{
				JobIds: []string{"job1", "job2", "job3"},
			},
			expectedResponse: &api.JobErrorsResponse{
				JobErrors: map[string]string{
					"job1": "",
					"job2": "expected-failure",
					"job3": "expected-rejection",
				},
			},
		},
		"invalid jobs": {
			request: &api.JobErrorsRequest{
				JobIds: []string{"not a valid id"},
			},
			expectedResponse: &api.JobErrorsResponse{
				JobErrors: map[string]string{},
			},
		},
		"no jobs": {
			request: &api.JobErrorsRequest{
				JobIds: []string{},
			},
			expectedResponse: &api.JobErrorsResponse{
				JobErrors: map[string]string{},
			},
		},
	}
	withQueryAPIs(t, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		err := dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, testJobs)
		require.NoError(t, err)
		err = dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, testJobRuns)
		require.NoError(t, err)
		err = dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_error", []string{"job_id"}, testJobErrors)
		require.NoError(t, err)
	}, func(queryAPIs []*QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				for _, queryApi := range queryAPIs {
					resp, err := queryApi.GetJobErrors(ctx, tc.request)
					require.NoError(t, err)
					assert.Equal(t, tc.expectedResponse, resp)
				}
			})
		}
	})
}

func TestGetJobRunDetailsPodNameOfRunFromBeforeLookoutStoredPodNames(t *testing.T) {
	tests := map[string]struct {
		pending     bool
		started     bool
		wantPodName string
	}{
		"a run with a pending time gets the job-scoped name": {pending: true, wantPodName: "armada-job1-0"},
		"a run first seen running gets the job-scoped name":  {started: true, wantPodName: "armada-job1-0"},
		"a run without a pending or start time gets no name": {wantPodName: ""},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
			defer cancel()
			run := newJobRun("job1", "run1", lookout.JobRunLeaseReturnedOrdinal, baseTime, "", nil)
			run.PodName = nil
			run.Pending.Valid = tc.pending
			run.Started.Valid = tc.started
			err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
				require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, []database.Job{newJob("job1", lookout.JobRunningOrdinal, "run1")}))
				require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, []database.JobRun{run}))
				resp, err := New(db, defaultMaxQueryItems, testDecompressor).GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run1"}})
				require.NoError(t, err)
				assert.Equal(t, tc.wantPodName, resp.JobRunDetails["run1"].PodName)
				return nil
			})
			require.NoError(t, err)
		})
	}
}

func withQueryAPIs(
	t *testing.T,
	seed func(*armadacontext.Context, *pgxpool.Pool),
	run func([]*QueryApi),
) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	err := lookout.WithLookoutDbs(func(ordinary, hotCold *pgxpool.Pool) error {
		queryAPIs := make([]*QueryApi, 0, 2)
		for _, db := range []*pgxpool.Pool{ordinary, hotCold} {
			seed(ctx, db)
			queryAPIs = append(queryAPIs, New(db, defaultMaxQueryItems, testDecompressor))
		}
		run(queryAPIs)
		return nil
	})
	require.NoError(t, err)
}

func newJob(jobId string, state int16, latestRunId string) database.Job {
	annotations, _ := json.Marshal(map[string]string{})
	return database.Job{
		JobID:            jobId,
		Queue:            "testQueue",
		Owner:            "testOwner",
		Jobset:           "testJobset",
		Cpu:              0,
		Memory:           0,
		EphemeralStorage: 0,
		Gpu:              0,
		Priority:         0,
		Submitted: pgtype.Timestamp{
			Time:  baseTime,
			Valid: true,
		},
		Cancelled: pgtype.Timestamp{},
		State:     state,
		LastTransitionTime: pgtype.Timestamp{
			Time:  baseTime,
			Valid: true,
		},
		LastTransitionTimeSeconds: 0,
		JobSpec:                   []byte{},
		Duplicate:                 false,
		PriorityClass:             nil,
		LatestRunID:               pointer.String(latestRunId),
		CancelReason:              nil,
		CancelUser:                nil,
		Namespace:                 pointer.String("testNamespace"),
		Annotations:               annotations,
		ExternalJobUri:            pointer.String("external-job-uri"),
	}
}

func newJobRun(jobId, runId string, state int16, leased time.Time, error string, ingressAddresses map[int32]string) database.JobRun {
	var errorBytes []byte = nil
	if error != "" {
		errorBytes = []byte(error)
	}

	var ingressBytes []byte
	if ingressAddresses != nil {
		ingressBytes, _ = json.Marshal(ingressAddresses)
	}

	return database.JobRun{
		RunID:   runId,
		JobID:   jobId,
		Cluster: "testCluster",
		Node:    pointer.String("testNode"),
		PodName: pointer.String("testPod"),
		Pending: pgtype.Timestamp{
			Time:  baseTime,
			Valid: true,
		},
		Started: pgtype.Timestamp{
			Time:  baseTime,
			Valid: true,
		},
		Finished:    pgtype.Timestamp{},
		JobRunState: state,
		Error:       errorBytes,
		ExitCode:    nil,
		Leased: pgtype.Timestamp{
			Time:  leased,
			Valid: true,
		},
		IngressAddresses: ingressBytes,
	}
}

func newJobDetails(jobId string, state api.JobState, latestRunId string, runs ...*api.JobRunDetails) *api.JobDetails {
	return &api.JobDetails{
		JobId:            jobId,
		Queue:            "testQueue",
		Jobset:           "testJobset",
		Namespace:        "testNamespace",
		State:            state,
		SubmittedTs:      baseTimestamp,
		CancelTs:         nil,
		CancelReason:     "",
		CancelUser:       "",
		LastTransitionTs: baseTimestamp,
		LatestRunId:      latestRunId,
		JobSpec:          nil,
		JobRuns:          runs,
	}
}

func newJobRunDetails(jobId string, runId string, state api.JobRunState, leased time.Time, ingressAddresses map[int32]string) *api.JobRunDetails {
	return &api.JobRunDetails{
		RunId:            runId,
		JobId:            jobId,
		State:            state,
		Cluster:          "testCluster",
		Node:             "testNode",
		PodName:          "testPod",
		LeasedTs:         protoutil.ToTimestamp(leased),
		PendingTs:        baseTimestamp,
		StartedTs:        baseTimestamp,
		FinishedTs:       nil,
		IngressAddresses: ingressAddresses,
	}
}

// A state that Lookout records and the API has no state for is reported as unknown, which a client cannot tell from a
// state that nobody has heard of. So when Lookout gets a state, the API has to as well, and this fails until it does.
func TestEveryRunStateLookoutRecordsHasOneInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobRunStateMap {
		state, ok := JobRunStateMap[int16(ordinal)]
		assert.True(t, ok, "Lookout has the run state %s (%d), which the API has no state for", name, ordinal)
		assert.NotEqual(t, api.JobRunState_RUN_STATE_UNKNOWN, state, "run state %s", name)
	}
}

func TestEveryJobStateLookoutRecordsHasOneInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobStateMap {
		state, ok := JobStateMap[int16(ordinal)]
		assert.True(t, ok, "Lookout has the job state %s (%d), which the API has no state for", name, ordinal)
		assert.NotEqual(t, api.JobState_UNKNOWN, state, "job state %s", name)
	}
}

// A job that has no job spec stored, such as one whose spec was never kept, is still a job that can be had, without the
// spec. Asking for the specs of several jobs does not fail for the one that has none.
func TestGetJobDetails_AJobWithNoJobSpecIsReturnedWithoutIt(t *testing.T) {
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	withSpec := newJob("has-spec", lookout.JobQueuedOrdinal, "")
	withSpec.JobSpec = protoutil.MustMarshallAndCompress(&api.Job{Id: "has-spec", JobSetId: "set-1", Queue: "q1"}, compressor)
	withoutSpec := newJob("no-spec", lookout.JobRejectedOrdinal, "") // JobSpec is empty

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		jobs := []database.Job{withSpec, withoutSpec}
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		queryApi := New(db, defaultMaxQueryItems, func() compress.Decompressor { return compress.NewZlibDecompressor() })

		resp, err := queryApi.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: []string{"has-spec", "no-spec"}, ExpandJobSpec: true})

		require.NoError(t, err)
		assert.Equal(t, "set-1", resp.JobDetails["has-spec"].JobSpec.JobSetId)
		require.Contains(t, resp.JobDetails, "no-spec")
		assert.Nil(t, resp.JobDetails["no-spec"].JobSpec)
		return nil
	}))
}

// zlibCompressed is how the error and debug message of a run are stored.
func zlibCompressed(t *testing.T, s string) []byte {
	t.Helper()
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	b, err := compressor.Compress([]byte(s))
	require.NoError(t, err)
	return b
}

// withDiagnostics makes a Query API that decompresses the way the server does, over a database that has the jobs, runs
// and rejection errors, and calls action with it.
func withDiagnostics(
	t *testing.T,
	jobs []database.Job,
	runs []database.JobRun,
	rejections map[string][]byte,
	action func(ctx *armadacontext.Context, q *QueryApi),
) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, runs))
		for jobId, rejection := range rejections {
			_, err := db.Exec(ctx, "INSERT INTO job_error (job_id, error) VALUES ($1, $2)", jobId, rejection)
			require.NoError(t, err)
		}
		action(ctx, New(db, defaultMaxQueryItems, func() compress.Decompressor { return compress.NewZlibDecompressor() }))
		return nil
	}))
}

// failedRun is a run that has everything that is recorded of why a run did not succeed.
func failedRun(t *testing.T, jobId, runId string) database.JobRun {
	run := newJobRun(jobId, runId, lookout.JobRunFailedOrdinal, baseTime, "", nil)
	run.Error = zlibCompressed(t, "Container boom failed with exit code 3 because Error: ")
	run.Debug = zlibCompressed(t, `{"trigger":"podFailed"}`)
	run.SchedulerTerminationReason = []byte(`{"args": {"requestor": "admin"}, "reason": "cancelled by user"}`)
	run.ExitCode = pointer.Int32(3)
	run.Pool = pointer.String("pool-a")
	run.FailureCategory = pointer.String("application")
	run.FailureSubcategory = pointer.String("exit_code")
	return run
}

func TestGetJobRunDetails_DiagnosticsAreOnlyThereWhenAskedFor(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobFailedOrdinal, "run-1")}
	runs := []database.JobRun{failedRun(t, "job-1", "run-1")}

	withDiagnostics(t, jobs, runs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		without, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}})
		require.NoError(t, err)
		run := without.JobRunDetails["run-1"]
		// What is cheap is always there.
		assert.Equal(t, "pool-a", run.Pool)
		assert.Equal(t, &types.Int32Value{Value: 3}, run.ExitCode)
		assert.Equal(t, "application", run.FailureCategory)
		assert.Equal(t, "exit_code", run.FailureSubcategory)
		// What is large is not.
		assert.Empty(t, run.Error)
		assert.Empty(t, run.DebugMessage)
		assert.Empty(t, run.SchedulerTerminationReason)

		with, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})
		require.NoError(t, err)
		run = with.JobRunDetails["run-1"]
		assert.Equal(t, "Container boom failed with exit code 3 because Error: ", run.Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, run.DebugMessage)
		assert.JSONEq(t, `{"args": {"requestor": "admin"}, "reason": "cancelled by user"}`, run.SchedulerTerminationReason)
	})
}

func TestGetJobRunDetails_ARunWithNothingRecordedHasNoDiagnostics(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobSucceededOrdinal, "run-1")}
	runs := []database.JobRun{newJobRun("job-1", "run-1", lookout.JobRunSucceededOrdinal, baseTime, "", nil)}

	withDiagnostics(t, jobs, runs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})

		require.NoError(t, err)
		run := resp.JobRunDetails["run-1"]
		assert.Empty(t, run.Error)
		assert.Empty(t, run.DebugMessage)
		assert.Empty(t, run.SchedulerTerminationReason)
		assert.Nil(t, run.ExitCode, "no exit code is not an exit code of 0")
		assert.Empty(t, run.Pool)
	})
}

func TestGetJobRunDetails_ReportsDiagnosticsThatCannotBeDecompressed(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobFailedOrdinal, "run-1")}
	run := failedRun(t, "job-1", "run-1")
	run.Error = []byte("this is not zlib")

	withDiagnostics(t, jobs, []database.JobRun{run}, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})

		assert.Nil(t, resp)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to decompress the error of run run-1")

		// Asking for no diagnostics does not read them, so the run can still be had.
		resp, err = q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}})
		require.NoError(t, err)
		assert.Equal(t, "pool-a", resp.JobRunDetails["run-1"].Pool)
	})
}

func TestGetJobDetails_HasTheDiagnosticsOfItsRunsAndWhyItWasRejected(t *testing.T) {
	jobs := []database.Job{
		newJob("failed", lookout.JobFailedOrdinal, "run-1"),
		newJob("rejected", lookout.JobRejectedOrdinal, ""),
		newJob("running", lookout.JobRunningOrdinal, "run-2"),
	}
	running := newJobRun("running", "run-2", lookout.JobRunRunningOrdinal, baseTime, "", nil)
	runs := []database.JobRun{failedRun(t, "failed", "run-1"), running}
	rejections := map[string][]byte{"rejected": zlibCompressed(t, "requests more than any node has")}

	withDiagnostics(t, jobs, runs, rejections, func(ctx *armadacontext.Context, q *QueryApi) {
		ids := []string{"failed", "rejected", "running"}

		resp, err := q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandJobRun: true, ExpandDiagnostics: true})
		require.NoError(t, err)
		require.Len(t, resp.JobDetails["failed"].JobRuns, 1)
		failed := resp.JobDetails["failed"].JobRuns[0]
		assert.Equal(t, "Container boom failed with exit code 3 because Error: ", failed.Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, failed.DebugMessage)
		assert.Empty(t, resp.JobDetails["failed"].RejectionReason, "a job that failed was not rejected: its runs say why")
		assert.Equal(t, "requests more than any node has", resp.JobDetails["rejected"].RejectionReason)
		assert.Empty(t, resp.JobDetails["running"].RejectionReason)
		assert.Empty(t, resp.JobDetails["running"].JobRuns[0].Error)

		resp, err = q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandJobRun: true})
		require.NoError(t, err)
		assert.Empty(t, resp.JobDetails["rejected"].RejectionReason, "not asked for")
		assert.Empty(t, resp.JobDetails["failed"].JobRuns[0].Error, "not asked for")
		assert.Equal(t, "pool-a", resp.JobDetails["failed"].JobRuns[0].Pool)

		// The reason a job was rejected does not need its runs.
		resp, err = q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandDiagnostics: true})
		require.NoError(t, err)
		assert.Equal(t, "requests more than any node has", resp.JobDetails["rejected"].RejectionReason)
		assert.Empty(t, resp.JobDetails["failed"].JobRuns)
	})
}

// A rejection reason is only looked for for the jobs that were rejected, so a request for many jobs does not ask for
// the errors of all of them.
func TestGetJobDetails_DoesNotLookForARejectionReasonOfAJobThatWasNotRejected(t *testing.T) {
	jobs := []database.Job{newJob("queued", lookout.JobQueuedOrdinal, "")}
	// An error that is recorded for a job that is not rejected, which the ingester would not write.
	stray := map[string][]byte{"queued": zlibCompressed(t, "should not be shown")}

	withDiagnostics(t, jobs, nil, stray, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: []string{"queued"}, ExpandDiagnostics: true})

		require.NoError(t, err)
		assert.Empty(t, resp.JobDetails["queued"].RejectionReason)
	})
}
