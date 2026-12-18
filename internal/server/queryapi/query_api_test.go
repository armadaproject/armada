package queryapi

import (
	"encoding/json"
	"testing"
	"time"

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
