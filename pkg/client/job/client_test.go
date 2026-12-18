package job

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	v1 "k8s.io/api/core/v1"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/queryapi"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// fakeJobs is a Jobs API client that answers the requests that the commands make, and records them.
type fakeJobs struct {
	api.JobsClient // the rest, which a command does not call

	listed       *api.ListJobsResponse
	listError    error
	listRequests []*api.ListJobsRequest

	got         *api.GetJobResponse
	getError    error
	getRequests []*api.GetJobRequest
}

func (f *fakeJobs) ListJobs(_ context.Context, in *api.ListJobsRequest, _ ...grpc.CallOption) (*api.ListJobsResponse, error) {
	f.listRequests = append(f.listRequests, in)
	return f.listed, f.listError
}

func (f *fakeJobs) GetJob(_ context.Context, in *api.GetJobRequest, _ ...grpc.CallOption) (*api.GetJobResponse, error) {
	f.getRequests = append(f.getRequests, in)
	return f.got, f.getError
}

func TestGet_AsksForTheOneJobAndHasEverythingKnownOfIt(t *testing.T) {
	fake := &fakeJobs{got: &api.GetJobResponse{
		Job: failedSummary(),
		Details: &api.JobDetails{
			JobId:   "job-1",
			JobSpec: &api.Job{Id: "job-1", Queue: "demo"},
			JobRuns: []*api.JobRunDetails{{RunId: "run-1", Error: "exit code 3"}},
		},
	}}

	job, err := get(context.Background(), fake, "job-1")

	require.NoError(t, err)
	assert.Equal(t, []*api.GetJobRequest{{JobId: "job-1"}}, fake.getRequests, "one request, for the one job")
	assert.Empty(t, fake.listRequests, "the job is not looked for with a listing")

	assert.Equal(t, "job-1", job.JobId)
	assert.Equal(t, "admin", job.Owner, "what only the listing has")
	assert.Equal(t, "RUN_FAILED", job.Runs[0].JobRunState)
	assert.Equal(t, "exit code 3", job.Runs[0].RunDetails.Error, "what only the details have")
	assert.NotEmpty(t, job.JobSpec)
}

func TestGet_SaysWhyAJobWasRejected(t *testing.T) {
	fake := &fakeJobs{got: &api.GetJobResponse{
		Job:     &api.JobSummary{JobId: "job-2", State: api.JobState_REJECTED},
		Details: &api.JobDetails{JobId: "job-2", RejectionReason: "requests more than any node has"},
	}}

	job, err := get(context.Background(), fake, "job-2")

	require.NoError(t, err)
	assert.Equal(t, "requests more than any node has", job.Error)
}

func TestGet_AJobTheServerDoesNotKnowIsNotFound(t *testing.T) {
	fake := &fakeJobs{getError: status.Error(codes.NotFound, "job nope not found")}

	job, err := get(context.Background(), fake, "nope")

	assert.Nil(t, job)
	assert.EqualError(t, err, "not found")
}

func TestGet_PrintsWhatWasListedWhenTheServerSendsNoDetails(t *testing.T) {
	fake := &fakeJobs{got: &api.GetJobResponse{Job: failedSummary()}}

	job, err := get(context.Background(), fake, "job-1")

	require.NoError(t, err)
	assert.Equal(t, "job-1", job.JobId)
	assert.Empty(t, job.JobSpec)
}

func TestGet_AnAnswerWithoutAJobIsAnErrorAndNotACrash(t *testing.T) {
	_, err := get(context.Background(), &fakeJobs{got: &api.GetJobResponse{}}, "job-1")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "without the job")
}

func TestGet_ExplainsAFailureOfTheRequest(t *testing.T) {
	_, err := get(context.Background(), &fakeJobs{getError: status.Error(codes.Unavailable, "connection refused")}, "job-1")
	assert.EqualError(t, err, "get job job-1 request failed: connection refused")

	_, err = get(context.Background(), &fakeJobs{getError: status.Error(codes.Unimplemented, "unknown method GetJob")}, "job-1")
	assert.EqualError(t, err, "this Armada server cannot do that: it is older than this armadactl, and needs to be upgraded")
}

func TestList_HasEveryJobTheServerListedInOrder(t *testing.T) {
	second := failedSummary()
	second.JobId = "job-0"
	fake := &fakeJobs{listed: &api.ListJobsResponse{Jobs: []*api.JobSummary{failedSummary(), second}}}
	request := &api.ListJobsRequest{Take: 10}

	jobs, err := list(context.Background(), fake, request)

	require.NoError(t, err)
	require.Len(t, jobs, 2)
	assert.Equal(t, []string{"job-1", "job-0"}, []string{jobs[0].JobId, jobs[1].JobId})
	assert.Same(t, request, fake.listRequests[0])
}

func TestList_NoJobsIsAnEmptyListNotNil(t *testing.T) {
	jobs, err := list(context.Background(), &fakeJobs{listed: &api.ListJobsResponse{}}, &api.ListJobsRequest{Take: 1})

	require.NoError(t, err)
	assert.NotNil(t, jobs)
	assert.Empty(t, jobs)
}

func TestExplain(t *testing.T) {
	tests := map[string]struct {
		err      error
		expected string
	}{
		"a request that is not valid is told as the server says it": {
			status.Error(codes.InvalidArgument, "filter 1: cannot filter by field colour"),
			"filter 1: cannot filter by field colour",
		},
		"a job that is not there": {
			status.Error(codes.NotFound, "job nope not found"),
			"not found",
		},
		"a server that is too old": {
			status.Error(codes.Unimplemented, "unknown method ListJobs"),
			"this Armada server cannot do that: it is older than this armadactl, and needs to be upgraded",
		},
		"a query that took too long, as the server says it": {
			status.Error(codes.DeadlineExceeded, "listing jobs took longer than 30s: narrow the filters or ask for fewer jobs"),
			"list jobs request timed out: listing jobs took longer than 30s: narrow the filters or ask for fewer jobs",
		},
		"a server that cannot be reached": {
			status.Error(codes.Unavailable, "connection refused"),
			"list jobs request failed: connection refused",
		},
		"a failure that is not from the server": {
			errors.New("boom"),
			"list jobs request failed: boom",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.EqualError(t, explain(tc.err, "list jobs"), tc.expected)
		})
	}
}

func TestList_DoesNotMakeAConnectionForARequestThatCannotBeSent(t *testing.T) {
	connected := false
	listJobs := List(func() (*client.ApiConnectionDetails, error) {
		connected = true
		return nil, errors.New("must not be asked for")
	})

	jobs, err := listJobs(ListArgs{
		Filters: []*Filter{{Field: "state", Match: "anyOf", Value: "RUNNING"}},
		Order:   Order{Field: "jobId", Direction: "DESC"},
		Take:    1,
	})

	assert.Nil(t, jobs)
	assert.ErrorContains(t, err, "filter 1")
	assert.False(t, connected, "a login, which may ask the user something, is not made for nothing")
}

// These tests run the commands against the real server code, over a real gRPC connection and a real database, so that
// what the client sends is what the server accepts, and what it answers is what the client shows.

var baseTime = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

func timestamp(t time.Time) pgtype.Timestamp { return pgtype.Timestamp{Time: t, Valid: true} }

func dbJob(id string, change func(*database.Job)) database.Job {
	annotations, _ := json.Marshal(map[string]string{})
	job := database.Job{
		JobID:              id,
		Queue:              "q1",
		Owner:              "alice",
		Jobset:             "set-1",
		Submitted:          timestamp(baseTime),
		State:              lookout.JobQueuedOrdinal,
		LastTransitionTime: timestamp(baseTime),
		JobSpec:            []byte{},
		Namespace:          pointer.String("default"),
		Annotations:        annotations,
		LatestRunID:        pointer.String(""),
	}
	if change != nil {
		change(&job)
	}
	return job
}

func dbRun(jobId, runId string, state int16, change func(*database.JobRun)) database.JobRun {
	run := database.JobRun{
		RunID:       runId,
		JobID:       jobId,
		Cluster:     "cluster-1",
		Node:        pointer.String("node-1"),
		Pending:     timestamp(baseTime),
		Started:     timestamp(baseTime),
		Leased:      timestamp(baseTime),
		JobRunState: state,
	}
	if change != nil {
		change(&run)
	}
	return run
}

func zlibCompress(t *testing.T, b []byte) []byte {
	t.Helper()
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	out, err := compressor.Compress(b)
	require.NoError(t, err)
	return out
}

// withServer serves the Query API over a database that has the jobs, runs and rejection errors, and calls f with a
// client of it.
func withServer(
	t *testing.T,
	jobs []database.Job,
	runs []database.JobRun,
	rejections map[string][]byte,
	f func(ctx context.Context, jobs api.JobsClient),
) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 60*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		if len(runs) > 0 {
			require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, runs))
		}
		for jobId, rejection := range rejections {
			_, err := db.Exec(ctx, "INSERT INTO job_error (job_id, error) VALUES ($1, $2)", jobId, rejection)
			require.NoError(t, err)
		}

		server := grpc.NewServer()
		api.RegisterJobsServer(server, queryapi.New(db, 100, func() compress.Decompressor { return compress.NewZlibDecompressor() }))
		listener := bufconn.Listen(1 << 20)
		go func() { _ = server.Serve(listener) }()
		defer server.Stop()

		conn, err := grpc.NewClient("passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		defer conn.Close()

		f(ctx, api.NewJobsClient(conn))
		return nil
	}))
}

// filtersOf decodes filters as the command does, so that numbers arrive as they are written.
func filtersOf(t *testing.T, filtersJson string) []*Filter {
	t.Helper()
	var filters []*Filter
	d := json.NewDecoder(bytes.NewReader([]byte(filtersJson)))
	d.DisallowUnknownFields()
	d.UseNumber()
	require.NoError(t, d.Decode(&filters))
	return filters
}

func listIds(t *testing.T, ctx context.Context, jobs api.JobsClient, args ListArgs) []string {
	t.Helper()
	request, err := args.request()
	require.NoError(t, err)
	listed, err := list(ctx, jobs, request)
	require.NoError(t, err)
	ids := make([]string, len(listed))
	for i, j := range listed {
		ids[i] = j.JobId
	}
	return ids
}

func TestServer_ListsTheJobsThatMeetTheFilters(t *testing.T) {
	jobs := []database.Job{
		dbJob("job-a", func(j *database.Job) {
			j.Cpu = 500
			j.Annotations, _ = json.Marshal(map[string]string{"team": "data"})
		}),
		dbJob("job-b", func(j *database.Job) { j.Queue, j.State, j.Cpu = "q2", lookout.JobRunningOrdinal, 2000 }),
		dbJob("job-c", func(j *database.Job) { j.Queue, j.State, j.Cpu = "q2", lookout.JobFailedOrdinal, 4000 }),
	}
	tests := map[string]struct {
		filters  string
		expected []string
	}{
		"none":                   {`[]`, []string{"job-c", "job-b", "job-a"}},
		"a queue":                {`[{"field":"queue","match":"exact","value":"q2"}]`, []string{"job-c", "job-b"}},
		"states, by their names": {`[{"field":"state","match":"anyOf","value":["QUEUED","FAILED"]}]`, []string{"job-c", "job-a"}},
		"a number":               {`[{"field":"cpu","match":"greaterThan","value":1000}]`, []string{"job-c", "job-b"}},
		"an annotation":          {`[{"field":"team","match":"exists","isAnnotation":true}]`, []string{"job-a"}},
		"an annotation's value":  {`[{"field":"team","match":"exact","value":"data","isAnnotation":true}]`, []string{"job-a"}},
		"all of them":            {`[{"field":"queue","match":"exact","value":"q2"},{"field":"cpu","match":"lessThan","value":3000}]`, []string{"job-b"}},
		"by the start of a text": {`[{"field":"jobSet","match":"startsWith","value":"set"}]`, []string{"job-c", "job-b", "job-a"}},
		"a time":                 {`[{"field":"submitted","match":"lessThan","value":"2026-12-01T13:00:00Z"}]`, []string{"job-c", "job-b", "job-a"}},
	}
	withServer(t, jobs, nil, nil, func(ctx context.Context, client api.JobsClient) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				ids := listIds(t, ctx, client, ListArgs{
					Filters: filtersOf(t, tc.filters),
					Order:   Order{Field: "jobId", Direction: "DESC"},
					Take:    10,
				})
				assert.Equal(t, tc.expected, ids)
			})
		}
	})
}

// Ordered by what no two jobs share, which is the job id, every job is on one page, once, in either direction. This is
// what the default order is, and the one to page by.
func TestServer_PagesThroughJobsOrderedByJobId(t *testing.T) {
	var jobs []database.Job
	for _, id := range []string{"job-d", "job-b", "job-e", "job-a", "job-c"} { // inserted in no order
		jobs = append(jobs, dbJob(id, nil))
	}
	withServer(t, jobs, nil, nil, func(ctx context.Context, client api.JobsClient) {
		for direction, expected := range map[string][]string{
			"ASC":  {"job-a", "job-b", "job-c", "job-d", "job-e"},
			"DESC": {"job-e", "job-d", "job-c", "job-b", "job-a"},
		} {
			var paged []string
			for skip := 0; skip < 6; skip += 2 {
				paged = append(paged, listIds(t, ctx, client, ListArgs{
					Order: Order{Field: "jobId", Direction: direction},
					Skip:  skip,
					Take:  2,
				})...)
			}
			assert.Equal(t, expected, paged, direction)
		}
	})
}

// A run in any state that Lookout records is shown in it, which is what the Lookout UI does, and not as unknown.
func TestServer_ShowsARunInEveryStateLookoutRecords(t *testing.T) {
	var jobs []database.Job
	var runs []database.JobRun
	expected := map[string]string{}
	for ordinal, name := range lookout.JobRunStateMap {
		jobId := fmt.Sprintf("job-%02d", ordinal)
		runId := fmt.Sprintf("run-%02d", ordinal)
		jobs = append(jobs, dbJob(jobId, func(j *database.Job) { j.LatestRunID = pointer.String(runId) }))
		runs = append(runs, dbRun(jobId, runId, int16(ordinal), nil))
		expected[jobId] = string(name)
	}
	withServer(t, jobs, runs, nil, func(ctx context.Context, client api.JobsClient) {
		request, err := ListArgs{Order: Order{Field: "jobId", Direction: "ASC"}, Take: 100}.request()
		require.NoError(t, err)

		listed, err := list(ctx, client, request)

		require.NoError(t, err)
		require.Len(t, listed, len(expected))
		for _, job := range listed {
			require.Len(t, job.Runs, 1)
			assert.Equal(t, expected[job.JobId], job.Runs[0].JobRunState, job.JobId)
		}
	})
}

func TestServer_GetsAJobWithItsSpecAndWhyItsRunFailed(t *testing.T) {
	spec := &api.Job{
		Id: "job-1", JobSetId: "set-1", Queue: "q1", Namespace: "default",
		PodSpec: &v1.PodSpec{Containers: []v1.Container{{Name: "boom", Image: "alpine:latest"}}},
	}
	jobs := []database.Job{
		dbJob("job-1", func(j *database.Job) {
			j.State = lookout.JobFailedOrdinal
			j.LatestRunID = pointer.String("run-1")
			compressor, err := compress.NewZlibCompressor(0)
			require.NoError(t, err)
			j.JobSpec = protoutil.MustMarshallAndCompress(spec, compressor)
		}),
		dbJob("job-2", func(j *database.Job) { j.State = lookout.JobRejectedOrdinal }),
	}
	runs := []database.JobRun{dbRun("job-1", "run-1", lookout.JobRunFailedOrdinal, func(r *database.JobRun) {
		r.Error = zlibCompress(t, []byte("Container boom failed with exit code 3"))
		r.Debug = zlibCompress(t, []byte(`{"trigger":"podFailed"}`))
		r.SchedulerTerminationReason = []byte(`{"reason":"cancelled by user"}`)
		r.ExitCode = pointer.Int32(3)
	})}
	rejections := map[string][]byte{"job-2": zlibCompress(t, []byte("requests more than any node has"))}

	withServer(t, jobs, runs, rejections, func(ctx context.Context, client api.JobsClient) {
		failed, err := get(ctx, client, "job-1")
		require.NoError(t, err)
		assert.Equal(t, "FAILED", failed.State)
		require.Len(t, failed.Runs, 1)
		assert.Equal(t, int32(3), *failed.Runs[0].ExitCode)
		require.NotNil(t, failed.Runs[0].RunDetails)
		assert.Equal(t, "Container boom failed with exit code 3", failed.Runs[0].RunDetails.Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, failed.Runs[0].RunDetails.DebugMessage)
		assert.JSONEq(t, `{"reason":"cancelled by user"}`, string(failed.Runs[0].RunDetails.SchedulerTerminationReason))
		assert.Empty(t, failed.Error, "a job that failed was not rejected")
		var gotSpec map[string]any
		require.NoError(t, json.Unmarshal(failed.JobSpec, &gotSpec))
		assert.Equal(t, "set-1", gotSpec["jobSetId"])
		assert.Equal(t, "alpine:latest", gotSpec["podSpec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["image"])

		rejected, err := get(ctx, client, "job-2")
		require.NoError(t, err)
		assert.Equal(t, "requests more than any node has", rejected.Error)
		assert.Empty(t, rejected.Runs)

		_, err = get(ctx, client, "job-404")
		assert.EqualError(t, err, "not found")
	})
}

func TestServer_ExplainsARequestItCannotAnswer(t *testing.T) {
	tests := map[string]struct {
		args    ListArgs
		message string
	}{
		"a field there is not": {
			ListArgs{Filters: filtersOf(t, `[{"field":"colour","match":"exact","value":"red"}]`)},
			"colour",
		},
		"a match that the field does not have": {
			ListArgs{Filters: filtersOf(t, `[{"field":"jobId","match":"contains","value":"1"}]`)},
			"not supported",
		},
		"text for a number": {
			ListArgs{Filters: filtersOf(t, `[{"field":"cpu","match":"greaterThan","value":"lots"}]`)},
			"does not suit the field",
		},
		"a number for a time": {
			ListArgs{Filters: filtersOf(t, `[{"field":"submitted","match":"greaterThan","value":5}]`)},
			"compared with text, not with a number",
		},
		"an order by a field that cannot be": {
			ListArgs{Order: Order{Field: "cpu", Direction: "ASC"}},
			"cannot order by field cpu",
		},
		"too many": {
			ListArgs{Take: 101},
			"take must be from 1 to 100",
		},
	}
	withServer(t, nil, nil, nil, func(ctx context.Context, client api.JobsClient) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				args := tc.args
				if args.Order.Field == "" {
					args.Order = Order{Field: "jobId", Direction: "DESC"}
				}
				if args.Take == 0 {
					args.Take = 10
				}
				request, err := args.request()
				require.NoError(t, err)

				_, err = list(ctx, client, request)

				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.message)
				assert.NotContains(t, err.Error(), "rpc error", "the message is for the person who typed the command")
			})
		}
	})
}
