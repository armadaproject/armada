package job

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// fakeJobs is a Jobs API client that answers the two requests that the commands make, and records them.
type fakeJobs struct {
	api.JobsClient // the rest, which a command does not call

	listed        *api.ListJobsResponse
	listError     error
	details       *api.JobDetailsResponse
	detailsError  error
	listRequests  []*api.ListJobsRequest
	detailRequest []*api.JobDetailsRequest
}

func (f *fakeJobs) ListJobs(_ context.Context, in *api.ListJobsRequest, _ ...grpc.CallOption) (*api.ListJobsResponse, error) {
	f.listRequests = append(f.listRequests, in)
	return f.listed, f.listError
}

func (f *fakeJobs) GetJobDetails(_ context.Context, in *api.JobDetailsRequest, _ ...grpc.CallOption) (*api.JobDetailsResponse, error) {
	f.detailRequest = append(f.detailRequest, in)
	return f.details, f.detailsError
}

func TestGet_AsksForTheJobAndThenForItsSpecAndDiagnostics(t *testing.T) {
	fake := &fakeJobs{
		listed: &api.ListJobsResponse{Jobs: []*api.JobSummary{failedSummary()}},
		details: &api.JobDetailsResponse{JobDetails: map[string]*api.JobDetails{
			"job-1": {
				JobId:   "job-1",
				JobSpec: &api.Job{Id: "job-1", Queue: "demo"},
				JobRuns: []*api.JobRunDetails{{RunId: "run-1", Error: "exit code 3"}},
			},
		}},
	}

	job, err := get(context.Background(), fake, "job-1")

	require.NoError(t, err)
	require.Len(t, fake.listRequests, 1)
	assert.Equal(t, &api.ListJobsRequest{
		Filters: []*api.JobFilter{{Field: "jobId", Match: api.JobMatch_JOB_MATCH_EXACT, Value: str("job-1")}},
		Order:   &api.JobOrder{Field: "jobId", Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC},
		Take:    1,
	}, fake.listRequests[0])
	assert.Equal(t, []*api.JobDetailsRequest{{
		JobIds:            []string{"job-1"},
		ExpandJobSpec:     true,
		ExpandJobRun:      true,
		ExpandDiagnostics: true,
	}}, fake.detailRequest)

	assert.Equal(t, "job-1", job.JobId)
	assert.Equal(t, "RUN_FAILED", job.Runs[0].JobRunState)
	assert.Equal(t, "exit code 3", job.Runs[0].RunDetails.Error)
	assert.NotEmpty(t, job.JobSpec)
}

func TestGet_ReportsAJobTheServerDoesNotKnowWithoutAskingForItsDetails(t *testing.T) {
	fake := &fakeJobs{listed: &api.ListJobsResponse{}}

	job, err := get(context.Background(), fake, "nope")

	assert.Nil(t, job)
	assert.EqualError(t, err, "not found")
	assert.Empty(t, fake.detailRequest)
}

// A job that is listed and has no details was deleted in between. What was listed is still the truth about it.
func TestGet_KeepsWhatWasListedOfAJobWhoseDetailsHaveGone(t *testing.T) {
	fake := &fakeJobs{
		listed:  &api.ListJobsResponse{Jobs: []*api.JobSummary{failedSummary()}},
		details: &api.JobDetailsResponse{},
	}

	job, err := get(context.Background(), fake, "job-1")

	require.NoError(t, err)
	assert.Equal(t, "job-1", job.JobId)
	assert.Empty(t, job.JobSpec)
}

func TestGet_ExplainsAFailureOfEitherRequest(t *testing.T) {
	failure := status.Error(codes.Unavailable, "connection refused")

	_, err := get(context.Background(), &fakeJobs{listError: failure}, "job-1")
	assert.EqualError(t, err, "get job job-1 request failed: connection refused")

	_, err = get(context.Background(), &fakeJobs{
		listed:       &api.ListJobsResponse{Jobs: []*api.JobSummary{failedSummary()}},
		detailsError: failure,
	}, "job-1")
	assert.EqualError(t, err, "get job details job-1 request failed: connection refused")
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
