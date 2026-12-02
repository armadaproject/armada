package job

import (
	"context"
	"fmt"

	"github.com/pkg/errors"

	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// GetAPI returns the job with the given id, with its job spec and, if it did not succeed, why. It is an error if the
// server does not know the job.
type GetAPI func(jobId string) (*Job, error)

func Get(getConnectionDetails client.ConnectionDetails) GetAPI {
	return func(jobId string) (*Job, error) {
		return withJobsClient(getConnectionDetails, func(ctx context.Context, jobs api.JobsClient) (*Job, error) {
			return get(ctx, jobs, jobId)
		})
	}
}

// get reads a job from the server in two requests: the listing has what is listed of every job, which the details of
// a job do not have, and the details have the job spec and the diagnostics, which a listing does not.
func get(ctx context.Context, jobs api.JobsClient, jobId string) (*Job, error) {
	listed, err := jobs.ListJobs(ctx, &api.ListJobsRequest{
		Filters: []*api.JobFilter{{
			Field: "jobId",
			Match: api.JobMatch_JOB_MATCH_EXACT,
			Value: &api.JobFilter_StringValue{StringValue: jobId},
		}},
		Order: &api.JobOrder{Field: "jobId", Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC},
		Take:  1,
	})
	if err != nil {
		return nil, explain(err, fmt.Sprintf("get job %s", jobId))
	}
	if len(listed.Jobs) == 0 {
		return nil, errors.New("not found")
	}
	job := newJob(listed.Jobs[0])

	response, err := jobs.GetJobDetails(ctx, &api.JobDetailsRequest{
		JobIds:            []string{jobId},
		ExpandJobSpec:     true,
		ExpandJobRun:      true,
		ExpandDiagnostics: true,
	})
	if err != nil {
		return nil, explain(err, fmt.Sprintf("get job details %s", jobId))
	}
	// A job that was listed has details, unless it was deleted in between, which leaves what was listed.
	if details, ok := response.JobDetails[jobId]; ok {
		if err := job.addDetails(details); err != nil {
			return nil, fmt.Errorf("failed to read the job spec of %s: %s", jobId, err)
		}
	}
	return job, nil
}
