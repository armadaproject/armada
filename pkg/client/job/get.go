package job

import (
	"context"
	"fmt"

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

// get reads a job from the server in one request: the job as a listing has it, with what it requests, who owns it and
// its runs, and its details, with the job spec and why it did not succeed, which the server reads together, so that
// they are of the same moment. A job that the server does not know is an error.
func get(ctx context.Context, jobs api.JobsClient, jobId string) (*Job, error) {
	response, err := jobs.GetJob(ctx, &api.GetJobRequest{JobId: jobId})
	if err != nil {
		return nil, explain(err, fmt.Sprintf("get job %s", jobId))
	}
	if response.Job == nil {
		return nil, fmt.Errorf("the server answered the request for job %s without the job", jobId)
	}
	job := newJob(response.Job)
	if response.Details != nil {
		if err := job.addDetails(response.Details); err != nil {
			return nil, fmt.Errorf("failed to read the job spec of %s: %s", jobId, err)
		}
	}
	return job, nil
}
