package job

import (
	"context"

	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// ListAPI returns the jobs that match the args, in order, without their job specs or what is recorded of why they did
// not succeed: use GetAPI for those. The result is never nil.
type ListAPI func(args ListArgs) ([]*Job, error)

func List(getConnectionDetails client.ConnectionDetails) ListAPI {
	return func(args ListArgs) ([]*Job, error) {
		// Before a connection, which may log in, which may ask the user for something.
		request, err := args.request()
		if err != nil {
			return nil, err
		}
		return withJobsClient(getConnectionDetails, func(ctx context.Context, jobs api.JobsClient) ([]*Job, error) {
			return list(ctx, jobs, request)
		})
	}
}

func list(ctx context.Context, jobs api.JobsClient, request *api.ListJobsRequest) ([]*Job, error) {
	response, err := jobs.ListJobs(ctx, request)
	if err != nil {
		return nil, explain(err, "list jobs")
	}
	listed := make([]*Job, len(response.Jobs))
	for i, summary := range response.Jobs {
		listed[i] = newJob(summary)
	}
	return listed, nil
}
