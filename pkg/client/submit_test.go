package client

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/pkg/api"
)

type recordingSubmitClient struct {
	api.SubmitClient
	attempts [][]string
}

func (c *recordingSubmitClient) SubmitJobs(_ context.Context, request *api.JobSubmitRequest, _ ...grpc.CallOption) (*api.JobSubmitResponse, error) {
	var ids []string
	for _, item := range request.JobRequestItems {
		ids = append(ids, item.ClientId)
	}
	c.attempts = append(c.attempts, ids)
	if len(c.attempts) == 1 {
		return nil, context.DeadlineExceeded
	}
	return &api.JobSubmitResponse{}, nil
}

func TestSubmitJobsPreservesClientIdsOnRetry(t *testing.T) {
	const suppliedID = "caller-supplied"
	request := &api.JobSubmitRequest{
		JobRequestItems: []*api.JobSubmitRequestItem{{ClientId: suppliedID}, {}},
	}
	client := &recordingSubmitClient{}

	_, err := SubmitJobs(client, request)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = SubmitJobs(client, request)
	require.NoError(t, err)

	require.Len(t, client.attempts, 2)
	first, retry := client.attempts[0], client.attempts[1]
	require.Len(t, first, 2)
	assert.Equal(t, suppliedID, first[0])
	assert.NotEmpty(t, first[1])
	assert.Equal(t, []string{suppliedID, first[1]}, retry)
}

func TestCreateChunkedSubmitRequests(t *testing.T) {
	requestItems := createJobRequestItems(MaxJobsPerRequest + 1)

	result := CreateChunkedSubmitRequests("queue", "jobsetid", requestItems)

	assert.Equal(t, len(result), 2)
	assert.Equal(t, len(result[0].JobRequestItems), MaxJobsPerRequest)
	assert.Equal(t, len(result[1].JobRequestItems), 1)
}

func TestCreateChunkedSubmitRequests_MaintainsOrderOfJobs(t *testing.T) {
	requestItems := createJobRequestItems(MaxJobsPerRequest + 1)

	result := CreateChunkedSubmitRequests("queue", "jobsetid", requestItems)

	position := 0
	for _, request := range result {
		for i := 0; i < len(request.JobRequestItems); i++ {
			assert.Equal(t, request.JobRequestItems[i], requestItems[position])
			position++
		}
	}
}

func createJobRequestItems(numberOfItems int) []*api.JobSubmitRequestItem {
	requestItems := make([]*api.JobSubmitRequestItem, 0, numberOfItems)

	for i := 0; i < numberOfItems; i++ {
		requestItem := &api.JobSubmitRequestItem{
			Priority: 0,
			PodSpec: &v1.PodSpec{
				Containers: []v1.Container{
					{
						Name: fmt.Sprintf("Container%d", i),
					},
				},
			},
		}

		requestItems = append(requestItems, requestItem)
	}

	return requestItems
}
