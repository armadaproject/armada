package queue

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/pkg/api"
)

type getQueuesStreamResult struct {
	message *api.StreamingQueueMessage
	err     error
}

type fakeGetQueuesStream struct {
	results []getQueuesStreamResult
}

func (s *fakeGetQueuesStream) Recv() (*api.StreamingQueueMessage, error) {
	result := s.results[0]
	s.results = s.results[1:]
	return result.message, result.err
}

func TestReadQueuesReturnsErrorWithoutPartialQueues(t *testing.T) {
	streamErr := status.Error(codes.Internal, "stream failed")
	stream := &fakeGetQueuesStream{results: []getQueuesStreamResult{
		{message: &api.StreamingQueueMessage{Event: &api.StreamingQueueMessage_Queue{Queue: &api.Queue{Name: "queue-a"}}}},
		{err: streamErr},
	}}

	queues, err := readQueues(stream)

	require.ErrorIs(t, err, streamErr)
	require.Nil(t, queues)
}

func TestReadQueuesReturnsQueuesAfterEndMessage(t *testing.T) {
	queue := &api.Queue{Name: "queue-a"}
	stream := &fakeGetQueuesStream{results: []getQueuesStreamResult{
		{message: &api.StreamingQueueMessage{Event: &api.StreamingQueueMessage_Queue{Queue: queue}}},
		{message: &api.StreamingQueueMessage{Event: &api.StreamingQueueMessage_End{End: &api.EndMarker{}}}},
	}}

	queues, err := readQueues(stream)

	require.NoError(t, err)
	require.Equal(t, []*api.Queue{queue}, queues)
}

func TestReadQueuesReturnsUnexpectedReceiveError(t *testing.T) {
	streamErr := errors.New("unexpected receive failure")
	stream := &fakeGetQueuesStream{results: []getQueuesStreamResult{{err: streamErr}}}

	queues, err := readQueues(stream)

	require.ErrorIs(t, err, streamErr)
	require.Nil(t, queues)
}
