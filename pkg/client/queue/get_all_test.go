package queue

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/pkg/api"
)

type recvResponse struct {
	message *api.StreamingQueueMessage
	err     error
}

type fakeQueueStream struct {
	responses []recvResponse
}

func (s *fakeQueueStream) Recv() (*api.StreamingQueueMessage, error) {
	if len(s.responses) == 0 {
		return nil, io.EOF
	}
	response := s.responses[0]
	s.responses = s.responses[1:]
	return response.message, response.err
}

func TestReadAllQueuesReturnsErrorAfterPartialStream(t *testing.T) {
	recvErr := status.Error(codes.Internal, "stream failed")
	stream := &fakeQueueStream{responses: []recvResponse{
		{message: queueMessage("queue-a")},
		{err: recvErr},
	}}

	queues, err := readAllQueues(stream)

	require.ErrorIs(t, err, recvErr)
	require.Nil(t, queues)
}

func TestReadAllQueuesReturnsUnavailableError(t *testing.T) {
	recvErr := status.Error(codes.Unavailable, "server unavailable")
	stream := &fakeQueueStream{responses: []recvResponse{
		{message: queueMessage("queue-a")},
		{err: recvErr},
	}}

	queues, err := readAllQueues(stream)

	require.ErrorIs(t, err, recvErr)
	require.Nil(t, queues)
}

func TestReadAllQueuesReturnsEOFWithoutEndMessage(t *testing.T) {
	stream := &fakeQueueStream{responses: []recvResponse{
		{message: queueMessage("queue-a")},
		{err: io.EOF},
	}}

	queues, err := readAllQueues(stream)

	require.ErrorIs(t, err, io.EOF)
	require.Nil(t, queues)
}

func TestReadAllQueuesReturnsQueuesAtEndMessage(t *testing.T) {
	stream := &fakeQueueStream{responses: []recvResponse{
		{message: queueMessage("queue-a")},
		{message: &api.StreamingQueueMessage{
			Event: &api.StreamingQueueMessage_End{End: &api.EndMarker{}},
		}},
	}}

	queues, err := readAllQueues(stream)

	require.NoError(t, err)
	require.Len(t, queues, 1)
	require.Equal(t, "queue-a", queues[0].Name)
}

func queueMessage(name string) *api.StreamingQueueMessage {
	return &api.StreamingQueueMessage{
		Event: &api.StreamingQueueMessage_Queue{
			Queue: &api.Queue{Name: name},
		},
	}
}
