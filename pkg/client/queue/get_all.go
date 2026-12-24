package queue

import (
	"context"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

type GetAllAPI func() ([]*api.Queue, error)

func GetAll(getConnectionDetails client.ConnectionDetails) GetAllAPI {
	return func() ([]*api.Queue, error) {
		connectionDetails, err := getConnectionDetails()
		if err != nil {
			return nil, fmt.Errorf("failed to obtain api connection details: %s", err)
		}
		conn, err := client.CreateApiConnection(connectionDetails)
		if err != nil {
			return nil, fmt.Errorf("failed to connect to api because %s", err)
		}
		defer conn.Close()

		client := api.NewSubmitClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		queueStream, err := client.GetQueues(ctx, &api.StreamingQueueGetRequest{})
		if err != nil {
			log.Error(err.Error())
			return nil, err
		}
		return readQueues(queueStream)
	}
}

type getQueuesStream interface {
	Recv() (*api.StreamingQueueMessage, error)
}

func readQueues(queueStream getQueuesStream) ([]*api.Queue, error) {
	allQueues := make([]*api.Queue, 0)
	for {
		msg, err := queueStream.Recv()
		if err != nil {
			if statusErr, ok := status.FromError(err); ok && (statusErr.Code() == codes.NotFound || statusErr.Code() == codes.PermissionDenied) {
				log.Error(statusErr.Message())
			} else if err != io.EOF && !isTransportClosingError(err) {
				log.Error(err.Error())
			}
			return nil, err
		}

		switch event := msg.Event.(type) {
		case *api.StreamingQueueMessage_Queue:
			allQueues = append(allQueues, event.Queue)
		case *api.StreamingQueueMessage_End:
			return allQueues, nil
		}
	}
}

func isTransportClosingError(e error) bool {
	if err, ok := status.FromError(e); ok {
		switch err.Code() {
		case codes.Unavailable:
			return true
		}
	}
	return false
}
