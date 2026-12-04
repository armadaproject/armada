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

		return readAllQueues(queueStream)
	}
}

type queueStream interface {
	Recv() (*api.StreamingQueueMessage, error)
}

func readAllQueues(queueStream queueStream) ([]*api.Queue, error) {
	allQueues := make([]*api.Queue, 0)
	for {
		msg, e := queueStream.Recv()
		if e != nil {
			if err, ok := status.FromError(e); ok {
				switch err.Code() {
				case codes.NotFound:
					log.Error(err.Message())
					return nil, e
				case codes.PermissionDenied:
					log.Error(err.Message())
					return nil, e
				}
			}
			if e == io.EOF {
				return nil, e
			}
			if !isTransportClosingError(e) {
				log.Error(e.Error())
			}
			return nil, e
		}

		event := msg.Event
		switch event := event.(type) {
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
