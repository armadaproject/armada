package queue

import (
	"fmt"

	"github.com/armadaproject/armada/internal/common"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

// BlockAPI blocks API operations for a queue. If all is true, every operation is blocked.
type BlockAPI func(queueName string, all bool, operations []api.QueueOperation) error

func Block(getConnectionDetails client.ConnectionDetails) BlockAPI {
	return func(queueName string, all bool, operations []api.QueueOperation) error {
		connectionDetails, err := getConnectionDetails()
		if err != nil {
			return fmt.Errorf("failed to obtain api connection details: %s", err)
		}
		conn, err := client.CreateApiConnection(connectionDetails)
		if err != nil {
			return fmt.Errorf("failed to connect to api because %s", err)
		}
		defer conn.Close()

		ctx, cancel := common.ContextWithDefaultTimeout()
		defer cancel()

		queueClient := api.NewQueueServiceClient(conn)
		_, err = queueClient.BlockQueue(ctx, &api.QueueBlockRequest{Name: queueName, All: all, Operations: operations})
		return err
	}
}

// UnblockAPI removes API operation blocks from a queue. If all is true, every block is removed.
type UnblockAPI func(queueName string, all bool, operations []api.QueueOperation) error

func Unblock(getConnectionDetails client.ConnectionDetails) UnblockAPI {
	return func(queueName string, all bool, operations []api.QueueOperation) error {
		connectionDetails, err := getConnectionDetails()
		if err != nil {
			return fmt.Errorf("failed to obtain api connection details: %s", err)
		}
		conn, err := client.CreateApiConnection(connectionDetails)
		if err != nil {
			return fmt.Errorf("failed to connect to api because %s", err)
		}
		defer conn.Close()

		ctx, cancel := common.ContextWithDefaultTimeout()
		defer cancel()

		queueClient := api.NewQueueServiceClient(conn)
		_, err = queueClient.UnblockQueue(ctx, &api.QueueUnblockRequest{Name: queueName, All: all, Operations: operations})
		return err
	}
}
