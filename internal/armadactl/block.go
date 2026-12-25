package armadactl

import (
	"fmt"

	"github.com/armadaproject/armada/pkg/api"
)

func (a *App) BlockQueue(queueName string, all bool, operations []api.QueueOperation) error {
	if err := a.Params.QueueAPI.Block(queueName, all, operations); err != nil {
		return fmt.Errorf("error blocking queue %s: %s", queueName, err)
	}
	if all {
		fmt.Printf("%s blocked for all operations\n", queueName)
	} else {
		fmt.Printf("%s blocked for %v\n", queueName, operations)
	}
	return nil
}

func (a *App) UnblockQueue(queueName string, all bool, operations []api.QueueOperation) error {
	if err := a.Params.QueueAPI.Unblock(queueName, all, operations); err != nil {
		return fmt.Errorf("error unblocking queue %s: %s", queueName, err)
	}
	if all {
		fmt.Printf("%s unblocked for all operations\n", queueName)
	} else {
		fmt.Printf("%s unblocked for %v\n", queueName, operations)
	}
	return nil
}
