package armadactl

import (
	"fmt"
	"strings"

	"github.com/pkg/errors"

	"github.com/armadaproject/armada/cmd/armadactl/cmd/utils"
	"github.com/armadaproject/armada/internal/common"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client"
)

func (a *App) CancelJob(queue string, jobSetId string, jobId string) (outerErr error) {
	apiConnectionDetails := a.Params.ApiConnectionDetails

	fmt.Fprintf(a.Out, "Requesting cancellation of jobs matching queue: %s, job set: %s, and job ID: %s\n", queue, jobSetId, jobId)
	return client.WithSubmitClient(apiConnectionDetails, func(c api.SubmitClient) error {
		ctx, cancel := common.ContextWithDefaultTimeout()
		defer cancel()

		result, err := c.CancelJobs(ctx, &api.JobCancelRequest{
			JobId:    jobId,
			JobSetId: jobSetId,
			Queue:    queue,
		})
		if err != nil {
			return errors.Wrapf(err, "error cancelling jobs matching queue: %s, job set: %s, and job id: %s", queue, jobSetId, jobId)
		}

		fmt.Fprintf(a.Out, "Requested cancellation for jobs %s\n", escapeControlChars(strings.Join(result.CancelledIds, ", ")))
		return nil
	})
}

func (a *App) CancelJobSet(queue string, jobSetId string) (outerErr error) {
	apiConnectionDetails := a.Params.ApiConnectionDetails

	fmt.Fprintf(a.Out, "Requesting cancellation of job set matching queue: %s, job set: %s\n", queue, jobSetId)
	return client.WithSubmitClient(apiConnectionDetails, func(c api.SubmitClient) error {
		ctx, cancel := common.ContextWithDefaultTimeout()
		defer cancel()

		_, err := c.CancelJobSet(ctx, &api.JobSetCancelRequest{
			JobSetId: jobSetId,
			Queue:    queue,
		})
		if err != nil {
			return errors.Wrapf(err, "error cancelling job set matching queue: %s, job set: %s", queue, jobSetId)
		}

		fmt.Fprintf(a.Out, "Requested cancellation for job set %s\n", jobSetId)
		return nil
	})
}

func (a *App) CancelOnExecutor(executor string, queues []string, priorityClasses []string, pools []string) error {
	priorityClassesMsg := strings.Join(priorityClasses, ",")
	if len(priorityClasses) == 0 {
		priorityClassesMsg = "all"
	}

	queueMsg := strings.Join(queues, ",")
	// If the provided slice of queues is empty, jobs on all queues will be cancelled
	if len(queues) == 0 {
		apiQueues, err := a.getAllQueuesAsAPIQueue(&QueueQueryArgs{})
		if err != nil {
			return fmt.Errorf("error cancelling jobs on executor %s: %s", executor, err)
		}
		queues = armadaslices.Map(apiQueues, func(q *api.Queue) string { return q.Name })
		queueMsg = "all"
	}

	poolsMsg := strings.Join(pools, ",")
	if len(pools) == 0 {
		poolsMsg = "all"
	}

	fmt.Fprintf(a.Out, "Requesting cancellation of jobs matching executor: %s, queues: %s, priority-classes: %s, pools: %s\n", executor, queueMsg, priorityClassesMsg, poolsMsg)
	if err := a.Params.ExecutorAPI.CancelOnExecutor(executor, queues, priorityClasses, pools); err != nil {
		return fmt.Errorf("error cancelling jobs on executor %s: %s", executor, err)
	}
	return nil
}

func (a *App) CancelOnNode(node string, executor string, queues []string, priorityClasses []string) error {
	priorityClassesMsg := strings.Join(priorityClasses, ",")
	if len(priorityClasses) == 0 {
		priorityClassesMsg = "all"
	}

	queueMsg := strings.Join(queues, ",")
	// If the provided slice of queues is empty, jobs on all queues will be cancelled
	if len(queues) == 0 {
		apiQueues, err := a.getAllQueuesAsAPIQueue(&QueueQueryArgs{})
		if err != nil {
			return fmt.Errorf("error cancelling jobs on executor %s: %s", executor, err)
		}
		queues = armadaslices.Map(apiQueues, func(q *api.Queue) string { return q.Name })
		queueMsg = "all"
	}

	fmt.Fprintf(a.Out, "Requesting cancellation of jobs matching node: %s,  executor: %s, queues: %s, priority-classes: %s\n", node, executor, queueMsg, priorityClassesMsg)
	if err := a.Params.NodeAPI.CancelOnNode(node, executor, queues, priorityClasses); err != nil {
		return fmt.Errorf("error cancelling jobs on executor %s: %s", executor, err)
	}
	return nil
}

// CancelOnQueues cancels all jobs on queues matching the provided QueueQueryArgs filter
func (a *App) CancelOnQueues(args *QueueQueryArgs, priorityClasses []string, pools []string, jobStates []utils.ActiveJobState, dryRun bool) error {
	queues, err := a.getAllQueuesAsAPIQueue(args)
	if err != nil {
		return errors.Errorf("error fetching queues: %s", err)
	}

	priorityClassesMsg := strings.Join(priorityClasses, ",")
	if len(priorityClasses) == 0 {
		priorityClassesMsg = "all"
	}
	jobStatesMsg := strings.Join(armadaslices.Map(jobStates, func(s utils.ActiveJobState) string { return s.String() }), ",")
	poolsMsg := strings.Join(pools, ",")
	if len(pools) == 0 {
		poolsMsg = "all"
	}
	apiJobStates := armadaslices.Map(jobStates, utils.ApiJobStateFromActiveJobState)

	action := "Requesting cancellation of"
	if dryRun {
		action = "(DRY RUN) Would cancel"
	}
	for _, queue := range queues {
		fmt.Fprintf(a.Out, "%s jobs matching queue: %s, priorityClasses: %s, jobStates: %s, pools: %s\n", action, escapeControlChars(queue.Name), priorityClassesMsg, jobStatesMsg, poolsMsg)
		if !dryRun {
			if err := a.Params.QueueAPI.Cancel(queue.Name, priorityClasses, apiJobStates, pools); err != nil {
				return fmt.Errorf("error cancelling jobs on queue %s: %s", queue.Name, err)
			}
		}
	}
	return nil
}
