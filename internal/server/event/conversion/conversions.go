package conversion

import (
	"time"

	"github.com/armadaproject/armada/internal/common/eventutil"
	log "github.com/armadaproject/armada/internal/common/logging"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

// FromEventSequence Converts internal messages to external api messages
// Note that some internal api messages can result in multiple api messages so we need to
// return an array of messages
// TODO: once we no longer need to worry about legacy messages in the api we can move eventutil.ApiJobFromLogSubmitJob here
func FromEventSequence(es *armadaevents.EventSequence, emitJobFailedEventOnPreemption bool) ([]*api.EventMessage, error) {
	positionedEvents, _, err := FromEventSequenceWithPositions(es, emitJobFailedEventOnPreemption)
	if err != nil {
		return nil, err
	}
	apiEvents := make([]*api.EventMessage, len(positionedEvents))
	for i, positionedEvent := range positionedEvents {
		apiEvents[i] = positionedEvent.Event
	}
	return apiEvents, nil
}

// PositionedEvent is an event of the API output with its position in the output that includes the JobFailedEvent of
// each preemption. Last is true for the last position of that output.
type PositionedEvent struct {
	Event    *api.EventMessage
	Position int
	Last     bool
}

// FromEventSequenceWithPositions converts like FromEventSequence, and gives each event its position. It also returns the
// length of the output that includes the JobFailedEvent of each preemption. A message ID holds the position, so the ID of
// an event does not depend on emitJobFailedEventOnPreemption. A client can then resume on a server with another value.
func FromEventSequenceWithPositions(es *armadaevents.EventSequence, emitJobFailedEventOnPreemption bool) ([]PositionedEvent, int, error) {
	positionedEvents := make([]PositionedEvent, 0, len(es.Events))
	total := 0
	var err error = nil

	for _, event := range es.Events {
		if jobErrors, ok := event.GetEvent().(*armadaevents.EventSequence_Event_JobErrors); ok {
			failedEvents, fromPreemption := jobErrorEvents(es.Queue, es.JobSetName, protoutil.ToStdTime(event.Created), jobErrors.JobErrors)
			for i, failedEvent := range failedEvents {
				if emitJobFailedEventOnPreemption || !fromPreemption[i] {
					positionedEvents = append(positionedEvents, PositionedEvent{Event: failedEvent, Position: total})
				}
				total++
			}
			continue
		}
		var convertedEvents []*api.EventMessage = nil
		eventTs := protoutil.ToStdTime(event.Created)
		switch esEvent := event.GetEvent().(type) {
		case *armadaevents.EventSequence_Event_SubmitJob:
			convertedEvents, err = FromInternalSubmit(es.UserId, es.Groups, es.Queue, es.JobSetName, eventTs, esEvent.SubmitJob)
		case *armadaevents.EventSequence_Event_CancelledJob:
			convertedEvents, err = FromInternalCancelled(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.CancelledJob)
		case *armadaevents.EventSequence_Event_CancelJob:
			convertedEvents, err = FromInternalCancel(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.CancelJob)
		case *armadaevents.EventSequence_Event_JobPreemptionRequested:
			convertedEvents, err = FromInternalPreemptionRequested(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.JobPreemptionRequested)
		case *armadaevents.EventSequence_Event_ReprioritiseJob:
			convertedEvents, err = FromInternalReprioritiseJob(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.ReprioritiseJob)
		case *armadaevents.EventSequence_Event_ReprioritisedJob:
			convertedEvents, err = FromInternalReprioritisedJob(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.ReprioritisedJob)
		case *armadaevents.EventSequence_Event_JobRunLeased:
			convertedEvents, err = FromInternalLogJobRunLeased(es.Queue, es.JobSetName, eventTs, esEvent.JobRunLeased)
		case *armadaevents.EventSequence_Event_JobRunErrors:
			convertedEvents, err = FromInternalJobRunErrors(es.Queue, es.JobSetName, eventTs, esEvent.JobRunErrors)
		case *armadaevents.EventSequence_Event_JobSucceeded:
			convertedEvents, err = FromInternalJobSucceeded(es.Queue, es.JobSetName, eventTs, esEvent.JobSucceeded)
		case *armadaevents.EventSequence_Event_JobRunRunning:
			convertedEvents, err = FromInternalJobRunRunning(es.Queue, es.JobSetName, eventTs, esEvent.JobRunRunning)
		case *armadaevents.EventSequence_Event_JobRunAssigned:
			convertedEvents, err = FromInternalJobRunAssigned(es.Queue, es.JobSetName, eventTs, esEvent.JobRunAssigned)
		case *armadaevents.EventSequence_Event_ResourceUtilisation:
			convertedEvents, err = FromInternalResourceUtilisation(es.Queue, es.JobSetName, eventTs, esEvent.ResourceUtilisation)
		case *armadaevents.EventSequence_Event_StandaloneIngressInfo:
			convertedEvents, err = FromInternalStandaloneIngressInfo(es.Queue, es.JobSetName, eventTs, esEvent.StandaloneIngressInfo)
		case *armadaevents.EventSequence_Event_JobRunPreempted:
			convertedEvents, err = FromInternalJobRunPreempted(es.UserId, es.Queue, es.JobSetName, eventTs, esEvent.JobRunPreempted)
		case *armadaevents.EventSequence_Event_ReprioritiseJobSet,
			*armadaevents.EventSequence_Event_JobRunPreemptionRequested,
			*armadaevents.EventSequence_Event_JobRunCancelled,
			*armadaevents.EventSequence_Event_JobRunTerminatedDebugInfo,
			*armadaevents.EventSequence_Event_JobRunStopRequested,
			*armadaevents.EventSequence_Event_JobRunStopped,
			*armadaevents.EventSequence_Event_CancelJobSet,
			*armadaevents.EventSequence_Event_JobRunSucceeded,
			*armadaevents.EventSequence_Event_JobRequeued,
			*armadaevents.EventSequence_Event_JobValidated,
			*armadaevents.EventSequence_Event_PartitionMarker:
			// These events have no api analog right now, so we ignore
			log.Debugf("ignoring event type %T", esEvent)
		default:
			log.Warnf("unknown event type: %T", esEvent)
			convertedEvents = nil
		}
		if err != nil {
			// TODO: would it be better to log a warning and continue- that way one bad event won't cause the stream to terminate?
			return nil, 0, err
		}
		for _, convertedEvent := range convertedEvents {
			positionedEvents = append(positionedEvents, PositionedEvent{Event: convertedEvent, Position: total})
			total++
		}
	}
	for i := range positionedEvents {
		positionedEvents[i].Last = positionedEvents[i].Position == total-1
	}
	return positionedEvents, total, nil
}

func FromInternalSubmit(owner string, groups []string, queue string, jobSet string, time time.Time, e *armadaevents.SubmitJob) ([]*api.EventMessage, error) {
	job, err := eventutil.ApiJobFromLogSubmitJob(owner, groups, queue, jobSet, time, e)
	if err != nil {
		return nil, err
	}

	submitEvent := &api.JobSubmittedEvent{
		JobId:    e.JobId,
		JobSetId: jobSet,
		Queue:    queue,
		Created:  protoutil.ToTimestamp(time),
		Job:      job,
	}

	queuedEvent := &api.JobQueuedEvent{
		JobId:    e.JobId,
		JobSetId: jobSet,
		Queue:    queue,
		Created:  protoutil.ToTimestamp(time),
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Submitted{
				Submitted: submitEvent,
			},
		},
		{
			Events: &api.EventMessage_Queued{
				Queued: queuedEvent,
			},
		},
	}, nil
}

func FromInternalPreemptionRequested(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.JobPreemptionRequested) ([]*api.EventMessage, error) {
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Preempting{
				Preempting: &api.JobPreemptingEvent{
					JobId:     e.JobId,
					JobSetId:  jobSetName,
					Queue:     queueName,
					Created:   protoutil.ToTimestamp(time),
					Requestor: userId,
					Reason:    e.Reason,
				},
			},
		},
	}, nil
}

func FromInternalCancel(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.CancelJob) ([]*api.EventMessage, error) {
	requestor := userId
	if e.Requestor != "" {
		requestor = e.Requestor
	}
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Cancelling{
				Cancelling: &api.JobCancellingEvent{
					JobId:     e.JobId,
					JobSetId:  jobSetName,
					Queue:     queueName,
					Created:   protoutil.ToTimestamp(time),
					Requestor: requestor,
				},
			},
		},
	}, nil
}

func FromInternalCancelled(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.CancelledJob) ([]*api.EventMessage, error) {
	requestor := userId
	if e.Requestor != "" {
		requestor = e.Requestor
	}
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Cancelled{
				Cancelled: &api.JobCancelledEvent{
					JobId:     e.JobId,
					JobSetId:  jobSetName,
					Queue:     queueName,
					Created:   protoutil.ToTimestamp(time),
					Requestor: requestor,
				},
			},
		},
	}, nil
}

func FromInternalReprioritiseJob(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.ReprioritiseJob) ([]*api.EventMessage, error) {
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Reprioritizing{
				Reprioritizing: &api.JobReprioritizingEvent{
					JobId:       e.JobId,
					JobSetId:    jobSetName,
					Queue:       queueName,
					Created:     protoutil.ToTimestamp(time),
					NewPriority: float64(e.Priority),
					Requestor:   userId,
				},
			},
		},
	}, nil
}

func FromInternalReprioritisedJob(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.ReprioritisedJob) ([]*api.EventMessage, error) {
	requestor := userId
	if e.Requestor != "" {
		requestor = e.Requestor
	}
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Reprioritized{
				Reprioritized: &api.JobReprioritizedEvent{
					JobId:       e.JobId,
					JobSetId:    jobSetName,
					Queue:       queueName,
					Created:     protoutil.ToTimestamp(time),
					NewPriority: float64(e.Priority),
					Requestor:   requestor,
				},
			},
		},
	}, nil
}

func FromInternalLogJobRunLeased(queueName string, jobSetName string, time time.Time, e *armadaevents.JobRunLeased) ([]*api.EventMessage, error) {
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Leased{
				Leased: &api.JobLeasedEvent{
					JobId:     e.JobId,
					JobSetId:  jobSetName,
					Queue:     queueName,
					Created:   protoutil.ToTimestamp(time),
					ClusterId: e.ExecutorId,
					Pool:      e.Pool,
				},
			},
		},
	}, nil
}

func FromInternalJobSucceeded(queueName string, jobSetName string, time time.Time, e *armadaevents.JobSucceeded) ([]*api.EventMessage, error) {
	apiEvent := &api.JobSucceededEvent{
		JobId:    e.JobId,
		JobSetId: jobSetName,
		Queue:    queueName,
		Created:  protoutil.ToTimestamp(time),
	}

	if len(e.ResourceInfos) > 0 {
		ri := e.ResourceInfos[0]
		apiEvent.ClusterId = ri.GetObjectMeta().GetExecutorId()
		apiEvent.PodNamespace = ri.GetObjectMeta().GetNamespace()
		apiEvent.PodName = ri.GetObjectMeta().GetName()
		apiEvent.KubernetesId = ri.GetObjectMeta().GetKubernetesId()
		apiEvent.NodeName = ri.GetPodInfo().GetNodeName()
		apiEvent.PodNumber = ri.GetPodInfo().GetPodNumber()
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Succeeded{
				Succeeded: apiEvent,
			},
		},
	}, nil
}

func FromInternalJobRunErrors(queueName string, jobSetName string, time time.Time, e *armadaevents.JobRunErrors) ([]*api.EventMessage, error) {
	events := make([]*api.EventMessage, 0)
	for _, msgErr := range e.GetErrors() {
		if msgErr == nil {
			continue
		}
		switch reason := msgErr.Reason.(type) {
		case *armadaevents.Error_LeaseExpired:
			event := &api.EventMessage{
				Events: &api.EventMessage_LeaseExpired{
					LeaseExpired: &api.JobLeaseExpiredEvent{
						JobId:    e.JobId,
						JobSetId: jobSetName,
						Queue:    queueName,
						Created:  protoutil.ToTimestamp(time),
					},
				},
			}
			events = append(events, event)
		case *armadaevents.Error_PodLeaseReturned:
			objectMeta := reason.PodLeaseReturned.GetObjectMeta()
			event := &api.EventMessage{
				Events: &api.EventMessage_LeaseReturned{
					LeaseReturned: &api.JobLeaseReturnedEvent{
						JobId:        e.JobId,
						JobSetId:     jobSetName,
						Queue:        queueName,
						Created:      protoutil.ToTimestamp(time),
						ClusterId:    objectMeta.GetExecutorId(),
						Reason:       reason.PodLeaseReturned.GetMessage(),
						KubernetesId: objectMeta.GetKubernetesId(),
						PodNumber:    reason.PodLeaseReturned.GetPodNumber(),
						RunAttempted: reason.PodLeaseReturned.GetRunAttempted(),
					},
				},
			}
			events = append(events, event)
		default:
			log.Debugf("Ignoring event %T", reason)
		}
	}
	return events, nil
}

// jobErrorEvents converts each error of a job into a JobFailedEvent. The second result tells which event comes from a
// JobRunPreemptedError.
func jobErrorEvents(queueName string, jobSetName string, time time.Time, e *armadaevents.JobErrors) ([]*api.EventMessage, []bool) {
	events := make([]*api.EventMessage, 0)
	fromPreemption := make([]bool, 0)
	for _, msgErr := range e.GetErrors() {
		var failed *api.JobFailedEvent
		_, preemption := msgErr.Reason.(*armadaevents.Error_JobRunPreemptedError)
		switch reason := msgErr.Reason.(type) {
		case *armadaevents.Error_PodError:
			failed = makeJobFailed(e.JobId, queueName, jobSetName, time, reason)
		case *armadaevents.Error_JobRunPreemptedError:
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, reason.JobRunPreemptedError.Reason)
		case *armadaevents.Error_LeaseExpired:
			// Every terminal lease expiry reaches here, with or without the
			// retry policy feature. Without this case it would fall to default
			// and emit a JobFailedEvent with an empty Reason.
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, "Lease expired")
		case *armadaevents.Error_MaxRunsExceeded:
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, reason.MaxRunsExceeded.Message)
		case *armadaevents.Error_GangJobUnschedulable:
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, reason.GangJobUnschedulable.Message)
		case *armadaevents.Error_JobRejected:
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, reason.JobRejected.Message)
			failed.Cause = api.Cause_Rejected
		case *armadaevents.Error_ReconciliationError:
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, reason.ReconciliationError.Message)
		default:
			log.Warnf("unknown error %T for job %s", reason, e.JobId)
			failed = newJobFailed(e.JobId, queueName, jobSetName, time, "")
		}
		// Carry the failure category so a policy-terminated job's terminal
		// event matches the category on its intermediate failure events.
		failed.FailureCategory = msgErr.GetFailureCategory()
		failed.FailureSubcategory = msgErr.GetFailureSubcategory()
		// Terminal=false means the scheduler will spin up another run for this
		// job. Only the retry-policy engine emits that flavour. Every other
		// emitter keeps Terminal=true.
		failed.Retryable = !msgErr.Terminal
		events = append(events, &api.EventMessage{
			Events: &api.EventMessage_Failed{Failed: failed},
		})
		fromPreemption = append(fromPreemption, preemption)
	}
	return events, fromPreemption
}

func FromInternalJobRunRunning(queueName string, jobSetName string, time time.Time, e *armadaevents.JobRunRunning) ([]*api.EventMessage, error) {
	apiEvent := &api.JobRunningEvent{
		JobId:    e.JobId,
		JobSetId: jobSetName,
		Queue:    queueName,
		Created:  protoutil.ToTimestamp(time),
		Pool:     e.Pool,
	}

	if len(e.ResourceInfos) > 0 {
		ri := e.ResourceInfos[0]
		apiEvent.ClusterId = ri.GetObjectMeta().GetExecutorId()
		apiEvent.PodNamespace = ri.GetObjectMeta().GetNamespace()
		apiEvent.PodName = ri.GetObjectMeta().GetName()
		apiEvent.KubernetesId = ri.GetObjectMeta().GetKubernetesId()
		apiEvent.NodeName = ri.GetPodInfo().GetNodeName()
		apiEvent.PodNumber = ri.GetPodInfo().GetPodNumber()
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Running{
				Running: apiEvent,
			},
		},
	}, nil
}

func FromInternalJobRunAssigned(queueName string, jobSetName string, time time.Time, e *armadaevents.JobRunAssigned) ([]*api.EventMessage, error) {
	apiEvent := &api.JobPendingEvent{
		JobId:    e.JobId,
		JobSetId: jobSetName,
		Queue:    queueName,
		Created:  protoutil.ToTimestamp(time),
		Pool:     e.Pool,
	}

	if len(e.ResourceInfos) > 0 {
		ri := e.ResourceInfos[0]
		apiEvent.ClusterId = ri.GetObjectMeta().GetExecutorId()
		apiEvent.PodNamespace = ri.GetObjectMeta().GetNamespace()
		apiEvent.PodName = ri.GetObjectMeta().GetName()
		apiEvent.KubernetesId = ri.GetObjectMeta().GetKubernetesId()
		apiEvent.PodNumber = ri.GetPodInfo().GetPodNumber()
	}
	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Pending{
				Pending: apiEvent,
			},
		},
	}, nil
}

func FromInternalJobRunPreempted(userId string, queueName string, jobSetName string, time time.Time, e *armadaevents.JobRunPreempted) ([]*api.EventMessage, error) {
	if e == nil {
		// We only support PodPreempted right now
		return nil, nil
	}

	requestor := userId
	if e.Requestor != "" {
		requestor = e.Requestor
	}

	apiEvent := &api.JobPreemptedEvent{
		JobId:           e.PreemptedJobId,
		JobSetId:        jobSetName,
		Queue:           queueName,
		Created:         protoutil.ToTimestamp(time),
		RunId:           e.PreemptedRunId,
		Reason:          e.Reason,
		PreemptingJobId: e.PreemptingJobId,
		Requestor:       requestor,
		Retryable:       e.Retryable,
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Preempted{
				Preempted: apiEvent,
			},
		},
	}, nil
}

func FromInternalResourceUtilisation(queueName string, jobSetName string, time time.Time, e *armadaevents.ResourceUtilisation) ([]*api.EventMessage, error) {
	apiEvent := &api.JobUtilisationEvent{
		JobId:                 e.JobId,
		JobSetId:              jobSetName,
		Queue:                 queueName,
		Created:               protoutil.ToTimestamp(time),
		ClusterId:             e.GetResourceInfo().GetObjectMeta().GetExecutorId(),
		KubernetesId:          e.GetResourceInfo().GetObjectMeta().GetKubernetesId(),
		MaxResourcesForPeriod: e.MaxResourcesForPeriod,
		NodeName:              e.GetResourceInfo().GetPodInfo().GetNodeName(),
		PodNumber:             e.GetResourceInfo().GetPodInfo().GetPodNumber(),
		PodName:               e.GetResourceInfo().GetObjectMeta().GetName(),
		PodNamespace:          e.GetResourceInfo().GetObjectMeta().GetNamespace(),
		TotalCumulativeUsage:  e.TotalCumulativeUsage,
		AvgResourcesForPeriod: e.AvgResourcesForPeriod,
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_Utilisation{
				Utilisation: apiEvent,
			},
		},
	}, nil
}

func FromInternalStandaloneIngressInfo(queueName string, jobSetName string, time time.Time, e *armadaevents.StandaloneIngressInfo) ([]*api.EventMessage, error) {
	apiEvent := &api.JobIngressInfoEvent{
		JobId:            e.JobId,
		JobSetId:         jobSetName,
		Queue:            queueName,
		Created:          protoutil.ToTimestamp(time),
		ClusterId:        e.GetObjectMeta().GetExecutorId(),
		KubernetesId:     e.GetObjectMeta().GetKubernetesId(),
		NodeName:         e.GetNodeName(),
		PodNumber:        e.GetPodNumber(),
		PodName:          e.GetPodName(),
		PodNamespace:     e.GetObjectMeta().GetNamespace(),
		IngressAddresses: e.GetIngressAddresses(),
	}

	return []*api.EventMessage{
		{
			Events: &api.EventMessage_IngressInfo{
				IngressInfo: apiEvent,
			},
		},
	}, nil
}

// newJobFailed builds a JobFailedEvent with the common identity fields and a
// reason. Callers set failure category, retryability, and any cause afterwards.
func newJobFailed(jobId string, queueName string, jobSetName string, time time.Time, reason string) *api.JobFailedEvent {
	return &api.JobFailedEvent{
		JobId:    jobId,
		JobSetId: jobSetName,
		Queue:    queueName,
		Created:  protoutil.ToTimestamp(time),
		Reason:   reason,
	}
}

func makeJobFailed(jobId string, queueName string, jobSetName string, time time.Time, podErrorEvent *armadaevents.Error_PodError) *api.JobFailedEvent {
	podError := podErrorEvent.PodError
	event := &api.JobFailedEvent{
		JobId:        jobId,
		JobSetId:     jobSetName,
		Queue:        queueName,
		Created:      protoutil.ToTimestamp(time),
		ClusterId:    podError.GetObjectMeta().GetExecutorId(),
		PodNamespace: podError.GetObjectMeta().GetNamespace(),
		KubernetesId: podError.GetObjectMeta().GetKubernetesId(),
		PodNumber:    podError.GetPodNumber(),
		NodeName:     podError.GetNodeName(),
		Reason:       podError.GetMessage(),
		PodName:      podError.GetObjectMeta().GetName(),
	}
	switch podError.KubernetesReason {
	case armadaevents.KubernetesReason_DeadlineExceeded:
		event.Cause = api.Cause_DeadlineExceeded
	case armadaevents.KubernetesReason_AppError:
		event.Cause = api.Cause_Error
	case armadaevents.KubernetesReason_Evicted:
		event.Cause = api.Cause_Evicted
	case armadaevents.KubernetesReason_OOM:
		event.Cause = api.Cause_OOM
	default:
		log.Warnf("Unknown KubernetesReason of type %T", podError.KubernetesReason)
	}

	containerStatuses := make([]*api.ContainerStatus, 0)
	for _, containerErr := range podError.ContainerErrors {
		containerStatus := &api.ContainerStatus{
			Name:     containerErr.GetObjectMeta().GetName(),
			ExitCode: containerErr.GetExitCode(),
			Message:  containerErr.Message,
			Reason:   containerErr.Reason,
		}
		switch containerErr.KubernetesReason {
		case armadaevents.KubernetesReason_DeadlineExceeded:
			containerStatus.Cause = api.Cause_DeadlineExceeded
		case armadaevents.KubernetesReason_AppError:
			containerStatus.Cause = api.Cause_Error
		case armadaevents.KubernetesReason_Evicted:
			containerStatus.Cause = api.Cause_Evicted
		case armadaevents.KubernetesReason_OOM:
			containerStatus.Cause = api.Cause_OOM
		default:
			log.Warnf("Unknown KubernetesReason of type %T", containerErr.KubernetesReason)
		}
		containerStatuses = append(containerStatuses, containerStatus)
	}
	event.ContainerStatuses = containerStatuses
	return event
}
