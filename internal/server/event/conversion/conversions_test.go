package conversion

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	v11 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const (
	jobId      = "01f3j0g1md4qx7z5qb148qnh4r"
	runId      = "123e4567-e89b-12d3-a456-426614174000"
	jobSetName = "testJobset"
	executorId = "testCluster"
	nodeName   = "testNode"
	podName    = "test-pod"
	queue      = "test-queue"
	userId     = "testUser"
	namespace  = "test-ns"
	priority   = 3
	podNumber  = 6

	externalJobUri = "airflow://dag/task/run/0"
)

var (
	baseTime, _   = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:05.000Z")
	baseTimeProto = protoutil.ToTimestamp(baseTime)
)

func TestConvertSubmitted(t *testing.T) {
	// Submit
	submit := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_SubmitJob{
			SubmitJob: &armadaevents.SubmitJob{
				JobId:          jobId,
				Priority:       priority,
				ExternalJobUri: externalJobUri,
				ObjectMeta: &armadaevents.ObjectMeta{
					Namespace: namespace,
					Name:      "test-job",
				},
				MainObject: &armadaevents.KubernetesMainObject{
					Object: &armadaevents.KubernetesMainObject_PodSpec{
						PodSpec: &armadaevents.PodSpecWithAvoidList{
							PodSpec: &v1.PodSpec{
								Containers: []v1.Container{
									{
										Name: "container1",
									},
								},
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Submitted{
				Submitted: &api.JobSubmittedEvent{
					JobId:    jobId,
					JobSetId: jobSetName,
					Queue:    queue,
					Created:  protoutil.ToTimestamp(baseTime),
					Job: &api.Job{
						Id:         jobId,
						JobSetId:   jobSetName,
						Queue:      queue,
						Namespace:  namespace,
						Owner:      userId,
						Priority:   priority,
						Created:    protoutil.ToTimestamp(baseTime),
						K8SIngress: []*v11.Ingress{},
						K8SService: []*v1.Service{},
						PodSpec: &v1.PodSpec{
							Containers: []v1.Container{
								{
									Name: "container1",
								},
							},
						},
						SchedulingResourceRequirements: &v1.ResourceRequirements{
							Requests: make(v1.ResourceList),
							Limits:   make(v1.ResourceList),
						},
						ExternalJobUri: externalJobUri,
					},
				},
			},
		},
		{
			Events: &api.EventMessage_Queued{Queued: &api.JobQueuedEvent{
				JobId:    jobId,
				JobSetId: jobSetName,
				Queue:    queue,
				Created:  protoutil.ToTimestamp(baseTime),
			}},
		},
	}
	apiEvents, err := FromEventSequence(toEventSeq(submit), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertCancel(t *testing.T) {
	cancel := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_CancelJob{
			CancelJob: &armadaevents.CancelJob{
				JobId: jobId,
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Cancelling{
				Cancelling: &api.JobCancellingEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					Requestor: userId,
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(cancel), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertCancelled(t *testing.T) {
	cancel := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_CancelledJob{
			CancelledJob: &armadaevents.CancelledJob{
				JobId:     jobId,
				Requestor: "cancel-requestor",
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Cancelled{
				Cancelled: &api.JobCancelledEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					Requestor: "cancel-requestor",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(cancel), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertReprioritising(t *testing.T) {
	reprioritising := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_ReprioritiseJob{
			ReprioritiseJob: &armadaevents.ReprioritiseJob{
				JobId: jobId,
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Reprioritizing{
				Reprioritizing: &api.JobReprioritizingEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					Requestor: userId,
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(reprioritising), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertJobRunCancelled(t *testing.T) {
	runCancel := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunCancelled{
			JobRunCancelled: &armadaevents.JobRunCancelled{
				JobId:     jobId,
				Reason:    "user requested",
				Requestor: "alice",
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(runCancel), false)
	assert.NoError(t, err)
	assert.Empty(t, apiEvents)
}

func TestConvertReprioritised(t *testing.T) {
	reprioritised := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_ReprioritisedJob{
			ReprioritisedJob: &armadaevents.ReprioritisedJob{
				JobId:     jobId,
				Requestor: "reprioritise-requestor",
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Reprioritized{
				Reprioritized: &api.JobReprioritizedEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					Requestor: "reprioritise-requestor",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(reprioritised), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertLeased(t *testing.T) {
	leased := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunLeased{
			JobRunLeased: &armadaevents.JobRunLeased{
				JobId:      jobId,
				ExecutorId: executorId,
				Pool:       "test-pool",
				PodRequirementsOverlay: &schedulerobjects.PodRequirements{
					Tolerations: []*v1.Toleration{
						{
							Key:    "whale",
							Value:  "true",
							Effect: v1.TaintEffectNoSchedule,
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Leased{
				Leased: &api.JobLeasedEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					ClusterId: executorId,
					Pool:      "test-pool",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(leased), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertLeaseExpired(t *testing.T) {
	leaseExpired := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunErrors{
			JobRunErrors: &armadaevents.JobRunErrors{
				JobId: jobId,
				RunId: runId,
				Errors: []*armadaevents.Error{
					{
						Terminal: true,
						Reason: &armadaevents.Error_LeaseExpired{
							LeaseExpired: &armadaevents.LeaseExpired{},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_LeaseExpired{
				LeaseExpired: &api.JobLeaseExpiredEvent{
					JobId:    jobId,
					JobSetId: jobSetName,
					Queue:    queue,
					Created:  protoutil.ToTimestamp(baseTime),
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(leaseExpired), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertNilJobRunError(t *testing.T) {
	jobRunErrors := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunErrors{
			JobRunErrors: &armadaevents.JobRunErrors{
				JobId:  jobId,
				RunId:  runId,
				Errors: []*armadaevents.Error{nil},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(jobRunErrors), false)
	assert.NoError(t, err)
	assert.Empty(t, apiEvents)
}

func TestConvertJobReconciliationError(t *testing.T) {
	reconciliationError := &armadaevents.Error{
		Terminal: true,
		Reason: &armadaevents.Error_ReconciliationError{
			ReconciliationError: &armadaevents.ReconciliationError{
				Message: "reconciliation error",
			},
		},
	}

	jobReconciliationError := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobErrors{
			JobErrors: &armadaevents.JobErrors{
				JobId:  jobId,
				Errors: []*armadaevents.Error{reconciliationError},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Failed{
				Failed: &api.JobFailedEvent{
					JobId:    jobId,
					Reason:   "reconciliation error",
					JobSetId: jobSetName,
					Queue:    queue,
					Created:  protoutil.ToTimestamp(baseTime),
					Cause:    api.Cause_Error,
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(jobReconciliationError), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)

	jobRunReconciliationError := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunErrors{
			JobRunErrors: &armadaevents.JobRunErrors{
				RunId:  runId,
				JobId:  jobId,
				Errors: []*armadaevents.Error{reconciliationError},
			},
		},
	}

	apiEvents, err = FromEventSequence(toEventSeq(jobRunReconciliationError), false)
	assert.NoError(t, err)
	assert.Empty(t, apiEvents)
}

func TestConvertRetryableJobError(t *testing.T) {
	retryableError := &armadaevents.Error{
		Terminal:           false,
		FailureCategory:    "oom",
		FailureSubcategory: "kernel",
		RetryPolicyName:    "oom-grow",
		Reason: &armadaevents.Error_PodError{
			PodError: &armadaevents.PodError{
				Message:          "out of memory",
				KubernetesReason: armadaevents.KubernetesReason_OOM,
			},
		},
	}

	retryableJobError := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobErrors{
			JobErrors: &armadaevents.JobErrors{
				JobId:  jobId,
				Errors: []*armadaevents.Error{retryableError},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(retryableJobError), false)
	assert.NoError(t, err)
	assert.Len(t, apiEvents, 1)
	failed := apiEvents[0].GetFailed()
	assert.NotNil(t, failed)
	assert.True(t, failed.Retryable, "a non-terminal error must convert to a retryable failed event")
	assert.Equal(t, "oom", failed.FailureCategory)
	assert.Equal(t, "kernel", failed.FailureSubcategory)
	assert.Equal(t, "out of memory", failed.Reason)
}

func TestConvertPodLeaseReturned(t *testing.T) {
	leaseReturned := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunErrors{
			JobRunErrors: &armadaevents.JobRunErrors{
				JobId: jobId,
				RunId: runId,
				Errors: []*armadaevents.Error{
					{
						Terminal: true,
						Reason: &armadaevents.Error_PodLeaseReturned{
							PodLeaseReturned: &armadaevents.PodLeaseReturned{
								ObjectMeta: &armadaevents.ObjectMeta{
									ExecutorId:   executorId,
									Namespace:    namespace,
									Name:         podName,
									KubernetesId: runId,
								},
								Message:      "couldn't schedule pod",
								PodNumber:    podNumber,
								RunAttempted: true,
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_LeaseReturned{
				LeaseReturned: &api.JobLeaseReturnedEvent{
					JobId:        jobId,
					ClusterId:    executorId,
					KubernetesId: runId,
					Reason:       "couldn't schedule pod",
					PodNumber:    podNumber,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					RunAttempted: true,
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(leaseReturned), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertJobError(t *testing.T) {
	errored := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobErrors{
			JobErrors: &armadaevents.JobErrors{
				JobId: jobId,
				Errors: []*armadaevents.Error{
					{
						Terminal: true,
						Reason: &armadaevents.Error_PodError{
							PodError: &armadaevents.PodError{
								ObjectMeta: &armadaevents.ObjectMeta{
									ExecutorId:   executorId,
									Namespace:    namespace,
									Name:         podName,
									KubernetesId: runId,
								},
								Message:          "The pod was terminated",
								NodeName:         nodeName,
								PodNumber:        podNumber,
								KubernetesReason: armadaevents.KubernetesReason_DeadlineExceeded,
								ContainerErrors: []*armadaevents.ContainerError{
									{
										ObjectMeta: &armadaevents.ObjectMeta{
											Name: "container1",
										},
										ExitCode:         -1,
										Message:          "container1 Error",
										Reason:           "container1 Reason",
										KubernetesReason: armadaevents.KubernetesReason_OOM,
									},
								},
							},
						},
					},
				},
			},
		},
	}

	maxRunsExceeded := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobErrors{
			JobErrors: &armadaevents.JobErrors{
				JobId: jobId,
				Errors: []*armadaevents.Error{
					{
						Terminal: true,
						// A policy-terminated job's terminal MaxRunsExceeded error
						// carries the category of the failure that tripped the
						// policy, and it must survive conversion.
						FailureCategory:    "user_error",
						FailureSubcategory: "exit_1",
						Reason: &armadaevents.Error_MaxRunsExceeded{
							MaxRunsExceeded: &armadaevents.MaxRunsExceeded{
								Message: "Max runs",
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Failed{
				Failed: &api.JobFailedEvent{
					JobId:        jobId,
					ClusterId:    executorId,
					PodNamespace: namespace,
					PodName:      podName,
					NodeName:     nodeName,
					KubernetesId: runId,
					Reason:       "The pod was terminated",
					PodNumber:    podNumber,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					Cause:        api.Cause_DeadlineExceeded,
					ContainerStatuses: []*api.ContainerStatus{
						{
							Name:     "container1",
							ExitCode: -1,
							Message:  "container1 Error",
							Reason:   "container1 Reason",
							Cause:    api.Cause_OOM,
						},
					},
				},
			},
		},
		{
			Events: &api.EventMessage_Failed{
				Failed: &api.JobFailedEvent{
					JobId:              jobId,
					Reason:             "Max runs",
					JobSetId:           jobSetName,
					Queue:              queue,
					Created:            protoutil.ToTimestamp(baseTime),
					Cause:              api.Cause_Error,
					FailureCategory:    "user_error",
					FailureSubcategory: "exit_1",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(errored, maxRunsExceeded), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertPreemptionSequence(t *testing.T) {
	runPreempted := func(retryable bool) *armadaevents.EventSequence_Event {
		return &armadaevents.EventSequence_Event{
			Created: baseTimeProto,
			Event: &armadaevents.EventSequence_Event_JobRunPreempted{
				JobRunPreempted: &armadaevents.JobRunPreempted{
					PreemptedJobId: jobId,
					PreemptedRunId: runId,
					Reason:         "preempted by a job of a higher priority",
					Retryable:      retryable,
				},
			},
		}
	}
	jobErrors := func(terminal bool) *armadaevents.EventSequence_Event {
		return &armadaevents.EventSequence_Event{
			Created: baseTimeProto,
			Event: &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId: jobId,
					Errors: []*armadaevents.Error{{
						Terminal:           terminal,
						FailureCategory:    "preemption",
						FailureSubcategory: "fairshare",
						Reason: &armadaevents.Error_JobRunPreemptedError{
							JobRunPreemptedError: &armadaevents.JobRunPreemptedError{Reason: "preempted by a job of a higher priority"},
						},
					}},
				},
			},
		}
	}
	preempted := func(retryable bool) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{
			JobId:     jobId,
			JobSetId:  jobSetName,
			Queue:     queue,
			Created:   protoutil.ToTimestamp(baseTime),
			RunId:     runId,
			Reason:    "preempted by a job of a higher priority",
			Requestor: "testUser",
			Retryable: retryable,
		}}}
	}
	failed := func(retryable bool) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Failed{Failed: &api.JobFailedEvent{
			JobId:              jobId,
			JobSetId:           jobSetName,
			Queue:              queue,
			Created:            protoutil.ToTimestamp(baseTime),
			Reason:             "preempted by a job of a higher priority",
			Cause:              api.Cause_Error,
			FailureCategory:    "preemption",
			FailureSubcategory: "fairshare",
			Retryable:          retryable,
		}}}
	}

	tests := map[string]struct {
		events                         []*armadaevents.EventSequence_Event
		emitJobFailedEventOnPreemption bool
		expected                       []*api.EventMessage
	}{
		"a preemption that ends the job is not retryable": {
			events:   []*armadaevents.EventSequence_Event{runPreempted(false), jobErrors(true)},
			expected: []*api.EventMessage{preempted(false)},
		},
		"a preemption that a retry policy retries is retryable": {
			events:   []*armadaevents.EventSequence_Event{runPreempted(true), jobErrors(false)},
			expected: []*api.EventMessage{preempted(true)},
		},
		"a retried preemption is retryable when its JobErrors is in another message": {
			events:   []*armadaevents.EventSequence_Event{runPreempted(true)},
			expected: []*api.EventMessage{preempted(true)},
		},
		"a retried preemption with the setting on also gives a retryable JobFailedEvent": {
			events:                         []*armadaevents.EventSequence_Event{runPreempted(true), jobErrors(false)},
			emitJobFailedEventOnPreemption: true,
			expected:                       []*api.EventMessage{preempted(true), failed(true)},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			apiEvents, err := FromEventSequence(toEventSeq(tc.events...), tc.emitJobFailedEventOnPreemption)
			require.NoError(t, err)
			assert.Equal(t, tc.expected, apiEvents)
		})
	}
}

func TestConvertJobErrorOnPreemption(t *testing.T) {
	preemptedError := &armadaevents.Error{
		Terminal:           true,
		FailureCategory:    "preemption",
		FailureSubcategory: "fairshare",
		Reason: &armadaevents.Error_JobRunPreemptedError{
			JobRunPreemptedError: &armadaevents.JobRunPreemptedError{
				Reason: "preempted by a job of a higher priority",
			},
		},
	}
	podError := &armadaevents.Error{
		Terminal: true,
		Reason: &armadaevents.Error_PodError{
			PodError: &armadaevents.PodError{
				Message:          "The pod was terminated",
				KubernetesReason: armadaevents.KubernetesReason_AppError,
			},
		},
	}
	failedOnPreemption := &api.JobFailedEvent{
		JobId:              jobId,
		JobSetId:           jobSetName,
		Queue:              queue,
		Created:            protoutil.ToTimestamp(baseTime),
		Reason:             "preempted by a job of a higher priority",
		Cause:              api.Cause_Error,
		FailureCategory:    "preemption",
		FailureSubcategory: "fairshare",
	}
	failedOnPodError := &api.JobFailedEvent{
		JobId:             jobId,
		JobSetId:          jobSetName,
		Queue:             queue,
		Created:           protoutil.ToTimestamp(baseTime),
		Reason:            "The pod was terminated",
		Cause:             api.Cause_Error,
		ContainerStatuses: []*api.ContainerStatus{},
	}

	tests := map[string]struct {
		err                            *armadaevents.Error
		emitJobFailedEventOnPreemption bool
		expected                       *api.JobFailedEvent
	}{
		"Preemption gives no event when the setting is off": {
			err:                            preemptedError,
			emitJobFailedEventOnPreemption: false,
		},
		"Preemption gives JobFailedEvent when the setting is on": {
			err:                            preemptedError,
			emitJobFailedEventOnPreemption: true,
			expected:                       failedOnPreemption,
		},
		"Pod error gives JobFailedEvent when the setting is on": {
			err:                            podError,
			emitJobFailedEventOnPreemption: true,
			expected:                       failedOnPodError,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jobErrors := &armadaevents.EventSequence_Event{
				Created: baseTimeProto,
				Event: &armadaevents.EventSequence_Event_JobErrors{
					JobErrors: &armadaevents.JobErrors{
						JobId:  jobId,
						Errors: []*armadaevents.Error{tc.err},
					},
				},
			}

			apiEvents, err := FromEventSequence(toEventSeq(jobErrors), tc.emitJobFailedEventOnPreemption)
			assert.NoError(t, err)
			expected := []*api.EventMessage{}
			if tc.expected != nil {
				expected = append(expected, &api.EventMessage{Events: &api.EventMessage_Failed{Failed: tc.expected}})
			}
			assert.Equal(t, expected, apiEvents)
		})
	}
}

func TestConvertJobSucceeded(t *testing.T) {
	succeeded := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobSucceeded{
			JobSucceeded: &armadaevents.JobSucceeded{
				JobId: jobId,
				ResourceInfos: []*armadaevents.KubernetesResourceInfo{
					{
						ObjectMeta: &armadaevents.ObjectMeta{
							ExecutorId:   executorId,
							Namespace:    namespace,
							Name:         podName,
							KubernetesId: runId,
						},
						Info: &armadaevents.KubernetesResourceInfo_PodInfo{
							PodInfo: &armadaevents.PodInfo{
								NodeName:  nodeName,
								PodNumber: podNumber,
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Succeeded{
				Succeeded: &api.JobSucceededEvent{
					JobId:        jobId,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					ClusterId:    executorId,
					KubernetesId: runId,
					NodeName:     nodeName,
					PodNumber:    podNumber,
					PodName:      podName,
					PodNamespace: namespace,
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(succeeded), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertJobRunning(t *testing.T) {
	running := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunRunning{
			JobRunRunning: &armadaevents.JobRunRunning{
				RunId: runId,
				JobId: jobId,
				Pool:  "test-pool",
				ResourceInfos: []*armadaevents.KubernetesResourceInfo{
					{
						ObjectMeta: &armadaevents.ObjectMeta{
							ExecutorId:   executorId,
							Namespace:    namespace,
							Name:         podName,
							KubernetesId: runId,
						},
						Info: &armadaevents.KubernetesResourceInfo_PodInfo{
							PodInfo: &armadaevents.PodInfo{
								NodeName:  nodeName,
								PodNumber: podNumber,
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Running{
				Running: &api.JobRunningEvent{
					JobId:        jobId,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					ClusterId:    executorId,
					KubernetesId: runId,
					NodeName:     nodeName,
					PodNumber:    podNumber,
					PodName:      podName,
					PodNamespace: namespace,
					Pool:         "test-pool",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(running), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertedAndIgnoredEventsDontDuplicate(t *testing.T) {
	leaseExpired := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunErrors{
			JobRunErrors: &armadaevents.JobRunErrors{
				JobId: jobId,
				RunId: runId,
				Errors: []*armadaevents.Error{
					{
						Terminal: true,
						Reason: &armadaevents.Error_LeaseExpired{
							LeaseExpired: &armadaevents.LeaseExpired{},
						},
					},
				},
			},
		},
	}

	cancel := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_CancelJobSet{
			CancelJobSet: &armadaevents.CancelJobSet{},
		},
	}
	preempted := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunPreempted{
			JobRunPreempted: &armadaevents.JobRunPreempted{
				PreemptedJobId: jobId,
				PreemptedRunId: runId,
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_LeaseExpired{
				LeaseExpired: &api.JobLeaseExpiredEvent{
					JobId:    jobId,
					JobSetId: jobSetName,
					Queue:    queue,
					Created:  protoutil.ToTimestamp(baseTime),
				},
			},
		},
		{
			Events: &api.EventMessage_Preempted{
				Preempted: &api.JobPreemptedEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					RunId:     runId,
					Requestor: "testUser",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(leaseExpired, preempted, cancel), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertJobAssigned(t *testing.T) {
	running := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobRunAssigned{
			JobRunAssigned: &armadaevents.JobRunAssigned{
				RunId: runId,
				JobId: jobId,
				Pool:  "test-pool",
				ResourceInfos: []*armadaevents.KubernetesResourceInfo{
					{
						ObjectMeta: &armadaevents.ObjectMeta{
							ExecutorId:   executorId,
							Namespace:    namespace,
							Name:         podName,
							KubernetesId: runId,
						},
						Info: &armadaevents.KubernetesResourceInfo_PodInfo{
							PodInfo: &armadaevents.PodInfo{
								NodeName:  nodeName,
								PodNumber: podNumber,
							},
						},
					},
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Pending{
				Pending: &api.JobPendingEvent{
					JobId:        jobId,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					ClusterId:    executorId,
					KubernetesId: runId,
					PodNumber:    podNumber,
					PodName:      podName,
					PodNamespace: namespace,
					Pool:         "test-pool",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(running), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertResourceUtilisation(t *testing.T) {
	utilisation := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_ResourceUtilisation{
			ResourceUtilisation: &armadaevents.ResourceUtilisation{
				RunId: runId,
				JobId: jobId,
				ResourceInfo: &armadaevents.KubernetesResourceInfo{
					ObjectMeta: &armadaevents.ObjectMeta{
						ExecutorId:   executorId,
						Namespace:    namespace,
						Name:         podName,
						KubernetesId: runId,
					},
					Info: &armadaevents.KubernetesResourceInfo_PodInfo{
						PodInfo: &armadaevents.PodInfo{
							NodeName:  nodeName,
							PodNumber: podNumber,
						},
					},
				},
				MaxResourcesForPeriod: map[string]*resource.Quantity{
					"cpu": resourcePointer("2.0"),
					"mem": resourcePointer("100Gi"),
				},
				TotalCumulativeUsage: map[string]*resource.Quantity{
					"cpu": resourcePointer("3.0"),
					"mem": resourcePointer("200Gi"),
				},
				AvgResourcesForPeriod: map[string]*resource.Quantity{
					"cpu": resourcePointer("2.5"),
					"mem": resourcePointer("150Gi"),
				},
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Utilisation{
				Utilisation: &api.JobUtilisationEvent{
					JobId:        jobId,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					ClusterId:    executorId,
					KubernetesId: runId,
					MaxResourcesForPeriod: map[string]*resource.Quantity{
						"cpu": resourcePointer("2.0"),
						"mem": resourcePointer("100Gi"),
					},
					NodeName:     nodeName,
					PodNumber:    podNumber,
					PodName:      podName,
					PodNamespace: namespace,
					TotalCumulativeUsage: map[string]*resource.Quantity{
						"cpu": resourcePointer("3.0"),
						"mem": resourcePointer("200Gi"),
					},
					AvgResourcesForPeriod: map[string]*resource.Quantity{
						"cpu": resourcePointer("2.5"),
						"mem": resourcePointer("150Gi"),
					},
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(utilisation), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertIngressInfo(t *testing.T) {
	utilisation := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_StandaloneIngressInfo{
			StandaloneIngressInfo: &armadaevents.StandaloneIngressInfo{
				RunId: runId,
				JobId: jobId,
				ObjectMeta: &armadaevents.ObjectMeta{
					ExecutorId:   executorId,
					Namespace:    namespace,
					Name:         podName,
					KubernetesId: runId,
				},
				IngressAddresses: map[int32]string{
					1: "http://som-ingress:80",
				},
				NodeName:     nodeName,
				PodNumber:    podNumber,
				PodName:      podName,
				PodNamespace: namespace,
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_IngressInfo{
				IngressInfo: &api.JobIngressInfoEvent{
					JobId:        jobId,
					JobSetId:     jobSetName,
					Queue:        queue,
					Created:      protoutil.ToTimestamp(baseTime),
					ClusterId:    executorId,
					KubernetesId: runId,
					NodeName:     nodeName,
					PodNumber:    podNumber,
					PodName:      podName,
					PodNamespace: namespace,
					IngressAddresses: map[int32]string{
						1: "http://som-ingress:80",
					},
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(utilisation), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestConvertJobPreemptionRequested(t *testing.T) {
	preemptRequest := &armadaevents.EventSequence_Event{
		Created: baseTimeProto,
		Event: &armadaevents.EventSequence_Event_JobPreemptionRequested{
			JobPreemptionRequested: &armadaevents.JobPreemptionRequested{
				JobId:  jobId,
				Reason: "preemption requested",
			},
		},
	}

	expected := []*api.EventMessage{
		{
			Events: &api.EventMessage_Preempting{
				Preempting: &api.JobPreemptingEvent{
					JobId:     jobId,
					JobSetId:  jobSetName,
					Queue:     queue,
					Created:   protoutil.ToTimestamp(baseTime),
					Requestor: userId,
					Reason:    "preemption requested",
				},
			},
		},
	}

	apiEvents, err := FromEventSequence(toEventSeq(preemptRequest), false)
	assert.NoError(t, err)
	assert.Equal(t, expected, apiEvents)
}

func TestFromEventSequenceWithPositions(t *testing.T) {
	preemption := func(jobId string) []*armadaevents.EventSequence_Event {
		return []*armadaevents.EventSequence_Event{
			{
				Created: protoutil.ToTimestamp(baseTime),
				Event:   &armadaevents.EventSequence_Event_JobRunPreempted{JobRunPreempted: &armadaevents.JobRunPreempted{PreemptedJobId: jobId, PreemptedRunId: runId}},
			},
			{
				Created: protoutil.ToTimestamp(baseTime),
				Event: &armadaevents.EventSequence_Event_JobErrors{JobErrors: &armadaevents.JobErrors{JobId: jobId, Errors: []*armadaevents.Error{{
					Terminal: true,
					Reason:   &armadaevents.Error_JobRunPreemptedError{JobRunPreemptedError: &armadaevents.JobRunPreemptedError{}},
				}}}},
			},
		}
	}
	preemptionAndPodError := &armadaevents.EventSequence_Event{
		Created: protoutil.ToTimestamp(baseTime),
		Event: &armadaevents.EventSequence_Event_JobErrors{JobErrors: &armadaevents.JobErrors{JobId: "job-1", Errors: []*armadaevents.Error{
			{Terminal: true, Reason: &armadaevents.Error_JobRunPreemptedError{JobRunPreemptedError: &armadaevents.JobRunPreemptedError{}}},
			{Terminal: true, Reason: &armadaevents.Error_PodError{PodError: &armadaevents.PodError{}}},
		}}},
	}
	tests := map[string]struct {
		sequence                       *armadaevents.EventSequence
		emitJobFailedEventOnPreemption bool
		expectedEvents                 []string
		expectedPositions              []int
		expectedTotal                  int
	}{
		"without the JobFailedEvent of a preemption, the other events keep their positions": {
			sequence:          toEventSeq(append(preemption("job-1"), preemption("job-2")...)...),
			expectedEvents:    []string{"preempted job-1", "preempted job-2"},
			expectedPositions: []int{0, 2},
			expectedTotal:     4,
		},
		"with the JobFailedEvent of a preemption, every event has its own position": {
			sequence:                       toEventSeq(append(preemption("job-1"), preemption("job-2")...)...),
			emitJobFailedEventOnPreemption: true,
			expectedEvents:                 []string{"preempted job-1", "failed job-1", "preempted job-2", "failed job-2"},
			expectedPositions:              []int{0, 1, 2, 3},
			expectedTotal:                  4,
		},
		"without the JobFailedEvent of a preemption, the event of another error in the same JobErrors keeps its position": {
			sequence:          toEventSeq(preemptionAndPodError),
			expectedEvents:    []string{"failed job-1"},
			expectedPositions: []int{1},
			expectedTotal:     2,
		},
		"with the JobFailedEvent of a preemption, each error of the same JobErrors has its own position": {
			sequence:                       toEventSeq(preemptionAndPodError),
			emitJobFailedEventOnPreemption: true,
			expectedEvents:                 []string{"failed job-1", "failed job-1"},
			expectedPositions:              []int{0, 1},
			expectedTotal:                  2,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			positionedEvents, total, err := FromEventSequenceWithPositions(tc.sequence, tc.emitJobFailedEventOnPreemption)
			require.NoError(t, err)
			events := make([]string, 0, len(positionedEvents))
			positions := make([]int, 0, len(positionedEvents))
			for _, positionedEvent := range positionedEvents {
				positions = append(positions, positionedEvent.Position)
				assert.Equal(t, positionedEvent.Position == total-1, positionedEvent.Last)
				event := positionedEvent.Event
				switch {
				case event.GetPreempted() != nil:
					events = append(events, "preempted "+event.GetPreempted().GetJobId())
				case event.GetFailed() != nil:
					events = append(events, "failed "+event.GetFailed().GetJobId())
				}
			}
			assert.Equal(t, tc.expectedEvents, events)
			assert.Equal(t, tc.expectedPositions, positions)
			assert.Equal(t, tc.expectedTotal, total)
		})
	}
}

func toEventSeq(event ...*armadaevents.EventSequence_Event) *armadaevents.EventSequence {
	return &armadaevents.EventSequence{
		Queue:      queue,
		JobSetName: jobSetName,
		Events:     event,
		UserId:     userId,
	}
}

func resourcePointer(s string) *resource.Quantity {
	r := resource.MustParse(s)
	return &r
}
