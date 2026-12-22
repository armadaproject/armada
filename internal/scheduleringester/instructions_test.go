package scheduleringester

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/ingest/metrics"
	f "github.com/armadaproject/armada/internal/common/ingest/testfixtures"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

var (
	compressor   = compress.NewThreadSafeZlibCompressor(1024)
	decompressor = compress.NewThreadSafeZlibDecompressor()
	m            = metrics.NewMetrics(metrics.ArmadaEventIngesterMetricsPrefix + "test_")
)

func TestConvertEventSequence(t *testing.T) {
	tests := map[string]struct {
		events   []*armadaevents.EventSequence_Event
		expected []DbOperation
	}{
		"submit": {
			events: []*armadaevents.EventSequence_Event{f.Submit},
			expected: []DbOperation{InsertJobs{f.JobId: &JobInsertion{
				Job: &schedulerdb.Job{
					JobID:          f.JobId,
					JobSet:         f.JobsetName,
					UserID:         f.UserId,
					Queue:          f.Queue,
					Queued:         true,
					QueuedVersion:  0,
					Priority:       int64(f.Priority),
					Submitted:      f.BaseTime.UnixNano(),
					SchedulingInfo: protoutil.MustMarshall(getExpectedSubmitMessageSchedulingInfo(t)),
					PriceBand:      1,
				},
				Metadata: JobInsertionMetadata{
					Groups:        compress.MustCompressStringArray(f.Groups, compressor),
					SubmitMessage: protoutil.MustMarshallAndCompress(f.Submit.GetSubmitJob(), compressor),
				},
			}}},
		},
		"submit with annotations we want to filter": {
			events: []*armadaevents.EventSequence_Event{f.SubmitWithIrrelevantAnnotations},
			expected: []DbOperation{InsertJobs{f.JobId: &JobInsertion{
				Job: &schedulerdb.Job{
					JobID:          f.JobId,
					JobSet:         f.JobsetName,
					UserID:         f.UserId,
					Queue:          f.Queue,
					Queued:         true,
					QueuedVersion:  0,
					Priority:       int64(f.Priority),
					Submitted:      f.BaseTime.UnixNano(),
					SchedulingInfo: protoutil.MustMarshall(getExpectedSubmitMessageSchedulingInfo(t)),
					PriceBand:      1,
				},
				Metadata: JobInsertionMetadata{
					Groups:        compress.MustCompressStringArray(f.Groups, compressor),
					SubmitMessage: protoutil.MustMarshallAndCompress(f.SubmitWithIrrelevantAnnotations.GetSubmitJob(), compressor),
				},
			}}},
		},
		"job run leased": {
			events: []*armadaevents.EventSequence_Event{f.Leased},
			expected: []DbOperation{
				InsertRuns{f.RunId: &JobRunDetails{Queue: f.Queue, DbRun: &schedulerdb.Run{
					RunID:                  f.RunId,
					JobID:                  f.JobId,
					JobSet:                 f.JobsetName,
					Queue:                  f.Queue,
					Executor:               f.ExecutorId,
					Node:                   f.NodeName,
					Pool:                   f.Pool,
					ScheduledAtPriority:    &f.ScheduledAtPriority,
					Created:                f.BaseTime.UnixNano(),
					LeasedTimestamp:        &f.BaseTime,
					PodRequirementsOverlay: protoutil.MustMarshall(f.Leased.GetJobRunLeased().GetPodRequirementsOverlay()),
				}}},
				UpdateJobQueuedState{f.JobId: &JobQueuedStateUpdate{
					Queued:             false,
					QueuedStateVersion: 1,
				}},
			},
		},
		"job run running": {
			events:   []*armadaevents.EventSequence_Event{f.Running},
			expected: []DbOperation{MarkRunsRunning{f.RunId: f.BaseTime}},
		},
		"job run succeeded": {
			events:   []*armadaevents.EventSequence_Event{f.JobRunSucceeded},
			expected: []DbOperation{MarkRunsSucceeded{f.RunId: {JobId: f.JobId, Time: f.BaseTime}}},
		},
		"job run pending": {
			events:   []*armadaevents.EventSequence_Event{f.Assigned},
			expected: []DbOperation{MarkRunsPending{f.RunId: f.BaseTime}},
		},
		"job preemption requested": {
			events: []*armadaevents.EventSequence_Event{f.JobPreemptionRequested},
			expected: []DbOperation{MarkRunsForJobPreemptRequested{
				preemptUser: f.UserId,
				jobSets:     map[JobSetKey]map[string]string{{queue: f.Queue, jobSet: f.JobsetName}: {f.JobId: "Preempted by " + f.UserId}},
			}},
		},
		"job preemption requested with reason": {
			events: []*armadaevents.EventSequence_Event{
				{
					Created: f.BaseTimeProto,
					Event: &armadaevents.EventSequence_Event_JobPreemptionRequested{
						JobPreemptionRequested: &armadaevents.JobPreemptionRequested{
							JobId:  f.JobId,
							Reason: "low priority",
						},
					},
				},
			},
			expected: []DbOperation{MarkRunsForJobPreemptRequested{
				preemptUser: f.UserId,
				jobSets:     map[JobSetKey]map[string]string{{queue: f.Queue, jobSet: f.JobsetName}: {f.JobId: "Preempted by " + f.UserId + " - low priority"}},
			}},
		},
		"job run preempted": {
			events:   []*armadaevents.EventSequence_Event{f.JobRunPreempted},
			expected: []DbOperation{MarkRunsPreempted{f.RunId: f.BaseTime}},
		},
		"lease returned": {
			events: []*armadaevents.EventSequence_Event{f.LeaseReturned},
			expected: []DbOperation{
				InsertJobRunErrors{f.RunId: &schedulerdb.JobRunError{
					RunID: f.RunId,
					JobID: f.JobId,
					Error: protoutil.MustMarshallAndCompress(f.LeaseReturned.GetJobRunErrors().Errors[0], compressor),
				}},
				MarkRunsFailed{f.RunId: &JobRunFailed{JobId: f.JobId, LeaseReturned: true, RunAttempted: true, FailureTime: f.BaseTime}},
			},
		},
		"job failed": {
			events: []*armadaevents.EventSequence_Event{f.JobRunFailed},
			expected: []DbOperation{
				InsertJobRunErrors{f.RunId: &schedulerdb.JobRunError{
					RunID: f.RunId,
					JobID: f.JobId,
					Error: protoutil.MustMarshallAndCompress(f.JobRunFailed.GetJobRunErrors().Errors[0], compressor),
				}},
				MarkRunsFailed{f.RunId: &JobRunFailed{JobId: f.JobId, LeaseReturned: false, RunAttempted: true, FailureTime: f.BaseTime}},
			},
		},
		"job errors terminal": {
			events: []*armadaevents.EventSequence_Event{f.JobFailed},
			expected: []DbOperation{
				MarkJobsFailed{f.JobId: true},
			},
		},
		"job succeeded": {
			events: []*armadaevents.EventSequence_Event{f.JobSucceeded},
			expected: []DbOperation{
				MarkJobsSucceeded{f.JobId: true},
			},
		},
		"reprioritise job": {
			events: []*armadaevents.EventSequence_Event{f.JobReprioritiseRequested},
			expected: []DbOperation{
				&UpdateJobPriorities{
					key: JobReprioritiseKey{
						JobSetKey: JobSetKey{queue: f.Queue, jobSet: f.JobsetName},
						Priority:  f.NewPriority,
					},
					jobIds:    []string{f.JobId},
					Requestor: f.UserId,
				},
			},
		},
		"reprioritise jobset": {
			events: []*armadaevents.EventSequence_Event{f.JobSetReprioritiseRequested},
			expected: []DbOperation{
				UpdateJobSetPriorities{
					jobSets:   map[JobSetKey]int64{{queue: f.Queue, jobSet: f.JobsetName}: f.NewPriority},
					Requestor: f.UserId,
				},
			},
		},
		"JobCancelRequested": {
			events: []*armadaevents.EventSequence_Event{f.JobCancelRequested},
			expected: []DbOperation{
				MarkJobsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobIds: map[JobSetKey][]string{
						{queue: f.Queue, jobSet: f.JobsetName}: {f.JobId},
					},
				},
			},
		},
		"JobSetCancelRequested": {
			events: []*armadaevents.EventSequence_Event{f.JobSetCancelRequested},
			expected: []DbOperation{
				MarkJobSetsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: f.Queue, jobSet: f.JobsetName}: {cancelQueued: true, cancelLeased: true},
					},
				},
			},
		},
		"JobSetCancelRequested - Queued only": {
			events: []*armadaevents.EventSequence_Event{f.JobSetCancelRequestedWithStateFilter(armadaevents.JobState_QUEUED)},
			expected: []DbOperation{
				MarkJobSetsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: f.Queue, jobSet: f.JobsetName}: {cancelQueued: true, cancelLeased: false},
					},
				},
			},
		},
		"JobSetCancelRequested - Pending only": {
			events: []*armadaevents.EventSequence_Event{f.JobSetCancelRequestedWithStateFilter(armadaevents.JobState_PENDING)},
			expected: []DbOperation{
				MarkJobSetsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: f.Queue, jobSet: f.JobsetName}: {cancelQueued: false, cancelLeased: true},
					},
				},
			},
		},
		"JobSetCancelRequested - Running only": {
			events: []*armadaevents.EventSequence_Event{f.JobSetCancelRequestedWithStateFilter(armadaevents.JobState_RUNNING)},
			expected: []DbOperation{
				MarkJobSetsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: f.Queue, jobSet: f.JobsetName}: {cancelQueued: false, cancelLeased: true},
					},
				},
			},
		},
		"JobCancelled": {
			events: []*armadaevents.EventSequence_Event{f.JobCancelled},
			expected: []DbOperation{
				MarkJobsCancelled{f.JobId: f.BaseTime},
			},
		},
		"JobRequeued": {
			events: []*armadaevents.EventSequence_Event{f.JobRequeued},
			expected: []DbOperation{
				UpdateJobQueuedState{f.JobId: &JobQueuedStateUpdate{
					Queued:             true,
					QueuedStateVersion: f.JobRequeued.GetJobRequeued().UpdateSequenceNumber,
				}},
				UpdateJobSchedulingInfo{f.JobId: &JobSchedulingInfoUpdate{
					JobSchedulingInfo:        protoutil.MustMarshall(f.JobRequeued.GetJobRequeued().SchedulingInfo),
					JobSchedulingInfoVersion: int32(f.JobRequeued.GetJobRequeued().SchedulingInfo.Version),
				}},
			},
		},
		"SubmitChecked": {
			events: []*armadaevents.EventSequence_Event{f.JobValidated},
			expected: []DbOperation{
				MarkJobsValidated{f.JobId: []string{"cpu"}},
			},
		},
		"job run stop requested": {
			events: []*armadaevents.EventSequence_Event{f.JobRunStopRequested},
			expected: []DbOperation{
				MarkRunsStopRequested{f.RunId: protoutil.MustMarshall(f.JobRunStopRequested.GetJobRunStopRequested())},
			},
		},
		"job run stopped": {
			events: []*armadaevents.EventSequence_Event{f.JobRunStopped},
			expected: []DbOperation{
				MarkRunsStopped{f.RunId: {JobId: f.JobId, Time: f.BaseTime}},
			},
		},
		"PositionMarker": {
			events: []*armadaevents.EventSequence_Event{f.PartitionMarker},
			expected: []DbOperation{
				&InsertPartitionMarker{markers: []*schedulerdb.Marker{
					{
						GroupID:     f.PartitionMarkerGroupIdUuid,
						PartitionID: f.PartitionMarkerPartitionId,
						Created:     f.BaseTime,
					},
				}},
			},
		},
		"multiple events": {
			events: []*armadaevents.EventSequence_Event{f.JobSetCancelRequested, f.Running, f.JobSucceeded},
			expected: []DbOperation{
				MarkJobSetsCancelRequested{
					cancelUser:   f.UserId,
					cancelReason: cancelReasonUserInitiated,
					jobSets:      map[JobSetKey]*JobSetCancelAction{{queue: f.Queue, jobSet: f.JobsetName}: {cancelQueued: true, cancelLeased: true}},
				},
				MarkRunsRunning{f.RunId: f.BaseTime},
				MarkJobsSucceeded{f.JobId: true},
			},
		},
		"multiple events - multiple timestamps": {
			events: multipleEventsMultipleTimeStamps(),
			expected: []DbOperation{
				MarkJobsCancelled{f.JobId: f.BaseTime},
				MarkRunsSucceeded{f.RunId: {JobId: f.JobId, Time: f.BaseTime}},
				MarkRunsRunning{f.RunId: f.BaseTime},
				MarkJobsCancelled{f.JobId: f.BaseTime.Add(time.Hour)},
				MarkRunsSucceeded{f.RunId: {JobId: f.JobId, Time: f.BaseTime.Add(time.Hour)}},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			converter := JobSetEventsInstructionConverter{m, compressor}
			es := f.NewEventSequence(tc.events...)
			results := converter.dbOperationsFromEventSequence(es)
			assertOperationsEqual(t, tc.expected, results)
		})
	}
}

func TestConvertControlPlaneEvent(t *testing.T) {
	tests := map[string]struct {
		event    *controlplaneevents.Event
		expected []DbOperation
	}{
		"upsert cordon executor event": {
			event: f.UpsertExecutorSettingsCordon,
			expected: []DbOperation{UpsertExecutorSettings{
				f.ExecutorId: &ExecutorSettingsUpsert{
					ExecutorID:   f.ExecutorId,
					Cordoned:     true,
					CordonReason: f.ExecutorCordonReason,
				},
			}},
		},
		"upsert uncordon executor event": {
			event: f.UpsertExecutorSettingsUncordon,
			expected: []DbOperation{UpsertExecutorSettings{
				f.ExecutorId: &ExecutorSettingsUpsert{
					ExecutorID:   f.ExecutorId,
					Cordoned:     false,
					CordonReason: "",
				},
			}},
		},
		"delete executor settings": {
			event: f.DeleteExecutorSettings,
			expected: []DbOperation{DeleteExecutorSettings{
				f.ExecutorId: &ExecutorSettingsDelete{
					ExecutorID: f.ExecutorId,
				},
			}},
		},
		"delete executor": {
			event: f.DeleteExecutor,
			expected: []DbOperation{DeleteExecutor{
				f.ExecutorId: &ExecutorDelete{
					ExecutorID: f.ExecutorId,
					Requestor:  f.UserId,
				},
			}},
		},
		"preempt on executor": {
			event: f.PreemptOnExecutor,
			expected: []DbOperation{PreemptExecutor{
				f.ExecutorId: &PreemptOnExecutor{
					Name:            f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           nil,
					Requestor:       f.UserId,
				},
			}},
		},
		"preempt on executor with pools": {
			event: f.PreemptOnExecutorWithPools,
			expected: []DbOperation{PreemptExecutor{
				f.ExecutorId: &PreemptOnExecutor{
					Name:            f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           []string{f.Pool},
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel on executor": {
			event: f.CancelOnExecutor,
			expected: []DbOperation{CancelExecutor{
				f.ExecutorId: &CancelOnExecutor{
					Name:            f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           nil,
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel on executor with pools": {
			event: f.CancelOnExecutorWithPools,
			expected: []DbOperation{CancelExecutor{
				f.ExecutorId: &CancelOnExecutor{
					Name:            f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           []string{f.Pool},
					Requestor:       f.UserId,
				},
			}},
		},
		"preempt on node": {
			event: f.PreemptOnNode,
			expected: []DbOperation{PreemptNode{
				NodeOnExecutor{
					Executor: f.ExecutorId,
					Node:     f.NodeName,
				}: &PreemptOnNode{
					Name:            f.NodeName,
					Executor:        f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel on node": {
			event: f.CancelOnNode,
			expected: []DbOperation{CancelNode{
				NodeOnExecutor{
					Executor: f.ExecutorId,
					Node:     f.NodeName,
				}: &CancelOnNode{
					Name:            f.NodeName,
					Executor:        f.ExecutorId,
					Queues:          []string{f.Queue},
					PriorityClasses: []string{f.PriorityClassName},
					Requestor:       f.UserId,
				},
			}},
		},
		"preempt on queue": {
			event: f.PreemptOnQueue,
			expected: []DbOperation{PreemptQueue{
				f.Queue: &PreemptOnQueue{
					Name:            f.Queue,
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           nil,
					Requestor:       f.UserId,
				},
			}},
		},
		"preempt on queue with pools": {
			event: f.PreemptOnQueueWithPools,
			expected: []DbOperation{PreemptQueue{
				f.Queue: &PreemptOnQueue{
					Name:            f.Queue,
					PriorityClasses: []string{f.PriorityClassName},
					Pools:           []string{f.Pool},
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel queued on queue": {
			event: f.CancelQueuedOnQueue,
			expected: []DbOperation{CancelQueue{
				f.Queue: &CancelOnQueue{
					Name:            f.Queue,
					PriorityClasses: []string{f.PriorityClassName},
					JobStates:       []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_QUEUED},
					Pools:           nil,
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel queued on queue with pools": {
			event: f.CancelQueuedOnQueueWithPools,
			expected: []DbOperation{CancelQueue{
				f.Queue: &CancelOnQueue{
					Name:            f.Queue,
					PriorityClasses: []string{f.PriorityClassName},
					JobStates:       []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_QUEUED},
					Pools:           []string{f.Pool},
					Requestor:       f.UserId,
				},
			}},
		},
		"cancel running on queue": {
			event: f.CancelRunningOnQueue,
			expected: []DbOperation{CancelQueue{
				f.Queue: &CancelOnQueue{
					Name:            f.Queue,
					PriorityClasses: []string{f.PriorityClassName},
					JobStates:       []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_RUNNING},
					Pools:           nil,
					Requestor:       f.UserId,
				},
			}},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			converter := ControlPlaneEventsInstructionConverter{m}
			results := converter.dbOperationFromControlPlaneEvent(tc.event)
			assertOperationsEqual(t, tc.expected, results)
		})
	}
}

func assertOperationsEqual(t *testing.T, expectedOps []DbOperation, actualOps []DbOperation) {
	t.Helper()
	require.Equal(t, len(expectedOps), len(actualOps), "operations arrays are not the same length")
	for i := 0; i < len(expectedOps); i++ {
		expectedOp := expectedOps[i]
		actualOp := actualOps[i]
		assert.IsType(t, expectedOp, actualOp, fmt.Sprintf("operations at index [%d] are not of equal types", i))
		switch expectedOp.(type) {
		case InsertJobs:
			actualSubmits := actualOp.(InsertJobs)
			for k, expectedSubmit := range expectedOp.(InsertJobs) {
				actualSubmit, ok := actualSubmits[k]
				assert.True(t, ok)
				assertSubmitMessagesEqual(t, expectedSubmit.Metadata.SubmitMessage, actualSubmit.Metadata.SubmitMessage)
				assertSchedulingInfoEqual(t, expectedSubmit.Job.SchedulingInfo, actualSubmit.Job.SchedulingInfo)
				// nil out the byte arrays
				actualSubmit.Job.SchedulingInfo = nil
				actualSubmit.Metadata.SubmitMessage = nil
				expectedSubmit.Job.SchedulingInfo = nil
				expectedSubmit.Metadata.SubmitMessage = nil
				assert.Equal(t, expectedSubmit, actualSubmit)
			}
		case InsertJobRunErrors:
			actualErrors := actualOp.(InsertJobRunErrors)
			for k, expectedError := range expectedOp.(InsertJobRunErrors) {
				actualError, ok := actualErrors[k]
				assert.True(t, ok)
				assertErrorMessagesEqual(t, expectedError.Error, actualError.Error)
				// nil out the byte arrays
				actualError.Error = nil
				expectedError.Error = nil
				assert.Equal(t, expectedError, actualError)
			}
		default:
			assert.Equal(t, expectedOp, actualOp)
		}
	}
}

func assertSchedulingInfoEqual(t *testing.T, expectedBytes []byte, actualBytes []byte) {
	actualSchedInfo, err := protoutil.Unmarshall(actualBytes, &schedulerobjects.JobSchedulingInfo{})
	assert.NoError(t, err)
	expectedSchedInfo, err := protoutil.Unmarshall(expectedBytes, &schedulerobjects.JobSchedulingInfo{})
	assert.NoError(t, err)
	assert.Equal(t, expectedSchedInfo, actualSchedInfo)
}

func assertSubmitMessagesEqual(t *testing.T, expectedBytes []byte, actualBytes []byte) {
	actualSubmitMessage, err := protoutil.DecompressAndUnmarshall(actualBytes, &armadaevents.SubmitJob{}, decompressor)
	assert.NoError(t, err)
	expectedSubmitMessage, err := protoutil.DecompressAndUnmarshall(expectedBytes, &armadaevents.SubmitJob{}, decompressor)
	assert.NoError(t, err)
	assert.Equal(t, expectedSubmitMessage, actualSubmitMessage)
}

func assertErrorMessagesEqual(t *testing.T, expectedBytes []byte, actualBytes []byte) {
	actualError, err := protoutil.DecompressAndUnmarshall(actualBytes, &armadaevents.Error{}, decompressor)
	assert.NoError(t, err)
	expectedError, err := protoutil.DecompressAndUnmarshall(expectedBytes, &armadaevents.Error{}, decompressor)
	assert.NoError(t, err)
	assert.Equal(t, expectedError, actualError)
}

func getExpectedSubmitMessageSchedulingInfo(t *testing.T) *schedulerobjects.JobSchedulingInfo {
	expectedSubmitSchedulingInfo := &schedulerobjects.JobSchedulingInfo{
		Lifetime:          0,
		AtMostOnce:        true,
		Preemptible:       true,
		ConcurrencySafe:   true,
		Version:           0,
		PriorityClassName: "test-priority",
		Priority:          3,
		SubmitTime:        protoutil.ToTimestamp(f.BaseTime),
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{
						NodeSelector: f.NodeSelector,
						Tolerations: armadaslices.Map(f.Tolerations, func(t v1.Toleration) *v1.Toleration {
							return &t
						}),
						PreemptionPolicy: "PreemptLowerPriority",
						ResourceRequirements: &v1.ResourceRequirements{
							Limits: map[v1.ResourceName]resource.Quantity{
								"memory": resource.MustParse("64Mi"),
								"cpu":    resource.MustParse("150m"),
							},
							Requests: map[v1.ResourceName]resource.Quantity{
								"memory": resource.MustParse("64Mi"),
								"cpu":    resource.MustParse("150m"),
							},
						},
						Annotations: map[string]string{
							// Only certain annotations permitted, determined by configuration.IsSchedulingAnnotation()
							constants.FailFastAnnotation: "true",
							constants.JobPriceBand:       "A",
						},
					},
				},
			},
		},
	}
	return expectedSubmitSchedulingInfo
}

func multipleEventsMultipleTimeStamps() []*armadaevents.EventSequence_Event {
	events := []*armadaevents.EventSequence_Event{f.JobCancelled, f.JobRunSucceeded, f.Running}
	created := protoutil.ToTimestamp(f.BaseTime.Add(time.Hour))
	anotherCancelled, _ := f.DeepCopy(f.JobCancelled)
	anotherSucceeded, _ := f.DeepCopy(f.JobRunSucceeded)
	anotherCancelled.Created = created
	anotherSucceeded.Created = created
	return append(events, anotherCancelled, anotherSucceeded)
}

func TestBuildPreemptionReason(t *testing.T) {
	tests := map[string]struct {
		user     string
		reason   string
		expected string
	}{
		"user and reason": {user: "test-user", reason: "low priority", expected: "Preempted by test-user - low priority"},
		"user only":       {user: "test-user", reason: "", expected: "Preempted by test-user"},
		"reason only":     {user: "", reason: "low priority", expected: "low priority"},
		"neither":         {user: "", reason: "", expected: ""},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, buildPreemptionReason(tc.reason, tc.user))
		})
	}
}

// TestCancelJobCancelUserPropagation verifies that CancelJob events propagate cancel_user to DB operations
func TestCancelJobRequestorPropagation(t *testing.T) {
	converter := JobSetEventsInstructionConverter{m, compressor}
	es := f.NewEventSequence(f.JobCancelRequested)
	results := converter.dbOperationsFromEventSequence(es)

	require.Equal(t, 1, len(results))
	op, ok := results[0].(MarkJobsCancelRequested)
	require.True(t, ok, "expected MarkJobsCancelRequested operation")
	assert.Equal(t, f.UserId, op.cancelUser, "cancelUser should be set from event")
}

// TestCancelJobSetCancelUserPropagation verifies that CancelJobSet events propagate cancel_user to DB operations
func TestCancelJobSetRequestorPropagation(t *testing.T) {
	converter := JobSetEventsInstructionConverter{m, compressor}
	es := f.NewEventSequence(f.JobSetCancelRequested)
	results := converter.dbOperationsFromEventSequence(es)

	require.Equal(t, 1, len(results))
	op, ok := results[0].(MarkJobSetsCancelRequested)
	require.True(t, ok, "expected MarkJobSetsCancelRequested operation")
	assert.Equal(t, f.UserId, op.cancelUser, "cancelUser should be set from event")
}

// TestReprioritiseJobRequestorCapture verifies that ReprioritiseJob events capture reprioritiseUser
func TestReprioritiseJobRequestorCapture(t *testing.T) {
	converter := JobSetEventsInstructionConverter{m, compressor}
	es := f.NewEventSequence(f.JobReprioritiseRequested)
	results := converter.dbOperationsFromEventSequence(es)

	require.Equal(t, 1, len(results))
	op, ok := results[0].(*UpdateJobPriorities)
	require.True(t, ok, "expected UpdateJobPriorities operation")
	assert.Equal(t, f.UserId, op.Requestor, "UpdateJobPriorities should capture Requestor from event")
}

// TestReprioritiseJobSetRequestorCapture verifies that ReprioritiseJobSet events capture reprioritiseUser
func TestReprioritiseJobSetRequestorCapture(t *testing.T) {
	converter := JobSetEventsInstructionConverter{m, compressor}
	es := f.NewEventSequence(f.JobSetReprioritiseRequested)
	results := converter.dbOperationsFromEventSequence(es)

	require.Equal(t, 1, len(results))
	op, ok := results[0].(UpdateJobSetPriorities)
	require.True(t, ok, "expected UpdateJobSetPriorities operation")
	assert.Equal(t, f.UserId, op.Requestor, "UpdateJobSetPriorities should capture Requestor from event/meta")
}

// TestCancelOnNodeRequestorCapture verifies that CancelOnNode control-plane events capture cancelUser
func TestCancelOnNodeRequestorCapture(t *testing.T) {
	converter := ControlPlaneEventsInstructionConverter{m}
	results := converter.dbOperationFromControlPlaneEvent(f.CancelOnNode)

	require.Equal(t, 1, len(results))
	cancelOp, ok := results[0].(CancelNode)
	require.True(t, ok, "expected CancelNode operation")
	var actualCancel *CancelOnNode
	for _, v := range cancelOp {
		actualCancel = v
		break
	}
	require.NotNil(t, actualCancel)
	assert.Equal(t, f.UserId, actualCancel.Requestor, "CancelOnNode should have Requestor field from event")
}

// TestCancelOnExecutorRequestorCapture verifies that CancelOnExecutor control-plane events capture cancelUser
func TestCancelOnExecutorRequestorCapture(t *testing.T) {
	converter := ControlPlaneEventsInstructionConverter{m}
	results := converter.dbOperationFromControlPlaneEvent(f.CancelOnExecutor)

	require.Equal(t, 1, len(results))
	cancelOp, ok := results[0].(CancelExecutor)
	require.True(t, ok, "expected CancelExecutor operation")
	var actualCancel *CancelOnExecutor
	for _, v := range cancelOp {
		actualCancel = v
		break
	}
	require.NotNil(t, actualCancel)
	assert.Equal(t, f.UserId, actualCancel.Requestor, "CancelOnExecutor should have Requestor field from event")
}

// TestCancelOnQueueRequestorCapture verifies that CancelOnQueue control-plane events capture cancelUser
func TestCancelOnQueueRequestorCapture(t *testing.T) {
	converter := ControlPlaneEventsInstructionConverter{m}
	results := converter.dbOperationFromControlPlaneEvent(f.CancelQueuedOnQueue)

	require.Equal(t, 1, len(results))
	cancelOp, ok := results[0].(CancelQueue)
	require.True(t, ok, "expected CancelQueue operation")
	var actualCancel *CancelOnQueue
	for _, v := range cancelOp {
		actualCancel = v
		break
	}
	require.NotNil(t, actualCancel)
	assert.Equal(t, f.UserId, actualCancel.Requestor, "CancelOnQueue should have Requestor field from event")
}
