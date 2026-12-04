package processors

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	util2 "github.com/armadaproject/armada/internal/common/util"

	"github.com/armadaproject/armada/internal/executor/configuration"
	fakecontext "github.com/armadaproject/armada/internal/executor/context/fake"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/job"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/reporter/mocks"
	"github.com/armadaproject/armada/internal/executor/util"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

func TestRun_RemoveRunProcessor(t *testing.T) {
	pod := createPod()

	terminalPod := pod.DeepCopy()
	terminalPod.Status.Phase = v1.PodFailed

	terminalPodWithStatusReported := pod.DeepCopy()
	terminalPodWithStatusReported.Annotations[string(v1.PodFailed)] = "value"
	terminalPodWithStatusReported.Status.Phase = v1.PodFailed

	terminatingPod := pod.DeepCopy()
	terminatingPod.DeletionTimestamp = &metav1.Time{Time: time.Now()}

	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)

	activeJobRun := &job.RunState{
		Meta:  runMeta,
		Phase: job.Active,
	}

	cancelledJobRun := &job.RunState{
		Meta:            runMeta,
		Phase:           job.Active,
		CancelRequested: true,
	}

	tests := map[string]struct {
		initialPod         *v1.Pod
		initialRunState    *job.RunState
		expectPodDeleted   bool
		expectedRunDeleted bool
		expectStopRecorded bool
		expectRunForgotten bool
	}{
		"Delete pod if run cancelled": {
			initialPod:         pod,
			initialRunState:    cancelledJobRun,
			expectPodDeleted:   true,
			expectStopRecorded: true,
		},
		"Deletes pod but records no stop if pod already ended": {
			initialPod:       terminalPod,
			initialRunState:  cancelledJobRun,
			expectPodDeleted: true,
		},
		"Deletes pod but records no stop if pod is already terminating": {
			initialPod:       terminatingPod,
			initialRunState:  cancelledJobRun,
			expectPodDeleted: true,
		},
		"Deletes run and forgets its stop record if run cancelled and no pod exists": {
			initialPod:         nil,
			initialRunState:    cancelledJobRun,
			expectedRunDeleted: true,
			expectRunForgotten: true,
		},
		"Deletes run but leaves pod if pod is terminal and reported": {
			initialPod:         terminalPodWithStatusReported,
			initialRunState:    cancelledJobRun,
			expectedRunDeleted: true,
		},
		"Does nothing if run is not cancelled": {
			initialPod:      terminalPod,
			initialRunState: activeJobRun,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			runProcessor, executorContext, jobRunState, _, recorder := setupRemoveRunProcessorTest(t, tc.initialPod, tc.initialRunState)
			runProcessor.Run()

			if tc.expectPodDeleted {
				assert.Len(t, executorContext.Pods, 0)
			}

			if tc.expectedRunDeleted {
				assert.Equal(t, len(jobRunState.GetAll()), 0)
			} else {
				assert.Equal(t, len(jobRunState.GetAll()), 1)
			}

			_, forgotten := recorder.forgottenRunIds[tc.initialRunState.Meta.RunId]
			assert.Equal(t, tc.expectRunForgotten, forgotten)

			podPresent, recorded := recorder.podPresentAtRecord[tc.initialRunState.Meta.RunId]
			assert.Equal(t, tc.expectStopRecorded, recorded)
			if tc.expectStopRecorded {
				assert.True(t, podPresent, "the record must come before the delete call")
			}
		})
	}
}

func TestRun_RemoveRunProcessor_ReportsDebugWhenMainContainerNeverStarted(t *testing.T) {
	pod := createPod() // No container statuses - main container never started
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}

	runProcessor, executorContext, _, eventReporter, _ := setupRemoveRunProcessorTest(t, pod, cancelledJobRun)
	executorContext.Events[util.ExtractJobId(pod)] = []*v1.Event{{Message: "0/8 nodes are available", Type: "Warning"}}

	runProcessor.Run()

	assert.Len(t, executorContext.Pods, 0, "pod should still be deleted")
	require.Len(t, eventReporter.ReceivedEvents, 1)
	require.Len(t, eventReporter.ReceivedEvents[0].Event.Events, 1)
	debugInfo, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunTerminatedDebugInfo)
	require.True(t, ok, "expected a JobRunTerminatedDebugInfo event")
	assert.Contains(t, debugInfo.JobRunTerminatedDebugInfo.DebugMessage, "0/8 nodes are available")
}

func TestRun_RemoveRunProcessor_NoDebugWhenNoPodEvents(t *testing.T) {
	pod := createPod() // Main container never started, but no k8s events recorded
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}

	runProcessor, executorContext, _, eventReporter, _ := setupRemoveRunProcessorTest(t, pod, cancelledJobRun)
	// No events seeded for this pod

	runProcessor.Run()

	assert.Len(t, executorContext.Pods, 0, "pod should still be deleted")
	assert.Len(t, eventReporter.ReceivedEvents, 0, "no debug event should be emitted when there are no pod events")
}

func TestRun_RemoveRunProcessor_NoDebugWhenMainContainerStarted(t *testing.T) {
	pod := createPod()
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 0}}},
	}
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}

	runProcessor, executorContext, _, eventReporter, _ := setupRemoveRunProcessorTest(t, pod, cancelledJobRun)
	executorContext.Events[util.ExtractJobId(pod)] = []*v1.Event{{Message: "0/8 nodes are available", Type: "Warning"}}

	runProcessor.Run()

	assert.Len(t, executorContext.Pods, 0)
	assert.Len(t, eventReporter.ReceivedEvents, 0, "no debug event should be emitted when the main container started")
}

// A cancelled pod that is still terminating stays in the cancel-requested set, and Run is called
// every stateProcessorInterval, so without a guard the debug event is emitted on every tick.
func TestRun_RemoveRunProcessor_ReportsDebugOncePerRun(t *testing.T) {
	pod := createPod()
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}

	runProcessor, executorContext, _, eventReporter, _ := setupRemoveRunProcessorTest(t, pod, cancelledJobRun)
	executorContext.Events[util.ExtractJobId(pod)] = []*v1.Event{{Message: "0/8 nodes are available", Type: "Warning"}}

	runProcessor.Run()
	// The pod is still terminating, so it is seen again on the next tick.
	_, err = executorContext.SubmitPod(pod, "test", []string{})
	require.NoError(t, err)
	runProcessor.Run()

	assert.Len(t, eventReporter.ReceivedEvents, 1, "a terminating cancelled pod must not report a debug event every tick")
}

func TestRun_RemoveRunProcessor_NoDebugWhenAnotherTriggerClaimedTheRun(t *testing.T) {
	pod := createPod()
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}
	runProcessor, executorContext, _, eventReporter, recorder := setupRemoveRunProcessorTest(t, pod, cancelledJobRun)
	executorContext.Events[util.ExtractJobId(pod)] = []*v1.Event{{Message: "0/8 nodes are available", Type: "Warning"}}
	recorder.ClaimTerminationDebug(runMeta.RunId)

	runProcessor.Run()

	assert.Empty(t, eventReporter.ReceivedEvents)
}

func TestRun_RemoveRunProcessor_NoDebugWhenDisabled(t *testing.T) {
	pod := createPod()
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	cancelledJobRun := &job.RunState{Meta: runMeta, Phase: job.Active, CancelRequested: true}

	executorContext := fakecontext.NewSyncFakeClusterContext()
	_, err = executorContext.SubmitPod(pod, "test", []string{})
	require.NoError(t, err)
	executorContext.Events[util.ExtractJobId(pod)] = []*v1.Event{{Message: "0/8 nodes are available", Type: "Warning"}}
	eventReporter := mocks.NewFakeEventReporter()
	runProcessor := NewRemoveRunProcessor(
		executorContext,
		job.NewJobRunStateStoreWithInitialState([]*job.RunState{cancelledJobRun}),
		eventReporter,
		reporter.NewDebugMessageRenderer(executorContext, disabledDebugConfig()),
		newFakeStopRecorder(executorContext),
	)

	runProcessor.Run()

	assert.Len(t, executorContext.Pods, 0, "pod should still be deleted")
	assert.Len(t, eventReporter.ReceivedEvents, 0)
}

func setupRemoveRunProcessorTest(
	t *testing.T,
	existingPod *v1.Pod,
	existingJobRuns *job.RunState,
) (*RemoveRunProcessor, *fakecontext.SyncFakeClusterContext, *job.JobRunStateStore, *mocks.FakeEventReporter, *fakeStopRecorder) {
	executorContext := fakecontext.NewSyncFakeClusterContext()
	jobRunState := job.NewJobRunStateStoreWithInitialState([]*job.RunState{existingJobRuns})
	if existingPod != nil {
		_, err := executorContext.SubmitPod(existingPod, "test", []string{})
		assert.NoError(t, err)
	}

	eventReporter := mocks.NewFakeEventReporter()
	recorder := newFakeStopRecorder(executorContext)
	removeRunProcessor := NewRemoveRunProcessor(executorContext, jobRunState, eventReporter, reporter.NewDebugMessageRenderer(executorContext, testDebugConfig()), recorder)
	return removeRunProcessor, executorContext, jobRunState, eventReporter, recorder
}

// fakeStopRecorder records whether the pod of a run was still in the cluster when the processor
// recorded the run, so a test can check that the record comes before the delete call.
type fakeStopRecorder struct {
	clusterContext     *fakecontext.SyncFakeClusterContext
	podPresentAtRecord map[string]bool
	claimedRunIds      map[string]struct{}
	forgottenRunIds    map[string]struct{}
}

func newFakeStopRecorder(clusterContext *fakecontext.SyncFakeClusterContext) *fakeStopRecorder {
	return &fakeStopRecorder{
		clusterContext:     clusterContext,
		podPresentAtRecord: map[string]bool{},
		claimedRunIds:      map[string]struct{}{},
		forgottenRunIds:    map[string]struct{}{},
	}
}

func (r *fakeStopRecorder) RecordStopRequested(pod *v1.Pod) {
	_, present := r.clusterContext.Pods[util.ExtractJobId(pod)]
	r.podPresentAtRecord[util.ExtractJobRunId(pod)] = present
}

func (r *fakeStopRecorder) ClaimTerminationDebug(runId string) bool {
	if _, claimed := r.claimedRunIds[runId]; claimed {
		return false
	}
	r.claimedRunIds[runId] = struct{}{}
	return true
}

func (r *fakeStopRecorder) ForgetRun(runId string) {
	r.forgottenRunIds[runId] = struct{}{}
}

func (r *fakeStopRecorder) HasTerminationDebugClaim(runId string) bool {
	_, claimed := r.claimedRunIds[runId]
	return claimed
}

func testDebugConfig() configuration.DebugEventsConfig {
	return configuration.DebugEventsConfig{
		Enabled: true,
		Pod:     configuration.PodDebugConfig{MaxEvents: 10},
		Node:    configuration.NodeDebugConfig{MaxEvents: 10},
	}
}

func disabledDebugConfig() configuration.DebugEventsConfig {
	return configuration.DebugEventsConfig{Enabled: false}
}

func createPod() *v1.Pod {
	jobId := util2.NewULID()
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			UID:       types.UID(util2.NewULID()),
			Name:      fmt.Sprintf("armada-%s-0", jobId),
			Namespace: util2.NewULID(),
			Labels: map[string]string{
				domain.JobId:    jobId,
				domain.JobRunId: uuid.New().String(),
				domain.Queue:    util2.NewULID(),
			},
			Annotations: map[string]string{
				domain.JobSetId: fmt.Sprintf("job-set-%s", util2.NewULID()),
			},
		},
	}
}

// submitDuringPodRead is a cluster context that ends the submission of a run while the processor
// reads the pods. The returned pod list is the one from before the submission.
type submitDuringPodRead struct {
	*fakecontext.SyncFakeClusterContext
	submit func()
}

func (c *submitDuringPodRead) GetBatchPods() ([]*v1.Pod, error) {
	pods, err := c.SyncFakeClusterContext.GetBatchPods()
	if c.submit != nil {
		c.submit()
		c.submit = nil
	}
	return pods, err
}

// TestRun_RemoveRunProcessor_KeepsACancelledRunWhoseSubmissionEndsDuringThePodRead provokes the race
// in which a submission ends between the read of the runs and the read of the pods.
func TestRun_RemoveRunProcessor_KeepsACancelledRunWhoseSubmissionEndsDuringThePodRead(t *testing.T) {
	pod := createPod()
	runMeta, err := job.ExtractJobRunMeta(pod)
	require.NoError(t, err)
	jobRunState := job.NewJobRunStateStoreWithInitialState([]*job.RunState{{Meta: runMeta, Phase: job.Submitting, CancelRequested: true}})
	clusterContext := &submitDuringPodRead{SyncFakeClusterContext: fakecontext.NewSyncFakeClusterContext()}
	clusterContext.submit = func() {
		_, err := clusterContext.SubmitPod(pod, "test", []string{})
		require.NoError(t, err)
		jobRunState.ReportSuccessfulSubmission(runMeta.RunId)
	}
	processor := NewRemoveRunProcessor(clusterContext, jobRunState, mocks.NewFakeEventReporter(), reporter.NewDebugMessageRenderer(clusterContext, testDebugConfig()), newFakeStopRecorder(clusterContext.SyncFakeClusterContext))

	processor.Run()

	require.NotNil(t, jobRunState.Get(runMeta.RunId), "the run keeps its cancellation, so the next pass deletes the new pod")
	assert.Equal(t, job.SuccessfulSubmission, jobRunState.Get(runMeta.RunId).Phase)
}
