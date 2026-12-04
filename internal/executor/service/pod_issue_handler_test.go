package service

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	realclock "k8s.io/utils/clock"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/errormatch"
	commonutil "github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/executor/categorizer"
	"github.com/armadaproject/armada/internal/executor/configuration"
	podchecksConfig "github.com/armadaproject/armada/internal/executor/configuration/podchecks"
	"github.com/armadaproject/armada/internal/executor/context"
	fakecontext "github.com/armadaproject/armada/internal/executor/context/fake"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/job"
	"github.com/armadaproject/armada/internal/executor/podchecks"
	"github.com/armadaproject/armada/internal/executor/podchecks/failedpodchecks"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/reporter/mocks"
	"github.com/armadaproject/armada/internal/executor/util"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const retryableFailedPodStatusMessage = "retryable"

func TestPodIssueService_DoesNothingIfNoPodsAreFound(t *testing.T) {
	podIssueService, _, _, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 0)
}

func TestPodIssueService_DoesNothingIfNoStuckPodsAreFound(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	runningPod := makeRunningPod()
	addPod(t, fakeClusterContext, runningPod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	remainingActivePods := getActivePods(t, fakeClusterContext)
	assert.Len(t, remainingActivePods, 1)
}

func TestPodIssueService_DoesNothingToTerminalPods(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	unretryableFailedStuckPod := makeUnretryableStuckPod()
	unretryableFailedStuckPod.Status.Phase = v1.PodFailed
	addPod(t, fakeClusterContext, unretryableFailedStuckPod)
	addPodEvents(fakeClusterContext, unretryableFailedStuckPod, []*v1.Event{{Message: "Image pull has failed", Type: "Warning"}})

	unretryableSuccessfulStuckPod := makeUnretryableStuckPod()
	unretryableSuccessfulStuckPod.Status.Phase = v1.PodSucceeded
	addPod(t, fakeClusterContext, unretryableSuccessfulStuckPod)
	addPodEvents(fakeClusterContext, unretryableSuccessfulStuckPod, []*v1.Event{{Message: "Image pull has failed", Type: "Warning"}})

	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.Len(t, podIssueService.knownPodIssues, 0)
	remainingActivePods := getActivePods(t, fakeClusterContext)
	assert.Len(t, remainingActivePods, 2)
}

func TestPodIssueService_DeletesPodAndReportsFailed_IfStuckAndUnretryable(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	unretryableStuckPod := makeUnretryableStuckPod()
	addPod(t, fakeClusterContext, unretryableStuckPod)
	addPodEvents(fakeClusterContext, unretryableStuckPod, []*v1.Event{{Message: "Image pull has failed", Type: "Warning"}})

	podIssueService.HandlePodIssues()

	remainingActivePods := getActivePods(t, fakeClusterContext)
	assert.Equal(t, []*v1.Pod{}, remainingActivePods)

	assert.Len(t, eventsReporter.ReceivedEvents, 1)
	assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	assert.True(t, ok)
	assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
	assert.Contains(t, failedEvent.JobRunErrors.Errors[0].GetPodError().Message, "unrecoverable problem")
	assert.Contains(t, failedEvent.JobRunErrors.Errors[0].GetPodError().DebugMessage, "Image pull has failed")
	assert.NotEqual(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
}

func TestPodIssueService_StructuralIssueIsInternal_RegardlessOfClassifier(t *testing.T) {
	classifier, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name: "oom-failure",
				Rules: []categorizer.CategoryRule{
					{OnConditions: []string{"OOMKilled"}, Subcategory: "kernel-oom"},
				},
			},
		},
	})
	require.NoError(t, err)

	podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)

	pod := makeTerminatingPod()
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}}},
	}
	addPod(t, fakeClusterContext, pod)

	podIssueService.HandlePodIssues()

	require.Len(t, eventReporter.ReceivedEvents, 1)
	failedEvent, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	assert.Equal(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
	assert.Equal(t, errormatch.SubcategoryStuckTerminating, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
}

func TestPodIssueService_OnPodErrorClassifies(t *testing.T) {
	tests := map[string]struct {
		category              string
		subcategory           string
		pattern               string
		hint                  string
		pod                   func() *v1.Pod
		expectMessageContains string
	}{
		"platform mismatch from kubelet error with hint": {
			category:    "infrastructure",
			subcategory: "platform_mismatch",
			pattern:     "no match for platform in manifest",
			hint:        "Build for the cluster's CPU architecture (typically x64/arm64 mismatch)",
			pod: func() *v1.Pod {
				p := makeUnretryableStuckPod()
				p.Status.ContainerStatuses[0].State.Waiting.Message = `Failed to pull image "amd64/busybox:latest": no match for platform in manifest`
				return p
			},
			expectMessageContains: "no match for platform in manifest",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			classifier := podErrorClassifier(t, tc.category, tc.subcategory, tc.pattern, tc.hint)
			podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
			require.NoError(t, err)
			addPod(t, fakeClusterContext, tc.pod())

			podIssueService.HandlePodIssues()

			require.Len(t, eventReporter.ReceivedEvents, 1)
			failedEvent, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
			require.True(t, ok)

			assert.Equal(t, tc.category, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
			assert.Equal(t, tc.subcategory, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
			message := failedEvent.JobRunErrors.Errors[0].GetPodError().Message
			assert.Contains(t, message, tc.expectMessageContains)
			if tc.hint != "" {
				rawIdx := strings.Index(message, tc.expectMessageContains)
				hintIdx := strings.Index(message, tc.hint)
				require.GreaterOrEqual(t, rawIdx, 0, "raw error must appear in message")
				require.GreaterOrEqual(t, hintIdx, 0, "hint must appear in message")
				assert.Greater(t, hintIdx, rawIdx, "hint must come after raw error, not before; defends against prepend regression")
			}
		})
	}
}

// A pod the executor is deleting itself must not be failed - but it is overdue past its deletion
// deadline, so the diagnostic debug event is reported.
func TestPodIssueService_OnlyDeletesPodAndReportsDebug_IfStuckTerminatingButDeletedByExecutor(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	terminatingPod := makeTerminatingPod()
	terminatingPod.Annotations[domain.MarkedForDeletion] = time.Now().String()
	addPod(t, fakeClusterContext, terminatingPod)

	podIssueService.HandlePodIssues()

	remainingActivePods := getActivePods(t, fakeClusterContext)
	assert.Equal(t, []*v1.Pod{}, remainingActivePods)

	require.Len(t, eventsReporter.ReceivedEvents, 1)
	require.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	debugInfo, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunTerminatedDebugInfo)
	require.True(t, ok, "expected a JobRunTerminatedDebugInfo event, not a failure")

	payload := &reporter.PodDebugInfo{}
	require.NoError(t, json.Unmarshal([]byte(debugInfo.JobRunTerminatedDebugInfo.DebugMessage), payload))
	assert.Equal(t, reporter.TriggerStuckTerminating, payload.Trigger)
	assert.NotEmpty(t, payload.Pod.DeletionTimestamp)
}

func TestPodIssueService_ReportsTerminationDebugOncePerRun(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	terminatingPod := makeTerminatingPod()
	terminatingPod.Annotations[domain.MarkedForDeletion] = time.Now().String()
	addPod(t, fakeClusterContext, terminatingPod)

	// The pod will not go away, so it is re-detected on every pod issue handling interval.
	podIssueService.HandlePodIssues()
	addPod(t, fakeClusterContext, terminatingPod)
	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 1, "a stuck pod must not report a debug event every tick")
}

func TestPodIssueService_ReportsNoTerminationDebug_WhenNotPastKillTimeout(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	// The pod is detected as stuck (past stuckTerminatingPodExpiry) but Armada has not yet
	// escalated to a force delete, so there is nothing to report on yet.
	podIssueService.podKillTimeout = 2 * time.Hour
	terminatingPod := makeTerminatingPod()
	terminatingPod.Annotations[domain.MarkedForDeletion] = time.Now().String()
	addPod(t, fakeClusterContext, terminatingPod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 0)
}

// With capture disabled the renderer returns nothing, so the event that exists only to carry the
// payload is not emitted at all.
func TestPodIssueService_ReportsNoTerminationDebug_WhenDisabled(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	podIssueService.debugRenderer = reporter.NewDebugMessageRenderer(fakeClusterContext, configuration.DebugEventsConfig{Enabled: false})
	terminatingPod := makeTerminatingPod()
	terminatingPod.Annotations[domain.MarkedForDeletion] = time.Now().String()
	addPod(t, fakeClusterContext, terminatingPod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventsReporter.ReceivedEvents, 0)
}

func TestPodIssueService_DeletesPodAndReportsFailed_IfStuckTerminating(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	terminatingPod := makeTerminatingPod()
	addPod(t, fakeClusterContext, terminatingPod)

	podIssueService.HandlePodIssues()

	remainingActivePods := getActivePods(t, fakeClusterContext)
	assert.Equal(t, []*v1.Pod{}, remainingActivePods)

	assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	assert.True(t, ok)
	assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
	assert.Contains(t, failedEvent.JobRunErrors.Errors[0].GetPodError().Message, "terminating")
}

func TestPodIssueService_HasIssue(t *testing.T) {
	podIssueService, _, _, _, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)

	issue := &runIssue{
		JobId: "abc",
		RunId: "def",
	}

	added, err := podIssueService.registerIssue(issue)
	assert.True(t, added)
	assert.NoError(t, err)

	// Empty input
	result := podIssueService.HasIssue("")
	assert.False(t, result)

	// unknown id
	result = podIssueService.HasIssue("unknown")
	assert.False(t, result)

	// known id
	result = podIssueService.HasIssue(issue.RunId)
	assert.True(t, result)

	// after issue resolve
	podIssueService.markIssuesResolved(issue)
	result = podIssueService.HasIssue(issue.RunId)
	assert.False(t, result)
}

func TestPodIssueService_DetectAndRegisterFailedPodIssue(t *testing.T) {
	failedPodWithRetryableIssue := makeTestPod(v1.PodStatus{Phase: v1.PodFailed})
	failedPodWithRetryableIssue.Status.Message = retryableFailedPodStatusMessage

	failedPodWithNonRetryableIssue := makeTestPod(v1.PodStatus{Phase: v1.PodFailed})
	failedPodWithNonRetryableIssue.Status.Message = "non-retryable"
	tests := map[string]struct {
		pod                      *v1.Pod
		issueAlreadyExists       bool
		shouldErrorGettingEvents bool
		expectIssueAdded         bool
		expectError              bool
	}{
		"FailedPodWithIssue": {
			pod:              failedPodWithRetryableIssue,
			expectIssueAdded: true,
			expectError:      false,
		},
		"FailedPodWithoutIssue": {
			pod:              failedPodWithNonRetryableIssue,
			expectIssueAdded: false,
			expectError:      false,
		},
		"FailedPodWithIssue_IssueAlreadyRegistered": {
			pod:                failedPodWithRetryableIssue,
			issueAlreadyExists: true,
			expectIssueAdded:   false,
			expectError:        false,
		},
		"FailedPodWithIssue_EventErrors": {
			pod:                      failedPodWithRetryableIssue,
			shouldErrorGettingEvents: true,
			expectIssueAdded:         false,
			expectError:              true,
		},
		"UnmanagedPod": {
			pod:              &v1.Pod{},
			expectIssueAdded: false,
			expectError:      false,
		},
		"RunningPod": {
			pod:              makeRunningPod(),
			expectIssueAdded: false,
			expectError:      false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, _, err := setupTestComponents([]*job.RunState{})
			require.NoError(t, err)
			if tc.issueAlreadyExists {
				added, err := podIssueService.registerIssue(&runIssue{
					JobId: util.ExtractJobId(tc.pod),
					RunId: util.ExtractJobRunId(tc.pod),
				})
				assert.True(t, added)
				assert.NoError(t, err)
			}
			if tc.shouldErrorGettingEvents {
				fakeClusterContext.GetPodEventsErr = fmt.Errorf("failed getting events")
			}

			issueAdded, err := podIssueService.DetectAndRegisterFailedPodIssue(tc.pod)

			assert.Equal(t, tc.expectIssueAdded, issueAdded)
			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

// The job state reporter registers failed pod issues from informer callbacks, so a registration can
// arrive while a pod issue handling pass is collecting the known issues.
func TestPodIssueService_RegistersFailedPodIssueDuringHandlingPass(t *testing.T) {
	existingRun := createRunState("job-1", uuid.New().String(), job.Active)
	podIssueService, runStateStore, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{existingRun})
	require.NoError(t, err)
	// Cancelling the run resolves its existing issue when handled, and stops detection re-registering it.
	runStateStore.RequestRunCancellation(existingRun.Meta.RunId)
	_, err = podIssueService.registerIssue(&runIssue{
		JobId: existingRun.Meta.JobId,
		RunId: existingRun.Meta.RunId,
		ReconciliationIssue: &reconciliationIssue{
			InitialDetectionTime: time.Now(),
			OriginalRunState:     existingRun.DeepCopy(),
		},
	})
	require.NoError(t, err)

	failedPod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Message: retryableFailedPodStatusMessage})
	addPod(t, fakeClusterContext, failedPod)

	start := make(chan struct{})
	registered := make(chan struct{})
	pausingStore := &pausingRunStateStore{RunStateStore: runStateStore, paused: make(chan struct{}), resume: start, hold: registered}
	podIssueService.jobRunState = pausingStore

	handled := make(chan struct{})
	go func() {
		defer close(handled)
		podIssueService.HandlePodIssues()
	}()
	// The pass has detected issues and is about to collect the known issues for handling.
	waitFor(t, pausingStore.paused, "handling pass to pause")

	var issueAdded bool
	var registerErr error
	go func() {
		defer close(registered)
		<-start
		issueAdded, registerErr = podIssueService.DetectAndRegisterIssuesForFailedPod(failedPod)
	}()
	// Releasing both together leaves the registration unordered with the pass collecting the known issues.
	close(start)
	waitFor(t, registered, "failed pod issue registration")
	waitFor(t, handled, "handling pass")

	require.NoError(t, registerErr)
	assert.True(t, issueAdded)
	assert.False(t, podIssueService.HasIssue(existingRun.Meta.RunId))
	assert.True(t, podIssueService.HasIssue(util.ExtractJobRunId(failedPod)))

	// The issue registered during the pass is handled as usual: the pod is deleted, then the lease returned.
	podIssueService.jobRunState = runStateStore
	podIssueService.HandlePodIssues()
	podIssueService.HandlePodIssues()
	assert.False(t, podIssueService.HasIssue(util.ExtractJobRunId(failedPod)))
	assert.Len(t, getActivePods(t, fakeClusterContext), 0)
	require.Len(t, eventsReporter.ReceivedEvents, 1)
	assert.Equal(t, util.ExtractJobRunId(failedPod), eventsReporter.ReceivedEvents[0].JobRunId)
	require.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	leaseReturned, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	require.Len(t, leaseReturned.JobRunErrors.Errors, 1)
	assert.NotNil(t, leaseReturned.JobRunErrors.Errors[0].GetPodLeaseReturned())
}

// pausingRunStateStore pauses a handling pass in GetAllWithFilter, which must stay the pass's last call before it
// collects the known issues: an issue mutex lock in between could order the registration before the collection.
// It also holds the pass's handling of a reconciliation issue until the hold channel is closed, because the
// handler's issue mutex use could otherwise order the collection before the registration. Either ordering hides
// the race from the race detector.
type pausingRunStateStore struct {
	job.RunStateStore
	paused chan struct{}
	resume <-chan struct{}
	hold   <-chan struct{}
}

func (s *pausingRunStateStore) GetAllWithFilter(fn func(state *job.RunState) bool) []*job.RunState {
	runs := s.RunStateStore.GetAllWithFilter(fn)
	close(s.paused)
	<-s.resume
	return runs
}

func (s *pausingRunStateStore) Get(runId string) *job.RunState {
	<-s.hold
	return s.RunStateStore.Get(runId)
}

func TestPodIssueService_DeletesPod_IfIssueRegisteredAfterPodsLoaded(t *testing.T) {
	podIssueService, runStateStore, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	failedPod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Message: retryableFailedPodStatusMessage})
	// The pod is submitted and fails after detection loaded the pods, but before the known issues are handled.
	podIssueService.jobRunState = &hookedRunStateStore{RunStateStore: runStateStore, afterGetAllWithFilter: func() {
		addPod(t, fakeClusterContext, failedPod)
		issueAdded, err := podIssueService.DetectAndRegisterIssuesForFailedPod(failedPod)
		require.NoError(t, err)
		require.True(t, issueAdded)
	}}

	podIssueService.HandlePodIssues()

	// The pod still exists, so it must be deleted before the lease is returned.
	assert.Len(t, getActivePods(t, fakeClusterContext), 0)
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.True(t, podIssueService.HasIssue(util.ExtractJobRunId(failedPod)))
}

func TestPodIssueService_DoesNotHandleIssues_IfPodsFailToLoad(t *testing.T) {
	activeRun := createRunState("job-1", uuid.New().String(), job.Active)
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{activeRun})
	require.NoError(t, err)
	failedPod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Message: retryableFailedPodStatusMessage})
	addPod(t, fakeClusterContext, failedPod)
	issueAdded, err := podIssueService.DetectAndRegisterIssuesForFailedPod(failedPod)
	require.NoError(t, err)
	require.True(t, issueAdded)
	podIssueService.clusterContext = &failingPodListClusterContext{ClusterContext: fakeClusterContext}

	podIssueService.HandlePodIssues()

	// Without the pods, every pod would look gone: the active run's pod would be detected as missing,
	// and the issue's lease would be returned while its pod exists.
	assert.False(t, podIssueService.HasIssue(activeRun.Meta.RunId))
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.True(t, podIssueService.HasIssue(util.ExtractJobRunId(failedPod)))
}

type hookedRunStateStore struct {
	job.RunStateStore
	afterGetAllWithFilter func()
}

func (s *hookedRunStateStore) GetAllWithFilter(fn func(state *job.RunState) bool) []*job.RunState {
	runs := s.RunStateStore.GetAllWithFilter(fn)
	s.afterGetAllWithFilter()
	return runs
}

type failingPodListClusterContext struct {
	context.ClusterContext
}

func (c *failingPodListClusterContext) GetBatchPods() ([]*v1.Pod, error) {
	return nil, fmt.Errorf("failed to list pods")
}

func waitFor(t *testing.T, done <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func TestPodIssueService_DeletesPodAndReportsFailed_IfExceedsActiveDeadline(t *testing.T) {
	startTime := time.Now().Add(-time.Minute * 10)

	completedPodPastDeadline := makePodWithDeadline(startTime, 300, 0)
	completedPodPastDeadline.Status.Phase = v1.PodFailed
	completedPodPastDeadline.Annotations[string(v1.PodFailed)] = "true"

	tests := map[string]struct {
		expectIssueDetected bool
		pod                 *v1.Pod
	}{
		"PodPastDeadline": {
			expectIssueDetected: true,
			// Created 10 mins ago, 5 min deadline
			pod: makePodWithDeadline(startTime, 300, 0),
		},
		"PodPastDeadline - Completed pod": {
			expectIssueDetected: false,
			pod:                 completedPodPastDeadline,
		},
		"PodPastDeadlineWithinTerminationGracePeriod": {
			expectIssueDetected: false,
			// Created 10 mins ago, 5 min deadline, 10 minute grace period
			pod: makePodWithDeadline(startTime, 300, 600),
		},
		"PodWithNoStartTime": {
			expectIssueDetected: false,
			// No start time so cannot determine if past its deadline
			pod: makePodWithDeadline(time.Time{}, 300, 0),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
			require.NoError(t, err)
			addPod(t, fakeClusterContext, tc.pod)

			podIssueService.HandlePodIssues()

			remainingActivePods := getActivePods(t, fakeClusterContext)

			if tc.expectIssueDetected {
				assert.Equal(t, []*v1.Pod{}, remainingActivePods)
				assert.Len(t, eventsReporter.ReceivedEvents, 1)
				assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
				failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
				assert.True(t, ok)
				assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
				assert.Contains(t, failedEvent.JobRunErrors.Errors[0].GetPodError().Message, "exceeded active deadline")
				assert.Equal(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
				assert.Equal(t, errormatch.SubcategoryActiveDeadline, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
			} else {
				assert.Equal(t, []*v1.Pod{tc.pod}, remainingActivePods)
				assert.Len(t, eventsReporter.ReceivedEvents, 0)
			}
		})
	}
}

func TestPodIssueService_DeletesPodAndReportsFailed_IfRetryableStuckPodStartsUpAfterDeletionCalled(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	retryableStuckPod := makeRetryableStuckPod()
	addPod(t, fakeClusterContext, retryableStuckPod)

	podIssueService.HandlePodIssues()

	// Reset events, and add pod back as running
	eventsReporter.ReceivedEvents = []reporter.EventMessage{}
	retryableStuckPod.Status.Phase = v1.PodRunning
	addPod(t, fakeClusterContext, retryableStuckPod)

	// Detects pod is now unexpectedly running and marks it non-retryable
	podIssueService.HandlePodIssues()
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.Len(t, getActivePods(t, fakeClusterContext), 1)

	// Now processes the issue as non-retryable and fails the pod
	podIssueService.HandlePodIssues()
	assert.Len(t, getActivePods(t, fakeClusterContext), 0)

	assert.Len(t, eventsReporter.ReceivedEvents, 1)
	assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	assert.True(t, ok)
	assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
	assert.True(t, failedEvent.JobRunErrors.Errors[0].GetPodError() != nil)
	assert.Equal(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
	assert.Equal(t, errormatch.SubcategoryIssueHandlerError, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
}

func TestPodIssueService_ReportsFailed_IfDeletedExternally(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
	require.NoError(t, err)
	runningPod := makeRunningPod()
	jobId := util.ExtractJobId(runningPod)
	fakeClusterContext.SimulateDeletionEvent(runningPod)

	podIssueService.HandlePodIssues()

	// Reports Failed
	assert.Len(t, eventsReporter.ReceivedEvents, 1)
	assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	assert.True(t, ok)
	assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
	assert.True(t, failedEvent.JobRunErrors.Errors[0].GetPodError() != nil)
	assert.Equal(t, jobId, failedEvent.JobRunErrors.JobId)
	assert.Equal(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
	assert.Equal(t, errormatch.SubcategoryExternallyDeleted, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
}

// Who deleted the pod is answered by its node, so these two failures carry debug data even though the
// pod is gone (externally deleted) or refusing to die (past its active deadline).
func TestPodIssueService_ReportsDebug_ForExternallyDeletedAndActiveDeadlineExceeded(t *testing.T) {
	tests := map[string]struct {
		expectedTrigger reporter.DebugTrigger
		run             func(*PodIssueHandler, *fakecontext.SyncFakeClusterContext, *v1.Pod)
		pod             func() *v1.Pod
	}{
		"externally deleted": {
			expectedTrigger: reporter.TriggerExternallyDeleted,
			pod:             makeRunningPod,
			run: func(p *PodIssueHandler, c *fakecontext.SyncFakeClusterContext, pod *v1.Pod) {
				c.SimulateDeletionEvent(pod)
				p.HandlePodIssues()
			},
		},
		"active deadline exceeded": {
			expectedTrigger: reporter.TriggerActiveDeadlineExceeded,
			pod:             func() *v1.Pod { return makePodWithDeadline(time.Now().Add(-time.Hour), 1, 1) },
			run: func(p *PodIssueHandler, c *fakecontext.SyncFakeClusterContext, pod *v1.Pod) {
				addPod(t, c, pod)
				p.HandlePodIssues()
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
			require.NoError(t, err)
			pod := tc.pod()
			fakeClusterContext.NodeEvents[pod.Spec.NodeName] = []*v1.Event{{Reason: "NodeNotReady", Type: "Normal"}}

			tc.run(podIssueService, fakeClusterContext, pod)

			require.Len(t, eventsReporter.ReceivedEvents, 1)
			failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
			require.True(t, ok)
			debugMessage := failedEvent.JobRunErrors.Errors[0].GetPodError().DebugMessage
			require.NotEmpty(t, debugMessage, "the failure must carry debug data")

			payload := &reporter.PodDebugInfo{}
			require.NoError(t, json.Unmarshal([]byte(debugMessage), payload))
			assert.Equal(t, tc.expectedTrigger, payload.Trigger)
			require.NotNil(t, payload.Node)
			require.Len(t, payload.Node.Events, 1)
			assert.Equal(t, "NodeNotReady", payload.Node.Events[0].Reason)
		})
	}
}

func TestPodIssueService_RecordsTerminationOverdue_OnPodDeletion(t *testing.T) {
	tests := map[string]struct {
		pod            func() *v1.Pod
		tombstone      bool
		expectObserved bool
	}{
		"terminating managed pod": {
			pod:            makeTerminatingPod,
			expectObserved: true,
		},
		"terminating managed pod delivered as a tombstone": {
			pod:            makeTerminatingPod,
			tombstone:      true,
			expectObserved: true,
		},
		"pod that was never asked to terminate": {
			pod: makeRunningPod,
		},
		"unmanaged pod": {
			pod: func() *v1.Pod {
				pod := makeTerminatingPod()
				pod.Labels = map[string]string{}
				return pod
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, _, err := setupTestComponents([]*job.RunState{})
			require.NoError(t, err)

			require.NotNil(t, podIssueService)

			before := terminationOverdueObservations(t)
			if tc.tombstone {
				fakeClusterContext.SimulateTombstoneDeletionEvent(tc.pod())
			} else {
				fakeClusterContext.SimulateDeletionEvent(tc.pod())
			}

			expected := before
			if tc.expectObserved {
				expected++
			}
			assert.Equal(t, expected, terminationOverdueObservations(t))
		})
	}
}

// Summed across pools, since the test only cares that an observation happened.
func terminationOverdueObservations(t *testing.T) uint64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "armada_executor_pod_termination_overdue_seconds" {
			continue
		}
		total := uint64(0)
		for _, metric := range family.GetMetric() {
			total += metric.GetHistogram().GetSampleCount()
		}
		return total
	}
	return 0
}

func TestPodIssueService_ReportsHowAPodStoppedAfterAStopRequest(t *testing.T) {
	requestTime := time.Now().Add(-time.Minute).Truncate(time.Second)
	exited := func(exitCode int32, reason string, finishedAfterRequest time.Duration) v1.ContainerStatus {
		return v1.ContainerStatus{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{
			ExitCode:   exitCode,
			Reason:     reason,
			FinishedAt: metav1.NewTime(requestTime.Add(finishedAfterRequest)),
		}}}
	}
	running := v1.ContainerStatus{Name: "main", State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}}

	tests := map[string]struct {
		statuses []v1.ContainerStatus
		// updateWithFinalDelete delivers the state of the final delete as an update before the delete
		// notice, as for a pod with a finalizer.
		updateWithFinalDelete   bool
		notRecorded             bool
		withoutUid              bool
		forgottenBeforeNotice   bool
		claimedBefore           bool
		tombstone               bool
		expectPayload           bool
		expectedShutdownSeconds *int64
	}{
		"a clean shutdown records the shutdown and sends no payload": {
			statuses:                []v1.ContainerStatus{exited(0, "Completed", 12*time.Second)},
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a container that SIGTERM ended records the shutdown and sends no payload": {
			statuses:                []v1.ContainerStatus{exited(143, "Error", 12*time.Second)},
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a container that SIGKILL ended at the deadline sends the payload": {
			statuses:                []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			expectPayload:           true,
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a container that still runs sends the payload with no shutdown": {
			statuses:      []v1.ContainerStatus{running},
			expectPayload: true,
		},
		"an update with the final delete keeps the first request time": {
			statuses:                []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			updateWithFinalDelete:   true,
			expectPayload:           true,
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a run that an earlier trigger claimed sends no payload": {
			statuses:                []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			claimedBefore:           true,
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a pod that was not recorded sends nothing": {
			statuses:    []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			notRecorded: true,
		},
		"a pod without a UID is not recorded": {
			statuses:   []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			withoutUid: true,
		},
		"a run that the run remover forgets before the delete notice keeps its record": {
			statuses:                []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			forgottenBeforeNotice:   true,
			expectPayload:           true,
			expectedShutdownSeconds: pointer.Int64(12),
		},
		"a tombstone of a recorded pod sends the payload": {
			statuses:                []v1.ContainerStatus{exited(137, "Error", 12*time.Second)},
			tombstone:               true,
			expectPayload:           true,
			expectedShutdownSeconds: pointer.Int64(12),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{})
			require.NoError(t, err)
			pool := uuid.New().String()

			runningPod := makeRunningPod()
			runningPod.Annotations[constants.PoolAnnotation] = pool
			runningPod.Annotations[domain.MarkedForDeletion] = requestTime.String()
			runningPod.Spec.TerminationGracePeriodSeconds = pointer.Int64(30)
			runningPod.Status.ContainerStatuses = []v1.ContainerStatus{running}
			terminatingPod := runningPod.DeepCopy()
			terminatingPod.DeletionTimestamp = &metav1.Time{Time: requestTime.Add(30 * time.Second)}
			terminatingPod.DeletionGracePeriodSeconds = pointer.Int64(30)
			// From Kubernetes 1.33, the API server sets the deletion timestamp of the final delete to the time of that delete.
			stoppedPod := terminatingPod.DeepCopy()
			stoppedPod.DeletionTimestamp = &metav1.Time{Time: time.Now()}
			stoppedPod.DeletionGracePeriodSeconds = pointer.Int64(0)
			stoppedPod.Status.ContainerStatuses = tc.statuses
			runId := util.ExtractJobRunId(runningPod)

			if tc.withoutUid {
				recordedPod := runningPod.DeepCopy()
				recordedPod.UID = ""
				podIssueService.RecordStopRequested(recordedPod)
			} else if !tc.notRecorded {
				podIssueService.RecordStopRequested(runningPod)
			}
			fakeClusterContext.SimulateUpdateAddEvent(runningPod, terminatingPod)
			if tc.updateWithFinalDelete {
				fakeClusterContext.SimulateUpdateAddEvent(terminatingPod, stoppedPod)
			}
			if tc.claimedBefore {
				podIssueService.ClaimTerminationDebug(runId)
			}
			if tc.forgottenBeforeNotice {
				podIssueService.ForgetRun(runId)
			}
			if tc.tombstone {
				fakeClusterContext.SimulateTombstoneDeletionEvent(stoppedPod)
			} else {
				fakeClusterContext.SimulateDeletionEvent(stoppedPod)
			}
			assert.False(t, podIssueService.HasTerminationDebugClaim(runId), "the delete notice must forget the debug claim")

			sampleCount, sampleSum := shutdownObservations(t, pool)
			if tc.expectedShutdownSeconds != nil {
				assert.Equal(t, uint64(1), sampleCount)
				assert.Equal(t, float64(*tc.expectedShutdownSeconds), sampleSum)
			} else {
				assert.Equal(t, uint64(0), sampleCount)
			}

			if !tc.expectPayload {
				assert.Empty(t, eventsReporter.ReceivedEvents)
				return
			}
			require.Len(t, eventsReporter.ReceivedEvents, 1)
			assert.Equal(t, runId, eventsReporter.ReceivedEvents[0].JobRunId)
			debugInfo, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunTerminatedDebugInfo)
			require.True(t, ok, "expected a JobRunTerminatedDebugInfo event")
			payload := &reporter.PodDebugInfo{}
			require.NoError(t, json.Unmarshal([]byte(debugInfo.JobRunTerminatedDebugInfo.DebugMessage), payload))
			assert.Equal(t, reporter.TriggerStopRequested, payload.Trigger)
			assert.Equal(t, tc.expectedShutdownSeconds, payload.Pod.ShutdownSeconds)
		})
	}
}

func shutdownObservations(t *testing.T, pool string) (uint64, float64) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "armada_executor_pod_shutdown_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "pool" && label.GetValue() == pool {
					return metric.GetHistogram().GetSampleCount(), metric.GetHistogram().GetSampleSum()
				}
			}
		}
	}
	return 0, 0
}

func TestPodIssueService_ReportsFailed_IfPodOfActiveRunGoesMissing(t *testing.T) {
	baseTime := time.Now()
	fakeClock := clock.NewFakeClock(baseTime)
	jobId := commonutil.NewULID()

	podIssueService, _, _, eventsReporter, err := setupTestComponents([]*job.RunState{createRunState(jobId, uuid.New().String(), job.Active)})
	require.NoError(t, err)
	podIssueService.clock = fakeClock

	podIssueService.HandlePodIssues()
	// Nothing should happen, until the issue has been seen for a configured amount of time
	assert.Len(t, eventsReporter.ReceivedEvents, 0)

	fakeClock.SetTime(baseTime.Add(10 * time.Minute))
	podIssueService.HandlePodIssues()
	// Reports Failed
	assert.Len(t, eventsReporter.ReceivedEvents, 1)
	assert.Len(t, eventsReporter.ReceivedEvents[0].Event.Events, 1)
	failedEvent, ok := eventsReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	assert.True(t, ok)
	assert.Len(t, failedEvent.JobRunErrors.Errors, 1)
	assert.True(t, failedEvent.JobRunErrors.Errors[0].GetPodError() != nil)
	assert.Equal(t, jobId, failedEvent.JobRunErrors.JobId)
	assert.Equal(t, errormatch.CategoryInternal, failedEvent.JobRunErrors.Errors[0].GetFailureCategory())
	assert.Equal(t, errormatch.SubcategoryPodMissing, failedEvent.JobRunErrors.Errors[0].GetFailureSubcategory())
}

func TestPodIssueService_DoesNothing_IfMissingPodOfActiveRunReturns(t *testing.T) {
	baseTime := time.Now()
	fakeClock := clock.NewFakeClock(baseTime)
	runningPod := makeRunningPod()
	runState := createRunState(util.ExtractJobId(runningPod), util.ExtractJobRunId(runningPod), job.Active)
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{runState})
	require.NoError(t, err)
	podIssueService.clock = fakeClock

	podIssueService.HandlePodIssues()
	// Nothing should happen, until the issue has been seen for a configured amount of time
	assert.Len(t, eventsReporter.ReceivedEvents, 0)

	addPod(t, fakeClusterContext, runningPod)
	fakeClock.SetTime(baseTime.Add(10 * time.Minute))
	podIssueService.HandlePodIssues()
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
}

func TestPodIssueService_DeleteRunFromRunState_IfSubmittedPodNeverAppears(t *testing.T) {
	baseTime := time.Now()
	fakeClock := clock.NewFakeClock(baseTime)
	podIssueService, runStateStore, _, eventsReporter, err := setupTestComponents([]*job.RunState{createRunState("job-1", "run-1", job.SuccessfulSubmission)})
	require.NoError(t, err)
	podIssueService.clock = fakeClock

	podIssueService.HandlePodIssues()
	// Nothing should happen, until the issue has been seen for a configured amount of time
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.Len(t, runStateStore.GetAll(), 1)

	fakeClock.SetTime(baseTime.Add(20 * time.Minute))
	podIssueService.HandlePodIssues()
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	// Pod has been missing for greater than configured period, run should get deleted
	assert.Len(t, runStateStore.GetAll(), 0)
}

func TestPodIssueService_DoesNothing_IfSubmittedPodAppears(t *testing.T) {
	baseTime := time.Now()
	fakeClock := clock.NewFakeClock(baseTime)
	runningPod := makeRunningPod()
	runState := createRunState(util.ExtractJobId(runningPod), util.ExtractJobRunId(runningPod), job.SuccessfulSubmission)
	podIssueService, runStateStore, fakeClusterContext, eventsReporter, err := setupTestComponents([]*job.RunState{runState})
	require.NoError(t, err)
	podIssueService.clock = fakeClock

	podIssueService.HandlePodIssues()
	// Nothing should happen, until the issue has been seen for a configured amount of time
	assert.Len(t, eventsReporter.ReceivedEvents, 0)
	assert.Len(t, runStateStore.GetAll(), 1)

	addPod(t, fakeClusterContext, runningPod)
	fakeClock.SetTime(baseTime.Add(20 * time.Minute))
	podIssueService.HandlePodIssues()
	assert.Len(t, runStateStore.GetAll(), 1)
}

func setupTestComponents(initialRunState []*job.RunState) (*PodIssueHandler, *job.JobRunStateStore, *fakecontext.SyncFakeClusterContext, *mocks.FakeEventReporter, error) {
	return setupTestComponentsWithClassifier(initialRunState, nil)
}

func setupTestComponentsWithClassifier(initialRunState []*job.RunState, classifier *categorizer.Classifier) (*PodIssueHandler, *job.JobRunStateStore, *fakecontext.SyncFakeClusterContext, *mocks.FakeEventReporter, error) {
	fakeClusterContext := fakecontext.NewSyncFakeClusterContext()
	eventReporter := mocks.NewFakeEventReporter()
	pendingPodChecker := makePendingPodChecker()
	failedPodChecker := makeFailedPodChecker()
	runStateStore := job.NewJobRunStateStoreWithInitialState(initialRunState)
	stateChecksConfig := configuration.StateChecksConfiguration{
		DeadlineForSubmittedPodConsideredMissing: time.Minute * 15,
		DeadlineForActivePodConsideredMissing:    time.Minute * 5,
	}

	podIssueHandler, err := NewPodIssuerHandler(
		runStateStore,
		fakeClusterContext,
		eventReporter,
		stateChecksConfig,
		pendingPodChecker,
		failedPodChecker,
		time.Minute*3,
		time.Second*30,
		classifier,
		reporter.NewDebugMessageRenderer(fakeClusterContext, testDebugConfig()),
	)

	return podIssueHandler, runStateStore, fakeClusterContext, eventReporter, err
}

func conditionClassifier(t *testing.T, category, subcategory, condition string) *categorizer.Classifier {
	t.Helper()
	c, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name: category,
				Rules: []categorizer.CategoryRule{
					{OnConditions: []string{condition}, Subcategory: subcategory},
				},
			},
		},
	})
	require.NoError(t, err)
	return c
}

func podErrorClassifier(t *testing.T, category, subcategory, pattern, hint string) *categorizer.Classifier {
	t.Helper()
	c, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name: category,
				Rules: []categorizer.CategoryRule{
					{OnPodError: &errormatch.RegexMatcher{Pattern: pattern}, Subcategory: subcategory, Hint: hint},
				},
			},
		},
	})
	require.NoError(t, err)
	return c
}

// The metric counter itself is tested in the metrics package. These tests
// cover the emission gating for the non-retryable and retryable issue paths:
// only a successful Report call should have led to a counter increment.

func TestPodIssueService_EmitsFailedEventWhenClassifierMatches(t *testing.T) {
	classifier := conditionClassifier(t, "pih-success-cat", "pih-success-sub", errormatch.ConditionOOMKilled)
	podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)

	pod := makeTerminatingPod()
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 137, Reason: errormatch.ConditionOOMKilled}}},
	}
	addPod(t, fakeClusterContext, pod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventReporter.ReceivedEvents, 1)
}

func TestPodIssueService_SuppressesEmissionWhenReportFails(t *testing.T) {
	classifier := conditionClassifier(t, "pih-report-error-cat", "pih-report-error-sub", errormatch.ConditionOOMKilled)
	podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)
	eventReporter.ErrorOnReport = true

	pod := makeTerminatingPod()
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 137, Reason: errormatch.ConditionOOMKilled}}},
	}
	addPod(t, fakeClusterContext, pod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventReporter.ReceivedEvents, 0, "Report errored - event must not be recorded as delivered")
}

func TestPodIssueService_EmitsEventWithEmptyCategoryWhenClassifierIsNil(t *testing.T) {
	podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, nil)
	require.NoError(t, err)

	pod := makeTerminatingPod()
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "main", State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 137, Reason: errormatch.ConditionOOMKilled}}},
	}
	addPod(t, fakeClusterContext, pod)

	podIssueService.HandlePodIssues()

	assert.Len(t, eventReporter.ReceivedEvents, 1, "event still emitted with empty category/subcategory when classification is disabled")
}

func TestPodIssueService_RetryableIssue_LeaseReturnClassification(t *testing.T) {
	hint := "Check the image reference and registry availability"
	tests := map[string]struct {
		classifier        *categorizer.Classifier
		expectCategory    string
		expectSubcategory string
		expectHint        string
	}{
		"matching rule sets category and records failure": {
			classifier:        podErrorClassifier(t, "pih-retry-cat", "pih-retry-sub", "Unable to start pod", hint),
			expectCategory:    "pih-retry-cat",
			expectSubcategory: "pih-retry-sub",
			expectHint:        hint,
		},
		"nil classifier leaves category empty": {},
		"no matching rule leaves category empty": {
			classifier: podErrorClassifier(t, "pih-retry-nomatch-cat", "pih-retry-nomatch-sub", "pattern that never matches", ""),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, tc.classifier)
			require.NoError(t, err)
			counterBefore := failureCounterValue(t, tc.expectCategory, tc.expectSubcategory)
			familyTotalBefore := failureCounterFamilyTotal(t)

			retryableStuckPod := makeRetryableStuckPod()
			addPod(t, fakeClusterContext, retryableStuckPod)
			addPodEvents(fakeClusterContext, retryableStuckPod, []*v1.Event{{Message: "Some other message", Type: "Warning"}})

			// First pass deletes the pod, second pass emits the lease return.
			podIssueService.HandlePodIssues()
			assert.Equal(t, []*v1.Pod{}, getActivePods(t, fakeClusterContext))
			podIssueService.HandlePodIssues()

			require.Len(t, eventReporter.ReceivedEvents, 1)
			returnedEvent, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
			require.True(t, ok)
			leaseReturnError := returnedEvent.JobRunErrors.Errors[0]
			require.NotNil(t, leaseReturnError.GetPodLeaseReturned())
			assert.Contains(t, leaseReturnError.GetPodLeaseReturned().DebugMessage, "Some other message")
			assert.Equal(t, tc.expectCategory, leaseReturnError.GetFailureCategory())
			assert.Equal(t, tc.expectSubcategory, leaseReturnError.GetFailureSubcategory())

			message := leaseReturnError.GetPodLeaseReturned().Message
			rawIdx := strings.Index(message, "Unable to start pod")
			require.GreaterOrEqual(t, rawIdx, 0, "raw error must appear in message")
			if tc.expectHint != "" {
				hintIdx := strings.Index(message, tc.expectHint)
				require.GreaterOrEqual(t, hintIdx, 0, "hint must appear in message")
				assert.Greater(t, hintIdx, rawIdx, "hint must come after raw error")
			}

			if tc.expectCategory != "" {
				assert.Equal(t, counterBefore+1, failureCounterValue(t, tc.expectCategory, tc.expectSubcategory))
			} else {
				assert.Equal(t, familyTotalBefore, failureCounterFamilyTotal(t), "unclassified lease return must not record a failure")
			}
		})
	}
}

func TestPodIssueService_ClassifiesIssueWithPodEventsWhenDetected(t *testing.T) {
	classifier, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{{
			Name: "gpu",
			Rules: []categorizer.CategoryRule{{
				OnPodEvents: &errormatch.PodEventMatcher{Regexp: "nvidia.com/gpu", Type: "Warning"},
				Subcategory: "unavailable",
			}},
		}},
	})
	require.NoError(t, err)
	failedPodWithRetryableIssue := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Message: retryableFailedPodStatusMessage})

	tests := map[string]struct {
		pod             *v1.Pod
		detect          func(*testing.T, *PodIssueHandler, *v1.Pod)
		passes          int
		wantLeaseReturn bool
	}{
		"a pending pod that a check fails gets the category from the events at detection": {
			pod:    makeUnretryableStuckPod(),
			passes: 1,
		},
		"a pending pod that a check retries gets the category from the events at detection": {
			pod:             makeRetryableStuckPod(),
			passes:          2,
			wantLeaseReturn: true,
		},
		"a failed pod that a failed pod check retries gets the category from the events at detection": {
			pod: failedPodWithRetryableIssue,
			detect: func(t *testing.T, handler *PodIssueHandler, pod *v1.Pod) {
				added, err := handler.DetectAndRegisterFailedPodIssue(pod)
				require.NoError(t, err)
				require.True(t, added)
			},
			passes:          2,
			wantLeaseReturn: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
			require.NoError(t, err)
			pod := tc.pod.DeepCopy()
			addPod(t, fakeClusterContext, pod)
			addPodEvents(fakeClusterContext, pod, []*v1.Event{{Message: "Allocate failed for nvidia.com/gpu", Type: "Warning"}})

			if tc.detect != nil {
				tc.detect(t, podIssueService, pod)
			}
			// A retried issue needs one pass to delete the pod and a second pass to return the lease.
			for i := 0; i < tc.passes; i++ {
				podIssueService.HandlePodIssues()
			}

			require.Len(t, eventReporter.ReceivedEvents, 1)
			runErrors, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
			require.True(t, ok)
			runError := runErrors.JobRunErrors.Errors[0]
			assert.Equal(t, tc.wantLeaseReturn, runError.GetPodLeaseReturned() != nil)
			assert.Equal(t, "gpu", runError.GetFailureCategory())
			assert.Equal(t, "unavailable", runError.GetFailureSubcategory())
		})
	}
}

func TestPodIssueService_RetryableIssue_NoRecordWhenReportFails(t *testing.T) {
	category, subcategory := "pih-retry-report-fail-cat", "pih-retry-report-fail-sub"
	classifier := podErrorClassifier(t, category, subcategory, "Unable to start pod", "")
	podIssueService, _, fakeClusterContext, eventReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)
	counterBefore := failureCounterValue(t, category, subcategory)

	retryableStuckPod := makeRetryableStuckPod()
	addPod(t, fakeClusterContext, retryableStuckPod)

	podIssueService.HandlePodIssues()
	eventReporter.ErrorOnReport = true
	podIssueService.HandlePodIssues()

	assert.Len(t, eventReporter.ReceivedEvents, 0)
	assert.Equal(t, counterBefore, failureCounterValue(t, category, subcategory), "failed sends must not increment the counter")

	// The issue stays registered, so a later pass reports and records.
	eventReporter.ErrorOnReport = false
	podIssueService.HandlePodIssues()

	require.Len(t, eventReporter.ReceivedEvents, 1)
	recoveredEvent, ok := eventReporter.ReceivedEvents[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	assert.Equal(t, category, recoveredEvent.JobRunErrors.Errors[0].GetFailureCategory())
	assert.Equal(t, counterBefore+1, failureCounterValue(t, category, subcategory))
}

// failureCounterValue reads the executor job failure counter for the given
// label pair from the default prometheus registry, returning 0 when the
// labelled child does not exist yet.
func failureCounterValue(t *testing.T, category string, subcategory string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "armada_executor_job_failure_category_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["failure_category"] == category && labels["failure_subcategory"] == subcategory {
				return metric.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// failureCounterFamilyTotal sums the executor job failure counter across all
// label pairs, so tests can assert that no increment happened at all.
func failureCounterFamilyTotal(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	total := float64(0)
	for _, family := range families {
		if family.GetName() != "armada_executor_job_failure_category_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
	}
	return total
}

func createRunState(jobId string, runId string, phase job.RunPhase) *job.RunState {
	return &job.RunState{
		Phase: phase,
		Meta: &job.RunMeta{
			JobId: jobId,
			RunId: runId,
		},
	}
}

func getActivePods(t *testing.T, clusterContext context.ClusterContext) []*v1.Pod {
	t.Helper()
	remainingActivePods, err := clusterContext.GetActiveBatchPods()
	if err != nil {
		t.Error(err)
	}
	return remainingActivePods
}

func makePodWithDeadline(startTime time.Time, deadlineSeconds, gracePeriodSeconds int) *v1.Pod {
	pod := makeTestPod(v1.PodStatus{Phase: v1.PodRunning})
	activeDeadlineSeconds := int64(deadlineSeconds)
	pod.Spec.ActiveDeadlineSeconds = &activeDeadlineSeconds
	terminationGracePeriodSeconds := int64(gracePeriodSeconds)
	pod.Spec.TerminationGracePeriodSeconds = &terminationGracePeriodSeconds
	podStartTime := metav1.NewTime(startTime)
	pod.Status.StartTime = &podStartTime
	return pod
}

func makeRunningPod() *v1.Pod {
	return makeTestPod(v1.PodStatus{Phase: v1.PodRunning})
}

func makeTerminatingPod() *v1.Pod {
	pod := makeTestPod(v1.PodStatus{Phase: v1.PodRunning})
	t := metav1.NewTime(time.Now().Add(-time.Hour))
	pod.DeletionTimestamp = &t
	return pod
}

func makeUnretryableStuckPod() *v1.Pod {
	return makeTestPod(v1.PodStatus{
		Phase: "Pending",
		ContainerStatuses: []v1.ContainerStatus{
			{
				State: v1.ContainerState{
					Waiting: &v1.ContainerStateWaiting{
						Reason:  "ImagePullBackOff",
						Message: "Image pull has failed",
					},
				},
			},
		},
	})
}

func makeRetryableStuckPod() *v1.Pod {
	return makeTestPod(v1.PodStatus{
		Phase: "Pending",
		ContainerStatuses: []v1.ContainerStatus{
			{
				State: v1.ContainerState{
					Waiting: &v1.ContainerStateWaiting{
						Reason:  "Some reason",
						Message: "Some other message",
					},
				},
			},
		},
	})
}

func makeTestPod(status v1.PodStatus) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				domain.JobId:    commonutil.NewULID(),
				domain.Queue:    "queue-id-1",
				domain.JobRunId: uuid.New().String(),
			},
			Annotations: map[string]string{
				domain.JobSetId: "job-set-id-1",
			},
			CreationTimestamp: metav1.NewTime(time.Now().Add(-10 * time.Minute)),
			UID:               types.UID(commonutil.NewULID()),
		},
		Spec: v1.PodSpec{
			NodeName: "node1",
		},
		Status: status,
	}
	return pod
}

func makePendingPodChecker() podchecks.PodChecker {
	var cfg podchecksConfig.Checks
	cfg.Events = []podchecksConfig.EventCheck{
		{Regexp: "Image pull has failed", Type: "Warning", GracePeriod: time.Nanosecond, Action: podchecksConfig.ActionFail},
		{Regexp: "Some other message", Type: "Warning", GracePeriod: time.Nanosecond, Action: podchecksConfig.ActionRetry},
	}
	cfg.ContainerStatuses = []podchecksConfig.ContainerStatusCheck{
		{State: podchecksConfig.ContainerStateWaiting, ReasonRegexp: "ImagePullBackOff", GracePeriod: time.Nanosecond, Action: podchecksConfig.ActionFail},
		{State: podchecksConfig.ContainerStateWaiting, ReasonRegexp: "Some reason", GracePeriod: time.Nanosecond, Action: podchecksConfig.ActionRetry},
	}

	checker, err := podchecks.NewPodChecks(cfg, realclock.RealClock{})
	if err != nil {
		panic(fmt.Sprintf("Failed to make pod checker: %v", err))
	}

	return checker
}

func makeFailedPodChecker() failedpodchecks.RetryChecker {
	checker, err := failedpodchecks.NewPodRetryChecker(podchecksConfig.FailedChecks{
		PodStatuses: []podchecksConfig.PodStatusCheck{
			{
				Regexp: fmt.Sprintf("^%s$", retryableFailedPodStatusMessage),
			},
		},
	})
	if err != nil {
		panic(fmt.Sprintf("Failed to make pod checker: %v", err))
	}

	return checker
}

func addPod(t *testing.T, fakeClusterContext context.ClusterContext, runningPod *v1.Pod) {
	t.Helper()
	_, err := fakeClusterContext.SubmitPod(runningPod, "owner-1", []string{})
	if err != nil {
		t.Error(err)
	}
}

func addPodEvents(fakeClusterContext *fakecontext.SyncFakeClusterContext, pod *v1.Pod, events []*v1.Event) {
	fakeClusterContext.Events[util.ExtractJobId(pod)] = events
}

func TestInternalSubcategoryForPodIssueType(t *testing.T) {
	tests := map[podIssueType]string{
		StuckTerminating:         errormatch.SubcategoryStuckTerminating,
		ExternallyDeleted:        errormatch.SubcategoryExternallyDeleted,
		ErrorDuringIssueHandling: errormatch.SubcategoryIssueHandlerError,
		ActiveDeadlineExceeded:   errormatch.SubcategoryActiveDeadline,
		StuckStartingUp:          "",
		UnableToSchedule:         "",
		FailedStartingUp:         "",
	}
	for issueType, want := range tests {
		assert.Equal(t, want, internalSubcategoryForPodIssueType(issueType))
	}
}

func TestDetectAndRegisterDeleteActionIssue(t *testing.T) {
	tests := map[string]struct {
		deleteAction     bool
		phase            v1.PodPhase
		podEventsErr     bool
		classifier       func(t *testing.T) *categorizer.Classifier
		pod              func(t *testing.T) *v1.Pod
		podEvents        []*v1.Event
		expectRegistered bool
	}{
		"failed pod in a delete-action category":  {deleteAction: true, phase: v1.PodFailed, expectRegistered: true},
		"failed pod in a retain category":         {deleteAction: false, phase: v1.PodFailed, expectRegistered: false},
		"running pod in a delete-action category": {deleteAction: true, phase: v1.PodRunning, expectRegistered: false},
		"pod events unavailable still registers":  {deleteAction: true, phase: v1.PodFailed, podEventsErr: true, expectRegistered: true},
		// A kubelet admission rejection has no container statuses. Only the
		// pod-level failure message can classify it.
		"rejected pod matches an onPodError delete rule": {
			phase: v1.PodFailed,
			classifier: func(t *testing.T) *categorizer.Classifier {
				c, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
					Categories: []categorizer.CategoryConfig{
						{
							Name:   "pih-rejected-cat",
							Action: categorizer.PodFailureActionDelete,
							Rules:  []categorizer.CategoryRule{{OnPodError: &errormatch.RegexMatcher{Pattern: "Pod was rejected.*"}}},
						},
					},
				})
				require.NoError(t, err)
				return c
			},
			pod: func(t *testing.T) *v1.Pod {
				return makeTestPod(v1.PodStatus{
					Phase:   v1.PodFailed,
					Reason:  "UnexpectedAdmissionError",
					Message: "Pod was rejected: not enough cpus available to satisfy request",
				})
			},
			expectRegistered: true,
		},
		// A device-plugin admission failure surfaces only as a Warning event.
		// Pod and container status carry nothing to classify by.
		"rejected pod matches an onPodEvents delete rule": {
			phase: v1.PodFailed,
			classifier: func(t *testing.T) *categorizer.Classifier {
				c, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
					Categories: []categorizer.CategoryConfig{
						{
							Name:   "pih-gpu-cat",
							Action: categorizer.PodFailureActionDelete,
							Rules: []categorizer.CategoryRule{{OnPodEvents: &errormatch.PodEventMatcher{
								Regexp: "devices unavailable for nvidia.com/gpu",
								Type:   v1.EventTypeWarning,
							}}},
						},
					},
				})
				require.NoError(t, err)
				return c
			},
			pod: func(t *testing.T) *v1.Pod {
				return makeTestPod(v1.PodStatus{Phase: v1.PodFailed})
			},
			podEvents: []*v1.Event{{
				Type:    v1.EventTypeWarning,
				Reason:  "UnexpectedAdmissionError",
				Message: "Pod Allocate failed due to requested number of devices unavailable for nvidia.com/gpu. Requested: 1, Available: 0",
			}},
			expectRegistered: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var classifier *categorizer.Classifier
			if tc.classifier != nil {
				classifier = tc.classifier(t)
			} else {
				classifier = classifierForExitCode(t, "pih-del-cat", "pih-del-sub", 42, tc.deleteAction)
			}
			podIssueService, _, fakeClusterContext, _, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
			require.NoError(t, err)
			var pod *v1.Pod
			if tc.pod != nil {
				pod = tc.pod(t)
			} else {
				pod = makeFailedPodWithExitCode(t, 42)
				pod.Status.Phase = tc.phase
			}
			addPod(t, fakeClusterContext, pod)
			if tc.podEvents != nil {
				addPodEvents(fakeClusterContext, pod, tc.podEvents)
			}
			if tc.podEventsErr {
				fakeClusterContext.GetPodEventsErr = fmt.Errorf("events unavailable")
			}

			registered, err := podIssueService.DetectAndRegisterDeleteActionIssue(pod)
			require.NoError(t, err)
			assert.Equal(t, tc.expectRegistered, registered)
			assert.Equal(t, tc.expectRegistered, podIssueService.HasIssue(util.ExtractJobRunId(pod)))
		})
	}
}

func TestPodIssueService_DeleteAction_FailedPodChecksKeepPrecedence(t *testing.T) {
	// The pod matches both systems: its status message matches the failed pod
	// checker and its Evicted condition matches a delete-action category.
	classifier, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name:   "pih-evicted",
				Action: categorizer.PodFailureActionDelete,
				Rules:  []categorizer.CategoryRule{{OnConditions: []string{errormatch.ConditionEvicted}}},
			},
		},
	})
	require.NoError(t, err)
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)
	pod := makeTestPod(v1.PodStatus{
		Phase:   v1.PodFailed,
		Reason:  errormatch.ConditionEvicted,
		Message: retryableFailedPodStatusMessage,
	})
	addPod(t, fakeClusterContext, pod)

	registered, err := podIssueService.DetectAndRegisterIssuesForFailedPod(pod)
	require.NoError(t, err)
	require.True(t, registered)

	podIssueService.HandlePodIssues()
	podIssueService.HandlePodIssues()
	events := eventsReporter.GetReceivedEvents()
	require.Len(t, events, 1)
	require.Len(t, events[0].Event.Events, 1)
	returnedEvent, ok := events[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	require.Len(t, returnedEvent.JobRunErrors.Errors, 1)
	assert.NotNil(t, returnedEvent.JobRunErrors.Errors[0].GetPodLeaseReturned(),
		"the run must take the lease-return path, not the categorized terminal path")
}

type failingDeleteClusterContext struct {
	*fakecontext.SyncFakeClusterContext
	allowDeletes bool
}

func (c *failingDeleteClusterContext) DeletePodWithCondition(pod *v1.Pod, condition func(pod *v1.Pod) bool, pessimistic bool) error {
	if c.allowDeletes {
		return c.SyncFakeClusterContext.DeletePodWithCondition(pod, condition, pessimistic)
	}
	return fmt.Errorf("simulated delete failure")
}

func TestPodIssueService_DeleteAction_PreservesFailureCause(t *testing.T) {
	classifier, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name:   "pih-evicted",
				Action: categorizer.PodFailureActionDelete,
				Rules:  []categorizer.CategoryRule{{OnConditions: []string{errormatch.ConditionEvicted}}},
			},
		},
	})
	require.NoError(t, err)
	podIssueService, _, fakeClusterContext, eventsReporter, err := setupTestComponentsWithClassifier([]*job.RunState{}, classifier)
	require.NoError(t, err)
	pod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Reason: errormatch.ConditionEvicted})
	addPod(t, fakeClusterContext, pod)
	registered, err := podIssueService.DetectAndRegisterDeleteActionIssue(pod)
	require.NoError(t, err)
	require.True(t, registered)

	podIssueService.HandlePodIssues()
	podIssueService.HandlePodIssues()

	events := eventsReporter.GetReceivedEvents()
	require.Len(t, events, 1)
	failedEvent, ok := events[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	require.Len(t, failedEvent.JobRunErrors.Errors, 1)
	podError := failedEvent.JobRunErrors.Errors[0].GetPodError()
	require.NotNil(t, podError)
	assert.Equal(t, armadaevents.KubernetesReason_Evicted, podError.KubernetesReason,
		"the reported cause must be the pod's real failure reason, not a generic app error")
}

// Each case drives HandlePodIssues through a sequence of cycles for a failed
// pod in a delete-action category and asserts the observable state after each.
func TestPodIssueService_DeleteActionLifecycle(t *testing.T) {
	type cycle struct {
		advanceTo      time.Duration // clock offset from the start, applied before the cycle
		allowDeletes   bool
		reporterErr    bool
		expectPodGone  bool
		expectEvents   int
		expectResolved bool
	}
	tests := map[string]struct {
		deleteFails       bool
		cycles            []cycle
		expectCategory    string
		expectSubcategory string
		expectMessage     string
	}{
		"deletes the pod first, reports the categorized failure once it is gone": {
			cycles: []cycle{
				{expectPodGone: true, expectEvents: 0},
				{expectPodGone: true, expectEvents: 1, expectResolved: true},
			},
			expectCategory:    "pih-del-cat",
			expectSubcategory: "pih-del-sub",
		},
		"a failed report is retried until delivered": {
			cycles: []cycle{
				{reporterErr: true, expectPodGone: true, expectEvents: 0},
				{reporterErr: true, expectPodGone: true, expectEvents: 0},
				{expectPodGone: true, expectEvents: 1, expectResolved: true},
			},
			expectCategory:    "pih-del-cat",
			expectSubcategory: "pih-del-sub",
		},
		// A pod that cannot be deleted within stuckTerminatingPodExpiry is
		// failed terminally as an internal stuck-terminating error instead of
		// staying invisible forever. The issue must stay registered while the
		// pod exists (resolving would let the reporter re-detect the pod and
		// report it again), and once the delete finally succeeds it resolves
		// without a second event.
		"an undeletable pod is failed terminally once, then resolves when the delete succeeds": {
			deleteFails: true,
			cycles: []cycle{
				{expectEvents: 0},
				{advanceTo: 4 * time.Minute, expectEvents: 1},
				{advanceTo: 8 * time.Minute, expectEvents: 1},
				{advanceTo: 8 * time.Minute, expectEvents: 1},
				{allowDeletes: true, expectPodGone: true, expectEvents: 1},
				{allowDeletes: true, expectPodGone: true, expectEvents: 1, expectResolved: true},
			},
			expectCategory:    errormatch.CategoryInternal,
			expectSubcategory: errormatch.SubcategoryStuckTerminating,
			expectMessage:     "could not be deleted",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			classifier := classifierForExitCode(t, "pih-del-cat", "pih-del-sub", 42, true)
			var clusterContext context.ClusterContext = fakecontext.NewSyncFakeClusterContext()
			var failingContext *failingDeleteClusterContext
			if tc.deleteFails {
				failingContext = &failingDeleteClusterContext{SyncFakeClusterContext: fakecontext.NewSyncFakeClusterContext()}
				clusterContext = failingContext
			}
			eventsReporter := mocks.NewFakeEventReporter()
			podIssueService, err := NewPodIssuerHandler(
				job.NewJobRunStateStoreWithInitialState([]*job.RunState{}),
				clusterContext,
				eventsReporter,
				configuration.StateChecksConfiguration{
					DeadlineForSubmittedPodConsideredMissing: time.Minute * 15,
					DeadlineForActivePodConsideredMissing:    time.Minute * 5,
				},
				makePendingPodChecker(),
				makeFailedPodChecker(),
				time.Minute*3,
				time.Second*30,
				classifier,
				reporter.NewDebugMessageRenderer(clusterContext, testDebugConfig()),
			)
			require.NoError(t, err)
			baseTime := time.Now()
			fakeClock := clock.NewFakeClock(baseTime)
			podIssueService.clock = fakeClock
			pod := makeFailedPodWithExitCode(t, 42)
			addPod(t, clusterContext, pod)
			runId := util.ExtractJobRunId(pod)
			registered, err := podIssueService.DetectAndRegisterDeleteActionIssue(pod)
			require.NoError(t, err)
			require.True(t, registered)

			for i, c := range tc.cycles {
				fakeClock.SetTime(baseTime.Add(c.advanceTo))
				if failingContext != nil {
					failingContext.allowDeletes = c.allowDeletes
				}
				eventsReporter.ErrorOnReport = c.reporterErr
				podIssueService.HandlePodIssues()

				assert.Equal(t, !c.expectPodGone, len(getActivePods(t, clusterContext)) == 1, "cycle %d: pod presence", i)
				assert.Len(t, eventsReporter.GetReceivedEvents(), c.expectEvents, "cycle %d: events", i)
				assert.Equal(t, !c.expectResolved, podIssueService.HasIssue(runId), "cycle %d: issue state", i)
			}

			events := eventsReporter.GetReceivedEvents()
			require.NotEmpty(t, events)
			failedEvent, ok := events[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
			require.True(t, ok)
			jobError := failedEvent.JobRunErrors.Errors[0]
			assert.True(t, jobError.Terminal)
			assert.Equal(t, tc.expectCategory, jobError.FailureCategory)
			assert.Equal(t, tc.expectSubcategory, jobError.FailureSubcategory)
			if tc.expectMessage != "" {
				assert.Contains(t, jobError.GetPodError().GetMessage(), tc.expectMessage)
			}
		})
	}
}

func testDebugConfig() configuration.DebugEventsConfig {
	return configuration.DebugEventsConfig{
		Enabled: true,
		Pod:     configuration.PodDebugConfig{MaxEvents: 10},
		Node:    configuration.NodeDebugConfig{MaxEvents: 10},
	}
}
