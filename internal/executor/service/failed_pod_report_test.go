package service

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/armadaproject/armada/internal/common/errormatch"
	"github.com/armadaproject/armada/internal/executor/categorizer"
	"github.com/armadaproject/armada/internal/executor/configuration"
	fakecontext "github.com/armadaproject/armada/internal/executor/context/fake"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/job"
	"github.com/armadaproject/armada/internal/executor/podchecks/failedpodchecks"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/reporter/mocks"
	"github.com/armadaproject/armada/internal/executor/util"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

// Two observations of the same failed pod can overlap, for example an informer update and the missing
// event reconciliation. The first hands the failure to the issue handler, which reports it only once
// the pod is gone. The second must leave the failure to it, even when it cannot read the pod events
// and so would classify the pod differently.
func TestFailedPodReport_OverlappingObservationLeavesFailureToIssueHandler(t *testing.T) {
	for name, podEventsErr := range map[string]error{
		"pod events readable":    nil,
		"pod events unavailable": errors.New("pod events unavailable"),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFailedPodReportFixture(t, eventMatchedDeleteClassifier(t))
			pod := addEventMatchedFailedPod(t, f)
			runId := util.ExtractJobRunId(pod)

			first := f.observe(pod)
			receiveWithin(t, f.failedPodChecker.arrived, "first observation to reach issue detection")

			f.clusterContext.failPodEventsReads(podEventsErr)
			second := f.observe(pod)
			receiveWithin(t, second, "second observation to leave the failure to the first")

			f.clusterContext.failPodEventsReads(nil)
			sendWithin(t, f.failedPodChecker.release, "first observation to resume")
			receiveWithin(t, first, "first observation to finish")
			require.True(t, f.issueHandler.HasIssue(runId), "the first observation must register the delete-action issue")
			assert.Empty(t, f.eventReporter.GetReceivedEvents(), "no failure may be reported while the failed pod still exists")

			f.issueHandler.HandlePodIssues()
			f.clusterContext.DeletePods([]*v1.Pod{pod})
			f.issueHandler.HandlePodIssues()
			f.issueHandler.HandlePodIssues()

			runError := requireSingleRunError(t, f)
			assert.Equal(t, "jsr-gpu-cat", runError.FailureCategory)
			assert.False(t, f.issueHandler.HasIssue(runId))
		})
	}
}

// The reverse order: an observation that cannot read the pod events cannot match the category, so it
// reports the failure itself. A later observation that can read them must not also hand the run to the
// issue handler. If the pod could not be marked as reported, the later observation only marks it.
func TestFailedPodReport_ReportedFailureIsOnlyMarkedByLaterObservation(t *testing.T) {
	f := newFailedPodReportFixture(t, eventMatchedDeleteClassifier(t))
	pod := addEventMatchedFailedPod(t, f)
	jobId := util.ExtractJobId(pod)
	runId := util.ExtractJobRunId(pod)

	f.clusterContext.failPodEventsReads(errors.New("pod events unavailable"))
	f.clusterContext.failAnnotations(errors.New("annotation rejected"))
	receiveWithin(t, f.observe(pod), "observation without pod events to report the failure")
	require.Len(t, f.eventReporter.GetReceivedEvents(), 1)
	require.Empty(t, f.clusterContext.GetAnnotationsAdded()[jobId])

	f.clusterContext.failPodEventsReads(nil)
	f.clusterContext.failAnnotations(nil)
	receiveWithin(t, f.observe(pod), "later observation to finish")

	assert.Contains(t, f.clusterContext.GetAnnotationsAdded()[jobId], string(v1.PodFailed), "the later observation must mark the pod as reported")
	assert.False(t, f.issueHandler.HasIssue(runId), "the run must not be handed to the issue handler")
	runError := requireSingleRunError(t, f)
	assert.True(t, runError.Terminal)
	assert.Empty(t, runError.FailureCategory)
}

// An observation can hold a copy of the pod from before the issue handler dealt with it: the issue
// returned the lease once the pod was deleted, and was resolved. The observation must not then report
// the failure again, or register a new issue for it.
func TestFailedPodReport_ObservationOfDeletedPodReportsNothing(t *testing.T) {
	f := newFailedPodReportFixture(t, nil)
	pod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed, Message: retryableFailedPodStatusMessage})
	runId := util.ExtractJobRunId(pod)
	addPod(t, f.clusterContext, pod)
	stale := pod.DeepCopy()

	f.observeAndRelease(t, pod)
	require.True(t, f.issueHandler.HasIssue(runId), "the observation must register the retryable issue")
	f.issueHandler.HandlePodIssues()
	f.clusterContext.DeletePods([]*v1.Pod{pod})
	f.clusterContext.SimulateDeletionEvent(pod)
	f.issueHandler.HandlePodIssues()
	require.False(t, f.issueHandler.HasIssue(runId), "the issue must be resolved once the lease is returned")
	require.Len(t, f.eventReporter.GetReceivedEvents(), 1)

	receiveWithin(t, f.observe(stale), "stale observation to finish")
	f.issueHandler.HandlePodIssues()

	assert.False(t, f.issueHandler.HasIssue(runId), "the handled failure must not be registered again")
	assert.NotNil(t, requireSingleRunError(t, f).GetPodLeaseReturned(), "only the lease return may be reported")
}

// The pod can be deleted after its failure was reported but before it was marked as reported. Its
// deletion must not then be treated as unexpected, which would report the run's failure again.
func TestFailedPodReport_DeletionAfterReportIsNotUnexpected(t *testing.T) {
	f := newFailedPodReportFixture(t, nil)
	pod := makeFailedPodWithExitCode(t, 42)
	runId := util.ExtractJobRunId(pod)
	addPod(t, f.clusterContext, pod)

	f.clusterContext.failAnnotations(errors.New("annotation rejected"))
	f.observeAndRelease(t, pod)
	require.Len(t, f.eventReporter.GetReceivedEvents(), 1)

	f.clusterContext.DeletePods([]*v1.Pod{pod})
	f.clusterContext.SimulateDeletionEvent(pod)
	f.issueHandler.HandlePodIssues()
	f.issueHandler.HandlePodIssues()

	assert.False(t, f.issueHandler.HasIssue(runId))
	assert.NotNil(t, requireSingleRunError(t, f).GetPodError(), "only the reported failure may be reported")
}

// An observation that cannot send the failure must leave it to a later observation, for example the
// missing event reconciliation.
func TestFailedPodReport_FailedSendIsReportedByLaterObservation(t *testing.T) {
	f := newFailedPodReportFixture(t, nil)
	pod := makeFailedPodWithExitCode(t, 42)
	addPod(t, f.clusterContext, pod)

	f.eventReporter.ErrorOnReport = true
	f.observeAndRelease(t, pod)
	require.Empty(t, f.eventReporter.GetReceivedEvents())

	f.eventReporter.ErrorOnReport = false
	f.observeAndRelease(t, pod)
	assert.NotNil(t, requireSingleRunError(t, f).GetPodError(), "the later observation must report the failure")
}

// A pod whose failure was reported, but which could not be marked as reported, can be replaced by
// the next run's pod of the same name. An observation still holding the old pod must not mark the
// replacement as failed, or the replacement's own failure would never be reported.
func TestFailedPodReport_ObservationOfReplacedPodDoesNotMarkReplacement(t *testing.T) {
	f := newFailedPodReportFixture(t, nil)
	pod := makeFailedPodWithExitCode(t, 42)
	jobId := util.ExtractJobId(pod)
	addPod(t, f.clusterContext, pod)

	f.clusterContext.failAnnotations(errors.New("annotation rejected"))
	f.observeAndRelease(t, pod)
	require.Len(t, f.eventReporter.GetReceivedEvents(), 1)

	f.clusterContext.failAnnotations(nil)
	addPod(t, f.clusterContext, replacementPod(pod))
	receiveWithin(t, f.observe(pod), "observation of the replaced pod to finish")

	assert.NotContains(t, f.clusterContext.GetAnnotationsAdded()[jobId], string(v1.PodFailed), "the replacement must not be marked as failed")
	assert.Len(t, f.eventReporter.GetReceivedEvents(), 1)
}

// The informer can deliver a pod's replacement as an update rather than a deletion. The record of the
// old pod's reported failure must still be forgotten.
func TestFailedPodReport_ReplacementForgetsReportedFailure(t *testing.T) {
	f := newFailedPodReportFixture(t, nil)
	pod := makeFailedPodWithExitCode(t, 42)
	runId := util.ExtractJobRunId(pod)
	addPod(t, f.clusterContext, pod)

	f.clusterContext.failAnnotations(errors.New("annotation rejected"))
	f.observeAndRelease(t, pod)
	require.Len(t, f.eventReporter.GetReceivedEvents(), 1)

	replacement := replacementPod(pod)
	addPod(t, f.clusterContext, replacement)
	f.clusterContext.SimulateUpdateAddEvent(pod, replacement)

	f.issueHandler.podIssueMutex.Lock()
	defer f.issueHandler.podIssueMutex.Unlock()
	assert.NotContains(t, f.issueHandler.failedPodReports, runId)
}

// replacementPod returns the next run's pod for the same job, which has the same name.
func replacementPod(pod *v1.Pod) *v1.Pod {
	replacement := pod.DeepCopy()
	replacement.UID = types.UID(uuid.New().String())
	replacement.Labels[domain.JobRunId] = uuid.New().String()
	replacement.Annotations = map[string]string{domain.JobSetId: pod.Annotations[domain.JobSetId]}
	replacement.Status = v1.PodStatus{Phase: v1.PodPending}
	return replacement
}

func requireSingleRunError(t *testing.T, f *failedPodReportFixture) *armadaevents.Error {
	t.Helper()
	events := f.eventReporter.GetReceivedEvents()
	require.Len(t, events, 1, "the run's failure must be reported exactly once")
	require.Len(t, events[0].Event.Events, 1)
	runErrors, ok := events[0].Event.Events[0].Event.(*armadaevents.EventSequence_Event_JobRunErrors)
	require.True(t, ok)
	require.Len(t, runErrors.JobRunErrors.Errors, 1)
	return runErrors.JobRunErrors.Errors[0]
}

// A delete category matched by the pod events.
func eventMatchedDeleteClassifier(t *testing.T) *categorizer.Classifier {
	c, err := categorizer.NewClassifier(categorizer.ErrorCategoriesConfig{
		Categories: []categorizer.CategoryConfig{
			{
				Name:   "jsr-gpu-cat",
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
}

// A failed pod with the events that eventMatchedDeleteClassifier matches.
func addEventMatchedFailedPod(t *testing.T, f *failedPodReportFixture) *v1.Pod {
	pod := makeTestPod(v1.PodStatus{Phase: v1.PodFailed})
	addPod(t, f.clusterContext, pod)
	addPodEvents(f.clusterContext.SyncFakeClusterContext, pod, []*v1.Event{{
		Type:    v1.EventTypeWarning,
		Reason:  "UnexpectedAdmissionError",
		Message: "Pod Allocate failed due to requested number of devices unavailable for nvidia.com/gpu",
	}})
	return pod
}

// failedPodReportFixture wires a real job state reporter to a real pod issue handler, with test
// doubles that let a test order observations of the same pod.
type failedPodReportFixture struct {
	clusterContext   *failedPodReportClusterContext
	eventReporter    *mocks.FakeEventReporter
	failedPodChecker *gatedRetryChecker
	issueHandler     *PodIssueHandler
	stateReporter    *JobStateReporter
}

func newFailedPodReportFixture(t *testing.T, classifier *categorizer.Classifier) *failedPodReportFixture {
	t.Helper()
	// Unblocks any observation still held when the test ends early.
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	clusterContext := &failedPodReportClusterContext{SyncFakeClusterContext: fakecontext.NewSyncFakeClusterContext()}
	eventReporter := mocks.NewFakeEventReporter()
	failedPodChecker := &gatedRetryChecker{
		RetryChecker: makeFailedPodChecker(),
		arrived:      make(chan struct{}),
		release:      make(chan struct{}),
		stop:         stop,
	}
	issueHandler, err := NewPodIssuerHandler(
		job.NewJobRunStateStoreWithInitialState([]*job.RunState{}),
		clusterContext,
		eventReporter,
		configuration.StateChecksConfiguration{
			DeadlineForSubmittedPodConsideredMissing: time.Minute * 15,
			DeadlineForActivePodConsideredMissing:    time.Minute * 5,
		},
		makePendingPodChecker(),
		failedPodChecker,
		time.Minute*3,
		time.Second*30,
		classifier,
		reporter.NewDebugMessageRenderer(clusterContext, testDebugConfig()),
	)
	require.NoError(t, err)
	stateReporter, err := NewJobStateReporter(clusterContext, eventReporter, issueHandler, classifier,
		reporter.NewDebugMessageRenderer(clusterContext, testDebugConfig()), nil, nil, time.Minute)
	require.NoError(t, err)
	return &failedPodReportFixture{
		clusterContext:   clusterContext,
		eventReporter:    eventReporter,
		failedPodChecker: failedPodChecker,
		issueHandler:     issueHandler,
		stateReporter:    stateReporter,
	}
}

// observe reports the pod's current status from a goroutine, with its own copy of the pod as an
// informer would deliver. The returned channel is closed when the observation finishes.
func (f *failedPodReportFixture) observe(pod *v1.Pod) <-chan struct{} {
	observed := pod.DeepCopy()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.stateReporter.reportCurrentStatus(observed)
	}()
	return done
}

// observeAndRelease observes the pod and lets it through the failed pod checks.
func (f *failedPodReportFixture) observeAndRelease(t *testing.T, pod *v1.Pod) {
	t.Helper()
	done := f.observe(pod)
	receiveWithin(t, f.failedPodChecker.arrived, "observation to reach issue detection")
	sendWithin(t, f.failedPodChecker.release, "observation to resume")
	receiveWithin(t, done, "observation to finish")
}

// gatedRetryChecker holds every call until the test releases it.
type gatedRetryChecker struct {
	failedpodchecks.RetryChecker
	arrived chan struct{}
	release chan struct{}
	stop    chan struct{}
}

func (c *gatedRetryChecker) IsRetryable(pod *v1.Pod, podEvents []*v1.Event) (bool, string) {
	select {
	case c.arrived <- struct{}{}:
	case <-c.stop:
	}
	select {
	case <-c.release:
	case <-c.stop:
	}
	return c.RetryChecker.IsRetryable(pod, podEvents)
}

// failedPodReportClusterContext accepts delete requests without removing the pod, as the cluster does
// while a pod terminates. The test removes the pod itself. It can also fail pod events reads and
// annotations.
type failedPodReportClusterContext struct {
	*fakecontext.SyncFakeClusterContext
	mutex         sync.Mutex
	podEventsErr  error
	annotationErr error
}

func (c *failedPodReportClusterContext) DeletePodWithCondition(pod *v1.Pod, condition func(pod *v1.Pod) bool, pessimistic bool) error {
	return nil
}

func (c *failedPodReportClusterContext) failAnnotations(err error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.annotationErr = err
}

func (c *failedPodReportClusterContext) AddAnnotation(pod *v1.Pod, annotations map[string]string) error {
	c.mutex.Lock()
	err := c.annotationErr
	c.mutex.Unlock()
	if err != nil {
		return err
	}
	return c.SyncFakeClusterContext.AddAnnotation(pod, annotations)
}

func (c *failedPodReportClusterContext) failPodEventsReads(err error) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.podEventsErr = err
}

func (c *failedPodReportClusterContext) GetPodEvents(pod *v1.Pod) ([]*v1.Event, error) {
	c.mutex.Lock()
	err := c.podEventsErr
	c.mutex.Unlock()
	if err != nil {
		return nil, err
	}
	return c.SyncFakeClusterContext.GetPodEvents(pod)
}

func receiveWithin(t *testing.T, ch <-chan struct{}, waitingFor string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for "+waitingFor)
	}
}

func sendWithin(t *testing.T, ch chan<- struct{}, waitingFor string) {
	t.Helper()
	select {
	case ch <- struct{}{}:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "timed out waiting for "+waitingFor)
	}
}
