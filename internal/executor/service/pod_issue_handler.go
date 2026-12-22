package service

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/errormatch"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/executor/categorizer"
	"github.com/armadaproject/armada/internal/executor/configuration"
	executorContext "github.com/armadaproject/armada/internal/executor/context"
	"github.com/armadaproject/armada/internal/executor/job"
	"github.com/armadaproject/armada/internal/executor/metrics"
	"github.com/armadaproject/armada/internal/executor/podchecks"
	"github.com/armadaproject/armada/internal/executor/podchecks/failedpodchecks"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/util"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

type podIssueType int

const (
	UnableToSchedule podIssueType = iota
	StuckStartingUp
	StuckTerminating
	ActiveDeadlineExceeded
	ExternallyDeleted
	ErrorDuringIssueHandling
	FailedStartingUp
	DeleteActionFailure
)

type podIssue struct {
	// Classification is the category of the failure. The executor sets it when it detects the issue, because only the
	// detection has the pod events. Armada-detected issue types get the built-in category internal.
	Classification categorizer.ClassifyResult
	// DetectionTime is set for DeleteActionFailure issues.
	DetectionTime time.Time
	// A copy of the pod when an issue was detected
	OriginalPodState  *v1.Pod
	Message           string
	DebugMessage      string
	Retryable         bool
	DeletionRequested bool
	Type              podIssueType
	Cause             armadaevents.KubernetesReason
}

type reconciliationIssue struct {
	InitialDetectionTime time.Time
	OriginalRunState     *job.RunState
}

type issue struct {
	CurrentPodState *v1.Pod
	RunIssue        *runIssue
}

type runIssue struct {
	JobId               string
	RunId               string
	PodIssue            *podIssue
	ReconciliationIssue *reconciliationIssue
	Reported            bool
}

type IssueHandler interface {
	HasIssue(runId string) bool
	DetectAndRegisterIssuesForFailedPod(pod *v1.Pod) (bool, error)
	BeginFailedPodReport(pod *v1.Pod) FailedPodReportAction
	EndFailedPodReport(pod *v1.Pod, sent bool)
}

// FailedPodReportAction tells an observation of a failed pod what it must do about the pod's failure.
type FailedPodReportAction int

const (
	// An issue or another observation handles the failure, or the pod is gone or already marked as
	// reported. The observation must do nothing.
	FailedPodReportHandledElsewhere FailedPodReportAction = iota
	// The observation handles the failure: it detects issues for the pod and, if there are none,
	// reports the failure itself. It must then call EndFailedPodReport.
	FailedPodReportOwned
	// The failure has been reported, but the pod might not be marked as reported. The observation
	// must only mark it.
	FailedPodReportSent
)

// failedPodReport records that an observation of a failed pod handles the failure, or has reported it.
type failedPodReport struct {
	podUID types.UID
	// An observation is detecting issues for the pod, or reporting its failure.
	inProgress bool
	// The failure has been reported. Kept until the pod is deleted or replaced.
	sent bool
}

type PodIssueHandler struct {
	clusterContext    executorContext.ClusterContext
	eventReporter     reporter.EventReporter
	pendingPodChecker podchecks.PodChecker
	failedPodChecker  failedpodchecks.RetryChecker
	stateChecksConfig configuration.StateChecksConfiguration
	classifier        *categorizer.Classifier
	debugRenderer     *reporter.DebugMessageRenderer

	stuckTerminatingPodExpiry time.Duration
	podKillTimeout            time.Duration

	// JobRunId -> PodIssue
	knownPodIssues map[string]*runIssue
	// JobRunId -> the job state reporter's handling of the run's failed pod. Guarded by podIssueMutex.
	failedPodReports map[string]*failedPodReport
	podIssueMutex    sync.Mutex
	// Run ids a terminated-run debug event has already been reported for. The event is diagnostic,
	// so losing this across an executor restart is acceptable.
	reportedTerminationDebugRunIds map[string]struct{}
	// Run ids of the pods that the executor deletes for a cancel request. The delete notice of the pod
	// removes the run id. The data is diagnostic, so its loss across an executor restart is acceptable.
	stopRequestedRunIds map[string]struct{}
	// The deletion deadline, by run id, for each managed pod that stops. The handler keeps the deadline
	// from an update notice, because the deletion timestamp of the delete notice is not the deadline.
	// The data is diagnostic, so its loss across an executor restart is acceptable.
	deletionDeadlines    map[string]time.Time
	terminationDebugLock sync.Mutex
	jobRunState          job.RunStateStore
	clock                clock.Clock
}

func NewPodIssuerHandler(
	jobRunState job.RunStateStore,
	clusterContext executorContext.ClusterContext,
	eventReporter reporter.EventReporter,
	stateChecksConfig configuration.StateChecksConfiguration,
	pendingPodChecker podchecks.PodChecker,
	failedPodChecker failedpodchecks.RetryChecker,
	stuckTerminatingPodExpiry time.Duration,
	podKillTimeout time.Duration,
	classifier *categorizer.Classifier,
	debugRenderer *reporter.DebugMessageRenderer,
) (*PodIssueHandler, error) {
	issueHandler := &PodIssueHandler{
		jobRunState:               jobRunState,
		clusterContext:            clusterContext,
		eventReporter:             eventReporter,
		pendingPodChecker:         pendingPodChecker,
		failedPodChecker:          failedPodChecker,
		stateChecksConfig:         stateChecksConfig,
		classifier:                classifier,
		debugRenderer:             debugRenderer,
		stuckTerminatingPodExpiry: stuckTerminatingPodExpiry,
		podKillTimeout:            podKillTimeout,
		knownPodIssues:            map[string]*runIssue{},
		failedPodReports:          map[string]*failedPodReport{},
		podIssueMutex:             sync.Mutex{},
		clock:                     clock.RealClock{},

		reportedTerminationDebugRunIds: map[string]struct{}{},
		stopRequestedRunIds:            map[string]struct{}{},
		deletionDeadlines:              map[string]time.Time{},
		terminationDebugLock:           sync.Mutex{},
	}

	_, err := clusterContext.AddPodEventHandler(cache.ResourceEventHandlerFuncs{
		// The informer delivers the pods that exist at the start of the executor as add notices, so
		// the handler also keeps the deadline of a pod that already stops.
		AddFunc: func(obj interface{}) {
			if pod, ok := obj.(*v1.Pod); ok {
				issueHandler.observeDeletionDeadline(pod)
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			newPod, ok := newObj.(*v1.Pod)
			if !ok {
				return
			}
			issueHandler.observeDeletionDeadline(newPod)
			// The informer can report a same-name replacement as an update without a delete.
			if oldPod, ok := oldObj.(*v1.Pod); ok && oldPod.UID != newPod.UID {
				issueHandler.forgetFailedPodReport(oldPod)
			}
		},
		DeleteFunc: func(obj interface{}) {
			// A deletion the watch missed arrives as a tombstone holding the last observed pod
			// state. That is good enough to measure termination, but too stale to judge whether the
			// deletion was unexpected, so it does not reach the issue detection below.
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				if pod, ok := tombstone.Obj.(*v1.Pod); ok {
					deadline, known := issueHandler.takeDeletionDeadline(util.ExtractJobRunId(pod))
					issueHandler.recordTerminationOverdue(pod, deadline, known)
					issueHandler.takeStopRequested(util.ExtractJobRunId(pod))
					issueHandler.forgetFailedPodReport(pod)
				}
				return
			}
			pod, ok := obj.(*v1.Pod)
			if !ok {
				log.Errorf("Failed to process pod event due to it being an unexpected type. Failed to process %+v", obj)
				return
			}
			deadline, known := issueHandler.takeDeletionDeadline(util.ExtractJobRunId(pod))
			issueHandler.recordTerminationOverdue(pod, deadline, known)
			// handleDeletedPod forgets the debug claim of the run, so the stopped pod is reported first.
			issueHandler.reportStoppedPod(pod, deadline)
			issueHandler.handleDeletedPod(pod)
		},
	})
	if err != nil {
		return nil, err
	}

	return issueHandler, nil
}

func (p *PodIssueHandler) HasIssue(runId string) bool {
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()

	if runId == "" {
		return false
	}

	_, exists := p.knownPodIssues[runId]
	return exists
}

func (p *PodIssueHandler) DetectAndRegisterFailedPodIssue(pod *v1.Pod) (bool, error) {
	if !util.IsManagedPod(pod) || pod.Status.Phase != v1.PodFailed {
		return false, nil
	}
	jobId := util.ExtractJobId(pod)
	runId := util.ExtractJobRunId(pod)

	podEvents, err := p.clusterContext.GetPodEvents(pod)
	if err != nil {
		return false, fmt.Errorf("Failed retrieving pod events for pod %s: %v", pod.Name, err)
	}

	isRetryable, message := p.failedPodChecker.IsRetryable(pod, podEvents)
	if !isRetryable {
		return false, nil
	}
	issue := p.newPodIssue(podIssue{
		OriginalPodState:  pod.DeepCopy(),
		Message:           message,
		DebugMessage:      p.debugRenderer.Render(pod, podEvents, reporter.TriggerPodFailed),
		Retryable:         true,
		DeletionRequested: false,
		Type:              FailedStartingUp,
	}, podEvents)
	return p.registerIssue(&runIssue{
		JobId:    jobId,
		RunId:    runId,
		PodIssue: issue,
		Reported: false,
	})
}

// BeginFailedPodReport decides which observation of a failed pod handles its failure. The job state
// reporter can observe the same pod more than once at a time: informer callbacks each run in their own
// goroutine, and the missing event reconciliation also reports pods. The first observation to begin
// owns the failure until it ends. Later observations do nothing, unless the failure was reported but
// the pod not marked as reported.
//
// An observation can hold an old copy of the pod. So the pod must still be in the informer cache,
// failed and not marked as reported. Otherwise, for example, the pod's issue might have been handled
// and the pod deleted after the observation started.
func (p *PodIssueHandler) BeginFailedPodReport(pod *v1.Pod) FailedPodReportAction {
	runId := util.ExtractJobRunId(pod)
	if runId == "" {
		// Not a pod Armada can register an issue for, so nothing to coordinate with.
		return FailedPodReportOwned
	}
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()

	if _, exists := p.knownPodIssues[runId]; exists {
		return FailedPodReportHandledElsewhere
	}
	report, exists := p.failedPodReports[runId]
	if exists && (report.podUID != pod.UID || report.inProgress || !report.sent) {
		return FailedPodReportHandledElsewhere
	}
	// Read under the lock, so that if the pod is still in the cache, its deletion or replacement is
	// handled after this report is recorded, and forgets it.
	current, err := p.clusterContext.GetPod(pod.Namespace, pod.Name)
	if err != nil || current.UID != pod.UID || current.Status.Phase != v1.PodFailed || util.HasCurrentStateBeenReported(current) {
		return FailedPodReportHandledElsewhere
	}
	if exists {
		return FailedPodReportSent
	}
	p.failedPodReports[runId] = &failedPodReport{podUID: pod.UID, inProgress: true}
	return FailedPodReportOwned
}

// EndFailedPodReport ends the handling begun by BeginFailedPodReport. sent says whether the failure
// was reported. If it was not, because an issue now handles it or the report failed, a later
// observation decides again.
func (p *PodIssueHandler) EndFailedPodReport(pod *v1.Pod, sent bool) {
	runId := util.ExtractJobRunId(pod)
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()
	report, exists := p.failedPodReports[runId]
	if !exists || report.podUID != pod.UID {
		return
	}
	report.inProgress = false
	report.sent = report.sent || sent
	if !report.sent {
		delete(p.failedPodReports, runId)
	}
}

// forgetFailedPodReport forgets the handling of a deleted pod's failure, and returns whether an
// observation handles it or has reported it.
func (p *PodIssueHandler) forgetFailedPodReport(pod *v1.Pod) bool {
	runId := util.ExtractJobRunId(pod)
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()
	report, exists := p.failedPodReports[runId]
	if !exists || report.podUID != pod.UID {
		return false
	}
	delete(p.failedPodReports, runId)
	return true
}

// DetectAndRegisterIssuesForFailedPod runs the failed pod detections in
// precedence order: the failed pod checks keep first claim on every pod while
// they are being deprecated in favour of categories, then the category delete
// action is considered.
func (p *PodIssueHandler) DetectAndRegisterIssuesForFailedPod(pod *v1.Pod) (bool, error) {
	issueAdded, err := p.DetectAndRegisterFailedPodIssue(pod)
	if issueAdded || err != nil {
		return issueAdded, err
	}
	return p.DetectAndRegisterDeleteActionIssue(pod)
}

// DetectAndRegisterDeleteActionIssue registers an issue for a failed pod whose
// matched category has action Delete.
func (p *PodIssueHandler) DetectAndRegisterDeleteActionIssue(pod *v1.Pod) (bool, error) {
	if !util.IsManagedPod(pod) || pod.Status.Phase != v1.PodFailed {
		return false, nil
	}
	podEvents, err := p.clusterContext.GetPodEvents(pod)
	if err != nil {
		// The events feed the debug message and the onPodEvents rules. Both
		// are best effort. The delete-first ordering is not. If the fetch
		// fails, classify and register without the events. The caller must
		// not report the failure while the pod still holds its name.
		log.Warnf("Failed retrieving pod events for pod %s: %v", pod.Name, err)
		podEvents = nil
	}
	// Classify with the extracted failure reason and the pod events. This
	// lets onPodError and onPodEvents rules match pods that never started a
	// container, for example kubelet admission rejections. Such pods have no
	// exit codes and no termination messages.
	failedReason := util.ExtractPodFailedReason(pod)
	classification := p.classifier.Classify(pod, failedReason, podEvents)
	if classification.Action != categorizer.PodFailureActionDelete {
		return false, nil
	}
	return p.registerIssue(&runIssue{
		JobId: util.ExtractJobId(pod),
		RunId: util.ExtractJobRunId(pod),
		PodIssue: &podIssue{
			OriginalPodState: pod.DeepCopy(),
			Message:          failedReason,
			DebugMessage:     p.debugRenderer.Render(pod, podEvents, reporter.TriggerPodFailed),
			Retryable:        false,
			Type:             DeleteActionFailure,
			Cause:            util.ExtractPodFailureCause(pod),
			Classification:   classification,
			DetectionTime:    p.clock.Now(),
		},
		Reported: false,
	})
}

func (p *PodIssueHandler) registerIssue(issue *runIssue) (bool, error) {
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()

	runId := issue.RunId
	if runId == "" {
		return false, fmt.Errorf("Not registering an issue for job %s as run id was empty", issue.JobId)
	}
	_, exists := p.knownPodIssues[issue.RunId]
	if !exists {
		description := "unknown issue type"
		if issue.PodIssue != nil {
			description = fmt.Sprintf("pod issue - type %d - %s", issue.PodIssue.Type, issue.PodIssue.Message)
		} else if issue.ReconciliationIssue != nil {
			description = "reconciliation issue"
		}

		log.Infof("Issue for job %s run %s is registered - %s", issue.JobId, issue.RunId, description)
		p.knownPodIssues[issue.RunId] = issue
		return true, nil
	} else {
		log.Warnf("Not registering an issue for job %s (runId %s) as it already has an issue set", issue.JobId, issue.RunId)
		return false, nil
	}
}

func (p *PodIssueHandler) attemptToRegisterIssue(issue *runIssue) {
	_, err := p.registerIssue(issue)
	if err != nil {
		log.Warn(err)
	}
}

func (p *PodIssueHandler) markIssuesResolved(issue *runIssue) {
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()
	log.Infof("Issue for job %s run %s is resolved", issue.JobId, issue.RunId)

	delete(p.knownPodIssues, issue.RunId)
}

func (p *PodIssueHandler) markIssueReported(issue *runIssue) {
	issue.Reported = true
}

func (p *PodIssueHandler) HandlePodIssues() {
	managedPods, err := p.clusterContext.GetBatchPods()
	if err != nil {
		log.WithError(err).Errorf("unable to handle pod issus as failed to load pods")
		return
	}
	p.detectPodIssues(managedPods)
	p.detectReconciliationIssues(managedPods)
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), time.Minute*2)
	defer cancel()
	p.handleKnownIssues(ctx)
}

func (p *PodIssueHandler) detectPodIssues(allManagedPods []*v1.Pod) {
	for _, pod := range allManagedPods {
		if p.HasIssue(util.ExtractJobRunId(pod)) {
			continue
		}
		if util.IsInTerminalState(pod) {
			// No need to detect issues on completed pods
			// This prevents us sending updates on pods that are already finished and reported
			continue
		}
		if pod.DeletionTimestamp != nil && pod.DeletionTimestamp.Add(p.stuckTerminatingPodExpiry).Before(p.clock.Now()) {
			if util.IsMarkedForDeletion(pod) {
				// If the executor marked the pod for deletion, make sure the deletion logic is handling the pod
				// However don't handle it as a pod issue, as we don't want to send events about pods we're deleting
				p.reportTerminationDebugIfOverdue(pod)
				p.clusterContext.DeletePods([]*v1.Pod{pod})
				continue
			}

			// pod is stuck in terminating phase, this sometimes happen on node failure
			// it is safer to produce failed event than retrying as the job might have run already
			issue := p.newPodIssue(podIssue{
				OriginalPodState: pod.DeepCopy(),
				Message:          "job couldn't shut down cleanly as pod stuck in terminating phase, this indicates a node issue",
				DebugMessage:     p.renderTerminationDebugMessage(pod, reporter.TriggerStuckTerminating),
				Retryable:        false,
				Type:             StuckTerminating,
			}, nil)

			p.attemptToRegisterIssue(&runIssue{
				JobId:    util.ExtractJobId(pod),
				RunId:    util.ExtractJobRunId(pod),
				PodIssue: issue,
			})
		} else if p.hasExceededActiveDeadline(pod) {
			// Pod has past its active deadline seconds + some buffer.
			// As the pod is still here it means the kubelet is unable to kill it for some reason.
			// Start cleaning it up - which will eventually be force killed
			issue := p.newPodIssue(podIssue{
				OriginalPodState: pod.DeepCopy(),
				Message:          "pod has exceeded active deadline seconds",
				DebugMessage:     p.renderTerminationDebugMessage(pod, reporter.TriggerActiveDeadlineExceeded),
				Retryable:        false,
				Type:             ActiveDeadlineExceeded,
			}, nil)

			p.attemptToRegisterIssue(&runIssue{
				JobId:    util.ExtractJobId(pod),
				RunId:    util.ExtractJobRunId(pod),
				PodIssue: issue,
			})
		} else if pod.Status.Phase == v1.PodUnknown || pod.Status.Phase == v1.PodPending {

			podEvents, err := p.clusterContext.GetPodEvents(pod)
			if err != nil {
				log.Errorf("Unable to get pod events for pod %s: %v", pod.Name, err)
			}

			action, cause, podCheckMessage := p.pendingPodChecker.GetAction(pod, podEvents)

			if action != podchecks.ActionWait {
				retryable := action == podchecks.ActionRetry
				message := createStuckPodMessage(retryable, podCheckMessage)
				debugMessage := p.debugRenderer.Render(pod, podEvents, reporter.TriggerPodFailed)
				podIssueType := StuckStartingUp
				if cause == podchecks.NoNodeAssigned {
					podIssueType = UnableToSchedule
				}

				log.Infof("Found issue with pod %s in namespace %s: %s", pod.Name, pod.Namespace, message)

				issue := p.newPodIssue(podIssue{
					OriginalPodState: pod.DeepCopy(),
					Message:          message,
					DebugMessage:     debugMessage,
					Retryable:        retryable,
					Type:             podIssueType,
				}, podEvents)
				p.attemptToRegisterIssue(&runIssue{
					JobId:    util.ExtractJobId(pod),
					RunId:    util.ExtractJobRunId(pod),
					PodIssue: issue,
				})
			}
		}
	}
}

// This path is otherwise silent: the pod is being deleted deliberately, so nothing else reports on it.
//
// Triggered by the escalation deadline rather than by evidence of a force delete, which can lag the
// deadline by the repeat-deletion debounce and often only lands as the pod disappears.
func (p *PodIssueHandler) reportTerminationDebugIfOverdue(pod *v1.Pod) {
	if pod.DeletionTimestamp == nil {
		return
	}
	if !p.clock.Now().After(pod.DeletionTimestamp.Add(p.podKillTimeout)) {
		return
	}
	runId := util.ExtractJobRunId(pod)
	if runId == "" {
		return
	}
	p.queueTerminationDebug(pod, runId, p.renderTerminationDebugMessage(pod, reporter.TriggerStuckTerminating))
}

// RecordStopRequested records a pod that the executor deletes for a cancel request.
func (p *PodIssueHandler) RecordStopRequested(pod *v1.Pod) {
	runId := util.ExtractJobRunId(pod)
	if runId == "" {
		return
	}
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()
	p.stopRequestedRunIds[runId] = struct{}{}
}

func (p *PodIssueHandler) takeStopRequested(runId string) bool {
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()

	_, recorded := p.stopRequestedRunIds[runId]
	delete(p.stopRequestedRunIds, runId)
	return recorded
}

// reportStoppedPod runs at the delete notice of a pod. For a pod that the executor deleted for a cancel
// request, it reports the pod state when an app container did not exit with 0 or 143. A clean shutdown
// has nothing to diagnose, and a mass cancellation deletes many pods. A pod whose state the executor
// already reported ended on its own before the delete, so it keeps the payload of that report.
func (p *PodIssueHandler) reportStoppedPod(pod *v1.Pod, deadline time.Time) {
	runId := util.ExtractJobRunId(pod)
	if !p.takeStopRequested(runId) || util.IsShutdownClean(pod) || util.IsPodFinishedAndReported(pod) {
		return
	}
	p.queueTerminationDebug(pod, runId, p.debugRenderer.RenderStopped(pod, p.terminationPodEvents(pod), deadline))
}

// observeDeletionDeadline keeps the deletion deadline of a managed pod that stops. A state with a
// grace period of 0 comes from a final delete or a force delete. Its deletion timestamp is the time of
// that delete or, before Kubernetes 1.33, the request time. So the handler ignores it and keeps the
// earlier deadline.
func (p *PodIssueHandler) observeDeletionDeadline(pod *v1.Pod) {
	runId := util.ExtractJobRunId(pod)
	stopping := pod.DeletionTimestamp != nil
	hasGracePeriod := pod.DeletionGracePeriodSeconds != nil && *pod.DeletionGracePeriodSeconds > 0
	if !util.IsManagedPod(pod) || runId == "" || !stopping || !hasGracePeriod {
		return
	}
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()

	p.deletionDeadlines[runId] = pod.DeletionTimestamp.Time
}

func (p *PodIssueHandler) takeDeletionDeadline(runId string) (time.Time, bool) {
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()

	deadline, known := p.deletionDeadlines[runId]
	delete(p.deletionDeadlines, runId)
	return deadline, known
}

// queueTerminationDebug sends the termination debug event of a run once. It queues the event, because a
// node failure or a mass cancellation gives many pods at once, and the issue loop and the informer
// handler must not wait for a send for each pod.
func (p *PodIssueHandler) queueTerminationDebug(pod *v1.Pod, runId string, debugMessage string) {
	// The event carries only the payload. The renderer gives no payload when debug capture is disabled.
	if debugMessage == "" || !p.claimRunForTerminationDebug(runId) {
		return
	}
	debugEvent, err := reporter.CreateJobRunTerminatedDebugEvent(pod, debugMessage)
	if err != nil {
		log.Errorf("Failed creating debug event for pod %s: %v", pod.Name, err)
		return
	}
	p.eventReporter.QueueEvent(reporter.EventMessage{Event: debugEvent, JobRunId: runId}, func(err error) {
		if err != nil {
			log.Errorf("Failed reporting debug event for pod %s: %v", pod.Name, err)
		}
	})
}

// Returns true the first time it is called for a run id. A pod that will not terminate is
// re-detected on every pod issue handling interval.
func (p *PodIssueHandler) claimRunForTerminationDebug(runId string) bool {
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()

	if _, reported := p.reportedTerminationDebugRunIds[runId]; reported {
		return false
	}
	p.reportedTerminationDebugRunIds[runId] = struct{}{}
	return true
}

func (p *PodIssueHandler) forgetTerminationDebug(runId string) {
	p.terminationDebugLock.Lock()
	defer p.terminationDebugLock.Unlock()
	delete(p.reportedTerminationDebugRunIds, runId)
}

func (p *PodIssueHandler) renderTerminationDebugMessage(pod *v1.Pod, trigger reporter.DebugTrigger) string {
	return p.debugRenderer.Render(pod, p.terminationPodEvents(pod), trigger)
}

func (p *PodIssueHandler) terminationPodEvents(pod *v1.Pod) []*v1.Event {
	podEvents, err := p.clusterContext.GetPodEvents(pod)
	if err != nil {
		// The events are the richest part of the payload but the pod, node and termination state
		// still diagnose a stuck teardown, so render without them.
		log.Warnf("Failed retrieving pod events for terminating pod %s: %v", pod.Name, err)
		return nil
	}
	return podEvents
}

// Returns true if the pod has been running longer than its activeDeadlineSeconds + grace period
func (p *PodIssueHandler) hasExceededActiveDeadline(pod *v1.Pod) bool {
	if pod.Spec.ActiveDeadlineSeconds == nil {
		return false
	}

	// Using StartTime here, as kubernetes bases its activeDeadlineSeconds check on the StartTime also
	startTime := pod.Status.StartTime
	if startTime == nil || startTime.Time.IsZero() {
		return false
	}
	currentRunTimeSeconds := time.Now().Sub(startTime.Time).Seconds()

	podTerminationGracePeriodSeconds := float64(0)
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		podTerminationGracePeriodSeconds = float64(*pod.Spec.TerminationGracePeriodSeconds)
	}
	deadline := float64(*pod.Spec.ActiveDeadlineSeconds) + podTerminationGracePeriodSeconds + p.stuckTerminatingPodExpiry.Seconds()
	return currentRunTimeSeconds > deadline
}

func (p *PodIssueHandler) handleKnownIssues(ctx *armadacontext.Context) {
	// Load the pods after the snapshot, so an issue's pod is in the list whenever it still exists.
	knownIssues := p.knownIssuesSnapshot()
	managedPods, err := p.clusterContext.GetBatchPods()
	if err != nil {
		log.WithError(err).Errorf("unable to handle pod issues as failed to load pods")
		return
	}
	// Make issues from pods + issues
	issues := createIssues(managedPods, knownIssues)
	util.ProcessItemsWithThreadPool(ctx, 20, issues, p.handleRunIssue)
}

// knownIssuesSnapshot returns the known issues, so they can be handled while new issues are registered.
// Only the collection is copied; the issues are shared with knownPodIssues.
func (p *PodIssueHandler) knownIssuesSnapshot() []*runIssue {
	p.podIssueMutex.Lock()
	defer p.podIssueMutex.Unlock()
	return slices.Collect(maps.Values(p.knownPodIssues))
}

func createIssues(managedPods []*v1.Pod, runIssues []*runIssue) []*issue {
	podsByRunId := make(map[string]*v1.Pod, len(managedPods))

	for _, pod := range managedPods {
		runId := util.ExtractJobRunId(pod)
		if runId != "" {
			podsByRunId[runId] = pod
		} else {
			log.Warnf("failed to find run id for pod %s", pod.Name)
		}
	}

	result := make([]*issue, 0, len(runIssues))

	for _, runIssue := range runIssues {
		relatedPod := podsByRunId[runIssue.RunId]
		result = append(result, &issue{CurrentPodState: relatedPod, RunIssue: runIssue})
	}

	return result
}

func (p *PodIssueHandler) handleRunIssue(issue *issue) {
	if issue == nil || issue.RunIssue == nil {
		log.Warnf("issue found with missing issue details")
		return
	}
	if issue.RunIssue.PodIssue != nil {
		p.handlePodIssue(issue)
	} else if issue.RunIssue.ReconciliationIssue != nil {
		p.handleReconciliationIssue(issue)
	} else {
		log.Warnf("issue found with no issue details set for job %s run %s", issue.RunIssue.JobId, issue.RunIssue.RunId)
		p.markIssuesResolved(issue.RunIssue)
	}
}

func (p *PodIssueHandler) handlePodIssue(issue *issue) {
	hasSelfResolved := hasPodIssueSelfResolved(issue)
	if hasSelfResolved {
		log.Infof("Issue for job %s run %s has self resolved", issue.RunIssue.JobId, issue.RunIssue.RunId)
		p.markIssuesResolved(issue.RunIssue)
		return
	}

	if issue.RunIssue.PodIssue.Type == DeleteActionFailure {
		p.handleDeleteActionFailure(issue)
		return
	}

	if issue.RunIssue.PodIssue.Retryable {
		p.handleRetryableJobIssue(issue)
	} else {
		p.handleNonRetryableJobIssue(issue)
	}
}

// For non-retryable issues we must:
//   - Report JobUnableToScheduleEvent if the issue is a startup issue
//   - Report JobFailedEvent
//
// Once that is done we are free to cleanup the pod
func (p *PodIssueHandler) handleNonRetryableJobIssue(issue *issue) {
	if !issue.RunIssue.Reported {
		log.Infof("Handling non-retryable issue detected for job %s run %s", issue.RunIssue.JobId, issue.RunIssue.RunId)
		podIssue := issue.RunIssue.PodIssue
		classification := podIssue.Classification
		if !p.reportPodIssueFailure(issue, classification.Category, classification.Subcategory, classification.AppendHint(podIssue.Message)) {
			return
		}
	}

	if issue.CurrentPodState != nil {
		p.clusterContext.DeletePods([]*v1.Pod{issue.CurrentPodState})
		issue.RunIssue.PodIssue.DeletionRequested = true
	} else {
		p.markIssuesResolved(issue.RunIssue)
	}
}

// newPodIssue returns the issue with its category, set when the executor detects the issue. Every detection creates
// its issue here, except the Delete-action detection. That detection categorizes the pod before it creates an issue,
// because the action decides whether an issue exists. So no issue reaches a handler without a category. Armada gives
// the failures that it detects itself the built-in category internal. The classifier categorizes the other failures
// from the pod, the message of the issue and the events that the detection read.
func (p *PodIssueHandler) newPodIssue(issue podIssue, events []*v1.Event) *podIssue {
	if sub := internalSubcategoryForPodIssueType(issue.Type); sub != "" {
		issue.Classification = categorizer.ClassifyResult{
			Category:    errormatch.CategoryInternal,
			Subcategory: sub,
			Action:      categorizer.PodFailureActionRetain,
		}
		return &issue
	}
	issue.Classification = p.classifier.Classify(issue.OriginalPodState, issue.Message, events)
	return &issue
}

// internalSubcategoryForPodIssueType returns the internal failure subcategory
// for Armada-detected structural pod issues. It returns "" for StuckStartingUp,
// UnableToSchedule, and FailedStartingUp, whose cause (e.g. image pull, scheduling)
// the operator categorizer should attribute instead.
func internalSubcategoryForPodIssueType(t podIssueType) string {
	switch t {
	case StuckTerminating:
		return errormatch.SubcategoryStuckTerminating
	case ExternallyDeleted:
		return errormatch.SubcategoryExternallyDeleted
	case ErrorDuringIssueHandling:
		return errormatch.SubcategoryIssueHandlerError
	case ActiveDeadlineExceeded:
		return errormatch.SubcategoryActiveDeadline
	default:
		return ""
	}
}

// handleDeleteActionFailure deletes a failed pod whose category action is
// Delete and reports the terminal categorized failure only once the pod is
// confirmed gone from the cluster. The report is what triggers a scheduler
// retry, so this ordering guarantees the retry can never collide with the old
// pod's name. A pod that cannot be deleted within stuckTerminatingPodExpiry is
// instead failed terminally as an internal stuck-terminating error, which is
// safer than leaving the job invisible forever. The issue stays registered
// until the pod is actually gone, so the report fires exactly once and the
// lingering pod cannot be re-detected as a fresh failure.
func (p *PodIssueHandler) handleDeleteActionFailure(issue *issue) {
	podIssue := issue.RunIssue.PodIssue

	if issue.CurrentPodState == nil {
		if !issue.RunIssue.Reported {
			p.reportPodIssueFailure(issue, podIssue.Classification.Category, podIssue.Classification.Subcategory,
				podIssue.Classification.AppendHint(podIssue.Message))
		}
		if issue.RunIssue.Reported {
			p.markIssuesResolved(issue.RunIssue)
		}
		return
	}

	if !issue.RunIssue.Reported {
		deleteStartedAt := podIssue.DetectionTime
		if issue.CurrentPodState.DeletionTimestamp != nil {
			deleteStartedAt = issue.CurrentPodState.DeletionTimestamp.Time
		}
		if deleteStartedAt.Add(p.stuckTerminatingPodExpiry).Before(p.clock.Now()) {
			// Re-render against the pod as it is now, so the failure carries why the delete did not
			// take effect. This is strictly richer than what was captured at detection time.
			podIssue.DebugMessage = p.renderTerminationDebugMessage(issue.CurrentPodState, reporter.TriggerUndeletable)
			// A failed escalation report must still allow deletion to proceed.
			p.reportPodIssueFailure(issue, errormatch.CategoryInternal, errormatch.SubcategoryStuckTerminating,
				podIssue.Message+"\n\nThe failed pod could not be deleted, so the job is failed rather than retried.")
		}
	}

	err := p.clusterContext.DeletePodWithCondition(issue.CurrentPodState, func(pod *v1.Pod) bool {
		return pod.Status.Phase == v1.PodFailed
	}, true)
	if err != nil {
		log.Errorf("Failed to delete failed pod of job %s because %s", issue.RunIssue.JobId, err)
		return
	}
	podIssue.DeletionRequested = true
}

// reportPodIssueFailure reports the original pod's failure synchronously. It marks the issue
// reported only on success; callers decide whether a failed report prevents deletion.
func (p *PodIssueHandler) reportPodIssueFailure(issue *issue, category string, subcategory string, message string) bool {
	podIssue := issue.RunIssue.PodIssue
	clusterId := p.clusterContext.GetClusterId()
	failedEvent, err := reporter.CreateJobFailedEvent(
		podIssue.OriginalPodState,
		message,
		podIssue.Cause,
		podIssue.DebugMessage,
		util.ExtractFailedPodContainerStatuses(podIssue.OriginalPodState, clusterId),
		clusterId,
		category,
		subcategory,
	)
	if err != nil {
		log.Errorf("Failed to create failed event for job %s because %s", issue.RunIssue.JobId, err)
		return false
	}
	err = p.eventReporter.Report([]reporter.EventMessage{{Event: failedEvent, JobRunId: issue.RunIssue.RunId}})
	if err != nil {
		log.Errorf("Failed to report failed event for job %s because %s", issue.RunIssue.JobId, err)
		return false
	}
	// Increment only after successful Report so failed sends do not inflate the counter.
	// RecordJobFailure is a no-op for an empty category.
	metrics.RecordJobFailure(category, subcategory)
	p.markIssueReported(issue.RunIssue)
	return true
}

// For retryable issues we must:
//   - Report JobReturnLeaseEvent, carrying the pod error classification when a rule matches
//
// If the pod becomes Running/Completed/Failed in the middle of being deleted - swap this issue to a nonRetryableIssue where it will be Failed
func (p *PodIssueHandler) handleRetryableJobIssue(issue *issue) {
	log.Infof("Handling retryable issue for job %s run %s", issue.RunIssue.JobId, issue.RunIssue.RunId)
	if issue.CurrentPodState != nil {
		if issue.RunIssue.PodIssue.OriginalPodState.Status.Phase == v1.PodPending && issue.CurrentPodState.Status.Phase != v1.PodPending {
			p.markIssuesResolved(issue.RunIssue)
			if issue.RunIssue.PodIssue.DeletionRequested {
				handlingError := p.newPodIssue(podIssue{
					OriginalPodState: issue.RunIssue.PodIssue.OriginalPodState,
					Message: fmt.Sprintf("Pod unexpectedly started up after delete was called.\n\nDelete was originally called to handle issue:\n%s",
						issue.RunIssue.PodIssue.Message),
					Retryable:         false,
					DeletionRequested: false,
					Type:              ErrorDuringIssueHandling,
					Cause:             armadaevents.KubernetesReason_AppError,
				}, nil)
				p.attemptToRegisterIssue(&runIssue{
					JobId:    issue.RunIssue.JobId,
					RunId:    issue.RunIssue.RunId,
					PodIssue: handlingError,
				})
			}
			return
		}

		err := p.clusterContext.DeletePodWithCondition(issue.CurrentPodState, func(pod *v1.Pod) bool {
			return pod.Status.Phase == issue.RunIssue.PodIssue.OriginalPodState.Status.Phase
		}, true)
		if err != nil {
			log.Errorf("Failed to delete pod of running job %s because %s", issue.RunIssue.JobId, err)
			return
		} else {
			issue.RunIssue.PodIssue.DeletionRequested = true
		}
	} else {
		// TODO
		// When we have our own internal state - we don't need to wait for the pod deletion to complete
		// We can just mark is to delete in our state and return the lease
		jobRunAttempted := issue.RunIssue.PodIssue.Type != UnableToSchedule
		classification := issue.RunIssue.PodIssue.Classification

		returnLeaseEvent, err := reporter.CreateReturnLeaseEvent(
			issue.RunIssue.PodIssue.OriginalPodState,
			classification.AppendHint(issue.RunIssue.PodIssue.Message),
			issue.RunIssue.PodIssue.DebugMessage,
			p.clusterContext.GetClusterId(),
			jobRunAttempted,
			classification.Category,
			classification.Subcategory,
		)
		if err != nil {
			log.Errorf("Failed to create return lease event for job %s because %s", issue.RunIssue.JobId, err)
			return
		}

		err = p.eventReporter.Report([]reporter.EventMessage{{Event: returnLeaseEvent, JobRunId: issue.RunIssue.RunId}})
		if err != nil {
			log.Errorf("Failed to return lease for job %s because %s", issue.RunIssue.JobId, err)
			return
		}
		// Record only after a successful Report so failed sends do not inflate the counter.
		metrics.RecordJobFailure(classification.Category, classification.Subcategory)
		p.markIssuesResolved(issue.RunIssue)
	}
}

func hasPodIssueSelfResolved(issue *issue) bool {
	if issue == nil || issue.RunIssue == nil || issue.RunIssue.PodIssue == nil {
		return true
	}

	isStuckStartingUpAndResolvable := issue.RunIssue.PodIssue.Type == StuckStartingUp &&
		(issue.RunIssue.PodIssue.Retryable || (!issue.RunIssue.PodIssue.Retryable && !issue.RunIssue.Reported))
	if issue.RunIssue.PodIssue.Type == UnableToSchedule || isStuckStartingUpAndResolvable {
		// If pod has disappeared - don't consider it resolved as we still need to report the issue
		if issue.CurrentPodState == nil {
			return false
		}

		// Pod has started up and we haven't tried to delete the pod yet - so resolve the issue
		if issue.CurrentPodState.Status.Phase != v1.PodPending && !issue.RunIssue.PodIssue.DeletionRequested {
			return true
		}
	}

	return false
}

func createStuckPodMessage(retryable bool, originalMessage string) string {
	if retryable {
		return fmt.Sprintf("Unable to start pod.\n%s", originalMessage)
	}
	return fmt.Sprintf("Unable to start pod - encountered an unrecoverable problem.\n%s", originalMessage)
}

// recordTerminationOverdue records the time from the deletion deadline of a pod to its delete notice. The delete
// notice holds no deadline, so the caller passes the deadline of an earlier notice, and nothing is recorded
// without one. Every stopping pod is measured, so the value shows kubelet and node behaviour, not only the pods
// that the executor force deletes.
func (p *PodIssueHandler) recordTerminationOverdue(pod *v1.Pod, deadline time.Time, known bool) {
	if !known {
		return
	}
	metrics.RecordPodTerminationOverdue(util.ExtractPool(pod), p.clock.Now().Sub(deadline))
}

func (p *PodIssueHandler) handleDeletedPod(pod *v1.Pod) {
	p.forgetTerminationDebug(util.ExtractJobRunId(pod))
	// The pod can be deleted after the job state reporter reported its failure, but before the pod
	// was marked as reported. The deletion then only looks unexpected.
	failureHandledByReporter := p.forgetFailedPodReport(pod)

	jobId := util.ExtractJobId(pod)
	if jobId != "" {
		isUnexpectedDeletion := !util.IsMarkedForDeletion(pod) && !util.IsPodFinishedAndReported(pod)
		if isUnexpectedDeletion && failureHandledByReporter {
			log.Infof("Pod of job %s run %s was deleted after its failure was reported, so it was not deleted unexpectedly", jobId, util.ExtractJobRunId(pod))
		} else if isUnexpectedDeletion {
			issue := p.newPodIssue(podIssue{
				OriginalPodState: pod.DeepCopy(),
				Message:          "Pod was unexpectedly deleted",
				// Who deleted the pod is answered by the node - a drain, an eviction or a
				// foreign preemption. The pod is already gone, but its events and its node are
				// still in the informer caches.
				DebugMessage: p.renderTerminationDebugMessage(pod, reporter.TriggerExternallyDeleted),
				Retryable:    false,
				Type:         ExternallyDeleted,
			}, nil)
			p.attemptToRegisterIssue(&runIssue{
				JobId:    jobId,
				RunId:    util.ExtractJobRunId(pod),
				PodIssue: issue,
			})
		}
	}
}

func (p *PodIssueHandler) handleReconciliationIssue(issue *issue) {
	if issue.RunIssue.ReconciliationIssue == nil {
		log.Warnf("unexpected trying to process an issue as a reconciliation issue for job %s run %s", issue.RunIssue.JobId, issue.RunIssue.RunId)
		p.markIssuesResolved(issue.RunIssue)
		return
	}

	currentRunState := p.jobRunState.Get(issue.RunIssue.RunId)
	if currentRunState == nil {
		// No run for the run id - so there isn't a reconciliation issue
		p.markIssuesResolved(issue.RunIssue)
		return
	}

	if issue.CurrentPodState != nil {
		p.markIssuesResolved(issue.RunIssue)
		return
	}

	if issue.RunIssue.ReconciliationIssue.OriginalRunState.Phase != currentRunState.Phase || currentRunState.CancelRequested {
		// State of the run has changed - resolve
		// If there is still an issue, it'll be re-detected
		p.markIssuesResolved(issue.RunIssue)
		return
	}

	timeSinceInitialDetection := p.clock.Now().Sub(issue.RunIssue.ReconciliationIssue.InitialDetectionTime)

	// If there is an active run and the associated pod has been missing for more than a given time period, report the run as failed
	if currentRunState.Phase == job.Active && timeSinceInitialDetection > p.stateChecksConfig.DeadlineForActivePodConsideredMissing {
		log.Infof("Pod missing for active run  detected for job %s run %s", issue.RunIssue.JobId, issue.RunIssue.RunId)

		event, err := reporter.CreateMinimalJobFailedEvent(
			currentRunState.Meta.JobId,
			issue.RunIssue.RunId,
			currentRunState.Meta.JobSet,
			currentRunState.Meta.Queue,
			p.clusterContext.GetClusterId(),
			"Pod is unexpectedly missing in Kubernetes",
			errormatch.CategoryInternal,
			errormatch.SubcategoryPodMissing,
		)
		if err != nil {
			log.Errorf("failed to create job failed event because %s", err)
			return
		}

		err = p.eventReporter.Report([]reporter.EventMessage{{Event: event, JobRunId: issue.RunIssue.RunId}})
		if err != nil {
			log.Errorf("Failure to report failed event %+v because %s", event, err)
			return
		}

		p.markIssueReported(issue.RunIssue)
		p.markIssuesResolved(issue.RunIssue)
	} else if currentRunState.Phase == job.SuccessfulSubmission && timeSinceInitialDetection > p.stateChecksConfig.DeadlineForSubmittedPodConsideredMissing {
		// If a pod hasn't shown up after a successful submission for a given time period, delete it from the run state
		// This will cause it to be re-leased and submitted again
		// If the issue is we are out of sync with kubernetes, the second submission will fail and kill the job
		p.jobRunState.Delete(currentRunState.Meta.RunId)
		p.markIssuesResolved(issue.RunIssue)
	}
}

func (p *PodIssueHandler) detectReconciliationIssues(pods []*v1.Pod) {
	runs := p.jobRunState.GetAllWithFilter(func(state *job.RunState) bool {
		return (state.Phase == job.Active || state.Phase == job.SuccessfulSubmission) && !state.CancelRequested
	})

	runIdsToPod := make(map[string]*v1.Pod, len(pods))
	for _, pod := range pods {
		runId := util.ExtractJobRunId(pod)
		if runId != "" {
			runIdsToPod[runId] = pod
		}
	}

	for _, run := range runs {
		_, present := runIdsToPod[run.Meta.RunId]
		if !present {
			if p.HasIssue(run.Meta.RunId) {
				continue
			}
			p.attemptToRegisterIssue(&runIssue{
				JobId: run.Meta.JobId,
				RunId: run.Meta.RunId,
				ReconciliationIssue: &reconciliationIssue{
					InitialDetectionTime: p.clock.Now(),
					OriginalRunState:     run.DeepCopy(),
				},
			})
		}
	}
}
