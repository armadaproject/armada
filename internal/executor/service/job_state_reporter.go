package service

import (
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/tools/cache"

	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/executor/categorizer"
	clusterContext "github.com/armadaproject/armada/internal/executor/context"
	domain2 "github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/metrics"
	"github.com/armadaproject/armada/internal/executor/metrics/startupmetrics"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/reporter/startup"
	"github.com/armadaproject/armada/internal/executor/util"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

type JobStateReporter struct {
	eventReporter   reporter.EventReporter
	clusterContext  clusterContext.ClusterContext
	podIssueHandler IssueHandler
	classifier      *categorizer.Classifier
	debugRenderer   *reporter.DebugMessageRenderer
	// Nil when start-up timing capture is disabled, so no pod events are fetched for running pods.
	startUpTimings *startup.Timings
	// Nil when the start-up metrics are disabled, in which case no breakdown is summarised.
	startUpMetrics *startupmetrics.Recorder
	// Runtime above which a failed pod's debug data is captured. See shouldCaptureFailureDebug.
	minAppContainerRuntimeForFailureDebug time.Duration
}

func NewJobStateReporter(
	clusterContext clusterContext.ClusterContext,
	eventReporter reporter.EventReporter,
	podIssueHandler IssueHandler,
	classifier *categorizer.Classifier,
	debugRenderer *reporter.DebugMessageRenderer,
	startUpTimings *startup.Timings,
	startUpMetrics *startupmetrics.Recorder,
	minAppContainerRuntimeForFailureDebug time.Duration,
) (*JobStateReporter, error) {
	stateReporter := &JobStateReporter{
		eventReporter:                         eventReporter,
		clusterContext:                        clusterContext,
		podIssueHandler:                       podIssueHandler,
		classifier:                            classifier,
		debugRenderer:                         debugRenderer,
		startUpTimings:                        startUpTimings,
		startUpMetrics:                        startUpMetrics,
		minAppContainerRuntimeForFailureDebug: minAppContainerRuntimeForFailureDebug,
	}

	_, err := clusterContext.AddPodEventHandler(stateReporter.podEventHandler())
	if err != nil {
		return nil, err
	}

	return stateReporter, nil
}

func (stateReporter *JobStateReporter) podEventHandler() cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			pod, ok := obj.(*v1.Pod)
			if !ok {
				log.Errorf("Failed to process pod event due to it being an unexpected type. Failed to process %+v", obj)
				return
			}
			go stateReporter.reportCurrentStatus(pod)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldPod, ok := oldObj.(*v1.Pod)
			if !ok {
				log.Errorf("Failed to process pod event due to it being an unexpected type. Failed to process %+v", oldObj)
				return
			}
			newPod, ok := newObj.(*v1.Pod)
			if !ok {
				log.Errorf("Failed to process pod event due to it being an unexpected type. Failed to process %+v", newObj)
				return
			}
			go stateReporter.reportStatusUpdate(oldPod, newPod)
		},
	}
}

func (stateReporter *JobStateReporter) reportStatusUpdate(old *v1.Pod, new *v1.Pod) {
	// Don't report status if the pod phase didn't change
	if old.Status.Phase == new.Status.Phase {
		return
	}
	// Don't report status change for pods Armada is deleting
	// This prevents reporting JobFailed when we delete a pod - for example due to cancellation
	if util.IsMarkedForDeletion(new) {
		log.Infof("not sending event to report pod %s moving into phase %s as pod is marked for deletion", new.Name, new.Status.Phase)
		return
	}
	stateReporter.reportCurrentStatus(new)
}

// Two kinds of failure are worth the debug data: a pod whose app container never started, where the
// reason the workload never ran is otherwise lost, and a pod that failed after running for a while,
// where the exit code alone does not explain what happened. A container that failed quickly in
// between is an ordinary application error.
func (stateReporter *JobStateReporter) shouldCaptureFailureDebug(pod *v1.Pod) bool {
	if !util.HasAppContainerStarted(pod) {
		return true
	}
	return util.LongestAppContainerRunDuration(pod) >= stateReporter.minAppContainerRuntimeForFailureDebug
}

func (stateReporter *JobStateReporter) reportCurrentStatus(pod *v1.Pod) {
	if !util.IsManagedPod(pod) {
		return
	}
	if util.HasCurrentStateBeenReported(pod) {
		return
	}

	// Set when this observation handles a failed pod's failure. It must be called once the failure is
	// reported, or cannot be.
	endFailedPodReport := func(sent bool) {}
	if pod.Status.Phase == v1.PodFailed {
		switch stateReporter.podIssueHandler.BeginFailedPodReport(pod) {
		case FailedPodReportHandledElsewhere:
			return
		case FailedPodReportSent:
			stateReporter.markFailureReported(pod)
			return
		}
		endFailedPodReport = func(sent bool) { stateReporter.podIssueHandler.EndFailedPodReport(pod, sent) }
	}

	var classifyResult categorizer.ClassifyResult
	var debugMessage string
	var startUpInfo *armadaevents.PodStartUpInfo
	if pod.Status.Phase == v1.PodRunning && stateReporter.startUpTimings != nil {
		podEvents, err := stateReporter.clusterContext.GetPodEvents(pod)
		if err != nil {
			log.Errorf("Failed retrieving pod events for pod %s: %v", pod.Name, err)
		}
		node, err := stateReporter.clusterContext.GetNode(pod.Spec.NodeName)
		if err != nil {
			// Only used to fill in image sizes, so the rest of the start up info is still worth reporting without it.
			log.Warnf("Failed retrieving node %s for pod %s: %v", pod.Spec.NodeName, pod.Name, err)
			node = nil
		}
		startUpInfo = stateReporter.startUpTimings.Measure(pod, node, podEvents)
	}
	if pod.Status.Phase == v1.PodFailed {
		podEvents, err := stateReporter.clusterContext.GetPodEvents(pod)
		if err != nil {
			// The pod's own state is still worth classifying and describing without them.
			log.Errorf("Failed retrieving pod events for pod %s: %v", pod.Name, err)
		}
		// Classify with the same inputs as the delete action check of the issue handler, so that both give the same
		// category for the pod, whatever the action of the category.
		classifyResult = stateReporter.classifier.Classify(pod, util.ExtractPodFailedReason(pod), podEvents)

		issueAdded, err := stateReporter.podIssueHandler.DetectAndRegisterIssuesForFailedPod(pod)
		if issueAdded || stateReporter.podIssueHandler.HasIssue(util.ExtractJobRunId(pod)) {
			// Pod being handled by issue handler
			endFailedPodReport(false)
			return
		}
		if err != nil {
			log.Errorf("Failed detecting issue on failed pod %s(%s) - %v", pod.Name, util.ExtractJobRunId(pod), err)
			// Don't return here, as it is very important we don't block reporting a terminal event (failed)
		}

		if stateReporter.shouldCaptureFailureDebug(pod) {
			debugMessage = stateReporter.debugRenderer.Render(pod, podEvents, reporter.TriggerPodFailed)
		}
	}

	event, err := reporter.CreateEventForCurrentState(pod, stateReporter.clusterContext.GetClusterId(), classifyResult, debugMessage, startUpInfo)
	if err != nil {
		log.Errorf("Failed to report event: %v", err)
		endFailedPodReport(false)
		return
	}

	stateReporter.eventReporter.QueueEvent(reporter.EventMessage{Event: event, JobRunId: util.ExtractJobRunId(pod)}, func(err error) {
		if err != nil {
			log.Errorf("Failed to report event: %s", err)
			endFailedPodReport(false)
			return
		}
		// A later observation only marks the pod as reported if this observation cannot.
		endFailedPodReport(true)
		// Increment only after successful emission so failed sends do not inflate the counter.
		// RecordJobFailure is a no-op for non-failure phases and for nil classifiers (empty category).
		metrics.RecordJobFailure(classifyResult.Category, classifyResult.Subcategory)
		stateReporter.startUpMetrics.Record(pod, startUpInfo)

		if util.IsReportingPhaseRequired(pod.Status.Phase) {
			err = stateReporter.addAnnotationToMarkStateReported(pod)
			if err != nil {
				log.Errorf("Failed to add state annotation %s to pod %s: %v", string(pod.Status.Phase), pod.Name, err)
				return
			}
		}
	})

	if pod.Status.Phase == v1.PodRunning && requiresIngressToBeReported(pod) {
		stateReporter.attemptToReportIngressInfoEvent(pod)
	}
}

// markFailureReported marks a failed pod whose failure was already reported.
func (stateReporter *JobStateReporter) markFailureReported(pod *v1.Pod) {
	if err := stateReporter.addAnnotationToMarkStateReported(pod); err != nil {
		log.Errorf("Failed to add state annotation %s to pod %s: %v", string(pod.Status.Phase), pod.Name, err)
	}
}

func (stateReporter *JobStateReporter) addAnnotationToMarkStateReported(pod *v1.Pod) error {
	annotations := make(map[string]string)
	annotationName := string(pod.Status.Phase)
	annotations[annotationName] = time.Now().String()

	return stateReporter.clusterContext.AddAnnotation(pod, annotations)
}

func (stateReporter *JobStateReporter) addAnnotationToMarkIngressReported(pod *v1.Pod) error {
	annotations := make(map[string]string)
	annotationName := domain2.IngressReported
	annotations[annotationName] = time.Now().String()

	return stateReporter.clusterContext.AddAnnotation(pod, annotations)
}

func (stateReporter *JobStateReporter) ReportMissingJobEvents() {
	allBatchPods, err := stateReporter.clusterContext.GetActiveBatchPods()
	if err != nil {
		log.Errorf("Failed to reconcile missing job events: %v", err)
		return
	}
	podsWithCurrentPhaseNotReported := filterPodsWithCurrentStateNotReported(allBatchPods)

	for _, pod := range podsWithCurrentPhaseNotReported {
		if util.IsReportingPhaseRequired(pod.Status.Phase) && !stateReporter.eventReporter.HasPendingEvents(pod) {
			stateReporter.reportCurrentStatus(pod)
		}
	}

	podWithIngressNotReported := util.FilterPods(allBatchPods, func(pod *v1.Pod) bool {
		return pod.Status.Phase == v1.PodRunning &&
			requiresIngressToBeReported(pod) &&
			util.HasPodBeenInStateForLongerThanGivenDuration(pod, 15*time.Second)
	})

	for _, pod := range podWithIngressNotReported {
		if !stateReporter.eventReporter.HasPendingEvents(pod) {
			stateReporter.attemptToReportIngressInfoEvent(pod)
		}
	}
}

func (stateReporter *JobStateReporter) attemptToReportIngressInfoEvent(pod *v1.Pod) {
	expectedNumberOfServices := util.GetExpectedNumberOfAssociatedServices(pod)
	expectedNumberOfIngresses := util.GetExpectedNumberOfAssociatedIngresses(pod)
	associatedServices, err := stateReporter.clusterContext.GetServices(pod)
	if err != nil {
		log.Errorf("Failed to report event JobIngressInfoEvent for pod %s: %v", pod.Name, err)
		return
	}
	associatedIngresses, err := stateReporter.clusterContext.GetIngresses(pod)
	if err != nil {
		log.Errorf("Failed to report event JobIngressInfoEvent for pod %s: %v", pod.Name, err)
		return
	}
	if len(associatedServices) != expectedNumberOfServices || len(associatedIngresses) != expectedNumberOfIngresses {
		log.Warnf("Not reporting JobIngressInfoEvent for pod %s because not all expected associated services "+
			"(current %d, expected %d) or ingresses (current %d, expected %d) exist yet",
			pod.Name, len(associatedServices), expectedNumberOfServices, len(associatedIngresses), expectedNumberOfIngresses)
		// Don't report ingress info until all expected ingresses exist
		return
	}

	ingressInfoEvent, err := reporter.CreateJobIngressInfoEvent(pod, stateReporter.clusterContext.GetClusterId(), associatedServices, associatedIngresses)
	if err != nil {
		log.Errorf("Failed to report event JobIngressInfoEvent for pod %s: %v", pod.Name, err)
		return
	}
	stateReporter.eventReporter.QueueEvent(reporter.EventMessage{Event: ingressInfoEvent, JobRunId: util.ExtractJobRunId(pod)}, func(err error) {
		if err != nil {
			log.Errorf("Failed to report event JobIngressInfoEvent for pod %s: %v", pod.Name, err)
			return
		}

		err = stateReporter.addAnnotationToMarkIngressReported(pod)
		if err != nil {
			log.Errorf("Failed to add ingress reported annotation %s to pod %s: %v", string(pod.Status.Phase), pod.Name, err)
			return
		}
	})
}

func requiresIngressToBeReported(pod *v1.Pod) bool {
	if !util.HasIngress(pod) {
		return false
	}
	if _, exists := pod.Annotations[domain2.IngressReported]; exists {
		return false
	}
	return true
}

func filterPodsWithCurrentStateNotReported(pods []*v1.Pod) []*v1.Pod {
	podsWithMissingEvent := make([]*v1.Pod, 0)
	for _, pod := range pods {
		if !util.HasCurrentStateBeenReported(pod) && util.HasPodBeenInStateForLongerThanGivenDuration(pod, 30*time.Second) {
			podsWithMissingEvent = append(podsWithMissingEvent, pod)
		}
	}
	return podsWithMissingEvent
}
