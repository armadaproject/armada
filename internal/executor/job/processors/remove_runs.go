package processors

import (
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	log "github.com/armadaproject/armada/internal/common/logging"
	executorContext "github.com/armadaproject/armada/internal/executor/context"
	"github.com/armadaproject/armada/internal/executor/job"
	"github.com/armadaproject/armada/internal/executor/reporter"
	"github.com/armadaproject/armada/internal/executor/util"
)

// stopRecorder records the pods that the processor deletes and holds the one termination debug claim
// of each run. service.PodIssueHandler implements it and reports how a recorded pod stopped.
type stopRecorder interface {
	RecordStopRequested(pod *v1.Pod)
	ClaimTerminationDebug(runId string) bool
	HasTerminationDebugClaim(runId string) bool
	ForgetRun(runId string)
}

type RemoveRunProcessor struct {
	clusterContext   executorContext.ClusterContext
	jobRunStateStore job.RunStateStore
	eventReporter    reporter.EventReporter
	debugRenderer    *reporter.DebugMessageRenderer
	stopRecorder     stopRecorder
}

func NewRemoveRunProcessor(
	clusterContext executorContext.ClusterContext,
	jobRunStateStore job.RunStateStore,
	eventReporter reporter.EventReporter,
	debugRenderer *reporter.DebugMessageRenderer,
	stopRecorder stopRecorder,
) *RemoveRunProcessor {
	return &RemoveRunProcessor{
		clusterContext:   clusterContext,
		jobRunStateStore: jobRunStateStore,
		eventReporter:    eventReporter,
		debugRenderer:    debugRenderer,
		stopRecorder:     stopRecorder,
	}
}

func (j *RemoveRunProcessor) Run() {
	// Read the runs before the pods. A run that ends its submission after this read is still
	// Submitting here. A run that ended its submission before this read has its pod in the pod list.
	runsToCancel := j.jobRunStateStore.GetAllWithFilter(func(state *job.RunState) bool {
		return state.CancelRequested
	})
	managedPods, err := j.clusterContext.GetBatchPods()
	if err != nil {
		log.Errorf("Failed to cancel runs because unable to get a current managed pods due to %s", err)
		return
	}
	runPodInfos := createRunPodInfos(runsToCancel, managedPods)

	util.ProcessItemsWithThreadPool(armadacontext.Background(), 20, runPodInfos,
		func(runInfo *runPodInfo) {
			pod := runInfo.Pod
			if pod == nil {
				// The submitter creates the pod now. The next pass of this processor finds the
				// new pod in the cache of submitted pods.
				if runInfo.Run.Phase == job.Submitting {
					return
				}
				j.jobRunStateStore.Delete(runInfo.Run.Meta.RunId)
				// A run without a pod gets no delete notice, so the recorder forgets its debug claim here.
				j.stopRecorder.ForgetRun(runInfo.Run.Meta.RunId)
				return
			}

			if util.IsPodFinishedAndReported(pod) {
				// Just delete it from internal state
				// Don't delete it from k8s as users may want to view the pod state
				j.jobRunStateStore.Delete(runInfo.Run.Meta.RunId)
			} else {
				// This path should only happen during cancellation, so delete the pod
				// If the pod is being cancelled before its main container ever started, record the
				// k8s events as debug data first - otherwise the reason the workload never ran is lost
				// (e.g. a gang member that never got scheduled while the rest of the gang timed out).
				// A pod with a deletion timestamp can reach its delete notice before these calls. A record
				// or a claim after that notice stays for ever.
				if pod.DeletionTimestamp == nil {
					j.reportDebugIfMainContainerNeverStarted(runInfo.Run, pod)
					// A pod that already ended stopped on its own and not for this request.
					if !util.IsInTerminalState(pod) {
						j.stopRecorder.RecordStopRequested(pod)
					}
				}
				j.clusterContext.DeletePods([]*v1.Pod{pod})
			}
		},
	)
}

// The event is purely diagnostic and does not change the run's state (it remains cancelled) - only
// Lookout persists the message.
//
// It fires only when the main container never started rather than on every cancel, because scheduler
// preemption reaches the executor through the cancel list: emitting unconditionally would attach a
// multi-KiB payload to every preemption.
func (j *RemoveRunProcessor) reportDebugIfMainContainerNeverStarted(run *job.RunState, pod *v1.Pod) {
	if util.HasAppContainerStarted(pod) {
		return
	}
	if run.Meta.RunId == "" || j.stopRecorder.HasTerminationDebugClaim(run.Meta.RunId) {
		return
	}

	podEvents, err := j.clusterContext.GetPodEvents(pod)
	if err != nil {
		log.Errorf("Failed retrieving pod events for cancelled pod %s: %v", pod.Name, err)
		return
	}

	// This event exists only to carry the payload, so there is nothing to report without one - which
	// is also how capture being disabled reaches here.
	debugMessage := j.debugRenderer.Render(pod, podEvents, reporter.TriggerCancelledNotStarted)
	if debugMessage == "" {
		return
	}
	debugEvent, err := reporter.CreateJobRunTerminatedDebugEvent(pod, debugMessage)
	if err != nil {
		log.Errorf("Failed creating debug event for cancelled pod %s: %v", pod.Name, err)
		return
	}
	if !j.stopRecorder.ClaimTerminationDebug(run.Meta.RunId) {
		return
	}

	err = j.eventReporter.Report([]reporter.EventMessage{{Event: debugEvent, JobRunId: run.Meta.RunId}})
	if err != nil {
		log.Errorf("Failed reporting debug event for cancelled pod %s: %v", pod.Name, err)
	}
}
