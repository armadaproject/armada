package util

import (
	"errors"
	"strconv"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"

	"github.com/armadaproject/armada/internal/common/constants"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/executor/domain"
)

var managedPodSelector labels.Selector

func init() {
	managedPodSelector = createLabelSelectorForManagedPods()
}

func HasIngress(pod *v1.Pod) bool {
	value, exists := pod.Annotations[domain.HasIngress]
	return exists && value == "true"
}

func GetExpectedNumberOfAssociatedServices(pod *v1.Pod) int {
	value, exists := pod.Annotations[domain.AssociatedServicesCount]
	if !exists {
		return 0
	}
	numberOfAssociatedServices, err := strconv.Atoi(value)
	if err != nil {
		log.Warnf("Failed to extract the expected number of associated services because %s", err)
		return 0
	}
	return numberOfAssociatedServices
}

func GetExpectedNumberOfAssociatedIngresses(pod *v1.Pod) int {
	value, exists := pod.Annotations[domain.AssociatedIngressesCount]
	if !exists {
		return 0
	}
	numberOfAssociatedIngresses, err := strconv.Atoi(value)
	if err != nil {
		log.Warnf("Failed to extract the expected number of associated ingresses because %s", err)
		return 0
	}
	return numberOfAssociatedIngresses
}

func IsInTerminalState(pod *v1.Pod) bool {
	podPhase := pod.Status.Phase
	if podPhase == v1.PodSucceeded || podPhase == v1.PodFailed {
		return true
	}
	return false
}

func IsManagedPod(pod *v1.Pod) bool {
	_, ok := pod.Labels[domain.JobId]
	return ok
}

func GetManagedPodSelector() labels.Selector {
	return managedPodSelector.DeepCopySelector()
}

func createLabelSelectorForManagedPods() labels.Selector {
	jobIdExistsRequirement, err := labels.NewRequirement(domain.JobId, selection.Exists, []string{})
	if err != nil {
		panic(err)
	}

	selector := labels.NewSelector().Add(*jobIdExistsRequirement)
	return selector
}

func ExtractNames(pods []*v1.Pod) []string {
	podNames := make([]string, 0, len(pods))

	for _, pod := range pods {
		podNames = append(podNames, pod.Name)
	}

	return podNames
}

func ExtractJobIds(pods []*v1.Pod) []string {
	jobIds := make([]string, 0, len(pods))

	for _, pod := range pods {
		if jobId := ExtractJobId(pod); jobId != "" {
			jobIds = append(jobIds, jobId)
		}
	}

	return jobIds
}

func ExtractJobId(pod *v1.Pod) string {
	return pod.Labels[domain.JobId]
}

func ExtractQueue(pod *v1.Pod) string {
	return pod.Labels[domain.Queue]
}

func ExtractPool(pod *v1.Pod) string {
	return pod.Annotations[constants.PoolAnnotation]
}

func ExtractJobSet(pod *v1.Pod) string {
	return pod.Annotations[domain.JobSetId]
}

func ExtractJobRunIds(pods []*v1.Pod) []string {
	runIds := make([]string, 0, len(pods))

	for _, pod := range pods {
		if runId := ExtractJobRunId(pod); runId != "" {
			runIds = append(runIds, runId)
		}
	}

	return runIds
}

func ExtractJobRunId(pod *v1.Pod) string {
	return pod.Labels[domain.JobRunId]
}

// ExtractPodKey returns the run ID of the pod. The executor creates exactly one pod for each run, so the run ID
// identifies the pod. A cache entry can outlive its pod, and a key per job then blocks the pod of the next run.
func ExtractPodKey(pod *v1.Pod) string {
	return ExtractJobRunId(pod)
}

func FilterCompletedPods(pods []*v1.Pod) []*v1.Pod {
	completedPods := make([]*v1.Pod, 0, len(pods))

	for _, pod := range pods {
		if IsInTerminalState(pod) {
			completedPods = append(completedPods, pod)
		}
	}

	return completedPods
}

func FilterNonCompletedPods(pods []*v1.Pod) []*v1.Pod {
	activePods := make([]*v1.Pod, 0)

	for _, pod := range pods {
		if !IsInTerminalState(pod) {
			activePods = append(activePods, pod)
		}
	}

	return activePods
}

func FilterPodsWithPhase(pods []*v1.Pod, podPhase v1.PodPhase) []*v1.Pod {
	podsInPhase := make([]*v1.Pod, 0)

	for _, pod := range pods {
		if pod.Status.Phase == podPhase {
			podsInPhase = append(podsInPhase, pod)
		}
	}

	return podsInPhase
}

func IsReportingPhaseRequired(podPhase v1.PodPhase) bool {
	return podPhase != v1.PodPending && podPhase != v1.PodUnknown
}

func MergePodList(list1 []*v1.Pod, list2 []*v1.Pod) []*v1.Pod {
	jobIds := ExtractNames(list1)
	jobIdsSet := util.StringListToSet(jobIds)

	allPods := list1

	for _, pod := range list2 {
		if !jobIdsSet[pod.Name] {
			allPods = append(allPods, pod)
		}
	}

	return allPods
}

func FilterPods(pods []*v1.Pod, filter func(*v1.Pod) bool) []*v1.Pod {
	result := make([]*v1.Pod, 0)
	for _, pod := range pods {
		if filter(pod) {
			result = append(result, pod)
		}
	}
	return result
}

func LastStatusChange(pod *v1.Pod) (time.Time, error) {
	maxStatusChange := pod.CreationTimestamp.Time
	for _, containerStatus := range append(pod.Status.InitContainerStatuses, pod.Status.ContainerStatuses...) {
		if s := containerStatus.State.Running; s != nil {
			maxStatusChange = maxTime(maxStatusChange, s.StartedAt.Time)
		}
		if s := containerStatus.State.Terminated; s != nil {
			maxStatusChange = maxTime(maxStatusChange, s.FinishedAt.Time)
		}
	}

	for _, condition := range pod.Status.Conditions {
		maxStatusChange = maxTime(maxStatusChange, condition.LastTransitionTime.Time)
	}

	if maxStatusChange.IsZero() {
		return maxStatusChange, errors.New("cannot determine last status change")
	}
	return maxStatusChange, nil
}

func HasPodBeenInStateForLongerThanGivenDuration(pod *v1.Pod, duration time.Duration) bool {
	deadline := time.Now().Add(-duration)
	lastStatusChange, err := LastStatusChange(pod)
	if err != nil {
		log.Errorf("Problem determining last state change for pod %v: %v", pod.Name, err)
		return false
	}
	return lastStatusChange.Before(deadline)
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func GetPodContainerStatuses(pod *v1.Pod) []v1.ContainerStatus {
	containerStatuses := pod.Status.ContainerStatuses
	containerStatuses = append(containerStatuses, pod.Status.InitContainerStatuses...)
	return containerStatuses
}

// HasAppContainerStarted returns true if any of the pod's app containers has started
// - i.e. reached a Running or Terminated state, now or previously. Init containers
// (including native sidecars, which appear in InitContainerStatuses) are deliberately
// ignored, so a pod whose init containers ran but whose app containers never started is
// treated as not started.
//
// Note: this checks ALL app containers, matching the aggregate semantics used elsewhere
// (e.g. ExtractFailedPodContainerStatuses). Armada has no notion of a single "main"
// container, so in a multi-container pod a started sidecar will mask an app container
// that never started. This only affects whether diagnostic debug data is captured.
func HasAppContainerStarted(pod *v1.Pod) bool {
	for _, container := range pod.Status.ContainerStatuses {
		if container.State.Running != nil ||
			container.State.Terminated != nil ||
			container.LastTerminationState.Running != nil ||
			container.LastTerminationState.Terminated != nil {
			return true
		}
	}
	return false
}

// LongestAppContainerRunDuration returns how long the pod's longest-running app container ran for, or
// zero if none of them ran to completion - only terminated containers have a measurable runtime. Init
// containers are ignored, matching HasAppContainerStarted.
func LongestAppContainerRunDuration(pod *v1.Pod) time.Duration {
	longest := time.Duration(0)
	for _, container := range pod.Status.ContainerStatuses {
		terminated := container.State.Terminated
		if terminated == nil {
			terminated = container.LastTerminationState.Terminated
		}
		if terminated == nil || terminated.StartedAt.IsZero() || terminated.FinishedAt.IsZero() {
			continue
		}
		if ran := terminated.FinishedAt.Sub(terminated.StartedAt.Time); ran > longest {
			longest = ran
		}
	}
	return longest
}

// DeleteRequestTime returns the time of the delete request of the pod. The API server sets the
// deletion timestamp to the request time plus the grace period of the request. At the final delete,
// the API server sets the grace period to 0. From Kubernetes 1.33, it also sets the deletion timestamp
// to the time of that delete. So the result is the request time only for a state from before the final delete.
func DeleteRequestTime(pod *v1.Pod) (time.Time, bool) {
	if pod.DeletionTimestamp == nil {
		return time.Time{}, false
	}
	gracePeriod := time.Duration(0)
	if pod.DeletionGracePeriodSeconds != nil {
		gracePeriod = time.Duration(*pod.DeletionGracePeriodSeconds) * time.Second
	}
	return pod.DeletionTimestamp.Add(-gracePeriod), true
}

// ShutdownDuration returns the time from the delete request to the end of the last app container.
// It returns false when the request time is zero or an app container has not ended. An app container
// that ended before the request gives 0, so the result is never negative.
func ShutdownDuration(pod *v1.Pod, requestTime time.Time) (time.Duration, bool) {
	if requestTime.IsZero() || len(pod.Status.ContainerStatuses) == 0 {
		return 0, false
	}
	lastFinishedAt := time.Time{}
	for _, container := range pod.Status.ContainerStatuses {
		terminated := container.State.Terminated
		if terminated == nil || terminated.FinishedAt.IsZero() {
			return 0, false
		}
		if terminated.FinishedAt.After(lastFinishedAt) {
			lastFinishedAt = terminated.FinishedAt.Time
		}
	}
	return max(lastFinishedAt.Sub(requestTime), 0), true
}

// sigtermExitCode is the exit code of a container whose process SIGTERM ended: 128 plus the signal number.
const sigtermExitCode = 128 + 15

// IsShutdownClean returns true when every app container ended with exit code 0 or sigtermExitCode,
// and no app container ran out of memory. SIGTERM is the normal end of a stop request, so its exit
// code is clean. A container that still runs, or that SIGKILL ended at the deadline, makes the
// shutdown not clean.
func IsShutdownClean(pod *v1.Pod) bool {
	if len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	for _, container := range pod.Status.ContainerStatuses {
		terminated := container.State.Terminated
		if terminated == nil || (terminated.ExitCode != 0 && terminated.ExitCode != sigtermExitCode) || isOom(container) {
			return false
		}
	}
	return true
}

func IsMarkedForDeletion(pod *v1.Pod) bool {
	_, exists := pod.Annotations[domain.MarkedForDeletion]
	return exists
}

func IsPodFinishedAndReported(pod *v1.Pod) bool {
	if !IsInTerminalState(pod) ||
		!HasCurrentStateBeenReported(pod) {
		return false
	}
	return true
}

func HasCurrentStateBeenReported(pod *v1.Pod) bool {
	podPhase := pod.Status.Phase
	_, annotationPresent := pod.Annotations[string(podPhase)]
	return annotationPresent
}

func CountPodsByPhase(pods []*v1.Pod) map[string]uint32 {
	pods = RemoveDuplicates(pods)
	result := map[string]uint32{}

	for _, pod := range pods {
		phase := string(pod.Status.Phase)
		if _, present := result[phase]; !present {
			result[phase] = 0
		}
		result[phase]++
	}

	return result
}

func RemoveDuplicates(pods []*v1.Pod) []*v1.Pod {
	podsSet := map[string]*v1.Pod{}
	for _, pod := range pods {
		if _, present := podsSet[pod.Name]; !present {
			podsSet[pod.Name] = pod
		}
	}

	result := make([]*v1.Pod, 0, len(podsSet))
	for _, pod := range podsSet {
		result = append(result, pod)
	}
	return result
}

func RemovePodsFromList(list1 []*v1.Pod, list2 []*v1.Pod) []*v1.Pod {
	podsToRemove := ExtractNames(list2)
	podsToRemoveSet := util.StringListToSet(podsToRemove)

	result := make([]*v1.Pod, 0, len(list1))
	for _, pod := range list1 {
		if _, present := podsToRemoveSet[pod.Name]; !present {
			result = append(result, pod)
		}
	}

	return result
}

// GroupByQueue Any pod without a queue label set is excluded from the output
func GroupByQueue(pods []*v1.Pod) map[string][]*v1.Pod {
	podsByQueue := map[string][]*v1.Pod{}

	for _, pod := range pods {
		queue, exists := pod.Labels[domain.Queue]
		if !exists {
			log.Warnf("Cannot group pod %s/%s by queue as it has no queue set", pod.Namespace, pod.Name)
			continue
		}

		if _, exists := podsByQueue[queue]; !exists {
			podsByQueue[queue] = make([]*v1.Pod, 0, 10)
		}

		podsByQueue[queue] = append(podsByQueue[queue], pod)
	}
	return podsByQueue
}
