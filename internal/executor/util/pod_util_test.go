package util

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/executor/domain"
)

func TestIsInTerminalState_ShouldReturnTrueWhenPodInSucceededPhase(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	inTerminatedState := IsInTerminalState(&pod)
	assert.True(t, inTerminatedState)
}

func TestIsInTerminalState_ShouldReturnTrueWhenPodInFailedPhase(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodFailed,
		},
	}

	inTerminatedState := IsInTerminalState(&pod)
	assert.True(t, inTerminatedState)
}

func TestIsInTerminalState_ShouldReturnFalseWhenPodInNonTerminalState(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}

	inTerminatedState := IsInTerminalState(&pod)

	assert.False(t, inTerminatedState)
}

func TestHasIngress(t *testing.T) {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{domain.HasIngress: "true"},
		},
	}

	assert.True(t, HasIngress(pod))
}

func TestHasIngress_WhenAnnotationNotPresent(t *testing.T) {
	pod := &v1.Pod{}
	assert.False(t, HasIngress(pod))
}

func TestHasIngress_WhenAnnotationNotSetToTrue(t *testing.T) {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{domain.HasIngress: "other value"},
		},
	}

	assert.False(t, HasIngress(pod))
}

func TestIsManagedPod_ReturnsTrueIfJobIdLabelPresent(t *testing.T) {
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{domain.JobId: "label"},
		},
	}

	result := IsManagedPod(&pod)

	assert.True(t, result)
}

func TestIsManagedPod_ReturnsFalseIfJobIdLabelNotPresent(t *testing.T) {
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{},
		},
	}

	result := IsManagedPod(&pod)

	assert.False(t, result)
}

func TestIsManagedPod_ReturnsFalseIfNoLabelsPresent(t *testing.T) {
	pod := v1.Pod{}

	result := IsManagedPod(&pod)

	assert.False(t, result)
}

func TestFilterCompletedPods(t *testing.T) {
	runningPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}

	completedPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	result := FilterCompletedPods([]*v1.Pod{&runningPod, &completedPod})

	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], &completedPod)
}

func TestFilterCompletedPods_ShouldReturnEmptyIfNoCompletedPods(t *testing.T) {
	runningPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}

	pendingPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodPending,
		},
	}

	result := FilterCompletedPods([]*v1.Pod{&runningPod, &pendingPod})

	assert.Equal(t, len(result), 0)
}

func TestFilterNonCompletedPods(t *testing.T) {
	runningPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}

	completedPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	result := FilterNonCompletedPods([]*v1.Pod{&runningPod, &completedPod})

	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], &runningPod)
}

func TestFilterNonCompletedPods_ShouldReturnEmptyIfAllPodsCompleted(t *testing.T) {
	succeededPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	failedPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodFailed,
		},
	}

	result := FilterNonCompletedPods([]*v1.Pod{&succeededPod, &failedPod})

	assert.Equal(t, len(result), 0)
}

func TestFilterPodsWithPhase(t *testing.T) {
	runningPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}

	completedPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	result := FilterPodsWithPhase([]*v1.Pod{&runningPod, &completedPod}, v1.PodRunning)

	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], &runningPod)
}

func TestFilterPodsWithPhase_ShouldReturnEmptyIfNoPodWithPhaseExists(t *testing.T) {
	succeededPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodSucceeded,
		},
	}

	failedPod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodFailed,
		},
	}

	result := FilterPodsWithPhase([]*v1.Pod{&succeededPod, &failedPod}, v1.PodPending)

	assert.Equal(t, len(result), 0)
}

func TestFilterPods(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod1",
		},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod2",
		},
	}

	result := FilterPods([]*v1.Pod{pod1, pod2}, func(pod *v1.Pod) bool {
		return pod.Name == "pod1"
	})

	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], pod1)
}

func TestFilterPods_WhenNoPodsMatchFilter(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod1",
		},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "pod2",
		},
	}

	result := FilterPods([]*v1.Pod{pod1, pod2}, func(pod *v1.Pod) bool {
		return pod.Name == "pod3"
	})

	assert.Equal(t, len(result), 0)
}

func TestExtractJobIds(t *testing.T) {
	jobIds := []string{"1", "2", "3", "4"}
	pods := makePodsWithJobIds(jobIds)

	result := ExtractJobIds(pods)
	assert.Equal(t, result, jobIds)
}

func TestExtractJobIds_HandlesEmptyList(t *testing.T) {
	expected := []string{}
	pods := []*v1.Pod{}

	result := ExtractJobIds(pods)
	assert.Equal(t, result, expected)
}

func TestExtractJobIds_SkipsWhenJobIdNotPresent(t *testing.T) {
	expected := []string{}
	podWithNoJobId := v1.Pod{}
	pods := []*v1.Pod{&podWithNoJobId}

	result := ExtractJobIds(pods)
	assert.Equal(t, result, expected)
}

func TestExtractJobId(t *testing.T) {
	pod := makePodsWithJobIds([]string{"1"})[0]

	result := ExtractJobId(pod)
	assert.Equal(t, result, "1")
}

func TestExtractJobId_ReturnsEmpty_WhenJobIdNotPresent(t *testing.T) {
	pod := v1.Pod{}

	result := ExtractJobId(&pod)
	assert.Equal(t, result, "")
}

func makePodsWithJobIds(jobIds []string) []*v1.Pod {
	pods := make([]*v1.Pod, 0, len(jobIds))

	for _, jobId := range jobIds {
		pod := v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{domain.JobId: jobId},
			},
		}
		pods = append(pods, &pod)
	}

	return pods
}

func TestExtractJobRunIds(t *testing.T) {
	runIds := []string{"1", "2", "3", "4"}
	pods := makePodsWithJobRunIds(runIds)

	result := ExtractJobRunIds(pods)
	assert.Equal(t, result, runIds)
}

func TestExtractJobRunIds_HandlesEmptyList(t *testing.T) {
	expected := []string{}
	pods := []*v1.Pod{}

	result := ExtractJobRunIds(pods)
	assert.Equal(t, result, expected)
}

func TestExtractJobRunIds_SkipsWhenJobIdNotPresent(t *testing.T) {
	expected := []string{}
	podWithNoJobRunId := v1.Pod{}
	pods := []*v1.Pod{&podWithNoJobRunId}

	result := ExtractJobRunIds(pods)
	assert.Equal(t, result, expected)
}

func TestExtractJobRunId(t *testing.T) {
	pod := makePodsWithJobRunIds([]string{"1"})[0]

	result := ExtractJobRunId(pod)
	assert.Equal(t, result, "1")
}

func TestExtractRunJobId_ReturnsEmpty_WhenJobIdNotPresent(t *testing.T) {
	pod := v1.Pod{}

	result := ExtractJobRunId(&pod)
	assert.Equal(t, result, "")
}

func makePodsWithJobRunIds(runIds []string) []*v1.Pod {
	pods := make([]*v1.Pod, 0, len(runIds))

	for _, runId := range runIds {
		pod := v1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{domain.JobRunId: runId},
			},
		}
		pods = append(pods, &pod)
	}

	return pods
}

func TestExtractQueue(t *testing.T) {
	podWithQueue := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{domain.Queue: "queue-1"}}}
	podWithoutQueue := &v1.Pod{}

	assert.Equal(t, ExtractQueue(podWithQueue), "queue-1")
	assert.Equal(t, ExtractQueue(podWithoutQueue), "")
}

func TestExtractPool(t *testing.T) {
	podWithPool := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PoolAnnotation: "pool-1"}}}
	podWithoutPool := &v1.Pod{}

	assert.Equal(t, ExtractPool(podWithPool), "pool-1")
	assert.Equal(t, ExtractPool(podWithoutPool), "")
}

func TestExtractJobSet(t *testing.T) {
	podWithJobSet := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{domain.JobSetId: "job-set-1"}}}
	podWithoutJobSet := &v1.Pod{}

	assert.Equal(t, ExtractJobSet(podWithJobSet), "job-set-1")
	assert.Equal(t, ExtractJobSet(podWithoutJobSet), "")
}

func TestIsReportingPhaseRequired(t *testing.T) {
	assert.Equal(t, true, IsReportingPhaseRequired(v1.PodRunning))
	assert.Equal(t, true, IsReportingPhaseRequired(v1.PodSucceeded))
	assert.Equal(t, true, IsReportingPhaseRequired(v1.PodFailed))

	assert.Equal(t, false, IsReportingPhaseRequired(v1.PodPending))
	assert.Equal(t, false, IsReportingPhaseRequired(v1.PodUnknown))
}

func TestMergePodList(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod1",
		},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod2",
		},
	}

	result := MergePodList([]*v1.Pod{pod1}, []*v1.Pod{pod2})

	assert.Equal(t, len(result), 2)
	assert.Equal(t, result[0], pod1)
	assert.Equal(t, result[1], pod2)
}

func TestMergePodList_DoesNotAddDuplicates(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod1",
		},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod2",
		},
	}

	result := MergePodList([]*v1.Pod{pod1, pod2}, []*v1.Pod{pod2})

	assert.Equal(t, len(result), 2)
	assert.Equal(t, result[0], pod1)
	assert.Equal(t, result[1], pod2)
}

func TestMergePodList_HandlesListsBeingEmpty(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod1",
		},
	}

	result := MergePodList([]*v1.Pod{pod1}, []*v1.Pod{})
	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], pod1)

	result = MergePodList([]*v1.Pod{}, []*v1.Pod{pod1})
	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[0], pod1)
}

func TestMergePodList_DoesNotModifyOriginalList(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod1",
		},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Pod2",
		},
	}

	list1 := []*v1.Pod{pod1}

	result := MergePodList(list1, []*v1.Pod{pod2})

	assert.Equal(t, len(list1), 1)
	assert.Equal(t, len(result), 2)
}

func TestLastStatusChange_ReturnsExpectedValue(t *testing.T) {
	earliest := time.Date(2019, 11, 20, 9, 30, 3, 0, time.UTC)
	middle := time.Date(2019, 11, 20, 9, 31, 4, 0, time.UTC)
	latest := time.Date(2019, 11, 20, 9, 31, 5, 0, time.UTC)
	conditions := []v1.PodCondition{
		{
			LastTransitionTime: metav1.NewTime(earliest),
		},
		{
			LastTransitionTime: metav1.NewTime(latest),
		},
		{
			LastTransitionTime: metav1.NewTime(middle),
		},
	}

	pod := v1.Pod{
		Status: v1.PodStatus{
			Conditions: conditions,
		},
	}

	result, _ := LastStatusChange(&pod)

	assert.Equal(t, result, latest)
}

func TestLastStatusChange_ReturnsError_WhenNoStateChangesFound(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Conditions: make([]v1.PodCondition, 0),
		},
	}

	_, err := LastStatusChange(&pod)

	assert.NotNil(t, err)
}

func TestLastStatusChange_ReturnsCreatedTime_WhenNoStateChangesFoundForPendingPod(t *testing.T) {
	creationTime := time.Date(2019, 11, 20, 9, 31, 5, 0, time.UTC)
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			CreationTimestamp: metav1.NewTime(creationTime),
		},
		Status: v1.PodStatus{
			Phase:      v1.PodPending,
			Conditions: make([]v1.PodCondition, 0),
		},
	}
	result, _ := LastStatusChange(&pod)

	assert.Equal(t, result, creationTime)
}

func TestLastStatusChange_ReturnsError_WhenNoStateChangesFoundAndCreatedTimeIsNotSetForPendingPod(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase:      v1.PodPending,
			Conditions: make([]v1.PodCondition, 0),
		},
	}
	_, err := LastStatusChange(&pod)

	assert.NotNil(t, err)
}

func TestLastStatusChange_ReportsTimeFromContainerStatus(t *testing.T) {
	now := time.Now()
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
			ContainerStatuses: []v1.ContainerStatus{{
				State: v1.ContainerState{Running: &v1.ContainerStateRunning{
					StartedAt: metav1.NewTime(now),
				}},
			}},
		},
	}
	result, err := LastStatusChange(&pod)
	assert.Equal(t, result, now)
	assert.Nil(t, err)

	pod.Status.ContainerStatuses = []v1.ContainerStatus{{
		State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{
			FinishedAt: metav1.NewTime(now),
		}},
	}}
	result, err = LastStatusChange(&pod)
	assert.Equal(t, result, now)
	assert.Nil(t, err)
}

func TestIsMarkedForDeletion(t *testing.T) {
	isNotMarkedForDeletion := &v1.Pod{}
	isMarkedForDeletion := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{domain.MarkedForDeletion: time.Now().String()},
		},
	}
	assert.False(t, IsMarkedForDeletion(isNotMarkedForDeletion))
	assert.True(t, IsMarkedForDeletion(isMarkedForDeletion))
}

func TestHasCurrentStateBeenReported_TrueWhenAnnotationExistsForCurrentPhase(t *testing.T) {
	podPhase := v1.PodRunning
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{string(podPhase): time.Now().String()},
		},
		Status: v1.PodStatus{
			Phase: podPhase,
		},
	}
	result := HasCurrentStateBeenReported(&pod)
	assert.True(t, result)
}

func TestHasCurrentStateBeenReported_FalseWhenNoAnnotationExistsForCurrentPhase(t *testing.T) {
	pod := v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			// Annotation for different phase
			Annotations: map[string]string{string(v1.PodPending): time.Now().String()},
		},
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}
	result := HasCurrentStateBeenReported(&pod)
	assert.False(t, result)
}

func TestHasCurrentStateBeenReported_FalseWhenNoAnnotationsExist(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Phase: v1.PodRunning,
		},
	}
	result := HasCurrentStateBeenReported(&pod)
	assert.False(t, result)
}

func TestRemoveDuplicates(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
	}
	duplicatePod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
	}
	result := RemoveDuplicates([]*v1.Pod{pod1, duplicatePod1})

	assert.Equal(t, len(result), 1)
	podNameMap := util.StringListToSet(ExtractNames(result))
	assert.True(t, podNameMap[pod1.Name])
}

func TestRemoveDuplicates_HandlesEmpty(t *testing.T) {
	result := RemoveDuplicates([]*v1.Pod{})
	assert.Equal(t, len(result), 0)
}

func TestRemoveDuplicates_HandlesAllUnique(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod2"},
	}
	result := RemoveDuplicates([]*v1.Pod{pod1, pod2})

	assert.Equal(t, len(result), 2)
	podNameMap := util.StringListToSet(ExtractNames(result))
	assert.True(t, podNameMap[pod1.Name])
	assert.True(t, podNameMap[pod2.Name])
}

func TestCountPodsByPhase(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
		Status:     v1.PodStatus{Phase: v1.PodPending},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod2"},
		Status:     v1.PodStatus{Phase: v1.PodRunning},
	}
	pod3 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod3"},
		Status:     v1.PodStatus{Phase: v1.PodRunning},
	}
	result := CountPodsByPhase([]*v1.Pod{pod1, pod2, pod3})
	assert.Equal(t, len(result), 2)
	assert.Equal(t, result[string(v1.PodPending)], uint32(1))
	assert.Equal(t, result[string(v1.PodPending)], uint32(1))
}

func TestCountPodsByPhase_RemovesDuplicatePods(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
		Status:     v1.PodStatus{Phase: v1.PodRunning},
	}
	duplicatePod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
		Status:     v1.PodStatus{Phase: v1.PodRunning},
	}
	result := CountPodsByPhase([]*v1.Pod{pod1, duplicatePod1})
	assert.Equal(t, len(result), 1)
	assert.Equal(t, result[string(v1.PodRunning)], uint32(1))
}

func TestCountPodsByPhase_HandlesEmpty(t *testing.T) {
	result := CountPodsByPhase([]*v1.Pod{})
	assert.Equal(t, result, map[string]uint32{})
}

func TestHasPodBeenInStateForLongerThanGivenDuration_ReturnsTrue(t *testing.T) {
	now := time.Now()
	sixSecondsAgo := now.Add(-6 * time.Second)

	pod := v1.Pod{
		Status: v1.PodStatus{
			Conditions: []v1.PodCondition{{LastTransitionTime: metav1.NewTime(sixSecondsAgo)}},
		},
	}

	result := HasPodBeenInStateForLongerThanGivenDuration(&pod, 5*time.Second)

	assert.True(t, result)
}

func TestHasPodBeenInStateForLongerThanGivenDuration_ReturnsFalse(t *testing.T) {
	now := time.Now()
	threeSecondsAgo := now.Add(-3 * time.Second)

	pod := v1.Pod{
		Status: v1.PodStatus{
			Conditions: []v1.PodCondition{{LastTransitionTime: metav1.NewTime(threeSecondsAgo)}},
		},
	}

	result := HasPodBeenInStateForLongerThanGivenDuration(&pod, 5*time.Second)

	assert.False(t, result)
}

func TestHasPodBeenInStateForLongerThanGivenDuration_ReturnsFalse_WhenNoPodStateChangesCanBeFound(t *testing.T) {
	pod := v1.Pod{
		Status: v1.PodStatus{
			Conditions: []v1.PodCondition{},
		},
	}

	result := HasPodBeenInStateForLongerThanGivenDuration(&pod, 5*time.Second)

	assert.False(t, result)
}

func TestRemovePodsFromQueue(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod2"},
	}

	list := []*v1.Pod{pod1, pod2}
	toRemove := []*v1.Pod{pod2}

	result := RemovePodsFromList(list, toRemove)
	assert.Len(t, result, 1)
	assert.Equal(t, result[0].Name, pod1.Name)
}

func TestRemovePodsFromQueue_EmptyLists(t *testing.T) {
	pod1 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod1"},
	}
	pod2 := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "pod2"},
	}

	// All lists empty
	list := []*v1.Pod{}
	toRemove := []*v1.Pod{}
	result := RemovePodsFromList(list, toRemove)
	assert.Empty(t, result)

	// Remove list empty
	list = []*v1.Pod{pod1, pod2}
	result = RemovePodsFromList(list, toRemove)
	assert.Equal(t, result, list)

	// Input list empty
	list = []*v1.Pod{}
	toRemove = []*v1.Pod{pod1}
	result = RemovePodsFromList(list, toRemove)
	assert.Empty(t, result)
}

func TestGroupByQueue(t *testing.T) {
	queue1pod1 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod1", Labels: map[string]string{domain.Queue: "Queue1"}}}
	queue1pod2 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod2", Labels: map[string]string{domain.Queue: "Queue1"}}}
	queue1pod3 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod3", Labels: map[string]string{domain.Queue: "Queue1"}}}
	queue2pod1 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod1", Labels: map[string]string{domain.Queue: "Queue2"}}}
	queue3pod1 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod1", Labels: map[string]string{domain.Queue: "Queue3"}}}

	pods := []*v1.Pod{queue1pod1, queue1pod2, queue1pod3, queue2pod1, queue3pod1}

	result := GroupByQueue(pods)
	assert.Len(t, result, 3)
	assert.Len(t, result["Queue1"], 3)
	assert.Len(t, result["Queue2"], 1)
	assert.Len(t, result["Queue3"], 1)
}

func TestGroupByQueue_WhenQueueIsNotSet(t *testing.T) {
	queue1pod1 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod1", Labels: map[string]string{domain.Queue: "Queue1"}}}
	queue1pod2 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod2", Labels: map[string]string{domain.Queue: "Queue1"}}}
	noQueuePod1 := &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "pod1"}}

	pods := []*v1.Pod{queue1pod1, queue1pod2, noQueuePod1}

	result := GroupByQueue(pods)
	assert.Len(t, result, 1)
	assert.Len(t, result["Queue1"], 2)
}

func TestGroupByQueue_EmptyList(t *testing.T) {
	result := GroupByQueue([]*v1.Pod{})
	assert.Len(t, result, 0)
}

func TestLongestAppContainerRunDuration(t *testing.T) {
	terminated := func(startedAt time.Time, ran time.Duration) v1.ContainerState {
		return v1.ContainerState{Terminated: &v1.ContainerStateTerminated{
			StartedAt:  metav1.NewTime(startedAt),
			FinishedAt: metav1.NewTime(startedAt.Add(ran)),
		}}
	}
	start := time.Now()

	tests := map[string]struct {
		pod      *v1.Pod
		expected time.Duration
	}{
		"no container statuses": {
			pod:      &v1.Pod{},
			expected: 0,
		},
		"running container has no measurable runtime": {
			pod: &v1.Pod{Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
				{State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}},
			}}},
			expected: 0,
		},
		"terminated container": {
			pod: &v1.Pod{Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
				{State: terminated(start, 90*time.Second)},
			}}},
			expected: 90 * time.Second,
		},
		"longest of several containers": {
			pod: &v1.Pod{Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
				{State: terminated(start, 10*time.Second)},
				{State: terminated(start, 2*time.Minute)},
			}}},
			expected: 2 * time.Minute,
		},
		"falls back to the previous termination of a restarted container": {
			pod: &v1.Pod{Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
				{LastTerminationState: terminated(start, time.Minute)},
			}}},
			expected: time.Minute,
		},
		"init containers are ignored": {
			pod: &v1.Pod{Status: v1.PodStatus{InitContainerStatuses: []v1.ContainerStatus{
				{State: terminated(start, time.Hour)},
			}}},
			expected: 0,
		},
		"zero timestamps are not measurable": {
			pod: &v1.Pod{Status: v1.PodStatus{ContainerStatuses: []v1.ContainerStatus{
				{State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 1}}},
			}}},
			expected: 0,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, LongestAppContainerRunDuration(tc.pod))
		})
	}
}

func TestDeleteRequestTime(t *testing.T) {
	requestTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	deletingPod := func(deadline time.Time, gracePeriodSeconds *int64) *v1.Pod {
		return &v1.Pod{ObjectMeta: metav1.ObjectMeta{
			DeletionTimestamp:          &metav1.Time{Time: deadline},
			DeletionGracePeriodSeconds: gracePeriodSeconds,
		}}
	}
	thirtySeconds := int64(30)
	zeroSeconds := int64(0)

	tests := map[string]struct {
		pod           *v1.Pod
		expectedTime  time.Time
		expectedFound bool
	}{
		"a pod with no deletion timestamp has no request time": {
			pod: &v1.Pod{},
		},
		"the request time is the deadline minus the grace period": {
			pod:           deletingPod(requestTime.Add(30*time.Second), &thirtySeconds),
			expectedTime:  requestTime,
			expectedFound: true,
		},
		"a delete with grace period 0 has the deadline as the request time": {
			pod:           deletingPod(requestTime, &zeroSeconds),
			expectedTime:  requestTime,
			expectedFound: true,
		},
		"a missing grace period counts as 0": {
			pod:           deletingPod(requestTime, nil),
			expectedTime:  requestTime,
			expectedFound: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, found := DeleteRequestTime(tc.pod)
			assert.Equal(t, tc.expectedFound, found)
			assert.Equal(t, tc.expectedTime, got)
		})
	}
}

func TestShutdownDuration(t *testing.T) {
	requestTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	endedAt := func(offset time.Duration) v1.ContainerStatus {
		return v1.ContainerStatus{State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{
			FinishedAt: metav1.NewTime(requestTime.Add(offset)),
		}}}
	}
	running := v1.ContainerStatus{State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}}
	podWith := func(statuses ...v1.ContainerStatus) *v1.Pod {
		return &v1.Pod{Status: v1.PodStatus{ContainerStatuses: statuses}}
	}

	tests := map[string]struct {
		pod              *v1.Pod
		requestTime      time.Time
		expectedDuration time.Duration
		expectedFound    bool
	}{
		"the shutdown ends with the last app container": {
			pod:              podWith(endedAt(5*time.Second), endedAt(20*time.Second)),
			requestTime:      requestTime,
			expectedDuration: 20 * time.Second,
			expectedFound:    true,
		},
		"an app container that ended before the request gives 0": {
			pod:              podWith(endedAt(-10 * time.Second)),
			requestTime:      requestTime,
			expectedDuration: 0,
			expectedFound:    true,
		},
		"an app container that still runs gives no shutdown": {
			pod:         podWith(endedAt(5*time.Second), running),
			requestTime: requestTime,
		},
		"an app container with no end time gives no shutdown": {
			pod:         podWith(v1.ContainerStatus{State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: 137}}}),
			requestTime: requestTime,
		},
		"a pod with no app container status gives no shutdown": {
			pod:         podWith(),
			requestTime: requestTime,
		},
		"an unknown request time gives no shutdown": {
			pod: podWith(endedAt(5 * time.Second)),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			duration, found := ShutdownDuration(tc.pod, tc.requestTime)
			assert.Equal(t, tc.expectedFound, found)
			assert.Equal(t, tc.expectedDuration, duration)
		})
	}
}

func TestIsShutdownClean(t *testing.T) {
	exited := func(exitCode int32, reason string) v1.ContainerStatus {
		return v1.ContainerStatus{State: v1.ContainerState{Terminated: &v1.ContainerStateTerminated{ExitCode: exitCode, Reason: reason}}}
	}
	running := v1.ContainerStatus{State: v1.ContainerState{Running: &v1.ContainerStateRunning{}}}

	tests := map[string]struct {
		statuses []v1.ContainerStatus
		expected bool
	}{
		"a pod whose app containers exited with code 0 is clean": {
			statuses: []v1.ContainerStatus{exited(0, "Completed"), exited(0, "Completed")},
			expected: true,
		},
		"an app container that SIGTERM ended is clean": {
			statuses: []v1.ContainerStatus{exited(0, "Completed"), exited(143, "Error")},
			expected: true,
		},
		"an app container that SIGKILL ended at the deadline is not clean": {
			statuses: []v1.ContainerStatus{exited(0, "Completed"), exited(137, "Error")},
		},
		"an app container that exited with another code is not clean": {
			statuses: []v1.ContainerStatus{exited(0, "Completed"), exited(1, "Error")},
		},
		"an app container that was OOM killed is not clean": {
			statuses: []v1.ContainerStatus{exited(0, "OOMKilled")},
		},
		"an app container that still runs is not clean": {
			statuses: []v1.ContainerStatus{exited(0, "Completed"), running},
		},
		"a pod with no app container status is not clean": {},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pod := &v1.Pod{Status: v1.PodStatus{ContainerStatuses: tc.statuses}}
			assert.Equal(t, tc.expected, IsShutdownClean(pod))
		})
	}
}
