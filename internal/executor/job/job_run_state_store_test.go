package job

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	util2 "github.com/armadaproject/armada/internal/common/util"
	fakecontext "github.com/armadaproject/armada/internal/executor/context/fake"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/util"
)

var defaultRunInfoMeta = &RunMeta{
	RunId:  "run-1",
	JobId:  "job-1",
	Queue:  "queue-1",
	JobSet: "job-set-1",
}

func TestOnStartUp_ReconcilesWithKubernetes_ActivePod(t *testing.T) {
	existingPod := createPod()

	jobRunStateManager, _ := setup(t, []*v1.Pod{existingPod})
	allKnownJobRuns := jobRunStateManager.GetAll()

	assert.Len(t, allKnownJobRuns, 1)
	assert.Equal(t, allKnownJobRuns[0].Meta.JobId, util.ExtractJobId(existingPod))
	assert.Equal(t, allKnownJobRuns[0].Meta.RunId, util.ExtractJobRunId(existingPod))
	assert.Equal(t, allKnownJobRuns[0].Meta.Queue, util.ExtractQueue(existingPod))
	assert.Equal(t, allKnownJobRuns[0].Meta.JobSet, util.ExtractJobSet(existingPod))
	assert.Equal(t, allKnownJobRuns[0].KubernetesId, string(existingPod.UID))
	assert.Equal(t, allKnownJobRuns[0].Phase, Active)
}

func TestOnStartUp_ReconcilesWithKubernetes_IgnoresDonePods(t *testing.T) {
	donePod := createPod()
	donePod.Status.Phase = v1.PodSucceeded
	donePod.Annotations[string(donePod.Status.Phase)] = fmt.Sprintf("%s", time.Now())

	jobRunStateManager, _ := setup(t, []*v1.Pod{donePod})
	allKnownJobRuns := jobRunStateManager.GetAll()

	assert.Len(t, allKnownJobRuns, 0)
}

func TestReportRunLeased(t *testing.T) {
	job := &SubmitJob{
		Meta: SubmitJobMeta{
			RunMeta: defaultRunInfoMeta,
		},
		Pod: createPod(),
	}
	jobRunStateManager, _ := setup(t, []*v1.Pod{})
	jobRunStateManager.ReportRunLeased(defaultRunInfoMeta, job)

	allKnownJobRuns := jobRunStateManager.GetAll()
	assert.Len(t, allKnownJobRuns, 1)
	assert.Equal(t, allKnownJobRuns[0].Meta, defaultRunInfoMeta)
	assert.Equal(t, allKnownJobRuns[0].KubernetesId, "")
	assert.Equal(t, allKnownJobRuns[0].Phase, Leased)
	assert.False(t, allKnownJobRuns[0].CancelRequested)
	assert.Equal(t, allKnownJobRuns[0].Job, job)
}

func TestReportRunInvalid(t *testing.T) {
	jobRunStateManager, _ := setup(t, []*v1.Pod{})
	jobRunStateManager.ReportRunInvalid(defaultRunInfoMeta)

	allKnownJobRuns := jobRunStateManager.GetAll()
	assert.Len(t, allKnownJobRuns, 1)
	assert.Equal(t, allKnownJobRuns[0].Meta, defaultRunInfoMeta)
	assert.Equal(t, allKnownJobRuns[0].KubernetesId, "")
	assert.False(t, allKnownJobRuns[0].CancelRequested)
	assert.Equal(t, allKnownJobRuns[0].Phase, Invalid)
}

func TestMarkRunSubmitting(t *testing.T) {
	cancelled := createRunState("run-1", Leased)
	cancelled.CancelRequested = true
	tests := []struct {
		name          string
		state         *RunState
		expected      bool
		expectedPhase RunPhase
	}{
		{name: "a leased run moves to Submitting", state: createRunState("run-1", Leased), expected: true, expectedPhase: Submitting},
		{name: "a cancelled run stays leased", state: cancelled, expected: false, expectedPhase: Leased},
		{name: "an active run does not change", state: createRunState("run-1", Active), expected: false, expectedPhase: Active},
		{name: "an absent run is not marked", expected: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			jobRunStateManager, _ := setup(t, []*v1.Pod{})
			jobRunStateManager.jobRunState = map[string]*RunState{}
			if tc.state != nil {
				jobRunStateManager.jobRunState["run-1"] = tc.state
			}

			assert.Equal(t, tc.expected, jobRunStateManager.MarkRunSubmitting("run-1"))
			if tc.state != nil {
				assert.Equal(t, tc.expectedPhase, jobRunStateManager.Get("run-1").Phase)
			}
		})
	}
}

func TestReportSubmissionEnd(t *testing.T) {
	tests := []struct {
		name          string
		phase         RunPhase
		report        func(store *JobRunStateStore, runId string)
		expectedPhase RunPhase
	}{
		{name: "a submitting run moves to SuccessfulSubmission", phase: Submitting, report: (*JobRunStateStore).ReportSuccessfulSubmission, expectedPhase: SuccessfulSubmission},
		{name: "a submitting run moves to FailedSubmission", phase: Submitting, report: (*JobRunStateStore).ReportFailedSubmission, expectedPhase: FailedSubmission},
		{name: "a run that is not submitting does not change", phase: Leased, report: (*JobRunStateStore).ReportSuccessfulSubmission, expectedPhase: Leased},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			jobRunStateManager, _ := setup(t, []*v1.Pod{})
			jobRunStateManager.jobRunState = map[string]*RunState{"run-1": createRunState("run-1", tc.phase)}

			tc.report(jobRunStateManager, "run-1")
			assert.Equal(t, tc.expectedPhase, jobRunStateManager.Get("run-1").Phase)
		})
	}
}

func TestRequestRunCancellation(t *testing.T) {
	jobRunStateManager, _ := setup(t, []*v1.Pod{})
	jobRunStateManager.jobRunState = map[string]*RunState{
		"run-1": createRunState("run-1", Active),
	}

	jobRunStateManager.RequestRunCancellation("run-1")
	result := jobRunStateManager.Get("run-1")
	assert.True(t, result.CancelRequested)
}

func TestOnPodEvent_MovesJobRunStateToActive(t *testing.T) {
	jobRunStateManager, executorContext := setup(t, []*v1.Pod{})

	pod1 := createPod()
	runInfo := &RunMeta{
		RunId:  util.ExtractJobRunId(pod1),
		JobId:  util.ExtractJobId(pod1),
		Queue:  util.ExtractQueue(pod1),
		JobSet: util.ExtractJobSet(pod1),
	}

	// Add leased job run
	jobRunStateManager.ReportRunLeased(runInfo, &SubmitJob{})
	jobRun := jobRunStateManager.Get(runInfo.RunId)
	assert.NotNil(t, jobRun)
	assert.Equal(t, jobRun.Phase, Leased)

	// Simulate pod added to kubernetes
	executorContext.SimulatePodAddEvent(pod1)

	jobRun = jobRunStateManager.Get(runInfo.RunId)
	assert.NotNil(t, jobRun)
	assert.Equal(t, jobRun.Phase, Active)
}

func TestDelete(t *testing.T) {
	jobRunStateManager, _ := setup(t, []*v1.Pod{})

	// Add job run
	jobRunStateManager.ReportRunLeased(defaultRunInfoMeta, &SubmitJob{})
	assert.Len(t, jobRunStateManager.GetAll(), 1)

	jobRunStateManager.Delete(defaultRunInfoMeta.RunId)
	assert.Len(t, jobRunStateManager.GetAll(), 0)
}

func TestGet(t *testing.T) {
	jobRunStateManager, _ := setup(t, []*v1.Pod{})

	// Add job run
	jobRunStateManager.ReportRunLeased(defaultRunInfoMeta, &SubmitJob{})

	jobRun := jobRunStateManager.Get(defaultRunInfoMeta.RunId)
	assert.NotNil(t, jobRun)
	assert.Equal(t, jobRun.Meta, defaultRunInfoMeta)
}

func TestGetAll(t *testing.T) {
	pod1 := createPod()
	pod2 := createPod()
	jobRunStateManager, _ := setup(t, []*v1.Pod{pod1, pod2})

	assert.Len(t, jobRunStateManager.GetAll(), 2)
}

func TestGetAllWithFilter(t *testing.T) {
	leasedRun1 := createRunState("run-1", Leased)
	leasedRun2 := createRunState("run-2", Leased)
	runningRun := createRunState("run-3", Active)
	cancelledRun := createRunState("run-4", Active)
	cancelledRun.CancelRequested = true

	jobRunStateManager, _ := setup(t, []*v1.Pod{})
	jobRunStateManager.jobRunState = map[string]*RunState{
		leasedRun1.Meta.RunId:   leasedRun1,
		leasedRun2.Meta.RunId:   leasedRun2,
		runningRun.Meta.RunId:   runningRun,
		cancelledRun.Meta.RunId: cancelledRun,
	}

	// Filter on phase
	leasedRuns := jobRunStateManager.GetAllWithFilter(func(state *RunState) bool {
		return state.Phase == Leased
	})
	assert.Len(t, leasedRuns, 2)
	sort.Slice(leasedRuns, func(i, j int) bool {
		return leasedRuns[i].Meta.RunId < leasedRuns[j].Meta.RunId
	})
	assert.Equal(t, leasedRuns[0], leasedRun1)
	assert.Equal(t, leasedRuns[1], leasedRun2)

	// Filter on attribute
	cancelledRuns := jobRunStateManager.GetAllWithFilter(func(state *RunState) bool {
		return state.CancelRequested == true
	})
	assert.Len(t, cancelledRuns, 1)
	assert.Equal(t, cancelledRuns[0], cancelledRun)
}

func TestGetByKubernetesId(t *testing.T) {
	pod1 := createPod()
	pod2 := createPod()
	jobRunStateManager, _ := setup(t, []*v1.Pod{pod1, pod2})

	jobRun := jobRunStateManager.GetByKubernetesId(string(pod1.UID))
	assert.NotNil(t, jobRun)
	assert.Equal(t, jobRun.KubernetesId, string(pod1.UID))

	jobRun = jobRunStateManager.GetByKubernetesId(string(pod2.UID))
	assert.NotNil(t, jobRun)
	assert.Equal(t, jobRun.KubernetesId, string(pod2.UID))
}

func setup(t *testing.T, existingPods []*v1.Pod) (*JobRunStateStore, *fakecontext.SyncFakeClusterContext) {
	executorContext := fakecontext.NewSyncFakeClusterContext()
	for _, pod := range existingPods {
		_, err := executorContext.SubmitPod(pod, "test", []string{})
		assert.NoError(t, err)
	}

	jobRunStateManager := NewJobRunStateStore(executorContext)
	return jobRunStateManager, executorContext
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
				domain.JobRunId: util2.NewULID(),
				domain.Queue:    util2.NewULID(),
			},
			Annotations: map[string]string{
				domain.JobSetId: fmt.Sprintf("job-set-%s", util2.NewULID()),
			},
		},
	}
}

func createRunState(runId string, phase RunPhase) *RunState {
	return &RunState{
		Phase: phase,
		Meta: &RunMeta{
			RunId: runId,
		},
	}
}
