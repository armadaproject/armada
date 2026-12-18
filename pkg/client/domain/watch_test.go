package domain

import (
	"testing"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/pkg/api"
)

func TestWatchContext_ProcessEvent(t *testing.T) {
	watchContext := NewWatchContext()

	expected := &JobInfo{Status: Pending, PodStatus: []PodStatus{Pending}, MaxUsedResources: armadaresource.ComputeResources{}, PodLastUpdated: []time.Time{{}}}

	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "1"})
	result := watchContext.GetJobInfo("1")

	assert.Equal(t, expected, result)
}

func TestWatchContext_ProcessEvent_UpdatesExisting(t *testing.T) {
	watchContext := NewWatchContext()

	expected := &JobInfo{Status: Running, PodStatus: []PodStatus{Running}, MaxUsedResources: armadaresource.ComputeResources{}, PodLastUpdated: []time.Time{{}}}

	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "1"})
	result := watchContext.GetJobInfo("1")

	assert.Equal(t, expected, result)
}

func TestWatchContext_ProcessEvent_SubmittedEventAddsJobToJobInfo(t *testing.T) {
	watchContext := NewWatchContext()

	job := api.Job{
		Id:       "1",
		JobSetId: "job-set-1",
		Queue:    "queue1",
		PodSpec: &v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "Container1",
				},
			},
		},
	}

	expected := &JobInfo{
		Status:           Submitted,
		Job:              &job,
		MaxUsedResources: armadaresource.ComputeResources{},
	}

	watchContext.ProcessEvent(&api.JobSubmittedEvent{JobId: "1", Job: &job})
	result := watchContext.GetJobInfo("1")

	assert.Equal(t, expected, result)
}

func TestWatchContext_GetCurrentState(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "2"})
	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "3"})

	expected := map[string]*JobInfo{
		"1": {Status: Queued, MaxUsedResources: armadaresource.ComputeResources{}},
		"2": {Status: Pending, PodStatus: []PodStatus{Pending}, MaxUsedResources: armadaresource.ComputeResources{}, PodLastUpdated: []time.Time{{}}},
		"3": {Status: Running, PodStatus: []PodStatus{Running}, MaxUsedResources: armadaresource.ComputeResources{}, PodLastUpdated: []time.Time{{}}},
	}

	result := watchContext.GetCurrentState()

	assert.Equal(t, expected, result)
}

func TestWatchContext_GetCurrentStateSummary(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "2"})
	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "3"})

	expected := "Queued:   1, Leased:   0, Pending:   1, Running:   1, Succeeded:   0, Failed:   0, Cancelled:   0, Preempted:   0"
	result := watchContext.GetCurrentStateSummary()

	assert.Equal(t, expected, result)
}

func TestWatchContext_GetCurrentStateSummary_IsCorrectlyAlteredOnUpdateToExistingJob(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "1"})
	expected := "Queued:   0, Leased:   0, Pending:   1, Running:   0, Succeeded:   0, Failed:   0, Cancelled:   0, Preempted:   0"
	result := watchContext.GetCurrentStateSummary()
	assert.Equal(t, result, expected)
}

func TestWatchContext_GetNumberOfJobsInStates(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	result := watchContext.GetNumberOfJobsInStates([]JobStatus{Queued})

	assert.Equal(t, 1, result)
}

func TestWatchContext_GetNumberOfJobs(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	result := watchContext.GetNumberOfJobs()

	assert.Equal(t, 1, result)

	watchContext.ProcessEvent(&api.JobSucceededEvent{JobId: "73"})
	result = watchContext.GetNumberOfJobs()

	assert.Equal(t, 2, result)
}

// Succeeded/failed/cancelled jobs are considered finished
func TestWatchContext_GetNumberOfFinishedJobs(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	assert.Equal(t, 0, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobCancelledEvent{JobId: "1"})
	assert.Equal(t, 1, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "1"})
	assert.Equal(t, 0, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobSucceededEvent{JobId: "1"})
	assert.Equal(t, 1, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobLeasedEvent{JobId: "1"})
	assert.Equal(t, 0, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "2"})
	assert.Equal(t, 0, watchContext.GetNumberOfFinishedJobs())

	watchContext.ProcessEvent(&api.JobSucceededEvent{JobId: "2"})
	watchContext.ProcessEvent(&api.JobFailedEvent{JobId: "1"})
	assert.Equal(t, 2, watchContext.GetNumberOfFinishedJobs())
}

func TestWatchContext_GetNumberOfJobsInStates_IsCorrectlyUpdatedOnUpdateToExistingJobState(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1"})
	assert.Equal(t, 1, watchContext.GetNumberOfJobsInStates([]JobStatus{Queued}))

	watchContext.ProcessEvent(&api.JobPendingEvent{JobId: "1"})
	assert.Equal(t, 0, watchContext.GetNumberOfJobsInStates([]JobStatus{Queued}))
	assert.Equal(t, 1, watchContext.GetNumberOfJobsInStates([]JobStatus{Pending}))
}

func TestWatchContext_EventsOutOfOrder(t *testing.T) {
	watchContext := NewWatchContext()

	now := time.Now().UTC()
	job := api.Job{
		Id:       "1",
		JobSetId: "job-set-1",
		Queue:    "queue1",
		PodSpec: &v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "Container1",
				},
			},
		},
	}

	watchContext.ProcessEvent(&api.JobUtilisationEvent{JobId: "1", Created: protoutil.ToTimestamp(now.Add(10 * time.Second))})
	assert.Equal(t, &JobInfo{MaxUsedResources: armadaresource.ComputeResources{}}, watchContext.GetJobInfo("1"))
	assert.Equal(t, map[JobStatus]int{}, watchContext.stateSummary)

	watchContext.ProcessEvent(&api.JobSucceededEvent{JobId: "1", Created: protoutil.ToTimestamp(now)})
	assert.Equal(
		t,
		&JobInfo{
			Status:           Succeeded,
			PodStatus:        []PodStatus{Succeeded},
			LastUpdate:       now,
			PodLastUpdated:   []time.Time{now},
			MaxUsedResources: armadaresource.ComputeResources{},
		},
		watchContext.GetJobInfo("1"),
	)
	assert.Equal(t, map[JobStatus]int{Succeeded: 1}, watchContext.stateSummary)

	watchContext.ProcessEvent(&api.JobQueuedEvent{JobId: "1", Created: protoutil.ToTimestamp(now.Add(-1 * time.Second))})
	assert.Equal(
		t,
		&JobInfo{
			Status:           Succeeded,
			PodStatus:        []PodStatus{Succeeded},
			LastUpdate:       now,
			PodLastUpdated:   []time.Time{now},
			MaxUsedResources: armadaresource.ComputeResources{},
		},
		watchContext.GetJobInfo("1"),
	)
	assert.Equal(t, map[JobStatus]int{Succeeded: 1}, watchContext.stateSummary)

	watchContext.ProcessEvent(&api.JobSubmittedEvent{JobId: "1", Job: &job, Created: protoutil.ToTimestamp(now.Add(-2 * time.Second))})
	assert.Equal(
		t,
		&JobInfo{
			Status:           Succeeded,
			PodStatus:        []PodStatus{Succeeded},
			LastUpdate:       now,
			PodLastUpdated:   []time.Time{now},
			Job:              &job,
			MaxUsedResources: armadaresource.ComputeResources{},
		},
		watchContext.GetJobInfo("1"),
	)
	assert.Equal(t, map[JobStatus]int{Succeeded: 1}, watchContext.stateSummary)
}

func TestWatchContext_RetryableFailedEventIsNotTerminal(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobFailedEvent{JobId: "1", Retryable: true})

	info := watchContext.GetJobInfo("1")
	assert.Equal(t, JobStatus(Queued), info.Status, "a retryable failure must leave the job non-terminal")
	assert.Equal(t, 0, watchContext.GetNumberOfFinishedJobs(), "a retryable failure must not count as finished")

	// A later attempt can still succeed.
	watchContext.ProcessEvent(&api.JobSucceededEvent{JobId: "1"})
	assert.Equal(t, JobStatus(Succeeded), watchContext.GetJobInfo("1").Status)
}

func TestWatchContext_NonRetryableFailedEventIsTerminal(t *testing.T) {
	watchContext := NewWatchContext()

	watchContext.ProcessEvent(&api.JobRunningEvent{JobId: "1"})
	watchContext.ProcessEvent(&api.JobFailedEvent{JobId: "1"})

	assert.Equal(t, JobStatus(Failed), watchContext.GetJobInfo("1").Status)
	assert.Equal(t, 1, watchContext.GetNumberOfFinishedJobs())
}

func TestWatchContext_PreemptedEvent(t *testing.T) {
	now := time.Now().UTC()
	tests := map[string]struct {
		events           []api.Event
		expectedStatus   JobStatus
		expectedFinished bool
	}{
		"Preempted job is finished": {
			events: []api.Event{
				&api.JobRunningEvent{JobId: "1"},
				&api.JobPreemptedEvent{JobId: "1"},
			},
			expectedStatus:   Preempted,
			expectedFinished: true,
		},
		"Preempted job stays preempted after a JobFailedEvent": {
			events: []api.Event{
				&api.JobRunningEvent{JobId: "1"},
				&api.JobPreemptedEvent{JobId: "1"},
				&api.JobFailedEvent{JobId: "1"},
			},
			expectedStatus:   Preempted,
			expectedFinished: true,
		},
		"Preempted job ignores an older event": {
			events: []api.Event{
				&api.JobRunningEvent{JobId: "1", Created: protoutil.ToTimestamp(now)},
				&api.JobPreemptedEvent{JobId: "1", Created: protoutil.ToTimestamp(now.Add(2 * time.Second))},
				&api.JobQueuedEvent{JobId: "1", Created: protoutil.ToTimestamp(now.Add(time.Second))},
			},
			expectedStatus:   Preempted,
			expectedFinished: true,
		},
		"A retryable preemption queues the job again": {
			events: []api.Event{
				&api.JobRunningEvent{JobId: "1"},
				&api.JobPreemptedEvent{JobId: "1", Retryable: true},
			},
			expectedStatus:   Queued,
			expectedFinished: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			watchContext := NewWatchContext()
			for _, event := range tc.events {
				watchContext.ProcessEvent(event)
			}

			assert.Equal(t, tc.expectedStatus, watchContext.GetJobInfo("1").Status)
			assert.Equal(t, tc.expectedFinished, watchContext.AreJobsFinished([]string{"1"}))
			expectedFinishedJobs := 0
			if tc.expectedFinished {
				expectedFinishedJobs = 1
			}
			assert.Equal(t, expectedFinishedJobs, watchContext.GetNumberOfFinishedJobs(), "the job counts once")
		})
	}
}

func TestWatchContext_UtilisationEvent(t *testing.T) {
	watchContext := NewWatchContext()
	oneCpu := resource.MustParse("1")
	watchContext.ProcessEvent(&api.JobUtilisationEvent{
		JobId:        "job1",
		JobSetId:     "",
		Queue:        "",
		Created:      types.TimestampNow(),
		ClusterId:    "",
		KubernetesId: "",
		MaxResourcesForPeriod: map[string]*resource.Quantity{
			"cpu": &oneCpu,
		},
	})
	assert.Equal(t, resource.MustParse("1"), watchContext.GetJobInfo("job1").MaxUsedResources["cpu"])
}
