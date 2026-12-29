package scheduleringester

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"

	f "github.com/armadaproject/armada/internal/common/ingest/testfixtures"
	"github.com/armadaproject/armada/internal/common/util"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
)

func TestMerge(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	jobId3 := util.NewULID()
	markJobsFailed1 := MarkJobsFailed{jobId1: false, jobId2: false}
	markJobsFailed2 := MarkJobsFailed{jobId2: true, jobId3: true}
	ok := markJobsFailed1.Merge(markJobsFailed2)
	assert.True(t, ok)
	assert.Equal(t, MarkJobsFailed{jobId1: false, jobId2: true, jobId3: true}, markJobsFailed1)

	jobId4 := util.NewULID()
	markJobsSucceeded1 := MarkJobsSucceeded{jobId1: true, jobId4: true}
	ok = markJobsFailed1.Merge(markJobsSucceeded1)
	assert.False(t, ok)
	assert.Equal(t, MarkJobsFailed{jobId1: false, jobId2: true, jobId3: true}, markJobsFailed1)
}

func TestMerge_MarkRunsForJobPreemptRequested(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	jobId3 := util.NewULID()
	jobId4 := util.NewULID()
	markPreemptRequested1 := MarkRunsForJobPreemptRequested{
		preemptUser: "user1",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"}},
	}
	markPreemptRequested2 := MarkRunsForJobPreemptRequested{
		preemptUser: "user1",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId2: "test-preempt-reason"}},
	}
	markPreemptRequested3 := MarkRunsForJobPreemptRequested{
		preemptUser: "user1",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set2"}: {jobId3: "test-preempt-reason"}},
	}
	markPreemptRequested4 := MarkRunsForJobPreemptRequested{
		preemptUser: "user1",
		jobSets:     map[JobSetKey]map[string]string{{queue: "test-queue-2", jobSet: "set1"}: {jobId4: "test-preempt-reason"}},
	}

	ok := markPreemptRequested1.Merge(markPreemptRequested2)
	assert.True(t, ok)
	ok = markPreemptRequested1.Merge(markPreemptRequested3)
	assert.True(t, ok)
	ok = markPreemptRequested1.Merge(markPreemptRequested4)
	assert.True(t, ok)

	assert.Equal(t,
		MarkRunsForJobPreemptRequested{
			preemptUser: "user1",
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}:  {jobId1: "test-preempt-reason", jobId2: "test-preempt-reason"},
				{queue: testQueueName, jobSet: "set2"}:  {jobId3: "test-preempt-reason"},
				{queue: "test-queue-2", jobSet: "set1"}: {jobId4: "test-preempt-reason"},
			},
		},
		markPreemptRequested1)
}

func TestMerge_MarkRunsForJobPreemptRequested_DifferentUsersDoNotMerge(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	markPreemptRequested1 := MarkRunsForJobPreemptRequested{
		preemptUser: "alice",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"}},
	}
	markPreemptRequested2 := MarkRunsForJobPreemptRequested{
		preemptUser: "bob",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId2: "test-preempt-reason"}},
	}

	ok := markPreemptRequested1.Merge(markPreemptRequested2)
	assert.False(t, ok)
	assert.Equal(t,
		MarkRunsForJobPreemptRequested{
			preemptUser: "alice",
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"},
			},
		},
		markPreemptRequested1)
}

func TestMerge_MarkRunsForJobPreemptRequested_EmptyAndNonEmptyUsersDoNotMerge(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	markPreemptRequested1 := MarkRunsForJobPreemptRequested{
		preemptUser: "",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"}},
	}
	markPreemptRequested2 := MarkRunsForJobPreemptRequested{
		preemptUser: "alice",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId2: "test-preempt-reason"}},
	}

	ok := markPreemptRequested1.Merge(markPreemptRequested2)
	assert.False(t, ok)
	assert.Equal(t,
		MarkRunsForJobPreemptRequested{
			preemptUser: "",
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"},
			},
		},
		markPreemptRequested1)
}

func TestMerge_MarkRunsForJobPreemptRequested_NonEmptyAndEmptyUsersDoNotMerge(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	markPreemptRequested1 := MarkRunsForJobPreemptRequested{
		preemptUser: "alice",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"}},
	}
	markPreemptRequested2 := MarkRunsForJobPreemptRequested{
		preemptUser: "",
		jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobId2: "test-preempt-reason"}},
	}

	ok := markPreemptRequested1.Merge(markPreemptRequested2)
	assert.False(t, ok)
	assert.Equal(t,
		MarkRunsForJobPreemptRequested{
			preemptUser: "alice",
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {jobId1: "test-preempt-reason"},
			},
		},
		markPreemptRequested1)
}

func TestMerge_UpdateJobPriorities(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	updateJobPriorities := &UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 1}, jobIds: []string{jobId1}, Requestor: "reprioritize-user"}
	updateJobPriorities2 := &UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 1}, jobIds: []string{jobId2}, Requestor: "reprioritize-user"}
	ok := updateJobPriorities.Merge(updateJobPriorities2)
	assert.True(t, ok)
	assert.Equal(t, updateJobPriorities, &UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 1}, jobIds: []string{jobId1, jobId2}, Requestor: "reprioritize-user"})
}

func TestMerge_UpdateJobSchedulingInfo(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	jobId3 := util.NewULID()
	jobId4 := util.NewULID()
	updateSchedulingInfo1 := UpdateJobSchedulingInfo{jobId1: &JobSchedulingInfoUpdate{[]byte("job 1"), 1}, jobId2: &JobSchedulingInfoUpdate{[]byte("job 2"), 1}, jobId3: &JobSchedulingInfoUpdate{[]byte("job 3 v2"), 2}}
	updateSchedulingInfo2 := UpdateJobSchedulingInfo{jobId2: &JobSchedulingInfoUpdate{[]byte("job 2 v2"), 2}, jobId3: &JobSchedulingInfoUpdate{[]byte("job 3"), 1}, jobId4: &JobSchedulingInfoUpdate{[]byte("job 4"), 1}}
	expectedResult := UpdateJobSchedulingInfo{
		jobId1: &JobSchedulingInfoUpdate{[]byte("job 1"), 1},
		jobId2: &JobSchedulingInfoUpdate{[]byte("job 2 v2"), 2},
		jobId3: &JobSchedulingInfoUpdate{[]byte("job 3 v2"), 2},
		jobId4: &JobSchedulingInfoUpdate{[]byte("job 4"), 1},
	}
	ok := updateSchedulingInfo1.Merge(updateSchedulingInfo2)
	assert.True(t, ok)
	assert.Equal(t, expectedResult, updateSchedulingInfo1)
}

func TestMerge_UpdateJobQueuedState(t *testing.T) {
	jobId1 := util.NewULID()
	jobId2 := util.NewULID()
	jobId3 := util.NewULID()
	jobId4 := util.NewULID()
	updatedJobQueuedState1 := UpdateJobQueuedState{jobId1: &JobQueuedStateUpdate{true, 1}, jobId2: &JobQueuedStateUpdate{true, 1}, jobId3: &JobQueuedStateUpdate{false, 2}}
	updateJobQueuedState2 := UpdateJobQueuedState{jobId2: &JobQueuedStateUpdate{false, 2}, jobId3: &JobQueuedStateUpdate{true, 1}, jobId4: &JobQueuedStateUpdate{true, 1}}
	expectedResult := UpdateJobQueuedState{
		jobId1: &JobQueuedStateUpdate{true, 1},
		jobId2: &JobQueuedStateUpdate{false, 2},
		jobId3: &JobQueuedStateUpdate{false, 2},
		jobId4: &JobQueuedStateUpdate{true, 1},
	}
	ok := updatedJobQueuedState1.Merge(updateJobQueuedState2)
	assert.True(t, ok)
	assert.Equal(t, expectedResult, updatedJobQueuedState1)
}

func TestMerge_EndTimeWritesGiveTheResultOfSeparateWrites(t *testing.T) {
	first, second := time.Unix(1, 0), time.Unix(2, 0)
	tests := []struct {
		name     string
		older    DbOperation
		newer    DbOperation
		expected DbOperation
	}{
		{
			name:     "a second success of a run keeps the first time",
			older:    MarkRunsSucceeded{"run-1": {JobId: "job-1", Time: first}},
			newer:    MarkRunsSucceeded{"run-1": {JobId: "job-1", Time: second}, "run-2": {JobId: "job-2", Time: second}},
			expected: MarkRunsSucceeded{"run-1": {JobId: "job-1", Time: first}, "run-2": {JobId: "job-2", Time: second}},
		},
		{
			name:     "a second cancellation of a job keeps the first time",
			older:    MarkJobsCancelled{"job-1": first},
			newer:    MarkJobsCancelled{"job-1": second, "job-2": second},
			expected: MarkJobsCancelled{"job-1": first, "job-2": second},
		},
		{
			name:     "a second failure of a run keeps the first time and every flag",
			older:    MarkRunsFailed{"run-1": {JobId: "job-1", LeaseReturned: true, FailureTime: first}},
			newer:    MarkRunsFailed{"run-1": {JobId: "job-1", RunAttempted: true, FailureTime: second}, "run-2": {JobId: "job-2", FailureTime: second}},
			expected: MarkRunsFailed{"run-1": {JobId: "job-1", LeaseReturned: true, RunAttempted: true, FailureTime: first}, "run-2": {JobId: "job-2", FailureTime: second}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.True(t, tc.older.Merge(tc.newer))
			assert.Equal(t, tc.expected, tc.older)
		})
	}
}

func TestCanBeAppliedBefore_EndTimeWritesKeepTheirOrder(t *testing.T) {
	now := time.Unix(1, 0)
	succeeded := func(run, job string) MarkRunsSucceeded { return MarkRunsSucceeded{run: {JobId: job, Time: now}} }
	stopped := func(run, job string) MarkRunsStopped { return MarkRunsStopped{run: {JobId: job, Time: now}} }
	failed := func(run, job string) MarkRunsFailed {
		return MarkRunsFailed{run: &JobRunFailed{JobId: job, FailureTime: now}}
	}
	cancelled := MarkJobsCancelled{"job-1": now}
	tests := []struct {
		name     string
		newer    DbOperation
		older    DbOperation
		expected bool
	}{
		{name: "a success does not move before a stop of the same run", newer: succeeded("run-1", "job-1"), older: stopped("run-1", "job-1"), expected: false},
		{name: "a failure does not move before a stop of the same run", newer: failed("run-1", "job-1"), older: stopped("run-1", "job-1"), expected: false},
		{name: "a success moves before a stop of another run", newer: succeeded("run-1", "job-1"), older: stopped("run-2", "job-2"), expected: true},
		{name: "a stop does not move before a success of the same run", newer: stopped("run-1", "job-1"), older: succeeded("run-1", "job-1"), expected: false},
		{name: "a stop does not move before a failure of the same run", newer: stopped("run-1", "job-1"), older: failed("run-1", "job-1"), expected: false},
		{name: "a stop moves before a success of another run", newer: stopped("run-1", "job-1"), older: succeeded("run-2", "job-2"), expected: true},
		{name: "a success does not move before a failure of the same run", newer: succeeded("run-1", "job-1"), older: failed("run-1", "job-1"), expected: false},
		{name: "a failure does not move before a success of the same run", newer: failed("run-1", "job-1"), older: succeeded("run-1", "job-1"), expected: false},
		{name: "a failure moves before a success of another run", newer: failed("run-2", "job-2"), older: succeeded("run-1", "job-1"), expected: true},
		{name: "a job cancellation never moves before a failure", newer: cancelled, older: failed("run-2", "job-2"), expected: false},
		{name: "a job cancellation never moves before a success", newer: cancelled, older: succeeded("run-2", "job-2"), expected: false},
		{name: "a job cancellation never moves before a stop", newer: cancelled, older: stopped("run-2", "job-2"), expected: false},
		{name: "a failure does not move before a cancellation of its job", newer: failed("run-1", "job-1"), older: cancelled, expected: false},
		{name: "a failure moves before a cancellation of another job", newer: failed("run-2", "job-2"), older: cancelled, expected: true},
		{name: "a success does not move before a cancellation of its job", newer: succeeded("run-1", "job-1"), older: cancelled, expected: false},
		{name: "a stop does not move before a cancellation of its job", newer: stopped("run-1", "job-1"), older: cancelled, expected: false},
		{name: "a stop moves before a cancellation of another job", newer: stopped("run-2", "job-2"), older: cancelled, expected: true},
		{name: "a failure moves before a stop of another run", newer: failed("run-1", "job-1"), older: stopped("run-2", "job-2"), expected: true},
		{name: "a stop moves before a failure of another run", newer: stopped("run-1", "job-1"), older: failed("run-2", "job-2"), expected: true},
		{name: "a success moves before a failure of another run", newer: succeeded("run-1", "job-1"), older: failed("run-2", "job-2"), expected: true},
		{name: "a success moves before a cancellation of another job", newer: succeeded("run-2", "job-2"), older: cancelled, expected: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, tc.newer.CanBeAppliedBefore(tc.older))
		})
	}
}

func TestCanBeAppliedBefore_UpdateJobSetPriorities(t *testing.T) {
	first := UpdateJobSetPriorities{
		jobSets:   map[JobSetKey]int64{{queue: testQueueName, jobSet: "set1"}: 1},
		Requestor: "alice",
	}
	second := UpdateJobSetPriorities{
		jobSets:   map[JobSetKey]int64{{queue: testQueueName, jobSet: "set1"}: 2},
		Requestor: "bob",
	}

	assert.False(t, second.CanBeAppliedBefore(first))
}

func TestAppendDbOperation_PreservesJobSetReprioritisationOrder(t *testing.T) {
	jobSet := JobSetKey{queue: testQueueName, jobSet: "set1"}
	first := UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{jobSet: 1}, Requestor: "alice"}
	second := UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{jobSet: 2}, Requestor: "bob"}

	var ops []DbOperation
	ops = AppendDbOperation(ops, first)
	ops = AppendDbOperation(ops, second)

	if assert.Len(t, ops, 2) {
		op0, ok0 := ops[0].(UpdateJobSetPriorities)
		op1, ok1 := ops[1].(UpdateJobSetPriorities)
		if assert.True(t, ok0) && assert.True(t, ok1) {
			assert.Equal(t, "alice", op0.Requestor)
			assert.Equal(t, int64(1), op0.jobSets[jobSet])
			assert.Equal(t, "bob", op1.Requestor)
			assert.Equal(t, int64(2), op1.jobSets[jobSet])
		}
	}
}

func TestMerge_InsertPartitionMarker(t *testing.T) {
	marker1 := &InsertPartitionMarker{markers: []*schedulerdb.Marker{
		{
			PartitionID: int32(1),
		},
	}}
	marker2 := &InsertPartitionMarker{markers: []*schedulerdb.Marker{
		{
			PartitionID: int32(2),
		},
	}}
	expectedOutput := &InsertPartitionMarker{markers: []*schedulerdb.Marker{
		{
			PartitionID: int32(1),
		},
		{
			PartitionID: int32(2),
		},
	}}

	marker1.Merge(marker2)

	assert.Equal(t, expectedOutput, marker1)
}

// Test that db op optimisation
// 1. produces the expected number of ops after optimisations and
// 2. results in the same end state as if no optimisation had been applied.
func TestDbOperationOptimisation(t *testing.T) {
	jobIds := make([]string, 10)
	for i := range jobIds {
		jobIds[i] = util.NewULID()
	}
	runIds := make([]string, 10)
	for i := range runIds {
		runIds[i] = uuid.NewString()
	}
	tests := map[string]struct {
		N   int           // Expected number of ops after optimisation.
		Ops []DbOperation // Ops sequence to optimise.
	}{
		"InsertJobs": {N: 1, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}}, // 1
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}}}, // 1
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}}, // 1
			InsertJobs{jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}}}, // 1
		}},
		"InsertJobs, InsertRuns": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}},                                            // 1
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}}, // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}},                                            // 2
			InsertRuns{runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[1]}}}, // 2
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}},                                            // 2
			InsertRuns{runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2]}}}, // 2
		}},
		"UpdateJobSetPriorities": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},             // 1
			UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{{queue: testQueueName, jobSet: "set1"}: 1}, Requestor: "reprioritize-user"}, // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}},             // 3
			UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{{queue: testQueueName, jobSet: "set2"}: 2}, Requestor: "reprioritize-user"}, // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}},             // 3
		}},
		"UpdateJobSetPriorities, UpdateJobPriorities": {N: 5, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},                                                                 // 1
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}},                                                                 // 1
			&UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 1}, jobIds: []string{jobIds[0]}, Requestor: "reprioritize-user"}, // 2
			UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{{queue: testQueueName, jobSet: "set1"}: 2}, Requestor: "reprioritize-user"},                                                     // 3
			&UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 3}, jobIds: []string{jobIds[1]}, Requestor: "reprioritize-user"}, // 4
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set2"}}},                                                                 // 1
			&UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 4}, jobIds: []string{jobIds[1]}, Requestor: "reprioritize-user"}, // 5
			&UpdateJobPriorities{key: JobReprioritiseKey{JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"}, Priority: 4}, jobIds: []string{jobIds[2]}, Requestor: "reprioritize-user"}, // 5
		}},
		"MarkJobSetsCancelRequested": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}}, // 1
			MarkJobSetsCancelRequested{
				cancelUser: f.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set1"}: {cancelQueued: true, cancelLeased: true},
				},
			}, // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}}, // 3
			MarkJobSetsCancelRequested{
				cancelUser: f.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set2"}: {cancelQueued: true, cancelLeased: true},
				},
			}, // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}}, // 3
		}},
		"MarkJobSetsCancelRequested, MarkJobsCancelRequested": {N: 4, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}}, // 1
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}}, // 1
			MarkJobsCancelRequested{
				cancelUser: f.CancelUser,
				jobIds: map[JobSetKey][]string{
					{queue: testQueueName, jobSet: "set1"}: {jobIds[0]},
				},
			}, // 2
			MarkJobSetsCancelRequested{
				cancelUser: f.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set1"}: {cancelQueued: true, cancelLeased: true},
				},
			}, // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}}, // 4
			MarkJobsCancelRequested{
				cancelUser: f.CancelUser,
				jobIds: map[JobSetKey][]string{
					{queue: testQueueName, jobSet: "set1"}: {jobIds[1]},
				},
			}, // 4
			MarkJobsCancelRequested{
				cancelUser: f.CancelUser,
				jobIds: map[JobSetKey][]string{
					{queue: testQueueName, jobSet: "set1"}: {jobIds[2]},
				},
			}, // 4
		}},
		"MarkRunsForJobPreemptRequested": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}},
			MarkRunsForJobPreemptRequested{
				preemptUser: "test-user",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[0]: "test-reason"}},
			},
			MarkRunsForJobPreemptRequested{
				preemptUser: "test-user",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[1]: "test-reason"}},
			},
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}},
			MarkRunsForJobPreemptRequested{
				preemptUser: "test-user",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[2]: "test-reason"}},
			},
		}},
		"MarkRunsForJobPreemptRequested different users": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}},
			MarkRunsForJobPreemptRequested{
				preemptUser: "alice",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[0]: "test-reason"}},
			},
			MarkRunsForJobPreemptRequested{
				preemptUser: "bob",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[1]: "test-reason"}},
			},
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}},
		}},
		"MarkJobsSucceeded": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}}, // 1
			MarkJobsSucceeded{jobIds[0]: true},                                            // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}}, // 2
			MarkJobsSucceeded{jobIds[1]: true},                                            // 2
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}}, // 2
		}},
		"MarkJobsFailed": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}}, // 1
			MarkJobsFailed{jobIds[0]: true},                                               // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}}, // 2
			MarkJobsFailed{jobIds[1]: true},                                               // 2
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}}, // 2
		}},
		"MarkJobsCancelled": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}}, // 1
			MarkJobsCancelled{jobIds[0]: time.Time{}},                                     // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}}, // 2
			MarkJobsCancelled{jobIds[1]: time.Time{}},                                     // 2
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}}, // 2
		}},
		"MarkRunsSucceeded": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}},                                            // 1
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}}, // 2
			MarkRunsSucceeded{runIds[0]: {JobId: jobIds[0]}},                                                                         // 3
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}},                                            // 3
			InsertRuns{runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[1]}}}, // 3
			MarkRunsSucceeded{runIds[1]: {JobId: jobIds[1]}},                                                                         // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}},                                            // 3
		}},
		"cancellations and run failures of other jobs merge into one operation each": {N: 5, Ops: func() []DbOperation {
			jobs := InsertJobs{}
			runs := InsertRuns{}
			for i := 0; i < 8; i++ {
				jobs[jobIds[i]] = &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[i], Queue: testQueueName, JobSet: "set1"}}
				if i%2 == 1 {
					runs[runIds[i]] = &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[i], RunID: runIds[i]}}
				}
			}
			ops := []DbOperation{jobs, runs}
			for i := 0; i < 8; i += 2 {
				ops = append(ops,
					MarkJobsCancelled{jobIds[i]: time.Unix(1, 0)},
					MarkRunsFailed{runIds[i+1]: &JobRunFailed{JobId: jobIds[i+1], FailureTime: time.Unix(1, 0)}},
				)
			}
			return ops
		}()},
		"a failure and a later cancellation of its job keep their order": {N: 4, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},      // 1
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}}, // 2
			MarkRunsFailed{runIds[0]: &JobRunFailed{JobId: jobIds[0], FailureTime: time.Unix(1, 0)}},                                 // 3
			MarkJobsCancelled{jobIds[0]: time.Unix(2, 0)},                                                                            // 4
		}},
		"a later stop request or stop time of a run keeps the first": {N: 3, Ops: []DbOperation{
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}},    // 1
			MarkRunsStopRequested{runIds[0]: []byte("first")},                                                                           // 3
			InsertRuns{runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}}},    // 1
			MarkRunsStopRequested{runIds[1]: []byte("first"), runIds[0]: []byte("second")},                                              // 3
			MarkRunsStopped{runIds[0]: {JobId: jobIds[0], Time: time.Unix(1, 0)}},                                                       // 2
			MarkRunsStopped{runIds[0]: {JobId: jobIds[0], Time: time.Unix(2, 0)}, runIds[1]: {JobId: jobIds[1], Time: time.Unix(2, 0)}}, // 2
		}},
		"MarkRunsFailed": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}},                                            // 1
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}}, // 2
			MarkRunsFailed{runIds[0]: &JobRunFailed{JobId: jobIds[0], LeaseReturned: true, RunAttempted: true}},                      // 3
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}},                                            // 3
			InsertRuns{runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[1]}}}, // 3
			MarkRunsFailed{runIds[1]: &JobRunFailed{JobId: jobIds[1], LeaseReturned: true, RunAttempted: true}},                      // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}},                                            // 3
		}},
		"MarkRunsRunning": {N: 3, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}},                                            // 1
			InsertRuns{runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}}}, // 2
			MarkRunsRunning{runIds[0]: time.Time{}},                                                                                  // 3
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}},                                            // 3
			InsertRuns{runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[1]}}}, // 3
			MarkRunsRunning{runIds[1]: time.Time{}},                                                                                  // 3
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}},                                            // 3
		}},
		"InsertPartitionMarker": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}}, // 1
			&InsertPartitionMarker{markers: []*schedulerdb.Marker{}},                      // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}}, // 1
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}}, // 1
		}},
		"UpdateJobSchedulingInfo": {N: 2, Ops: []DbOperation{
			InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}}},    // 1
			UpdateJobSchedulingInfo{jobIds[0]: &JobSchedulingInfoUpdate{[]byte("job 1"), 1}}, // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}},    // 1
			UpdateJobSchedulingInfo{jobIds[1]: &JobSchedulingInfoUpdate{[]byte("job 2"), 1}}, // 2
			InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2]}}},    // 1
			UpdateJobSchedulingInfo{jobIds[2]: &JobSchedulingInfoUpdate{[]byte("job 3"), 1}}, // 2
		}},
		"UpdateJobQueuedState": {N: 2, Ops: []DbOperation{
			UpdateJobQueuedState{jobIds[0]: &JobQueuedStateUpdate{true, 1}},               // 2
			InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}}}, // 1
			UpdateJobQueuedState{jobIds[1]: &JobQueuedStateUpdate{false, 1}},              // 2
			UpdateJobQueuedState{jobIds[2]: &JobQueuedStateUpdate{true, 3}},               // 2
		}},
		// No merging will occur for the below operations, so len(Ops) == N
		"UpsertExecutorSettings": {N: 1, Ops: []DbOperation{
			UpsertExecutorSettings{f.ExecutorId: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
		}},
		"UpsertExecutorSettings x3, same executors": {N: 3, Ops: []DbOperation{
			UpsertExecutorSettings{f.ExecutorId: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId2: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId2, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId, Cordoned: false, CordonReason: ""}},
		}},
		"UpsertExecutorSettings x3, different executors": {N: 3, Ops: []DbOperation{
			UpsertExecutorSettings{f.ExecutorId: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId2: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId2, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId3: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId3, Cordoned: false, CordonReason: ""}},
		}},
		"DeleteExecutorUpsert, ExecutorSettingsDelete": {N: 4, Ops: []DbOperation{
			DeleteExecutorSettings{f.ExecutorId: &ExecutorSettingsDelete{ExecutorID: f.ExecutorId}},
			UpsertExecutorSettings{f.ExecutorId: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId2: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId2, Cordoned: true, CordonReason: f.ExecutorCordonReason}},
			UpsertExecutorSettings{f.ExecutorId3: &ExecutorSettingsUpsert{ExecutorID: f.ExecutorId3, Cordoned: false, CordonReason: ""}},
		}},
		"DeleteExecutor": {N: 1, Ops: []DbOperation{
			DeleteExecutor{f.ExecutorId: &ExecutorDelete{ExecutorID: f.ExecutorId}},
		}},
		"DeleteExecutor x3, different executors": {N: 3, Ops: []DbOperation{
			DeleteExecutor{f.ExecutorId: &ExecutorDelete{ExecutorID: f.ExecutorId}},
			DeleteExecutor{f.ExecutorId2: &ExecutorDelete{ExecutorID: f.ExecutorId2}},
			DeleteExecutor{f.ExecutorId3: &ExecutorDelete{ExecutorID: f.ExecutorId3}},
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Compute expected end state.
			expected := newMockDb()
			err := expected.applySeveral(tc.Ops)
			if !assert.NoError(t, err) {
				return
			}

			// Re-order and merge ops.
			// Mutates the original ops defined in the test case.
			var optimised []DbOperation
			for _, op := range tc.Ops {
				optimised = AppendDbOperation(optimised, op)
			}

			// Print the optimised ops to help debug.
			fmt.Printf("[%s] optimised ops:\n", name)
			for i, op := range optimised {
				fmt.Printf("%d:\t%T\n", i, op)
			}

			// Compute end state of optimised sequence.
			actual := newMockDb()
			err = actual.applySeveral(optimised)
			if !assert.NoError(t, err) {
				return
			}

			assert.Equal(t, tc.N, len(optimised))
			assertDbEquals(t, expected, actual)
		})
	}
}

func TestInsertJobRequestCancel(t *testing.T) {
	// Submit jobs to two different job sets.
	var ops []DbOperation
	expectedCancelledIds := make(map[string]bool)
	for i := 0; i < 2; i++ {
		job := &schedulerdb.Job{JobID: util.NewULID(), Queue: testQueueName, JobSet: "set1"}
		expectedCancelledIds[job.JobID] = true
		ops = append(ops, InsertJobs{job.JobID: &JobInsertion{Job: job}})
	}
	for i := 0; i < 2; i++ {
		job := &schedulerdb.Job{JobID: util.NewULID(), Queue: testQueueName, JobSet: "set2"}
		ops = append(ops, InsertJobs{job.JobID: &JobInsertion{Job: job}})
	}

	// Cancel one job set.
	ops = append(ops, MarkJobSetsCancelRequested{
		cancelUser: f.CancelUser,
		jobSets: map[JobSetKey]*JobSetCancelAction{
			{queue: testQueueName, jobSet: "set1"}: {cancelQueued: true, cancelLeased: true},
		},
	})

	// Submit some more jobs to both job sets.
	for i := 0; i < 2; i++ {
		job := &schedulerdb.Job{JobID: util.NewULID(), Queue: testQueueName, JobSet: "set2"}
		ops = append(ops, InsertJobs{job.JobID: &JobInsertion{Job: job}})
	}
	for i := 0; i < 2; i++ {
		job := &schedulerdb.Job{JobID: util.NewULID(), Queue: testQueueName, JobSet: "set1"}
		ops = append(ops, InsertJobs{job.JobID: &JobInsertion{Job: job}})
	}

	// Apply ops to a database.
	expectedDb := newMockDb()
	err := expectedDb.applySeveral(ops)
	if !assert.NoError(t, err) {
		return
	}

	// Check that the mockDb did the right thing.
	for jobId, job := range expectedDb.Jobs {
		_, ok := expectedCancelledIds[jobId]
		if job.CancelRequested {
			assert.True(t, ok)
		} else {
			assert.False(t, ok)
		}
	}

	// Produce a set of optimised ops.
	// Note that this mutates the previously defined ops.
	var optimisedOps []DbOperation
	for _, op := range ops {
		optimisedOps = AppendDbOperation(optimisedOps, op)
	}

	// Apply the optimised ops to a fresh db and check that the end result is the same.
	actualDb := newMockDb()
	err = actualDb.applySeveral(optimisedOps)
	if !assert.NoError(t, err) {
		return
	}
	assertDbEquals(t, expectedDb, actualDb)
}

type mockDb struct {
	Jobs map[string]*schedulerdb.Job
	Runs map[string]*schedulerdb.Run
}

func newMockDb() *mockDb {
	return &mockDb{
		Jobs: make(map[string]*schedulerdb.Job),
		Runs: make(map[string]*schedulerdb.Run),
	}
}

func assertDbEquals(t *testing.T, expected, actual *mockDb) {
	assert.Equal(t, expected.Jobs, actual.Jobs)
	assert.Equal(t, expected.Runs, actual.Runs)
}

func (db *mockDb) applySeveral(ops []DbOperation) error {
	for _, op := range ops {
		err := db.apply(op)
		if err != nil {
			return err
		}
	}
	return nil
}

func (db *mockDb) apply(op DbOperation) error {
	switch o := op.(type) {
	case InsertJobs:
		n := len(db.Jobs)
		for _, job := range o {
			j := *job.Job // Copy primitive types
			db.Jobs[j.JobID] = &j
		}
		if len(db.Jobs) != n+len(o) {
			return errors.New("duplicate job id")
		}
	case InsertRuns:
		n := len(db.Runs)
		for _, run := range o {
			run := *run.DbRun // Copy primitive types
			db.Runs[run.RunID] = &run
		}
		if len(db.Runs) != n+len(o) {
			return errors.New("duplicate run id")
		}
	case UpdateJobSetPriorities:
		for jobSetKey, priority := range o.jobSets {
			for _, job := range db.Jobs {
				if job.JobSet == jobSetKey.jobSet && job.Queue == jobSetKey.queue {
					job.Priority = priority
				}
			}
		}
	case MarkJobSetsCancelRequested:
		for jobSetKey := range o.jobSets {
			for _, job := range db.Jobs {
				if job.JobSet == jobSetKey.jobSet && job.Queue == jobSetKey.queue {
					job.CancelRequested = true
					job.CancelUser = &o.cancelUser
				}
			}
		}
	case MarkJobsCancelRequested:
		for jobSetKey, jobIds := range o.jobIds {
			for _, jobId := range jobIds {
				job, ok := db.Jobs[jobId]
				if !ok {
					return errors.Errorf("job %s not in db", jobId)
				}
				if job.JobSet == jobSetKey.jobSet && job.Queue == jobSetKey.queue {
					job.CancelRequested = true
					job.CancelUser = &o.cancelUser
				}
			}
		}
	case MarkJobsSucceeded:
		for jobId := range o {
			if job, ok := db.Jobs[jobId]; ok {
				job.Succeeded = true
			} else {
				return errors.Errorf("job %s not in db", jobId)
			}
		}
	case MarkJobsFailed:
		for jobId := range o {
			if job, ok := db.Jobs[jobId]; ok {
				job.Failed = true
			} else {
				return errors.Errorf("job %s not in db", jobId)
			}
		}
	case *UpdateJobPriorities:
		for _, jobId := range o.jobIds {
			job, ok := db.Jobs[jobId]
			if !ok {
				return errors.Errorf("job %s not in db", jobId)
			}
			if job.JobSet == o.key.jobSet && job.Queue == o.key.queue {
				job.Priority = o.key.Priority
			}
		}
	case MarkRunsSucceeded:
		for runId, success := range o {
			run, ok := db.Runs[runId]
			if !ok {
				return errors.Errorf("run %s not in db", runId)
			}
			run.Succeeded = true
			keepFirstEndTime(run, success.Time)
		}
	case MarkRunsFailed:
		for runId, failure := range o {
			run, ok := db.Runs[runId]
			if !ok {
				return errors.Errorf("run %s not in db", runId)
			}
			run.Failed = true
			keepFirstEndTime(run, failure.FailureTime)
		}
	case MarkJobsCancelled:
		for _, run := range db.Runs {
			if cancelTime, ok := o[run.JobID]; ok {
				run.Cancelled = true
				keepFirstEndTime(run, cancelTime)
			}
		}
	case MarkRunsRunning:
		for runId := range o {
			if run, ok := db.Runs[runId]; ok {
				run.Running = true
			} else {
				return errors.Errorf("run %s not in db", runId)
			}
		}
	case MarkRunsStopRequested:
		for runId, stopRequest := range o {
			run, ok := db.Runs[runId]
			if !ok {
				return errors.Errorf("run %s not in db", runId)
			}
			if run.StopRequest == nil {
				run.StopRequest = stopRequest
			}
		}
	case MarkRunsStopped:
		for runId, stop := range o {
			stopTime := stop.Time
			run, ok := db.Runs[runId]
			if !ok {
				return errors.Errorf("run %s not in db", runId)
			}
			keepFirstEndTime(run, stopTime)
		}
	}
	return nil
}

// keepFirstEndTime writes the end time of a run as the database does: the first write wins.
func keepFirstEndTime(run *schedulerdb.Run, endTime time.Time) {
	if run.TerminatedTimestamp == nil {
		run.TerminatedTimestamp = &endTime
	}
}
