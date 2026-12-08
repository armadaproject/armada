package jobdb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/scheduler/database"
	schedulerobjects "github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

var testSchedulingInfoBytes = protoutil.MustMarshall(&schedulerobjects.JobSchedulingInfo{
	ObjectRequirements: []*schedulerobjects.ObjectRequirements{
		{
			Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
				PodRequirements: &schedulerobjects.PodRequirements{},
			},
		},
	},
})

func strPtr(s string) *string { return &s }

// TestSchedulerJobFromDatabaseJob_PreservesCancelMetadata verifies that when a job is
// first loaded from the DB (no existing in-memory job), cancel_user and cancel_reason
// are carried into the in-memory Job struct.
func TestSchedulerJobFromDatabaseJob_PreservesCancelMetadata(t *testing.T) {
	jobDb := NewTestJobDb()
	cancelUser := "alice"
	cancelReason := "no longer needed"

	dbJob := &database.Job{
		JobID:           "job-1",
		JobSet:          "set-1",
		Queue:           "queue-1",
		SchedulingInfo:  testSchedulingInfoBytes,
		CancelRequested: true,
		CancelUser:      &cancelUser,
		CancelReason:    &cancelReason,
	}

	job, err := jobDb.schedulerJobFromDatabaseJob(dbJob)
	require.NoError(t, err)

	require.NotNil(t, job.CancelUser())
	assert.Equal(t, cancelUser, *job.CancelUser())
	require.NotNil(t, job.CancelReason())
	assert.Equal(t, cancelReason, *job.CancelReason())
}

// TestSchedulerJobFromDatabaseJob_NilCancelMetadataIsPreserved verifies that nil
// cancel metadata in the DB results in nil fields on the in-memory job (no panic).
func TestSchedulerJobFromDatabaseJob_NilCancelMetadataIsPreserved(t *testing.T) {
	jobDb := NewTestJobDb()

	dbJob := &database.Job{
		JobID:          "job-1",
		JobSet:         "set-1",
		Queue:          "queue-1",
		SchedulingInfo: testSchedulingInfoBytes,
	}

	job, err := jobDb.schedulerJobFromDatabaseJob(dbJob)
	require.NoError(t, err)
	assert.Nil(t, job.CancelUser())
	assert.Nil(t, job.CancelReason())
}

// TestReconcileJobDifferences_CancelReasonValueComparison verifies that reconciliation
// compares cancel reason by value not pointer, so two *string with the same text do not
// trigger a spurious job copy every cycle.
func TestReconcileJobDifferences_CancelReasonValueComparison(t *testing.T) {
	jobDb := NewTestJobDb()

	// Build an in-memory job that already has a cancel reason set.
	reason := "test reason"
	existingJob := newJob().WithCancelReason(strPtr(reason))

	// DB row returns a different pointer with the same string value.
	dbJob := &database.Job{
		JobID:          existingJob.Id(),
		JobSet:         existingJob.Jobset(),
		Queue:          existingJob.Queue(),
		SchedulingInfo: testSchedulingInfoBytes,
		CancelReason:   strPtr(reason), // fresh pointer, same value
	}

	jst, err := jobDb.reconcileJobDifferences(existingJob, dbJob, nil)
	require.NoError(t, err)

	// The job pointer should be unchanged — no copy was made due to equal values.
	assert.Same(t, existingJob, jst.Job, "reconcile should not create a new Job when cancel reason value is unchanged")
}

// TestReconcileJobDifferences_CancelReasonUpdatesWhenChanged verifies that a changed
// cancel reason in the DB is propagated to the in-memory job.
func TestReconcileJobDifferences_CancelReasonUpdatesWhenChanged(t *testing.T) {
	jobDb := NewTestJobDb()

	existingJob := newJob().WithCancelReason(strPtr("old reason"))

	dbJob := &database.Job{
		JobID:          existingJob.Id(),
		JobSet:         existingJob.Jobset(),
		Queue:          existingJob.Queue(),
		SchedulingInfo: testSchedulingInfoBytes,
		CancelReason:   strPtr("new reason"),
	}

	jst, err := jobDb.reconcileJobDifferences(existingJob, dbJob, nil)
	require.NoError(t, err)
	require.NotNil(t, jst.Job.CancelReason())
	assert.Equal(t, "new reason", *jst.Job.CancelReason())
}

// TestReconcileJobDifferences_InitialLoadWithCancelReason verifies that when a job is
// seen for the first time (nil in-memory job) and the DB row already has a cancel reason,
// the resulting in-memory job carries that reason.
func TestReconcileJobDifferences_InitialLoadWithCancelReason(t *testing.T) {
	jobDb := NewTestJobDb()
	cancelReason := "cancelled before scheduler restart"

	dbJob := &database.Job{
		JobID:          "job-1",
		JobSet:         "set-1",
		Queue:          "queue-1",
		SchedulingInfo: testSchedulingInfoBytes,
		CancelReason:   &cancelReason,
	}

	jst, err := jobDb.reconcileJobDifferences(nil, dbJob, nil)
	require.NoError(t, err)
	require.NotNil(t, jst.Job)
	require.NotNil(t, jst.Job.CancelReason())
	assert.Equal(t, cancelReason, *jst.Job.CancelReason())
}

func TestReconcileRunDifferences_StopRequestAndStopTime(t *testing.T) {
	stopTime := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	stored := &StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION, Reason: "stored"}
	storedBytes := protoutil.MustMarshall(&armadaevents.JobRunStopRequested{
		JobId:  baseJobRun.JobId(),
		RunId:  baseJobRun.Id(),
		Cause:  armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
		Reason: "stored",
	})
	dbRun := func(stopRequest []byte, terminatedTimestamp *time.Time) *database.Run {
		return &database.Run{RunID: baseJobRun.Id(), JobID: baseJobRun.JobId(), StopRequest: stopRequest, TerminatedTimestamp: terminatedTimestamp}
	}
	tests := []struct {
		name                string
		jobRun              *JobRun
		dbRun               *database.Run
		expectedStopRequest *StopRequest
		expectedStopTime    *time.Time
	}{
		{name: "a new run gets its stored stop request", dbRun: dbRun(storedBytes, nil), expectedStopRequest: stored},
		{name: "the stored stop request replaces a request in memory", jobRun: baseJobRun.WithStopRequest(&StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION}), dbRun: dbRun(storedBytes, nil), expectedStopRequest: stored},
		{name: "a run that is not terminal gets its stop time", jobRun: baseJobRun, dbRun: dbRun(nil, &stopTime), expectedStopTime: &stopTime},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rst, err := NewTestJobDb().reconcileRunDifferences(tc.jobRun, tc.dbRun)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedStopRequest, rst.JobRun.StopRequest())
			assert.Equal(t, tc.expectedStopTime, rst.JobRun.TerminatedTime())
		})
	}
}

func TestReconcileRunDifferences_UndecodableStopRequestIsAnError(t *testing.T) {
	dbRun := &database.Run{RunID: baseJobRun.Id(), JobID: baseJobRun.JobId(), StopRequest: []byte("not a proto")}
	_, err := NewTestJobDb().reconcileRunDifferences(baseJobRun, dbRun)
	assert.ErrorContains(t, err, baseJobRun.Id())
}

func TestReconcileRunDifferences_Running(t *testing.T) {
	dbRun := func(run database.Run) *database.Run {
		run.RunID, run.JobID, run.Running = baseJobRun.Id(), baseJobRun.JobId(), true
		return &run
	}
	tests := []struct {
		name                  string
		jobRun                *JobRun
		dbRun                 *database.Run
		expectedRunning       bool
		expectedRunTransition bool
	}{
		{name: "a run that has not ended becomes running", jobRun: baseJobRun, dbRun: dbRun(database.Run{}), expectedRunning: true, expectedRunTransition: true},
		{name: "a run that the scheduler cancelled stays not running", jobRun: baseJobRun.WithCancelled(true), dbRun: dbRun(database.Run{Cancelled: true}), expectedRunning: false, expectedRunTransition: false},
		{name: "a run that the scheduler failed stays not running", jobRun: baseJobRun.WithFailed(true), dbRun: dbRun(database.Run{Failed: true}), expectedRunning: false, expectedRunTransition: false},
		{name: "a preempted run stays not running when its row syncs again", jobRun: baseJobRun.WithPreempted(true), dbRun: dbRun(database.Run{Preempted: true}), expectedRunning: false, expectedRunTransition: false},
		{name: "a run that runs and fails between two syncs reports both and ends not running", jobRun: baseJobRun, dbRun: dbRun(database.Run{Failed: true}), expectedRunning: false, expectedRunTransition: true},
		{name: "a run that ran and failed before the scheduler loaded it loads not running", jobRun: nil, dbRun: dbRun(database.Run{Failed: true}), expectedRunning: false, expectedRunTransition: true},
		{name: "a run that ran and was returned before the scheduler loaded it loads not running", jobRun: nil, dbRun: dbRun(database.Run{Returned: true}), expectedRunning: false, expectedRunTransition: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rst, err := NewTestJobDb().reconcileRunDifferences(tc.jobRun, tc.dbRun)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedRunning, rst.JobRun.Running())
			assert.Equal(t, tc.expectedRunTransition, rst.Running)
		})
	}
}
