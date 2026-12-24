package scheduler

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	testclock "k8s.io/utils/clock/testing"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestGangValidator_Validate(t *testing.T) {
	nonGangJob1 := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	nonGangJob2 := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)

	tests := map[string]struct {
		existingJobs              []*jobdb.Job
		jobsToValidate            []*jobdb.Job
		expectedInvalidJobIndexes []int
		expectedWaitingJobIndexes []int
	}{
		"valid gang submission - single submission": {
			jobsToValidate: createNQueuedGangJob(2, "id-1", 2),
		},
		"valid gang submission - partial submission": {
			jobsToValidate:            createNQueuedGangJob(2, "id-1", 3),
			expectedWaitingJobIndexes: []int{0, 1},
		},
		"cancelled sibling does not complete a gang": {
			existingJobs:              []*jobdb.Job{createNQueuedGangJob(1, "id-1", 2)[0].WithCancelled(true).WithQueued(false)},
			jobsToValidate:            createNQueuedGangJob(1, "id-1", 2),
			expectedWaitingJobIndexes: []int{0},
		},
		"same gang ID in different queues": {
			jobsToValidate:            []*jobdb.Job{createNQueuedGangJob(1, "id-1", 2)[0], createNQueuedGangJob(1, "id-1", 2)[0].WithQueue("other")},
			expectedWaitingJobIndexes: []int{0, 1},
		},
		"inconsistent sizes below both cardinalities": {
			jobsToValidate:            armadaslices.Concatenate(createNQueuedGangJob(1, "id-1", 3), createNQueuedGangJob(1, "id-1", 4)),
			expectedInvalidJobIndexes: []int{0, 1},
		},
		"valid gang submission - multiple submission": {
			existingJobs:   []*jobdb.Job{createNQueuedGangJob(1, "id-1", 2)[0].WithValidated(true)},
			jobsToValidate: createNQueuedGangJob(1, "id-1", 2),
		},
		"valid non-gang jobs": {
			jobsToValidate: []*jobdb.Job{nonGangJob1, nonGangJob2},
		},
		"invalid gang submission - single submission - exceeds cardinality": {
			jobsToValidate:            createNQueuedGangJob(3, "id-1", 2),
			expectedInvalidJobIndexes: []int{0, 1, 2},
		},
		"invalid gang submission - single submission - inconsistent gang info": {
			jobsToValidate:            armadaslices.Concatenate(createNQueuedGangJob(1, "id-1", 2), createNQueuedGangJob(1, "id-1", 3)),
			expectedInvalidJobIndexes: []int{0, 1},
		},
		"invalid gang submission - multiple submission - exceeds cardinality": {
			existingJobs:              createNQueuedGangJob(2, "id-1", 2),
			jobsToValidate:            createNQueuedGangJob(1, "id-1", 2),
			expectedInvalidJobIndexes: []int{0},
		},
		"invalid gang submission - multiple submission - inconsistent gang info": {
			existingJobs:              createNQueuedGangJob(1, "id-1", 2),
			jobsToValidate:            createNQueuedGangJob(1, "id-1", 3),
			expectedInvalidJobIndexes: []int{0},
		},
		"invalid gang submission - multiple submission - adding to running gang": {
			existingJobs:              createNRunningGangJobs(1, "id-1", 2),
			jobsToValidate:            createNQueuedGangJob(1, "id-1", 2),
			expectedInvalidJobIndexes: []int{0},
		},
		"invalid gang submission - single submission - inconsistent priority class": {
			jobsToValidate: armadaslices.Concatenate(
				createNQueuedGangJobWithPriorityClass(1, "id-1", 2, testfixtures.PriorityClass1),
				createNQueuedGangJobWithPriorityClass(1, "id-1", 2, testfixtures.PriorityClass2),
			),
			expectedInvalidJobIndexes: []int{0, 1},
		},
		"invalid gang submission - multiple submission - inconsistent priority class": {
			existingJobs:              createNQueuedGangJobWithPriorityClass(1, "id-1", 2, testfixtures.PriorityClass1),
			jobsToValidate:            createNQueuedGangJobWithPriorityClass(1, "id-1", 2, testfixtures.PriorityClass2),
			expectedInvalidJobIndexes: []int{0},
		},
		"mixed valid and invalid - single submission": {
			jobsToValidate: armadaslices.Concatenate(
				createNQueuedGangJob(2, "id-1", 2),
				createNQueuedGangJob(3, "id-2", 2),
				createNQueuedGangJob(3, "id-3", 2),
				[]*jobdb.Job{nonGangJob1, nonGangJob2},
			),
			expectedInvalidJobIndexes: []int{2, 3, 4, 5, 6, 7},
		},
		"mixed valid and invalid - multiple submission": {
			existingJobs: armadaslices.Concatenate(
				createNRunningGangJobs(1, "id-1", 2),
				createNQueuedGangJob(2, "id-2", 2),
			),
			jobsToValidate: armadaslices.Concatenate(
				createNQueuedGangJob(1, "id-1", 2),
				createNQueuedGangJob(1, "id-2", 2),
				createNQueuedGangJob(2, "id-3", 2),
				[]*jobdb.Job{nonGangJob1, nonGangJob2},
			),
			expectedInvalidJobIndexes: []int{0, 1},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			gangValidator := NewGangValidator(0, testclock.NewFakeClock(time.Time{}))

			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			txn := jobDb.WriteTxn()
			err := txn.Upsert(append(tc.existingJobs, tc.jobsToValidate...))
			assert.NoError(t, err)
			txn.Commit()
			txn = jobDb.ReadTxn()

			result, err := gangValidator.Validate(txn, tc.jobsToValidate)
			assert.NoError(t, err)
			var invalidIDs, waitingIDs []string
			for _, details := range result {
				if details.awaitingGangMembers {
					assert.Empty(t, details.reason)
					waitingIDs = append(waitingIDs, details.jobId)
				} else {
					assert.NotEmpty(t, details.reason)
					invalidIDs = append(invalidIDs, details.jobId)
				}
			}
			assert.Len(t, invalidIDs, len(tc.expectedInvalidJobIndexes))
			assert.Len(t, waitingIDs, len(tc.expectedWaitingJobIndexes))
			for _, index := range tc.expectedInvalidJobIndexes {
				assert.Contains(t, invalidIDs, tc.jobsToValidate[index].Id())
			}
			for _, index := range tc.expectedWaitingJobIndexes {
				assert.Contains(t, waitingIDs, tc.jobsToValidate[index].Id())
			}
		})
	}
}

func TestGangValidator_IncompleteGangTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	const expired = "gang example-gang is incomplete after 10m0s: received 3 of 4 members"
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	jobs := createNQueuedGangJob(4, "example-gang", 4)
	first := jobs[0].WithSubmittedTime(start.UnixNano())
	second := jobs[1].WithSubmittedTime(start.Add(5 * time.Minute).UnixNano())
	third := jobs[2].WithSubmittedTime(start.Add(9 * time.Minute).UnixNano())
	last := jobs[3].WithSubmittedTime(start.Add(11 * time.Minute).UnixNano())
	partial := []*jobdb.Job{first, second, third}

	tests := map[string]struct {
		timeout        time.Duration
		elapsed        time.Duration
		existingJobs   []*jobdb.Job
		jobsToValidate []*jobdb.Job
		wantWaiting    bool
		wantReason     string
	}{
		"zero timeout disables expiration": {
			timeout: 0, elapsed: 24 * time.Hour,
			jobsToValidate: partial, wantWaiting: true,
		},
		"one nanosecond before deadline": {
			timeout: timeout, elapsed: timeout - time.Nanosecond,
			jobsToValidate: partial, wantWaiting: true,
		},
		"all members expire at the earliest submission's deadline": {
			timeout: timeout, elapsed: timeout,
			jobsToValidate: partial, wantReason: expired,
		},
		"reversed submission order does not change the deadline": {
			timeout: timeout, elapsed: timeout,
			jobsToValidate: []*jobdb.Job{third, second, first}, wantReason: expired,
		},
		"one nanosecond after deadline": {
			timeout: timeout, elapsed: timeout + time.Nanosecond,
			jobsToValidate: partial, wantReason: expired,
		},
		"gang completed after deadline but before evaluation": {
			timeout: timeout, elapsed: 12 * time.Minute,
			jobsToValidate: []*jobdb.Job{first, second, third, last},
		},
		"cancelled oldest member no longer determines the deadline": {
			timeout: timeout, elapsed: 12 * time.Minute,
			existingJobs:   []*jobdb.Job{first.WithCancelled(true).WithQueued(false)},
			jobsToValidate: []*jobdb.Job{second, third, last}, wantWaiting: true,
		},
		"remaining members expire at the second member's deadline": {
			timeout: timeout, elapsed: 15 * time.Minute,
			existingJobs:   []*jobdb.Job{first.WithCancelled(true).WithQueued(false)},
			jobsToValidate: []*jobdb.Job{second, third, last}, wantReason: expired,
		},
		"inconsistent metadata takes precedence over expiration": {
			timeout: timeout, elapsed: 12 * time.Minute,
			jobsToValidate: []*jobdb.Job{first, second.WithGangInfo(jobdb.CreateGangInfo("example-gang", 5, "node-uniformity"))},
			wantReason:     "cannot submit jobs with different gang info",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			validator := NewGangValidator(tc.timeout, testclock.NewFakeClock(start.Add(tc.elapsed)))
			txn := testfixtures.NewJobDbWithJobs(append(tc.existingJobs, tc.jobsToValidate...)).ReadTxn()
			result, err := validator.Validate(txn, tc.jobsToValidate)
			require.NoError(t, err)
			if !tc.wantWaiting && tc.wantReason == "" {
				require.Empty(t, result)
				return
			}
			var ids []string
			for _, details := range result {
				ids = append(ids, details.jobId)
				require.Equal(t, tc.wantWaiting, details.awaitingGangMembers)
				if tc.wantReason == "" || tc.wantReason == expired {
					require.Equal(t, tc.wantReason, details.reason)
				} else {
					// Structural errors include dynamically generated job IDs.
					require.Contains(t, details.reason, tc.wantReason)
				}
			}
			require.ElementsMatch(t, armadaslices.Map(tc.jobsToValidate, (*jobdb.Job).Id), ids)
		})
	}
}

func TestGangValidator_Validate_ErrorsOnJobsMissingFromTxn(t *testing.T) {
	gangValidator := NewGangValidator(0, testclock.NewFakeClock(time.Time{}))
	jobsToValidate := createNQueuedGangJob(2, "id-1", 2)

	jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
	// Don't add jobs to txn
	txn := jobDb.ReadTxn()

	result, err := gangValidator.Validate(txn, jobsToValidate)
	assert.Error(t, err)
	assert.Nil(t, result)
}

func createGangJobs(count int, gangId string, cardinality int, queued bool, priorityClass string) []*jobdb.Job {
	jobs := make([]*jobdb.Job, 0, count)
	for i := 0; i < count; i++ {
		job := testfixtures.Test1Cpu4GiJob("queue", priorityClass).WithQueued(queued)
		jobs = append(jobs, job)
	}
	return testfixtures.WithGangJobDetails(jobs, gangId, cardinality, "node-uniformity")
}

func createNQueuedGangJob(count int, gangId string, cardinality int) []*jobdb.Job {
	return createGangJobs(count, gangId, cardinality, true, testfixtures.PriorityClass1)
}

func createNRunningGangJobs(count int, gangId string, cardinality int) []*jobdb.Job {
	return createGangJobs(count, gangId, cardinality, false, testfixtures.PriorityClass1)
}

func createNQueuedGangJobWithPriorityClass(count int, gangId string, cardinality int, priorityClass string) []*jobdb.Job {
	return createGangJobs(count, gangId, cardinality, true, priorityClass)
}
