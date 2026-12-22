package scheduler

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestGangCancellationCandidates(t *testing.T) {
	gang := createNQueuedGangJob(2, "gang-1", 2)
	direct := gang[0].WithCancelRequested(true)
	byJobSet := gang[1].WithCancelByJobsetRequested(true)
	key := gangKey{queue: "queue", gangId: "gang-1"}
	standalone := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1).WithQueued(true)

	tests := map[string]struct {
		updatedJobs []*jobdb.Job
		expected    []gangKey
	}{
		"individual cancellation": {
			updatedJobs: []*jobdb.Job{direct},
			expected:    []gangKey{key},
		},
		"job-set cancellation": {
			updatedJobs: []*jobdb.Job{byJobSet},
			expected:    []gangKey{key},
		},
		"multiple requests identify the gang once": {
			updatedJobs: []*jobdb.Job{direct, byJobSet, direct},
			expected:    []gangKey{key},
		},
		"same gang ID in different queues identifies separate gangs": {
			updatedJobs: []*jobdb.Job{direct, byJobSet.WithQueue("other")},
			expected:    []gangKey{key, {queue: "other", gangId: "gang-1"}},
		},
		"unrelated updates do not trigger gang cancellation": {
			updatedJobs: []*jobdb.Job{
				gang[0],
				standalone.WithCancelRequested(true),
				direct.WithQueued(false),
				byJobSet.WithCancelled(true),
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			require.ElementsMatch(t, tc.expected, gangCancellationCandidates(tc.updatedJobs))
		})
	}
}

func TestGangMembersForCancellation(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang-1", 3)
	target := gang[0].WithCancelRequested(true)
	sibling := gang[1].WithJobset("other-job-set")
	leased := gang[2].WithQueued(false).WithNewRun("executor", "node", "node", "pool", 0)
	pending := leased.WithUpdatedRun(leased.LatestRun().WithPending(true))
	running := leased.WithUpdatedRun(leased.LatestRun().WithRunning(true))
	requeued := leased.WithUpdatedRun(leased.LatestRun().WithReturned(true).WithFailed(true)).WithQueued(true)

	tests := map[string]struct {
		jobs        []*jobdb.Job
		expectedIDs []string
	}{
		"queued members across job sets": {
			jobs:        []*jobdb.Job{target, sibling, gang[2]},
			expectedIDs: []string{target.Id(), sibling.Id(), gang[2].Id()},
		},
		"incomplete gang excludes other queues and gangs": {
			jobs: []*jobdb.Job{
				target, sibling, gang[2].WithQueue("other-queue"),
				createNQueuedGangJob(1, "gang-2", 3)[0],
			},
			expectedIDs: []string{target.Id(), sibling.Id()},
		},
		"terminal members are ignored": {
			jobs:        []*jobdb.Job{target, sibling, gang[2].WithQueued(false).WithSucceeded(true)},
			expectedIDs: []string{target.Id(), sibling.Id()},
		},
		"previous runs do not exclude requeued members": {
			jobs:        []*jobdb.Job{target, sibling, requeued},
			expectedIDs: []string{target.Id(), sibling.Id(), requeued.Id()},
		},
		"leased member blocks propagation":  {jobs: []*jobdb.Job{target, sibling, leased}},
		"pending member blocks propagation": {jobs: []*jobdb.Job{target, sibling, pending}},
		"running member blocks propagation": {jobs: []*jobdb.Job{target, sibling, running}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			txn := testfixtures.NewJobDbWithJobs(tc.jobs).ReadTxn()
			members, err := gangMembersForCancellation(txn, gangKeyForJob(target))
			require.NoError(t, err)
			var ids []string
			for _, member := range members {
				ids = append(ids, member.Id())
			}
			require.ElementsMatch(t, tc.expectedIDs, ids)
		})
	}
}
