package scheduler

import (
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"k8s.io/utils/ptr"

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
			members, trigger, err := gangMembersForCancellation(txn, gangKeyForJob(target))
			require.NoError(t, err)
			if len(tc.expectedIDs) == 0 {
				require.Nil(t, trigger)
			} else {
				require.NotNil(t, trigger)
				require.Equal(t, target.Id(), trigger.Id())
			}
			var ids []string
			for _, member := range members {
				ids = append(ids, member.Id())
			}
			require.ElementsMatch(t, tc.expectedIDs, ids)
		})
	}
}

func TestGangCancellationTrigger(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang-1", 3)
	low, high := gang[0], gang[1]
	if low.Id() > high.Id() {
		low, high = high, low
	}
	key := gangKeyForJob(low)

	tests := map[string]struct {
		jobs              []*jobdb.Job
		expectedTriggerID string
	}{
		"individual cancellation has the smaller job ID": {
			jobs:              []*jobdb.Job{low.WithCancelRequested(true), high.WithCancelByJobsetRequested(true), gang[2]},
			expectedTriggerID: low.Id(),
		},
		"reversing insertion order preserves the trigger": {
			jobs:              []*jobdb.Job{gang[2], high.WithCancelByJobsetRequested(true), low.WithCancelRequested(true)},
			expectedTriggerID: low.Id(),
		},
		"job-set cancellation has the smaller job ID": {
			jobs:              []*jobdb.Job{high.WithCancelRequested(true), low.WithCancelByJobsetRequested(true), gang[2]},
			expectedTriggerID: low.Id(),
		},
		"smaller job ID has no cancellation request": {
			jobs:              []*jobdb.Job{low, high.WithCancelRequested(true)},
			expectedTriggerID: high.Id(),
		},
		"smaller job ID is already cancelled": {
			jobs: []*jobdb.Job{
				low.WithCancelRequested(true).WithCancelled(true).WithQueued(false),
				high.WithCancelRequested(true),
			},
			expectedTriggerID: high.Id(),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			txn := testfixtures.NewJobDbWithJobs(tc.jobs).ReadTxn()
			_, trigger, err := gangMembersForCancellation(txn, key)
			require.NoError(t, err)
			require.NotNil(t, trigger)
			require.Equal(t, tc.expectedTriggerID, trigger.Id())
		})
	}
}

func TestPropagateGangCancellation(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang-1", 3)
	target := gang[0].WithCancelUser(ptr.To("alice"))
	other := gang[1].WithCancelUser(ptr.To("bob")).WithCancelReason(ptr.To("original reason"))
	sibling := gang[2].WithJobset("other-job-set")
	prefix := "Gang member " + target.Id() + " cancelled"
	// Leave one byte for a three-byte character at the API's 512-byte limit.
	padding := strings.Repeat("a", 511-len(prefix+": "))

	tests := map[string]struct {
		trigger        *jobdb.Job
		otherTarget    *jobdb.Job
		expectedReason string
	}{
		"individual cancellation preserves an existing job-set request": {
			trigger:        target.WithCancelRequested(true).WithCancelReason(ptr.To("incorrect configuration")),
			otherTarget:    other.WithCancelByJobsetRequested(true),
			expectedReason: prefix + ": incorrect configuration",
		},
		"job-set cancellation preserves an existing individual request": {
			trigger:        target.WithCancelByJobsetRequested(true),
			otherTarget:    other.WithCancelRequested(true),
			expectedReason: prefix,
		},
		"empty reason omits the separator": {
			trigger:        target.WithCancelRequested(true).WithCancelReason(ptr.To("")),
			otherTarget:    other.WithCancelRequested(true),
			expectedReason: prefix,
		},
		"long reason is truncated at a UTF-8 boundary": {
			trigger:        target.WithCancelRequested(true).WithCancelReason(ptr.To(padding + "€")),
			otherTarget:    other.WithCancelRequested(true),
			expectedReason: prefix + ": " + padding,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			members := []*jobdb.Job{tc.trigger, tc.otherTarget, sibling}
			updated := propagateGangCancellation(members, tc.trigger)
			require.Len(t, updated, 3)
			require.Same(t, tc.trigger, updated[0])
			require.Same(t, tc.otherTarget, updated[1])
			require.True(t, updated[2].CancelRequested())
			require.False(t, updated[2].CancelByJobsetRequested())
			require.Equal(t, ptr.To("alice"), updated[2].CancelUser())
			require.Equal(t, ptr.To(tc.expectedReason), updated[2].CancelReason())
			require.Equal(t, sibling.Jobset(), updated[2].Jobset())
			require.False(t, members[2].CancelRequested())
		})
	}
}

func TestExpandGangCancellationRequests(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang-1", 3)
	direct := gang[0].WithCancelRequested(true).WithCancelUser(ptr.To("alice"))
	sibling := gang[1].WithJobset("other-job-set").WithRequestedPriority(42)
	byJobSet := gang[2].WithCancelByJobsetRequested(true).WithCancelUser(ptr.To("bob"))
	standalone := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1).WithQueued(true)
	otherQueue := createNQueuedGangJob(1, "gang-1", 3)[0].WithQueue("other")
	otherGang := createNQueuedGangJob(1, "gang-2", 3)[0]

	tests := map[string]struct {
		updatedJobs  []*jobdb.Job
		existingJobs []*jobdb.Job
		expectedIDs  []string
		propagated   bool
	}{
		"append missing sibling without crossing queue or gang boundaries": {
			updatedJobs:  []*jobdb.Job{direct, standalone},
			existingJobs: []*jobdb.Job{sibling, otherQueue, otherGang},
			expectedIDs:  []string{direct.Id(), standalone.Id(), sibling.Id()},
			propagated:   true,
		},
		"replace an updated sibling in place and deduplicate repeated targets": {
			updatedJobs: []*jobdb.Job{sibling, byJobSet, standalone, direct, byJobSet},
			expectedIDs: []string{sibling.Id(), byJobSet.Id(), standalone.Id(), direct.Id()},
			propagated:  true,
		},
		"reverse order preserves existing updates and their metadata": {
			updatedJobs: []*jobdb.Job{direct, standalone, byJobSet, sibling},
			expectedIDs: []string{direct.Id(), standalone.Id(), byJobSet.Id(), sibling.Id()},
			propagated:  true,
		},
		"preserve an existing request absent from the update list": {
			updatedJobs:  []*jobdb.Job{byJobSet, sibling},
			existingJobs: []*jobdb.Job{direct},
			expectedIDs:  []string{byJobSet.Id(), sibling.Id(), direct.Id()},
			propagated:   true,
		},
		"ignore a terminal sibling": {
			updatedJobs:  []*jobdb.Job{byJobSet},
			existingJobs: []*jobdb.Job{sibling, gang[0].WithQueued(false).WithSucceeded(true)},
			expectedIDs:  []string{byJobSet.Id(), sibling.Id()},
			propagated:   true,
		},
		"nonqueued member absent from updates prevents cancellation propagation": {
			updatedJobs:  []*jobdb.Job{direct, sibling},
			existingJobs: []*jobdb.Job{gang[2].WithQueued(false)},
			expectedIDs:  []string{direct.Id(), sibling.Id()},
		},
		"terminal gang member with a cancellation request does not cancel active siblings": {
			updatedJobs:  []*jobdb.Job{direct.WithQueued(false).WithCancelled(true)},
			existingJobs: []*jobdb.Job{sibling},
			expectedIDs:  []string{direct.Id()},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			original := slices.Clone(tc.updatedJobs)
			txn := testfixtures.NewJobDbWithJobs(append(tc.existingJobs, tc.updatedJobs...)).ReadTxn()
			expanded, cancelledGangs, err := expandGangCancellationRequests(txn, tc.updatedJobs)
			require.NoError(t, err)
			require.Equal(t, tc.propagated, cancelledGangs[gangKeyForJob(sibling)])
			var ids []string
			for _, job := range expanded {
				ids = append(ids, job.Id())
				if job.Id() == sibling.Id() && tc.propagated {
					require.True(t, job.CancelRequested())
					require.Equal(t, sibling.RequestedPriority(), job.RequestedPriority())
				} else {
					require.Same(t, txn.GetById(job.Id()), job)
				}
			}
			require.Equal(t, tc.expectedIDs, ids)
			require.False(t, txn.GetById(sibling.Id()).CancelRequested())
			for i, job := range original {
				require.Same(t, job, tc.updatedJobs[i])
			}
		})
	}
}
