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
