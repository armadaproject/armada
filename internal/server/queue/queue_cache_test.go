package queue

import (
	"errors"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/server/mocks"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client/queue"
)

func TestFetch(t *testing.T) {
	tests := map[string]struct {
		queues []queue.Queue
	}{
		"No Queues": {
			queues: []queue.Queue{},
		},
		"One Queue": {
			queues: []queue.Queue{{Name: "testQueue1"}},
		},
		"Many Queues": {
			queues: []queue.Queue{
				{Name: "testQueue1", PriorityFactor: 1},
				{Name: "testQueue2", PriorityFactor: 2},
				{Name: "testQueue3", PriorityFactor: 3},
				{Name: "testQueue4", PriorityFactor: 4},
				{Name: "testQueue5", PriorityFactor: 5},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			ctrl := gomock.NewController(t)
			mockRepo := mocks.NewMockQueueRepository(ctrl)
			mockRepo.EXPECT().GetAllQueues(ctx).Return(tc.queues, nil).Times(1)

			cache := NewCachedQueueRepository(mockRepo, 1*time.Millisecond)
			fetchErr := cache.fetchQueues(ctx)

			// Assert that getting all queues worked as expected
			queues, getErr := cache.GetAllQueues(ctx)
			require.NoError(t, fetchErr)
			sort.Slice(queues, func(i, j int) bool {
				return queues[i].Name < queues[j].Name
			})
			assert.NoError(t, getErr)
			assert.Equal(t, tc.queues, queues)

			// Assert that all queues can be fetched individually
			for _, expectedQueue := range tc.queues {
				actualQueue, err := cache.GetQueue(ctx, expectedQueue.Name)
				require.NoError(t, err)
				assert.Equal(t, expectedQueue, actualQueue)
			}
			ctrl.Finish()
			cancel()
		})
	}
}

func TestFetchPreservesQueuesOnRepositoryError(t *testing.T) {
	ctx := armadacontext.Background()
	queues := []queue.Queue{
		{Name: "batch", PriorityFactor: 2},
		{Name: "interactive", PriorityFactor: 5, Cordoned: true},
	}
	repoErr := errors.New("queue repository unavailable")
	repo := mocks.NewMockQueueRepository(gomock.NewController(t))
	gomock.InOrder(
		repo.EXPECT().GetAllQueues(ctx).Return(queues, nil),
		repo.EXPECT().GetAllQueues(ctx).Return(nil, repoErr),
	)
	cache := NewCachedQueueRepository(repo, 0)

	require.NoError(t, cache.fetchQueues(ctx))
	require.ErrorIs(t, cache.fetchQueues(ctx), repoErr)

	all, err := cache.GetAllQueues(ctx)
	require.NoError(t, err)
	require.ElementsMatch(t, queues, all)
	for _, want := range queues {
		got, err := cache.GetQueue(ctx, want.Name)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
}

func TestQueueBlockCheckBypassesCache(t *testing.T) {
	ctx := armadacontext.Background()
	repo := mocks.NewMockQueueRepository(gomock.NewController(t))
	repo.EXPECT().IsQueueOperationBlocked(ctx, "q1", api.QueueOperation_QUEUE_OPERATION_SUBMIT).Return(true, nil).Times(1)
	cache := NewCachedQueueRepository(repo, time.Hour)

	blocked, err := cache.IsQueueOperationBlocked(ctx, "q1", api.QueueOperation_QUEUE_OPERATION_SUBMIT)
	require.NoError(t, err)
	assert.True(t, blocked)
}
