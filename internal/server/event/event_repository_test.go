package event

import (
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/event/sequence"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const (
	jobId      = "01f3j0g1md4qx7z5qb148qnh4r"
	runId      = "123e4567-e89b-12d3-a456-426614174000"
	jobSetName = "testJobset"
	testQueue  = "test-queue"
	executorId = "testCluster"
	nodeName   = "testNode"
	podName    = "test-pod"
	namespace  = "test-ns"
	podNumber  = 6
)

var (
	baseTime, _   = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:05.000Z")
	baseTimeProto = protoutil.ToTimestamp(baseTime)
)

// Assigned
var assigned = &armadaevents.EventSequence_Event{
	Created: baseTimeProto,
	Event: &armadaevents.EventSequence_Event_JobRunAssigned{
		JobRunAssigned: &armadaevents.JobRunAssigned{
			RunId: runId,
			JobId: jobId,
			ResourceInfos: []*armadaevents.KubernetesResourceInfo{
				{
					ObjectMeta: &armadaevents.ObjectMeta{
						KubernetesId: runId,
						Name:         podName,
						Namespace:    namespace,
						ExecutorId:   executorId,
					},
					Info: &armadaevents.KubernetesResourceInfo_PodInfo{
						PodInfo: &armadaevents.PodInfo{
							PodNumber: podNumber,
						},
					},
				},
			},
		},
	},
}

// Running
var running = &armadaevents.EventSequence_Event{
	Created: baseTimeProto,
	Event: &armadaevents.EventSequence_Event_JobRunRunning{
		JobRunRunning: &armadaevents.JobRunRunning{
			RunId: runId,
			JobId: jobId,
			ResourceInfos: []*armadaevents.KubernetesResourceInfo{
				{
					Info: &armadaevents.KubernetesResourceInfo_PodInfo{
						PodInfo: &armadaevents.PodInfo{
							NodeName:  nodeName,
							PodNumber: podNumber,
						},
					},
				},
			},
		},
	},
}

var runSucceeded = &armadaevents.EventSequence_Event{
	Created: baseTimeProto,
	Event: &armadaevents.EventSequence_Event_JobRunSucceeded{
		JobRunSucceeded: &armadaevents.JobRunSucceeded{
			RunId: runId,
			JobId: jobId,
			ResourceInfos: []*armadaevents.KubernetesResourceInfo{
				{
					Info: &armadaevents.KubernetesResourceInfo_PodInfo{
						PodInfo: &armadaevents.PodInfo{
							NodeName:  nodeName,
							PodNumber: podNumber,
						},
					},
				},
			},
		},
	},
}

var expectedPending = api.EventMessage{
	Events: &api.EventMessage_Pending{
		Pending: &api.JobPendingEvent{
			JobId:        jobId,
			JobSetId:     jobSetName,
			Queue:        testQueue,
			Created:      protoutil.ToTimestamp(baseTime),
			ClusterId:    executorId,
			KubernetesId: runId,
			PodNumber:    podNumber,
			PodName:      podName,
			PodNamespace: namespace,
		},
	},
}

var expectedRunning = api.EventMessage{
	Events: &api.EventMessage_Running{
		Running: &api.JobRunningEvent{
			JobId:        jobId,
			JobSetId:     jobSetName,
			Queue:        testQueue,
			Created:      protoutil.ToTimestamp(baseTime),
			ClusterId:    executorId,
			KubernetesId: runId,
			NodeName:     nodeName,
			PodNumber:    podNumber,
			PodName:      podName,
			PodNamespace: namespace,
		},
	},
}

func TestRead(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()
	withRedisEventRepository(ctx, func(r *RedisEventRepository) {
		err := storeEvents(ctx, r, testQueue, assigned, running)
		assert.NoError(t, err)

		// Fetch from beginning
		events, lastMessageId, err := r.ReadEvents(ctx, testQueue, jobSetName, "", 500, 1*time.Second)
		assert.NoError(t, err)
		assertExpected(t, events, lastMessageId, &expectedPending, &expectedRunning)

		// Fetch from offset in the middle
		offset := events[0].Id
		events, lastMessageId, err = r.ReadEvents(ctx, testQueue, jobSetName, offset, 500, 1*time.Second)
		assert.NoError(t, err)
		assertExpected(t, events, lastMessageId, &expectedRunning)

		// Fetch from offset after
		offset = events[0].Id
		events, lastMessageId, err = r.ReadEvents(ctx, testQueue, jobSetName, offset, 500, 25*time.Millisecond)
		assert.NoError(t, err)
		assert.Nil(t, lastMessageId)
		assert.Equal(t, 0, len(events))

		// Fetch for events that won't produce api events
		// JobRunSucceeded doesn't result in an api event, so expect:
		// - No events
		// - Last message Id to be non-nil
		err = storeEvents(ctx, r, testQueue, runSucceeded)
		assert.NoError(t, err)
		offSetId, err := sequence.Parse(offset)
		assert.NoError(t, err)
		events, lastMessageId, err = r.ReadEvents(ctx, testQueue, jobSetName, offSetId.String(), 500, 1*time.Second)
		assert.NoError(t, err)
		assert.NotNil(t, lastMessageId)
		assert.True(t, lastMessageId.IsAfter(offSetId))
		assert.Equal(t, 0, len(events))
	})
}

func TestReadEventsSeparatesQueuesWithSameJobSet(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()
	withRedisEventRepository(ctx, func(r *RedisEventRepository) {
		streams := []struct {
			queue string
			jobID string
		}{
			{testQueue, jobId},
			{"other-queue", "01f3j0g1md4qx7z5qb148qnh4s"},
		}
		for _, stream := range streams {
			event := &armadaevents.EventSequence_Event{
				Created: baseTimeProto,
				Event: &armadaevents.EventSequence_Event_JobSucceeded{
					JobSucceeded: &armadaevents.JobSucceeded{JobId: stream.jobID},
				},
			}
			require.NoError(t, storeEvents(ctx, r, stream.queue, event))
		}

		for _, stream := range streams {
			t.Run(stream.queue, func(t *testing.T) {
				events, _, err := r.ReadEvents(ctx, stream.queue, jobSetName, "", 500, time.Second)
				require.NoError(t, err)
				require.Len(t, events, 1)
				assert.Equal(t, stream.jobID, events[0].GetMessage().GetSucceeded().GetJobId())
			})
		}
	})
}

func TestGetLastId(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()
	withRedisEventRepository(ctx, func(r *RedisEventRepository) {
		// Event doesn't exist- should be "0"
		retrievedLastId, err := r.GetLastMessageId(ctx, testQueue, jobSetName)
		assert.NoError(t, err)
		assert.Equal(t, "0", retrievedLastId)

		// Now create the stream and fetch the events to manually determine the last id
		err = storeEvents(ctx, r, testQueue, assigned, running)
		assert.NoError(t, err)
		events, _, err := r.ReadEvents(ctx, testQueue, jobSetName, "", 500, 1*time.Second)
		assert.NoError(t, err)
		actualLastId := events[1].Id

		// Assert that the test id matches
		retrievedLastId, err = r.GetLastMessageId(ctx, testQueue, jobSetName)
		assert.NoError(t, err)
		assert.Equal(t, actualLastId, retrievedLastId)
	})
}

func TestStreamExists(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()
	withRedisEventRepository(ctx, func(r *RedisEventRepository) {
		exists, err := r.CheckStreamExists(ctx, testQueue, jobSetName)
		assert.NoError(t, err)
		assert.False(t, exists)

		err = storeEvents(ctx, r, testQueue, assigned, running)
		assert.NoError(t, err)

		exists, err = r.CheckStreamExists(ctx, testQueue, jobSetName)
		assert.NoError(t, err)
		assert.True(t, exists)
	})
}

func withRedisEventRepository(ctx *armadacontext.Context, action func(r *RedisEventRepository)) {
	client := redis.NewClient(&redis.Options{Addr: "localhost:6379", DB: 10})
	defer client.FlushDB(ctx)
	defer client.Close()

	client.FlushDB(ctx)

	repo := NewEventRepository(client)
	action(repo)
}

func assertExpected(t *testing.T, actual []*api.EventStreamMessage, lastMessageId *sequence.ExternalSeqNo, expected ...*api.EventMessage) {
	assert.Equal(t, len(actual), len(expected))

	for i, streamMessage := range expected {
		assert.Equal(t, expected[i].Events, streamMessage.Events)
	}
	assert.Equal(t, actual[len(actual)-1].Id, lastMessageId.String())
}

func storeEvents(ctx *armadacontext.Context, r *RedisEventRepository, queue string, events ...*armadaevents.EventSequence_Event) error {
	// create an eventSequence
	es := &armadaevents.EventSequence{Events: events}

	bytes, err := proto.Marshal(es)
	if err != nil {
		return err
	}
	compressor, err := compress.NewZlibCompressor(0)
	if err != nil {
		return err
	}
	compressed, err := compressor.Compress(bytes)
	if err != nil {
		return err
	}

	return r.db.XAdd(ctx, &redis.XAddArgs{
		Stream: constants.EventStreamPrefix + queue + ":" + jobSetName,
		Values: map[string]interface{}{
			dataKey: compressed,
		},
	}).Err()
}
