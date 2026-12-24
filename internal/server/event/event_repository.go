package event

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/gogo/protobuf/proto"
	pool "github.com/jolestar/go-commons-pool"
	"github.com/pkg/errors"
	"github.com/redis/go-redis/v9"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/server/event/conversion"
	"github.com/armadaproject/armada/internal/server/event/sequence"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const (
	dataKey = "message"
)

type EventRepository interface {
	CheckStreamExists(ctx *armadacontext.Context, queue string, jobSetId string) (bool, error)
	// ReadEvents returns the events after lastId, and the ID of the last position that it read. That position can be
	// one without an event. The ID is nil when there is nothing to read.
	ReadEvents(ctx *armadacontext.Context, queue, jobSetId string, lastId string, limit int64, block time.Duration) ([]*api.EventStreamMessage, *sequence.ExternalSeqNo, error)
	// GetLastMessageId returns the ID of the last position of the stream, or nil for a stream without events.
	GetLastMessageId(ctx *armadacontext.Context, queue, jobSetId string) (*sequence.ExternalSeqNo, error)
}

type RedisEventRepository struct {
	db                             redis.UniversalClient
	decompressorPool               *pool.ObjectPool
	emitJobFailedEventOnPreemption bool
}

func NewEventRepository(db redis.UniversalClient, emitJobFailedEventOnPreemption bool) *RedisEventRepository {
	// This is basically the default config but with a max of 100 rather than 8 and a min of 10 rather than 0.
	poolConfig := pool.ObjectPoolConfig{
		MaxTotal:                 100,
		MaxIdle:                  50,
		MinIdle:                  10,
		BlockWhenExhausted:       true,
		MinEvictableIdleTime:     30 * time.Minute,
		SoftMinEvictableIdleTime: math.MaxInt64,
		TimeBetweenEvictionRuns:  0,
		NumTestsPerEvictionRun:   10,
	}

	decompressorPool := pool.NewObjectPool(armadacontext.Background(), pool.NewPooledObjectFactorySimple(
		func(context.Context) (interface{}, error) {
			return compress.NewZlibDecompressor(), nil
		}), &poolConfig)

	return &RedisEventRepository{
		db:                             db,
		decompressorPool:               decompressorPool,
		emitJobFailedEventOnPreemption: emitJobFailedEventOnPreemption,
	}
}

func (repo *RedisEventRepository) CheckStreamExists(ctx *armadacontext.Context, queue string, jobSetId string) (bool, error) {
	result, err := repo.db.Exists(ctx, getJobSetEventsKey(queue, jobSetId)).Result()
	if err != nil {
		return false, err
	}
	exists := result > 0
	return exists, nil
}

func (repo *RedisEventRepository) ReadEvents(ctx *armadacontext.Context, queue string, jobSetId string, lastId string, limit int64, block time.Duration) ([]*api.EventStreamMessage, *sequence.ExternalSeqNo, error) {
	from, err := sequence.Parse(lastId)
	if err != nil {
		return nil, nil, err
	}
	seqId := from.PrevRedisId()
	cmd, err := repo.db.XRead(ctx, &redis.XReadArgs{
		Streams: []string{getJobSetEventsKey(queue, jobSetId), seqId},
		Count:   limit,
		Block:   block,
	}).Result()

	// redis signals empty list by Nil
	if err == redis.Nil {
		return make([]*api.EventStreamMessage, 0), nil, nil
	} else if err != nil {
		return nil, nil, errors.WithStack(fmt.Errorf("%s (fromId: %s, seqId: %s)", err, from, seqId))
	}

	var lastMessageId *sequence.ExternalSeqNo = nil
	messages := make([]*api.EventStreamMessage, 0, len(cmd[0].Messages))
	for _, m := range cmd[0].Messages {
		// TODO: here we decompress all the events we fetched from the db- it would be much better
		// If we could decompress lazily, but the interface confines us somewhat here
		positionedEvents, total, err := repo.extractEvents(ctx, m, queue, jobSetId)
		if err != nil {
			return nil, nil, err
		}
		// The last message ID points to the end of the Redis message, also when the conversion drops the last event.
		// An ID that is not last makes the next read start at this message again, so a watch would not block.
		lastMessageId, err = sequence.FromRedisId(m.ID, max(total-1, 0), true)
		if err != nil {
			return nil, nil, err
		}
		for _, positionedEvent := range positionedEvents {
			msgId, err := sequence.FromRedisId(m.ID, positionedEvent.Position, positionedEvent.Last)
			if err != nil {
				return nil, nil, err
			}
			if msgId.IsAfter(from) {
				messages = append(messages, &api.EventStreamMessage{Id: msgId.String(), Message: positionedEvent.Event})
			}
		}
	}
	return messages, lastMessageId, nil
}

func (repo *RedisEventRepository) GetLastMessageId(ctx *armadacontext.Context, queue, jobSetId string) (*sequence.ExternalSeqNo, error) {
	msg, err := repo.db.XRevRangeN(ctx, getJobSetEventsKey(queue, jobSetId), "+", "-", 1).Result()
	if err != nil {
		return nil, errors.Wrap(err, "Error retrieving the last message id from Redis")
	}
	if len(msg) == 0 {
		return nil, nil
	}
	_, total, err := repo.extractEvents(ctx, msg[0], queue, jobSetId)
	if err != nil {
		return nil, err
	}
	return sequence.FromRedisId(msg[0].ID, max(total-1, 0), true)
}

// extractEvents returns the api events of a message with their positions, and the number of positions. See
// conversion.FromEventSequenceWithPositions.
func (repo *RedisEventRepository) extractEvents(ctx *armadacontext.Context, msg redis.XMessage, queue, jobSetId string) ([]conversion.PositionedEvent, int, error) {
	data := msg.Values[dataKey]
	bytes := []byte(data.(string))
	decompressor, err := repo.decompressorPool.BorrowObject(armadacontext.Background())
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	defer func(decompressorPool *pool.ObjectPool, ctx *armadacontext.Context, object interface{}) {
		err := decompressorPool.ReturnObject(ctx, object)
		if err != nil {
			log.WithError(err).Errorf("Error returning decompressor to pool")
		}
	}(repo.decompressorPool, ctx, decompressor)
	decompressedData, err := decompressor.(compress.Decompressor).Decompress(bytes)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	es := &armadaevents.EventSequence{}
	err = proto.Unmarshal(decompressedData, es)
	if err != nil {
		return nil, 0, errors.WithStack(err)
	}
	// These fields are not present in the db messages, so we add them back here
	es.Queue = queue
	es.JobSetName = jobSetId
	return conversion.FromEventSequenceWithPositions(es, repo.emitJobFailedEventOnPreemption)
}

func getJobSetEventsKey(queue, jobSetId string) string {
	return constants.EventStreamPrefix + queue + ":" + jobSetId
}
