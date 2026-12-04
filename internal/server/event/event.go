package event

import (
	"context"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/auth"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/server/event/sequence"
	"github.com/armadaproject/armada/internal/server/permissions"
	armadaqueue "github.com/armadaproject/armada/internal/server/queue"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/client/queue"
)

type EventServer struct {
	authorizer      auth.ActionAuthorizer
	eventRepository EventRepository
	queueRepository armadaqueue.ReadOnlyQueueRepository
}

func NewEventServer(
	authorizer auth.ActionAuthorizer,
	eventRepository EventRepository,
	queueRepository armadaqueue.ReadOnlyQueueRepository,
) *EventServer {
	return &EventServer{
		authorizer:      authorizer,
		eventRepository: eventRepository,
		queueRepository: queueRepository,
	}
}

// GetJobSetEvents streams back all events associated with a particular job set.
func (s *EventServer) GetJobSetEvents(request *api.JobSetRequest, stream api.Event_GetJobSetEventsServer) error {
	ctx := armadacontext.FromGrpcCtx(stream.Context())
	q, err := s.queueRepository.GetQueue(ctx, request.Queue)
	var expected *armadaqueue.ErrQueueNotFound
	if errors.As(err, &expected) {
		return status.Errorf(codes.NotFound, "[GetJobSetEvents] Queue %s does not exist", request.Queue)
	} else if err != nil {
		return err
	}

	err = validateUserHasWatchPermissions(ctx, s.authorizer, q, request.Id)
	if err != nil {
		return status.Errorf(codes.PermissionDenied, "[GetJobSetEvents] %s", err)
	}

	// convert the seqNo over if necessary
	if !sequence.IsValid(request.FromMessageId) {
		convertedSeqId, err := sequence.FromRedisId(request.FromMessageId, 0, true)
		if err != nil {
			return errors.Wrapf(err, "Could not convert legacy message id over to new message id for request for queue %s, jobset %s", request.Queue, request.Id)
		}
		log.Warnf("Converted legacy sequene id [%s] for queues %s, jobset %s to new sequenceId [%s]", request.Id, request.Queue, request.Id, convertedSeqId)
		request.FromMessageId = convertedSeqId.String()
	}

	return s.serveEventsFromRepository(request, s.eventRepository, stream)
}

func (s *EventServer) Health(_ context.Context, _ *types.Empty) (*api.HealthCheckResponse, error) {
	return &api.HealthCheckResponse{Status: api.HealthCheckResponse_SERVING}, nil
}

func (s *EventServer) Watch(req *api.WatchRequest, stream api.Event_WatchServer) error {
	request := &api.JobSetRequest{
		Id:             req.JobSetId,
		Watch:          true,
		FromMessageId:  req.FromId,
		Queue:          req.Queue,
		ErrorIfMissing: true,
	}
	return s.GetJobSetEvents(request, stream)
}

func (s *EventServer) serveEventsFromRepository(request *api.JobSetRequest, eventRepository EventRepository,
	stream api.Event_GetJobSetEventsServer,
) error {
	ctx := armadacontext.FromGrpcCtx(stream.Context())
	if request.Watch {
		user := auth.GetPrincipal(ctx).GetName()
		activeEventSubscriptions.WithLabelValues(user).Inc()
		defer activeEventSubscriptions.WithLabelValues(user).Dec()
	}
	if request.ErrorIfMissing {
		exists, err := eventRepository.CheckStreamExists(ctx, request.Queue, request.Id)
		if err != nil {
			return status.Errorf(codes.Unavailable, "[GetJobSetEvents] error when checking jobset exists: %s", err)
		}
		if !exists {
			return status.Errorf(codes.NotFound, "[GetJobSetEvents] Jobset %s for queue %s does not exist", request.Id, request.Queue)
		}
	}

	fromId := request.FromMessageId

	var timeout time.Duration = -1
	// stopAfter is the end of the stream at the start of a read without a watch. The event with this ID can be one
	// that the conversion drops, so the stream compares positions and does not wait for this exact ID.
	var stopAfter *sequence.ExternalSeqNo
	if request.Watch {
		timeout = 5 * time.Second
	} else {
		lastId, err := eventRepository.GetLastMessageId(ctx, request.Queue, request.Id)
		if err != nil {
			return status.Errorf(codes.Unavailable, "[GetJobSetEvents] error getting ID of last message: %s", err)
		}
		// The repository gives "0" for a stream without events.
		stopAfter = &sequence.ExternalSeqNo{Last: true}
		if lastId != "0" {
			stopAfter, err = sequence.Parse(lastId)
			if err != nil {
				return status.Errorf(codes.Internal, "[GetJobSetEvents] error parsing ID of last message: %s", err)
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}

		messages, lastMessageId, err := eventRepository.ReadEvents(ctx, request.Queue, request.Id, fromId, 500, timeout)
		if err != nil {
			return status.Errorf(codes.Unavailable, "[GetJobSetEvents] error reading events: %s", err)
		}

		stop := len(messages) == 0
		if len(messages) == 0 {
			if lastMessageId != nil {
				fromId = lastMessageId.String()
			}
		} else {
			for _, msg := range messages {
				if stopAfter != nil {
					msgId, err := sequence.Parse(msg.Id)
					if err != nil {
						return status.Errorf(codes.Internal, "[GetJobSetEvents] error parsing event ID: %s", err)
					}
					if msgId.IsAfter(stopAfter) {
						stop = true
						break
					}
				}
				fromId = msg.Id
				err = stream.Send(msg)
				if err != nil {
					return status.Errorf(codes.Unavailable, "[GetJobSetEvents] error sending event: %s", err)
				}
			}
		}
		// The read reached the end of the stream at the start, so no later read can give an event before it.
		if stopAfter != nil && lastMessageId != nil && !stopAfter.IsAfter(lastMessageId) {
			stop = true
		}

		if !request.Watch && stop {
			return nil
		}
	}
}

func validateUserHasWatchPermissions(ctx *armadacontext.Context, authorizer auth.ActionAuthorizer, q queue.Queue, jobSetId string) error {
	err := authorizer.AuthorizeQueueAction(ctx, q, permissions.WatchAllEvents, queue.PermissionVerbWatch)
	var permErr *armadaerrors.ErrUnauthorized
	if errors.As(err, &permErr) {
		return status.Errorf(codes.PermissionDenied, "error getting events for queue: %s, job set: %s: %s",
			q.Name, jobSetId, permErr)
	} else if err != nil {
		return status.Errorf(codes.Unavailable, "error checking permissions: %s", err)
	}
	return nil
}
