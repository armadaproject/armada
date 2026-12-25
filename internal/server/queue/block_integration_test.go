package queue_test

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/auth"
	"github.com/armadaproject/armada/internal/common/auth/permission"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/common/util"
	serverqueue "github.com/armadaproject/armada/internal/server/queue"
	"github.com/armadaproject/armada/internal/server/submit"
	"github.com/armadaproject/armada/internal/server/submit/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/client/queue"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

type allowAllAuthorizer struct{}

func (allowAllAuthorizer) AuthorizeAction(*armadacontext.Context, permission.Permission) error {
	return nil
}

func (allowAllAuthorizer) AuthorizeQueueAction(*armadacontext.Context, queue.Queue, permission.Permission, queue.PermissionVerb) error {
	return nil
}

type jobEventPublisher struct {
	count atomic.Int32
}

func (p *jobEventPublisher) PublishMessages(*armadacontext.Context, ...*armadaevents.EventSequence) error {
	p.count.Add(1)
	return nil
}

func (p *jobEventPublisher) Close() {}

type controlEventPublisher struct{}

func (controlEventPublisher) PublishMessages(*armadacontext.Context, ...*controlplaneevents.Event) error {
	return nil
}

func (controlEventPublisher) Close() {}

type noopDeduplicator struct{}

func (noopDeduplicator) GetOriginalJobIds(*armadacontext.Context, string, []*api.JobSubmitRequestItem) (map[string]string, error) {
	return map[string]string{}, nil
}

func (noopDeduplicator) StoreOriginalJobIds(*armadacontext.Context, string, map[string]string) error {
	return nil
}

func TestQueueBlockEndToEnd(t *testing.T) {
	err := lookout.WithUnpartitionedLookoutDb(func(db *pgxpool.Pool) error {
		ctx := armadacontext.Background()
		repo := serverqueue.NewPostgresQueueRepository(db)
		require.NoError(t, repo.CreateQueue(ctx, queue.Queue{Name: testfixtures.DefaultQueue.Name, PriorityFactor: 1}))

		queueServer := serverqueue.NewServer(controlEventPublisher{}, repo, allowAllAuthorizer{})
		publisher := &jobEventPublisher{}
		submitServer := submit.NewServer(
			queueServer,
			publisher,
			repo,
			testfixtures.DefaultSubmissionConfig(),
			noopDeduplicator{},
			allowAllAuthorizer{},
		)

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		grpcServer := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			return handler(auth.WithPrincipal(ctx, testfixtures.DefaultPrincipal), req)
		}))
		api.RegisterQueueServiceServer(grpcServer, queueServer)
		api.RegisterSubmitServer(grpcServer, submitServer)
		go func() {
			_ = grpcServer.Serve(listener)
		}()
		t.Cleanup(grpcServer.Stop)

		conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })
		queueClient := api.NewQueueServiceClient(conn)
		submitClient := api.NewSubmitClient(conn)

		rpcCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		jobId := util.NewULID()
		submitReq := testfixtures.SubmitRequestWithNItems(1)
		cancelReq := &api.JobCancelRequest{Queue: testfixtures.DefaultQueue.Name, JobSetId: testfixtures.DefaultJobset, JobId: jobId}
		preemptReq := &api.JobPreemptRequest{Queue: testfixtures.DefaultQueue.Name, JobSetId: testfixtures.DefaultJobset, JobIds: []string{jobId}, Reason: "test"}
		reprioritizeReq := &api.JobReprioritizeRequest{Queue: testfixtures.DefaultQueue.Name, JobSetId: testfixtures.DefaultJobset, JobIds: []string{jobId}, NewPriority: 1}

		_, err = submitClient.SubmitJobs(rpcCtx, submitReq)
		require.NoError(t, err)
		require.EqualValues(t, 1, publisher.count.Load())

		_, err = queueClient.BlockQueue(rpcCtx, &api.QueueBlockRequest{
			Name:       testfixtures.DefaultQueue.Name,
			Operations: []api.QueueOperation{api.QueueOperation_QUEUE_OPERATION_SUBMIT},
		})
		require.NoError(t, err)

		_, err = submitClient.SubmitJobs(rpcCtx, submitReq)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.EqualValues(t, 1, publisher.count.Load(), "blocked submit must not publish")

		_, err = submitClient.CancelJobs(rpcCtx, cancelReq)
		require.NoError(t, err, "cancel must remain allowed when only submit is blocked")
		assert.EqualValues(t, 2, publisher.count.Load())

		_, err = queueClient.BlockQueue(rpcCtx, &api.QueueBlockRequest{
			Name:       testfixtures.DefaultQueue.Name,
			Operations: []api.QueueOperation{api.QueueOperation_QUEUE_OPERATION_CANCEL},
		})
		require.NoError(t, err)

		_, err = submitClient.CancelJobs(rpcCtx, cancelReq)
		require.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.EqualValues(t, 2, publisher.count.Load(), "blocked cancel must not publish")

		gotQueue, err := queueClient.GetQueue(rpcCtx, &api.QueueGetRequest{Name: testfixtures.DefaultQueue.Name})
		require.NoError(t, err)
		require.NotNil(t, gotQueue.Block)
		assert.False(t, gotQueue.Block.All)
		assert.ElementsMatch(t, []api.QueueOperation{
			api.QueueOperation_QUEUE_OPERATION_SUBMIT,
			api.QueueOperation_QUEUE_OPERATION_CANCEL,
		}, gotQueue.Block.Operations)

		_, err = queueClient.UnblockQueue(rpcCtx, &api.QueueUnblockRequest{
			Name:       testfixtures.DefaultQueue.Name,
			Operations: []api.QueueOperation{api.QueueOperation_QUEUE_OPERATION_SUBMIT},
		})
		require.NoError(t, err)
		_, err = submitClient.SubmitJobs(rpcCtx, submitReq)
		require.NoError(t, err)
		assert.EqualValues(t, 3, publisher.count.Load())

		_, err = queueClient.BlockQueue(rpcCtx, &api.QueueBlockRequest{Name: testfixtures.DefaultQueue.Name, All: true})
		require.NoError(t, err)
		for name, call := range map[string]func() error{
			"submit": func() error {
				_, err := submitClient.SubmitJobs(rpcCtx, submitReq)
				return err
			},
			"cancel": func() error {
				_, err := submitClient.CancelJobs(rpcCtx, cancelReq)
				return err
			},
			"preempt": func() error {
				_, err := submitClient.PreemptJobs(rpcCtx, preemptReq)
				return err
			},
			"reprioritize": func() error {
				_, err := submitClient.ReprioritizeJobs(rpcCtx, reprioritizeReq)
				return err
			},
			"cancel on queue": func() error {
				_, err := queueClient.CancelOnQueue(rpcCtx, &api.QueueCancelRequest{Name: testfixtures.DefaultQueue.Name, JobStates: []api.JobState{api.JobState_RUNNING}})
				return err
			},
			"preempt on queue": func() error {
				_, err := queueClient.PreemptOnQueue(rpcCtx, &api.QueuePreemptRequest{Name: testfixtures.DefaultQueue.Name})
				return err
			},
		} {
			t.Run(name, func(t *testing.T) {
				require.Equal(t, codes.FailedPrecondition, status.Code(call()))
			})
		}
		assert.EqualValues(t, 3, publisher.count.Load(), "fully blocked queue must not publish")

		_, err = queueClient.UnblockQueue(rpcCtx, &api.QueueUnblockRequest{Name: testfixtures.DefaultQueue.Name, All: true})
		require.NoError(t, err)
		gotQueue, err = queueClient.GetQueue(rpcCtx, &api.QueueGetRequest{Name: testfixtures.DefaultQueue.Name})
		require.NoError(t, err)
		assert.Nil(t, gotQueue.Block)
		_, err = submitClient.SubmitJobs(rpcCtx, submitReq)
		require.NoError(t, err)
		return nil
	})
	require.NoError(t, err)
}
