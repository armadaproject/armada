package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	resourcehelper "k8s.io/component-helpers/resource"
	clock "k8s.io/utils/clock/testing"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/auth/permission"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/common/mocks"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/slices"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/common/util"
	schedulerconfig "github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	schedulermocks "github.com/armadaproject/armada/internal/scheduler/mocks"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	servermocks "github.com/armadaproject/armada/internal/server/mocks"
	"github.com/armadaproject/armada/internal/server/permissions"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/executorapi"
)

const nodeIdName = "kubernetes.io/hostname"

const (
	armadaDefaultPriorityClassName     = "armada-default"
	armadaPreemptiblePriorityClassName = "armada-preemptible"
)

var priorityClasses = map[string]types.PriorityClass{
	armadaDefaultPriorityClassName:     {Preemptible: false},
	armadaPreemptiblePriorityClassName: {Preemptible: true},
}

func TestExecutorApi_LeaseJobRuns(t *testing.T) {
	const maxJobsPerCall = uint(100)
	testClock := clock.NewFakeClock(time.Now())
	runId1 := uuid.NewString()
	runId2 := uuid.NewString()
	runId3 := uuid.NewString()
	groups, compressedGroups := groups(t)
	defaultRequest := &executorapi.LeaseRequest{
		ExecutorId: "test-executor",
		Pool:       "test-pool",
		Nodes: []*executorapi.NodeInfo{
			{
				Name: "test-node",
				RunIdsByState: map[string]api.JobState{
					runId1: api.JobState_RUNNING,
					runId2: api.JobState_RUNNING,
				},
				NodeType:                    "node-type-1",
				NodeTaints:                  []*executorapi.NodeTaint{{Taint: &v1.Taint{Key: constants.ReservationTaintKey, Value: "test-reservation", Effect: v1.TaintEffectNoSchedule}, UserFacing: true}},
				ResourceUsageByQueueAndPool: []*executorapi.PoolQueueResource{},
			},
		},
		UnassignedJobRunIds: []string{runId3},
		MaxJobsToLease:      uint32(maxJobsPerCall),
	}
	defaultExpectedExecutor := &schedulerobjects.Executor{
		Id:   "test-executor",
		Pool: "test-pool",
		Nodes: []*schedulerobjects.Node{
			{
				Id:                          "test-executor-test-node",
				Name:                        "test-node",
				Executor:                    "test-executor",
				TotalResources:              &schedulerobjects.ResourceList{Resources: map[string]*resource.Quantity{}},
				StateByJobRunId:             map[string]schedulerobjects.JobRunState{runId1: schedulerobjects.JobRunState_RUNNING, runId2: schedulerobjects.JobRunState_RUNNING},
				UnallocatableResources:      map[int32]*schedulerobjects.ResourceList{},
				ResourceUsageByQueueAndPool: []*schedulerobjects.PoolQueueResource{},
				LastSeen:                    protoutil.ToTimestamp(testClock.Now().UTC()),
				Taints:                      []*v1.Taint{{Key: constants.ReservationTaintKey, Value: "test-reservation", Effect: v1.TaintEffectNoSchedule}},
				NodeTaints:                  []*schedulerobjects.NodeTaint{{Taint: &v1.Taint{Key: constants.ReservationTaintKey, Value: "test-reservation", Effect: v1.TaintEffectNoSchedule}, UserFacing: true}},
				ReportingNodeType:           "node-type-1",
				Reservation:                 "test-reservation",
			},
		},
		LastUpdateTime:    protoutil.ToTimestamp(testClock.Now().UTC()),
		UnassignedJobRuns: []string{runId3},
	}

	submit, compressedSubmit := submitMsg(
		t,
		&armadaevents.ObjectMeta{
			Labels:      map[string]string{armadaJobPreemptibleLabel: "false"},
			Annotations: map[string]string{constants.PoolAnnotation: "test-pool"},
		},
		&v1.PodSpec{
			NodeSelector: map[string]string{nodeIdName: "node-id"},
		},
	)
	defaultLease := &database.JobRunLease{
		RunID:         uuid.NewString(),
		Queue:         "test-queue",
		Pool:          "test-pool",
		JobSet:        "test-jobset",
		UserID:        "test-user",
		Node:          "node-id",
		Groups:        compressedGroups,
		SubmitMessage: compressedSubmit,
	}

	submitWithoutNodeSelector, compressedSubmitNoNodeSelector := submitMsg(t,
		&armadaevents.ObjectMeta{
			Labels:      map[string]string{armadaJobPreemptibleLabel: "false"},
			Annotations: map[string]string{constants.PoolAnnotation: "test-pool"},
		},
		nil,
	)
	leaseWithoutNode := &database.JobRunLease{
		RunID:         uuid.NewString(),
		Queue:         "test-queue",
		Pool:          "test-pool",
		JobSet:        "test-jobset",
		UserID:        "test-user",
		Groups:        compressedGroups,
		SubmitMessage: compressedSubmitNoNodeSelector,
	}

	preemptibleSubmit, preemptibleCompressedSubmit := submitMsg(
		t,
		&armadaevents.ObjectMeta{
			Labels:      map[string]string{armadaJobPreemptibleLabel: "true"},
			Annotations: map[string]string{constants.PoolAnnotation: "test-pool"},
		},

		&v1.PodSpec{
			PriorityClassName: armadaPreemptiblePriorityClassName,
			NodeSelector:      map[string]string{nodeIdName: "node-id"},
		},
	)
	preemptibleLease := &database.JobRunLease{
		RunID:         uuid.NewString(),
		Queue:         "test-queue",
		Pool:          "test-pool",
		JobSet:        "test-jobset",
		UserID:        "test-user",
		Node:          "node-id",
		Groups:        compressedGroups,
		SubmitMessage: preemptibleCompressedSubmit,
	}

	tolerations := []v1.Toleration{
		{
			Key:    "whale",
			Value:  "true",
			Effect: v1.TaintEffectNoSchedule,
		},
	}
	leaseWithOverlay := &database.JobRunLease{
		RunID:  uuid.NewString(),
		Queue:  "test-queue",
		Pool:   "test-pool",
		JobSet: "test-jobset",
		UserID: "test-user",
		Node:   "node-id",
		Groups: compressedGroups,
		// We use the submit message without tolerations here, because the
		// run-level tolerations are stored in PodRequirementsOverlay.
		SubmitMessage: compressedSubmit,
		PodRequirementsOverlay: protoutil.MustMarshall(
			&schedulerobjects.PodRequirements{
				Tolerations: armadaslices.Map(tolerations, func(t v1.Toleration) *v1.Toleration {
					return &t
				}),
				Annotations: map[string]string{constants.PoolAnnotation: "test-pool", "runtime_gang_cardinality": "3"},
			},
		),
	}
	submitWithOverlay, _ := submitMsg(
		t,
		&armadaevents.ObjectMeta{
			Annotations: map[string]string{constants.PoolAnnotation: "test-pool", "runtime_gang_cardinality": "3"},
			Labels:      map[string]string{armadaJobPreemptibleLabel: "false"},
		},
		&v1.PodSpec{
			NodeSelector: map[string]string{nodeIdName: "node-id"},
			Tolerations:  tolerations,
		},
	)
	submitWithOverlay.JobId = submit.JobId

	tests := map[string]struct {
		request          *executorapi.LeaseRequest
		runsToCancel     []string
		leases           []*database.JobRunLease
		expectedExecutor *schedulerobjects.Executor
		expectedMsgs     []*executorapi.LeaseStreamMessage
	}{
		"lease and cancel": {
			request:          defaultRequest,
			runsToCancel:     []string{runId2},
			leases:           []*database.JobRunLease{defaultLease},
			expectedExecutor: defaultExpectedExecutor,
			expectedMsgs: []*executorapi.LeaseStreamMessage{
				{
					Event: &executorapi.LeaseStreamMessage_CancelRuns{CancelRuns: &executorapi.CancelRuns{
						JobRunIdsToCancel: []string{runId2},
					}},
				},
				{
					Event: &executorapi.LeaseStreamMessage_Lease{Lease: &executorapi.JobRunLease{
						JobRunId: defaultLease.RunID,
						Queue:    defaultLease.Queue,
						Jobset:   defaultLease.JobSet,
						User:     defaultLease.UserID,
						Groups:   groups,
						Job:      submit,
					}},
				},
				{
					Event: &executorapi.LeaseStreamMessage_End{End: &executorapi.EndMarker{}},
				},
			},
		},
		"no node selector when missing in lease": {
			request:          defaultRequest,
			leases:           []*database.JobRunLease{leaseWithoutNode},
			expectedExecutor: defaultExpectedExecutor,
			expectedMsgs: []*executorapi.LeaseStreamMessage{
				{
					Event: &executorapi.LeaseStreamMessage_Lease{Lease: &executorapi.JobRunLease{
						JobRunId: leaseWithoutNode.RunID,
						Queue:    leaseWithoutNode.Queue,
						Jobset:   leaseWithoutNode.JobSet,
						User:     leaseWithoutNode.UserID,
						Groups:   groups,
						Job:      submitWithoutNodeSelector,
					}},
				},
				{
					Event: &executorapi.LeaseStreamMessage_End{End: &executorapi.EndMarker{}},
				},
			},
		},
		"run with PodRequirementsOverlay": {
			request:          defaultRequest,
			leases:           []*database.JobRunLease{leaseWithOverlay},
			expectedExecutor: defaultExpectedExecutor,
			expectedMsgs: []*executorapi.LeaseStreamMessage{
				{
					Event: &executorapi.LeaseStreamMessage_Lease{Lease: &executorapi.JobRunLease{
						JobRunId: leaseWithOverlay.RunID,
						Queue:    leaseWithOverlay.Queue,
						Jobset:   leaseWithOverlay.JobSet,
						User:     leaseWithOverlay.UserID,
						Groups:   groups,
						Job:      submitWithOverlay,
					}},
				},
				{
					Event: &executorapi.LeaseStreamMessage_End{End: &executorapi.EndMarker{}},
				},
			},
		},
		"preemptible job lease": {
			request:          defaultRequest,
			leases:           []*database.JobRunLease{preemptibleLease},
			expectedExecutor: defaultExpectedExecutor,
			expectedMsgs: []*executorapi.LeaseStreamMessage{
				{
					Event: &executorapi.LeaseStreamMessage_Lease{Lease: &executorapi.JobRunLease{
						JobRunId: preemptibleLease.RunID,
						Queue:    preemptibleLease.Queue,
						Jobset:   preemptibleLease.JobSet,
						User:     preemptibleLease.UserID,
						Groups:   groups,
						Job:      preemptibleSubmit,
					}},
				},
				{
					Event: &executorapi.LeaseStreamMessage_End{End: &executorapi.EndMarker{}},
				},
			},
		},
		"do nothing": {
			request:          defaultRequest,
			expectedExecutor: defaultExpectedExecutor,
			expectedMsgs: []*executorapi.LeaseStreamMessage{
				{
					Event: &executorapi.LeaseStreamMessage_End{End: &executorapi.EndMarker{}},
				},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			ctrl := gomock.NewController(t)
			mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
			mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
			mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			mockStream := schedulermocks.NewMockExecutorApi_LeaseJobRunsServer(ctrl)
			mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)

			runIds, err := runIdsFromLeaseRequest(tc.request)
			require.NoError(t, err)

			// set up mocks
			mockStream.EXPECT().Context().Return(ctx).AnyTimes()
			mockStream.EXPECT().Recv().Return(tc.request, nil).Times(1)
			mockExecutorRepository.EXPECT().StoreExecutor(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx *armadacontext.Context, executor *schedulerobjects.Executor) error {
				assert.Equal(t, tc.expectedExecutor, executor)
				return nil
			}).Times(1)
			mockJobRepository.EXPECT().CheckExecutorRuns(gomock.Any(), tc.request.ExecutorId, schedulermocks.SliceMatcher{Expected: runIds}).Return(&database.ExecutorRunCheck{RunsToCancel: tc.runsToCancel}, nil).Times(1)
			mockJobRepository.EXPECT().FetchJobRunLeases(gomock.Any(), tc.request.ExecutorId, maxJobsPerCall, runIds).Return(tc.leases, nil).Times(1)
			mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), permission.Permission(permissions.ExecuteJobs)).Return(nil).Times(1)

			// capture all sent messages
			var capturedEvents []*executorapi.LeaseStreamMessage
			mockStream.EXPECT().Send(gomock.Any()).
				Do(func(msg *executorapi.LeaseStreamMessage) {
					capturedEvents = append(capturedEvents, msg)
				}).AnyTimes()

			server, err := NewExecutorApi(
				mockPulsarPublisher,
				mockJobRepository,
				mockExecutorRepository,
				[]int32{1000, 2000},
				testResourceNames(),
				"kubernetes.io/hostname",
				nil,
				priorityClasses,
				mockAuthorizer,
			)
			require.NoError(t, err)
			server.clock = testClock

			err = server.LeaseJobRuns(mockStream)
			require.NoError(t, err)
			assert.Equal(t, tc.expectedMsgs, capturedEvents)
			cancel()
		})
	}
}

func TestExecutorFromLeaseRequestSkipsNodesWithMalformedTaints(t *testing.T) {
	valid := &v1.Taint{Key: "example.com/dedicated", Value: "gpu", Effect: v1.TaintEffectNoSchedule}
	tests := map[string]struct {
		nodeTaints         []*executorapi.NodeTaint
		expectSkipped      bool
		expectedTaints     []*v1.Taint
		expectedNodeTaints []*schedulerobjects.NodeTaint
	}{
		"node-missing-entry": {
			nodeTaints:    []*executorapi.NodeTaint{{Taint: valid}, nil},
			expectSkipped: true,
		},
		"node-missing-taint": {
			nodeTaints:    []*executorapi.NodeTaint{{}},
			expectSkipped: true,
		},
		"valid-node": {
			nodeTaints:         []*executorapi.NodeTaint{{Taint: valid, Category: "user", UserFacing: true}},
			expectedTaints:     []*v1.Taint{valid},
			expectedNodeTaints: []*schedulerobjects.NodeTaint{{Taint: valid, Category: "user", UserFacing: true}},
		},
		"node-without-taints": {},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			logger := logging.FromZerolog(zerolog.New(&logs))
			ctx := armadacontext.New(context.Background(), logger)
			server := &ExecutorApi{clock: clock.NewFakeClock(time.Now()), nodeIdLabel: nodeIdName}
			req := &executorapi.LeaseRequest{
				ExecutorId: "executor-1",
				Nodes: []*executorapi.NodeInfo{
					{
						Name:       name,
						Labels:     map[string]string{nodeIdName: name},
						NodeTaints: tc.nodeTaints,
					},
					{Name: "untainted-node", Labels: map[string]string{nodeIdName: "untainted-node"}},
				},
			}

			executor := server.executorFromLeaseRequest(ctx, req)

			if tc.expectSkipped {
				require.Len(t, executor.Nodes, 1)
				assert.Equal(t, 1, strings.Count(logs.String(), `"level":"warn"`))
				assert.Contains(t, logs.String(), "executor-1")
				assert.Contains(t, logs.String(), name)
			} else {
				require.Len(t, executor.Nodes, 2)
				assert.Equal(t, name, executor.Nodes[0].Name)
				assert.Equal(t, tc.expectedTaints, executor.Nodes[0].Taints)
				assert.Equal(t, tc.expectedNodeTaints, executor.Nodes[0].NodeTaints)
				assert.Empty(t, logs.String())
			}
			untainted := executor.Nodes[len(executor.Nodes)-1]
			assert.Equal(t, "untainted-node", untainted.Name)
			assert.Empty(t, untainted.Taints)
			assert.Empty(t, untainted.NodeTaints)
			assert.NotContains(t, logs.String(), "untainted-node")
		})
	}
}

func TestExecutorApi_LeaseJobRuns_PublishesEachStoppedRunOnce(t *testing.T) {
	stopped := func(runIds ...string) []database.StoppedRun {
		runs := make([]database.StoppedRun, 0, len(runIds))
		for _, runId := range runIds {
			runs = append(runs, database.StoppedRun{RunId: runId, JobId: "job-" + runId, Queue: "queue", JobSet: "job-set-" + runId})
		}
		return runs
	}
	manyRunIds := make([]string, stoppedRunsPerPublish+1)
	for i := range manyRunIds {
		manyRunIds[i] = fmt.Sprintf("run-%d", i)
	}
	type leaseCall struct {
		executor    string
		stoppedRuns []database.StoppedRun
		// failingPublish is the number of the publish call of this request that fails, starting at 1.
		failingPublish    int
		expectedPublished []database.StoppedRun
	}
	tests := map[string][]leaseCall{
		"a stopped run is published once": {
			{executor: "executor-1", stoppedRuns: stopped("run-1", "run-2"), expectedPublished: stopped("run-1", "run-2")},
			{executor: "executor-1", stoppedRuns: stopped("run-1", "run-2")},
		},
		"a run that leaves the stop check and returns is published again": {
			{executor: "executor-1", stoppedRuns: stopped("run-1"), expectedPublished: stopped("run-1")},
			{executor: "executor-1"},
			{executor: "executor-1", stoppedRuns: stopped("run-1"), expectedPublished: stopped("run-1")},
		},
		"a run whose publish fails is published again by the next request": {
			{executor: "executor-1", stoppedRuns: stopped("run-1"), failingPublish: 1, expectedPublished: stopped("run-1")},
			{executor: "executor-1", stoppedRuns: stopped("run-1"), expectedPublished: stopped("run-1")},
		},
		"a failed publish of a large stop is followed by a publish of only its own runs": {
			{executor: "executor-1", stoppedRuns: stopped(manyRunIds...), failingPublish: 2, expectedPublished: stopped(manyRunIds...)},
			{executor: "executor-1", stoppedRuns: stopped(manyRunIds...), expectedPublished: stopped(manyRunIds[stoppedRunsPerPublish:]...)},
		},
		"two executors keep separate sets": {
			{executor: "executor-1", stoppedRuns: stopped("run-1"), expectedPublished: stopped("run-1")},
			{executor: "executor-2", stoppedRuns: stopped("run-2"), expectedPublished: stopped("run-2")},
			{executor: "executor-1", stoppedRuns: stopped("run-1")},
		},
	}
	for name, calls := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			t.Cleanup(cancel)
			ctrl := gomock.NewController(t)
			mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
			mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
			mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)
			mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			mockExecutorRepository.EXPECT().StoreExecutor(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
			mockJobRepository.EXPECT().FetchJobRunLeases(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

			server, err := NewExecutorApi(mockPulsarPublisher, mockJobRepository, mockExecutorRepository, []int32{1000, 2000},
				testResourceNames(), "kubernetes.io/hostname", nil, priorityClasses, mockAuthorizer)
			require.NoError(t, err)
			now := time.Now().UTC().Truncate(time.Second)
			server.clock = clock.NewFakeClock(now)

			for i, call := range calls {
				mockJobRepository.EXPECT().CheckExecutorRuns(gomock.Any(), call.executor, gomock.Any()).
					Return(&database.ExecutorRunCheck{StoppedRuns: call.stoppedRuns}, nil).Times(1)
				var published []database.StoppedRun
				var sent []*executorapi.LeaseStreamMessage
				publishCalls := 0
				expectedPublishCalls := (len(call.expectedPublished) + stoppedRunsPerPublish - 1) / stoppedRunsPerPublish
				if call.failingPublish > 0 {
					expectedPublishCalls = call.failingPublish
				}
				if len(call.expectedPublished) > 0 {
					mockPulsarPublisher.EXPECT().PublishMessages(gomock.Any(), gomock.Any()).
						DoAndReturn(func(_ *armadacontext.Context, sequences ...*armadaevents.EventSequence) error {
							require.NotEmpty(t, sent, "call %d", i)
							assert.NotNil(t, sent[len(sent)-1].GetEnd(), "call %d publishes after the end marker", i)
							for _, sequence := range sequences {
								for _, event := range sequence.Events {
									stoppedEvent := event.GetJobRunStopped()
									assert.Equal(t, now, protoutil.ToStdTime(event.Created), "call %d stamps the stop time", i)
									published = append(published, database.StoppedRun{RunId: stoppedEvent.GetRunId(), JobId: stoppedEvent.GetJobId(), Queue: sequence.Queue, JobSet: sequence.JobSetName})
								}
							}
							publishCalls++
							if publishCalls == call.failingPublish {
								return errors.New("publish failed")
							}
							return nil
						}).Times(expectedPublishCalls)
				}
				mockStream := schedulermocks.NewMockExecutorApi_LeaseJobRunsServer(ctrl)
				mockStream.EXPECT().Context().Return(ctx).AnyTimes()
				mockStream.EXPECT().Recv().Return(&executorapi.LeaseRequest{ExecutorId: call.executor, Pool: "pool"}, nil).Times(1)
				mockStream.EXPECT().Send(gomock.Any()).Do(func(msg *executorapi.LeaseStreamMessage) { sent = append(sent, msg) }).AnyTimes()

				require.NoError(t, server.LeaseJobRuns(mockStream), "call %d", i)
				waitForStoppedRunPublish(t, server, call.executor)
				assert.Equal(t, call.expectedPublished, published, "call %d", i)
			}
		})
	}
}

func TestExecutorApi_LeaseJobRuns_RunsOnePublishAtATimePerExecutor(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	t.Cleanup(cancel)
	ctrl := gomock.NewController(t)
	mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
	mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
	mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
	mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)
	mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockExecutorRepository.EXPECT().StoreExecutor(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	mockJobRepository.EXPECT().FetchJobRunLeases(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	server, err := NewExecutorApi(mockPulsarPublisher, mockJobRepository, mockExecutorRepository, []int32{1000, 2000},
		testResourceNames(), "kubernetes.io/hostname", nil, priorityClasses, mockAuthorizer)
	require.NoError(t, err)

	leaseRequest := func(stoppedRuns ...string) {
		runs := make([]database.StoppedRun, 0, len(stoppedRuns))
		for _, runId := range stoppedRuns {
			runs = append(runs, database.StoppedRun{RunId: runId, JobId: "job-" + runId, Queue: "queue", JobSet: "job-set"})
		}
		mockJobRepository.EXPECT().CheckExecutorRuns(gomock.Any(), "executor-1", gomock.Any()).
			Return(&database.ExecutorRunCheck{StoppedRuns: runs}, nil).Times(1)
		mockStream := schedulermocks.NewMockExecutorApi_LeaseJobRunsServer(ctrl)
		mockStream.EXPECT().Context().Return(ctx).AnyTimes()
		mockStream.EXPECT().Recv().Return(&executorapi.LeaseRequest{ExecutorId: "executor-1", Pool: "pool"}, nil).Times(1)
		mockStream.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
		require.NoError(t, server.LeaseJobRuns(mockStream))
	}
	publishedRunIds := func(sequences []*armadaevents.EventSequence) []string {
		var runIds []string
		for _, sequence := range sequences {
			for _, event := range sequence.Events {
				runIds = append(runIds, event.GetJobRunStopped().GetRunId())
			}
		}
		return runIds
	}

	started := make(chan []string, 1)
	release := make(chan struct{})
	mockPulsarPublisher.EXPECT().PublishMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ *armadacontext.Context, sequences ...*armadaevents.EventSequence) error {
			started <- publishedRunIds(sequences)
			<-release
			return nil
		}).Times(1)
	leaseRequest("run-1")
	assert.Equal(t, []string{"run-1"}, <-started, "the request returns while its publish runs")

	leaseRequest("run-1", "run-2")
	close(release)
	waitForStoppedRunPublish(t, server, "executor-1")

	var published []string
	mockPulsarPublisher.EXPECT().PublishMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ *armadacontext.Context, sequences ...*armadaevents.EventSequence) error {
			published = publishedRunIds(sequences)
			return nil
		}).Times(1)
	leaseRequest("run-1", "run-2")
	waitForStoppedRunPublish(t, server, "executor-1")
	assert.Equal(t, []string{"run-2"}, published, "the request after the publish publishes the run that waited")
}

func TestExecutorApi_LeaseJobRuns_Unauthorised(t *testing.T) {
	request := &executorapi.LeaseRequest{
		ExecutorId: "test-executor",
		Pool:       "test-pool",
		Nodes: []*executorapi.NodeInfo{
			{
				Name:          "test-node",
				RunIdsByState: map[string]api.JobState{},
				NodeType:      "node-type-1",
			},
		},
		UnassignedJobRunIds: []string{},
		MaxJobsToLease:      uint32(100),
	}

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()
	ctrl := gomock.NewController(t)
	mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
	mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
	mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
	mockStream := schedulermocks.NewMockExecutorApi_LeaseJobRunsServer(ctrl)
	mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)

	// set up mocks
	mockStream.EXPECT().Context().Return(ctx).AnyTimes()
	mockStream.EXPECT().Recv().Return(request, nil).Times(1)
	mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), permission.Permission(permissions.ExecuteJobs)).Return(&armadaerrors.ErrUnauthorized{Message: "authorised"}).Times(1)
	// capture all sent messages
	var capturedEvents []*executorapi.LeaseStreamMessage
	mockStream.EXPECT().Send(gomock.Any()).
		Do(func(msg *executorapi.LeaseStreamMessage) {
			capturedEvents = append(capturedEvents, msg)
		}).AnyTimes()

	server, err := NewExecutorApi(
		mockPulsarPublisher,
		mockJobRepository,
		mockExecutorRepository,
		[]int32{1000, 2000},
		testResourceNames(),
		"kubernetes.io/hostname",
		nil,
		priorityClasses,
		mockAuthorizer,
	)

	require.NoError(t, err)

	err = server.LeaseJobRuns(mockStream)
	assert.Error(t, err)
	assert.Empty(t, capturedEvents)

	statusErr, ok := status.FromError(err)
	assert.True(t, ok)
	assert.Equal(t, codes.PermissionDenied, statusErr.Code())
}

func TestAddNodeSelector(t *testing.T) {
	withNodeSelector := &armadaevents.PodSpecWithAvoidList{
		PodSpec: &v1.PodSpec{
			NodeSelector: map[string]string{nodeIdName: "node-1"},
		},
	}

	tests := map[string]struct {
		input    *armadaevents.PodSpecWithAvoidList
		expected *armadaevents.PodSpecWithAvoidList
		key      string
		value    string
	}{
		"Sets node selector": {
			input:    &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{}},
			expected: withNodeSelector,
			key:      nodeIdName,
			value:    "node-1",
		},
		"input is nil": {
			input:    nil,
			expected: nil,
			key:      nodeIdName,
			value:    "node-1",
		},
		"podspec is nil": {
			input:    &armadaevents.PodSpecWithAvoidList{},
			expected: &armadaevents.PodSpecWithAvoidList{},
			key:      nodeIdName,
			value:    "node-1",
		},
		"key is not set": {
			input:    &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{}},
			expected: &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{}},
			key:      "",
			value:    "node-1",
		},
		"value is not set": {
			input:    &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{}},
			expected: &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{}},
			key:      nodeIdName,
			value:    "",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			addNodeSelector(tc.input, tc.key, tc.value)
			assert.Equal(t, tc.expected, tc.input)
		})
	}
}

func TestApplyResourceMutations(t *testing.T) {
	container := func(name, memory string) v1.Container {
		q := resource.MustParse(memory)
		return v1.Container{
			Name: name,
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceMemory: q},
				Limits:   v1.ResourceList{v1.ResourceMemory: q.DeepCopy()},
			},
		}
	}
	tests := map[string]struct {
		mutations      *schedulerobjects.RetryResourceMutations
		containers     []v1.Container
		initContainers []v1.Container
		// container name -> memory it must end up with; a container absent
		// from the map must end up with no memory value at all.
		expected  map[string]string
		expectErr bool
	}{
		"factor multiplies every container": {
			mutations:  &schedulerobjects.RetryResourceMutations{MemoryFactor: 1.5},
			containers: []v1.Container{container("a", "1Gi"), container("b", "2Gi")},
			expected:   map[string]string{"a": "1536Mi", "b": "3Gi"},
		},
		"static distributes proportionally across main containers": {
			// 300Mi split over a 1Gi and a 2Gi container: 100Mi and 200Mi.
			mutations:  &schedulerobjects.RetryResourceMutations{MemoryStatic: "300Mi"},
			containers: []v1.Container{container("a", "1Gi"), container("b", "2Gi")},
			expected:   map[string]string{"a": "1124Mi", "b": "2248Mi"},
		},
		"init containers receive the full static amount": {
			mutations:      &schedulerobjects.RetryResourceMutations{MemoryStatic: "100Mi"},
			containers:     []v1.Container{container("a", "1Gi")},
			initContainers: []v1.Container{container("init", "256Mi")},
			expected:       map[string]string{"a": "1124Mi", "init": "356Mi"},
		},
		"container without memory stays unchanged": {
			mutations:  &schedulerobjects.RetryResourceMutations{MemoryFactor: 2},
			containers: []v1.Container{container("a", "1Gi"), {Name: "sidecar"}},
			expected:   map[string]string{"a": "2Gi"},
		},
		"nil mutations change nothing": {
			mutations:  nil,
			containers: []v1.Container{container("a", "1Gi")},
			expected:   map[string]string{"a": "1Gi"},
		},
		"invalid static quantity errors": {
			mutations:  &schedulerobjects.RetryResourceMutations{MemoryStatic: "not-a-quantity"},
			containers: []v1.Container{container("a", "1Gi")},
			expectErr:  true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			job := &armadaevents.SubmitJob{
				MainObject: &armadaevents.KubernetesMainObject{
					Object: &armadaevents.KubernetesMainObject_PodSpec{
						PodSpec: &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{
							Containers:     tc.containers,
							InitContainers: tc.initContainers,
						}},
					},
				},
			}
			err := applyResourceMutations(job, tc.mutations)
			if tc.expectErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)

			podSpec := job.MainObject.GetPodSpec().GetPodSpec()
			all := append(append([]v1.Container{}, podSpec.Containers...), podSpec.InitContainers...)
			for _, c := range all {
				want, ok := tc.expected[c.Name]
				if !ok {
					assert.NotContains(t, c.Resources.Requests, v1.ResourceMemory, "container %s gained memory", c.Name)
					continue
				}
				wantQuantity := resource.MustParse(want)
				wantValue := wantQuantity.Value()
				request := c.Resources.Requests[v1.ResourceMemory]
				limit := c.Resources.Limits[v1.ResourceMemory]
				assert.Equal(t, wantValue, request.Value(), "container %s requests", c.Name)
				assert.Equal(t, wantValue, limit.Value(), "container %s limits", c.Name)
			}
		})
	}
}

func TestApplyResourceMutations_PodLevelResources(t *testing.T) {
	memory := func(s string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceMemory: resource.MustParse(s)}
	}
	container := func(name, m string) v1.Container {
		q := resource.MustParse(m)
		return v1.Container{Name: name, Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{v1.ResourceMemory: q},
			Limits:   v1.ResourceList{v1.ResourceMemory: q.DeepCopy()},
		}}
	}
	sidecar := container("sidecar", "1Gi")
	always := v1.ContainerRestartPolicyAlways
	sidecar.RestartPolicy = &always

	tests := map[string]struct {
		mutations        *schedulerobjects.RetryResourceMutations
		podLevel         v1.ResourceList
		containers       []v1.Container
		initContainers   []v1.Container
		wantPodLevel     string
		wantContainerSum string
	}{
		"factor scales the block and the containers together": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryFactor: 2},
			podLevel:         memory("4Gi"),
			containers:       []v1.Container{container("a", "1Gi"), container("b", "2Gi")},
			wantPodLevel:     "8Gi",
			wantContainerSum: "6Gi",
		},
		"inexact factor keeps the block at or above the rounded container requests": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryFactor: 1.15},
			podLevel:         memory("25Gi"),
			containers:       []v1.Container{container("a", "5Gi"), container("b", "20Gi")},
			wantPodLevel:     "30870077440",
			wantContainerSum: "30870077440",
		},
		"static grows the block by the full amount, not a share": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryStatic: "300Mi"},
			podLevel:         memory("4Gi"),
			containers:       []v1.Container{container("a", "1Gi"), container("b", "2Gi")},
			wantPodLevel:     "4396Mi",
			wantContainerSum: "3297Mi",
		},
		"static shares support multi-gigabyte memory budgets": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryStatic: "4Gi"},
			podLevel:         memory("64Gi"),
			containers:       []v1.Container{container("a", "32Gi"), container("b", "16Gi")},
			wantPodLevel:     "68Gi",
			wantContainerSum: "51Gi",
		},
		"pod-level-only spec is bumped even though no container carries memory": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryFactor: 2},
			podLevel:         memory("4Gi"),
			containers:       []v1.Container{{Name: "main"}},
			wantPodLevel:     "8Gi",
			wantContainerSum: "0",
		},
		"pod-level-only spec receives the static bump": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryStatic: "300Mi"},
			podLevel:         memory("4Gi"),
			containers:       []v1.Container{{Name: "main"}},
			wantPodLevel:     "4396Mi",
			wantContainerSum: "0",
		},
		"factor and static bump combine at both levels": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryFactor: 2, MemoryStatic: "300Mi"},
			podLevel:         memory("4Gi"),
			containers:       []v1.Container{container("a", "1Gi"), container("b", "2Gi")},
			wantPodLevel:     "8492Mi",
			wantContainerSum: "6369Mi",
		},
		"static bump keeps a native sidecar within the pod budget": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryStatic: "300Mi"},
			podLevel:         memory("3Gi"),
			containers:       []v1.Container{container("main", "2Gi")},
			initContainers:   []v1.Container{*sidecar.DeepCopy()},
			wantPodLevel:     "3372Mi",
			wantContainerSum: "2248Mi",
		},
		"static bump keeps sequential init containers within the pod budget": {
			mutations:        &schedulerobjects.RetryResourceMutations{MemoryStatic: "300Mi"},
			podLevel:         memory("3Gi"),
			containers:       []v1.Container{container("main", "1Gi")},
			initContainers:   []v1.Container{*sidecar.DeepCopy(), container("init", "2Gi")},
			wantPodLevel:     "3372Mi",
			wantContainerSum: "1124Mi",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			job := &armadaevents.SubmitJob{
				MainObject: &armadaevents.KubernetesMainObject{
					Object: &armadaevents.KubernetesMainObject_PodSpec{
						PodSpec: &armadaevents.PodSpecWithAvoidList{PodSpec: &v1.PodSpec{
							Containers:     tc.containers,
							InitContainers: tc.initContainers,
							Resources: &v1.ResourceRequirements{
								Requests: tc.podLevel,
								Limits:   tc.podLevel.DeepCopy(),
							},
						}},
					},
				},
			}
			require.NoError(t, applyResourceMutations(job, tc.mutations))

			podSpec := job.MainObject.GetPodSpec().GetPodSpec()
			wantPodLevel := resource.MustParse(tc.wantPodLevel)
			gotRequest := podSpec.Resources.Requests[v1.ResourceMemory]
			gotLimit := podSpec.Resources.Limits[v1.ResourceMemory]
			assert.Equal(t, wantPodLevel.Value(), gotRequest.Value(), "pod-level request")
			assert.Equal(t, wantPodLevel.Value(), gotLimit.Value(), "pod-level limit")

			containerSum := resource.Quantity{}
			for _, c := range podSpec.Containers {
				q := c.Resources.Requests[v1.ResourceMemory]
				containerSum.Add(q)
			}
			wantSum := resource.MustParse(tc.wantContainerSum)
			assert.Equal(t, wantSum.Value(), containerSum.Value(), "container sum")
			aggregateRequests := resourcehelper.AggregateContainerRequests(&v1.Pod{Spec: *podSpec}, resourcehelper.PodResourcesOptions{})
			aggregateMemory := aggregateRequests[v1.ResourceMemory]
			assert.LessOrEqual(t, aggregateMemory.Value(), gotRequest.Value(),
				"pod-level request must cover the aggregate container requests")
		})
	}
}

func TestExecutorApi_Publish(t *testing.T) {
	tests := map[string]struct {
		sequences []*armadaevents.EventSequence
	}{
		"happy path": {
			sequences: []*armadaevents.EventSequence{
				{
					Queue:      "queue1",
					JobSetName: "jobset1",
					Events: []*armadaevents.EventSequence_Event{
						{
							Event: &armadaevents.EventSequence_Event_JobRunErrors{
								JobRunErrors: &armadaevents.JobRunErrors{},
							},
						},
					},
				},
				{
					Queue:      "queue2",
					JobSetName: "jobset2",
					Events: []*armadaevents.EventSequence_Event{
						{
							Event: &armadaevents.EventSequence_Event_JobRunSucceeded{
								JobRunSucceeded: &armadaevents.JobRunSucceeded{},
							},
						},
					},
				},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			ctrl := gomock.NewController(t)
			mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
			mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
			mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)

			// capture all sent messages
			var capturedEvents []*armadaevents.EventSequence
			mockPulsarPublisher.
				EXPECT().
				PublishMessages(gomock.Any(), gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ *armadacontext.Context, sequences ...*armadaevents.EventSequence) error {
					for _, es := range sequences {
						capturedEvents = append(capturedEvents, es)
					}
					return nil
				}).AnyTimes()
			mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), permission.Permission(permissions.ExecuteJobs)).Return(nil).Times(1)

			server, err := NewExecutorApi(
				mockPulsarPublisher,
				mockJobRepository,
				mockExecutorRepository,
				[]int32{1000, 2000},
				testResourceNames(),
				"kubernetes.io/hostname",
				nil,
				priorityClasses,
				mockAuthorizer,
			)

			require.NoError(t, err)

			empty, err := server.ReportEvents(ctx, &executorapi.EventList{Events: tc.sequences})
			require.NoError(t, err)
			assert.NotNil(t, empty)
			assert.Equal(t, tc.sequences, capturedEvents)
			cancel()
		})
	}
}

func TestExecutorApi_Publish_Unauthorised(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()
	ctrl := gomock.NewController(t)
	mockPulsarPublisher := mocks.NewMockPublisher[*armadaevents.EventSequence](ctrl)
	mockJobRepository := schedulermocks.NewMockJobRepository(ctrl)
	mockExecutorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
	mockAuthorizer := servermocks.NewMockActionAuthorizer(ctrl)

	sequences := []*armadaevents.EventSequence{
		{
			Queue:      "queue1",
			JobSetName: "jobset1",
			Events: []*armadaevents.EventSequence_Event{
				{
					Event: &armadaevents.EventSequence_Event_JobRunErrors{
						JobRunErrors: &armadaevents.JobRunErrors{},
					},
				},
			},
		},
	}
	mockAuthorizer.EXPECT().AuthorizeAction(gomock.Any(), permission.Permission(permissions.ExecuteJobs)).Return(&armadaerrors.ErrUnauthorized{Message: "authorised"}).Times(1)

	server, err := NewExecutorApi(
		mockPulsarPublisher,
		mockJobRepository,
		mockExecutorRepository,
		[]int32{1000, 2000},
		testResourceNames(),
		"kubernetes.io/hostname",
		nil,
		priorityClasses,
		mockAuthorizer,
	)

	require.NoError(t, err)

	empty, err := server.ReportEvents(ctx, &executorapi.EventList{Events: sequences})
	assert.Error(t, err)
	assert.Nil(t, empty)

	statusErr, ok := status.FromError(err)
	assert.True(t, ok)
	assert.Equal(t, codes.PermissionDenied, statusErr.Code())
}

func submitMsg(t *testing.T, objectMeta *armadaevents.ObjectMeta, podSpec *v1.PodSpec) (*armadaevents.SubmitJob, []byte) {
	submitMsg := &armadaevents.SubmitJob{
		JobId:      util.NewULID(),
		ObjectMeta: objectMeta,
		MainObject: &armadaevents.KubernetesMainObject{
			Object: &armadaevents.KubernetesMainObject_PodSpec{
				PodSpec: &armadaevents.PodSpecWithAvoidList{
					PodSpec: podSpec,
				},
			},
		},
	}
	bytes, err := proto.Marshal(submitMsg)
	require.NoError(t, err)
	compressor, err := compress.NewZlibCompressor(1024)
	require.NoError(t, err)
	compressed, err := compressor.Compress(bytes)
	require.NoError(t, err)
	return submitMsg, compressed
}

func groups(t *testing.T) ([]string, []byte) {
	groups := []string{"group1", "group2"}
	compressor, err := compress.NewZlibCompressor(1024)
	require.NoError(t, err)
	compressed, err := compress.CompressStringArray(groups, compressor)
	require.NoError(t, err)
	return groups, compressed
}

func testResourceNames() []string {
	return slices.Map(testfixtures.GetTestSupportedResourceTypes(), func(rt schedulerconfig.ResourceType) string { return rt.Name })
}

// waitForStoppedRunPublish waits until the background publish of the executor ends. The request marks the publish
// before it returns, and the publish clears the mark after its commit, so the wait never ends early.
func waitForStoppedRunPublish(t *testing.T, server *ExecutorApi, executor string) {
	t.Helper()
	require.Eventually(t, func() bool {
		server.stoppedRuns.mu.Lock()
		defer server.stoppedRuns.mu.Unlock()
		return !server.stoppedRuns.publishing[executor]
	}, 5*time.Second, time.Millisecond)
}
