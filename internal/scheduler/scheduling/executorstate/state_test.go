package executorstate

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8sResource "k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/pointer"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

var (
	testConfig = ExecutorHealthConfig{
		ExecutorTimeout:                  time.Minute,
		MaxUnacknowledgedJobsPerExecutor: 0,
	}
	testPools = []string{"pool-a", "pool-b", "pool-c"}
)

func TestExecutorState(t *testing.T) {
	unacknowledgedJob := leasedJobOn("a", "pool-a")
	acknowledgedJob := leasedJobOn("a", "pool-a")
	stoppingJob := leasedJobOn("a", "pool-a")
	stoppingJob = stoppingJob.WithUpdatedRun(stoppingJob.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION}))

	tests := map[string]struct {
		executors        []*schedulerobjects.Executor
		executorSettings []*schedulerobjects.ExecutorSettings
		leasedJobs       []*jobdb.Job
		// By executor id, with nil for a healthy executor.
		expectedReasons map[string][]ExecutorUnhealthyReason
		// Node ids by pool, in the order they are returned. Pools not listed have no healthy nodes.
		expectedNodesByPool map[string][]string
		// Node ids by pool from GetNodeIdsForPool, which includes unhealthy executors. Pools not listed have no nodes.
		expectedNodeIdsByPool map[string][]string
	}{
		"no executors": {
			expectedReasons: map[string][]ExecutorUnhealthyReason{},
		},
		"healthy executor with nodes in several pools": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a", "pool-a", "pool-b")},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0", "a-node-1"}, "pool-b": {"a-node-2"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0", "a-node-1"}, "pool-b": {"a-node-2"}},
		},
		"a node that names another executor is left out": {
			executors:             []*schedulerobjects.Executor{withNodeOnExecutor(1, "other", makeExecutor("a", "pool-a", "pool-a"))},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"stale": {
			executors:             []*schedulerobjects.Executor{stale(makeExecutor("a", "pool-a"))},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": {ExecutorStale}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"cordoned": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			executorSettings:      []*schedulerobjects.ExecutorSettings{cordoned("a")},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": {ExecutorCordoned}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"settings that do not cordon": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			executorSettings:      []*schedulerobjects.ExecutorSettings{{ExecutorId: "a", Cordoned: false}},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"lagging": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			leasedJobs:            []*jobdb.Job{unacknowledgedJob},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": {ExecutorLagging}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"lagging - jobs from multiple pools": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			leasedJobs:            []*jobdb.Job{leasedJobOn("a", "pool-b")},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": {ExecutorLagging}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"an acknowledged run does not make the executor lag": {
			executors:             []*schedulerobjects.Executor{withAcknowledgedRun(acknowledgedJob, makeExecutor("a", "pool-a"))},
			leasedJobs:            []*jobdb.Job{acknowledgedJob},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"a run with a stop request does not make the executor lag": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			leasedJobs:            []*jobdb.Job{stoppingJob},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"a run on another executor does not make the executor lag": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a")},
			leasedJobs:            []*jobdb.Job{leasedJobOn("other", "pool-a")},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"every problem is reported": {
			executors:             []*schedulerobjects.Executor{stale(makeExecutor("a", "pool-a"))},
			executorSettings:      []*schedulerobjects.ExecutorSettings{cordoned("a")},
			leasedJobs:            []*jobdb.Job{unacknowledgedJob},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": {ExecutorStale, ExecutorLagging, ExecutorCordoned}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0"}},
		},
		"only the nodes of healthy executors are returned": {
			executors:             []*schedulerobjects.Executor{makeExecutor("a", "pool-a", "pool-b"), stale(makeExecutor("b", "pool-a", "pool-b"))},
			expectedReasons:       map[string][]ExecutorUnhealthyReason{"a": nil, "b": {ExecutorStale}},
			expectedNodesByPool:   map[string][]string{"pool-a": {"a-node-0"}, "pool-b": {"a-node-1"}},
			expectedNodeIdsByPool: map[string][]string{"pool-a": {"a-node-0", "b-node-0"}, "pool-b": {"a-node-1", "b-node-1"}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			state := newTestExecutorState(tc.executors, tc.executorSettings, tc.leasedJobs)

			reasons := make(map[string][]ExecutorUnhealthyReason, len(state.executors))
			for _, executor := range state.executors {
				reasons[executor.health.ExecutorId] = reasonsOf(executor.health)
			}
			assert.Equal(t, tc.expectedReasons, reasons)

			expectedIds := make(map[string]bool, len(tc.expectedReasons))
			for id := range tc.expectedReasons {
				expectedIds[id] = true
			}
			assert.Equal(t, expectedIds, state.ExecutorIds())

			for _, pool := range testPools {
				nodes := nodeIds(state.GetHealthyNodesForPool(pool, testfixtures.TestNodeFactory))
				assert.Equal(t, tc.expectedNodesByPool[pool], nodes, "pool %s", pool)
				assert.Equal(t, tc.expectedNodeIdsByPool[pool], state.GetNodeIdsForPool(pool), "pool %s", pool)
			}
		})
	}
}

// Each pool converts with its own factory, so its nodes get the priority buckets of its jobs.
func TestExecutorState_ConvertsWithTheGivenFactory(t *testing.T) {
	state := newTestExecutorState([]*schedulerobjects.Executor{makeExecutor("a", "pool-a")}, nil, nil)
	factory := internaltypes.NewNodeFactory(nil, nil, map[string]types.PriorityClass{"a": {Priority: 1}, "b": {Priority: 5}}, testfixtures.TestResourceListFactory)

	nodes := state.GetHealthyNodesForPool("pool-a", factory)

	require.Len(t, nodes, 1)
	assert.Contains(t, nodes[0].KnownPriorities(), int32(1))
	assert.Contains(t, nodes[0].KnownPriorities(), int32(5))
	assert.NotContains(t, nodes[0].KnownPriorities(), testfixtures.TestPriorities[len(testfixtures.TestPriorities)-1])
}

// Ensure callers cannot modify internal node data
func TestExecutorState_ReturnsNewNodes(t *testing.T) {
	state := newTestExecutorState([]*schedulerobjects.Executor{makeExecutor("a", "pool-a")}, nil, nil)

	first := state.GetHealthyNodesForPool("pool-a", testfixtures.TestNodeFactory)
	require.Len(t, first, 1)
	require.NoError(t, first[0].AddJob(leasedJobOn("a", "pool-a"), testfixtures.TestPriorities[0]))
	first[0].Keys = [][]byte{{1}}

	second := state.GetHealthyNodesForPool("pool-a", testfixtures.TestNodeFactory)
	require.Len(t, second, 1)
	assert.NotSame(t, first[0], second[0])
	assert.False(t, second[0].HasAllocatedJobs())
	assert.Nil(t, second[0].Keys)
	assert.Equal(t, second[0].GetAllocatableResources(), second[0].AllocatableAtPriority(testfixtures.TestPriorities[0]))
}

func newTestExecutorState(
	executors []*schedulerobjects.Executor,
	executorSettings []*schedulerobjects.ExecutorSettings,
	leasedJobs []*jobdb.Job,
) *ExecutorState {
	return NewExecutorState(armadacontext.Background(), executors, executorSettings, leasedJobs, testfixtures.BaseTime, testConfig)
}

// makeExecutor returns a healthy executor with one node in each of nodePools, with ids
// "<executorId>-node-<i>".
func makeExecutor(executorId string, nodePools ...string) *schedulerobjects.Executor {
	nodes := make([]*schedulerobjects.Node, 0, len(nodePools))
	for i, nodePool := range nodePools {
		node := testfixtures.TestSchedulerObjectsNode(
			testfixtures.TestPriorities,
			map[string]*k8sResource.Quantity{
				"cpu":    pointer.MustParseResource("32"),
				"memory": pointer.MustParseResource("256Gi"),
			},
		)
		node.Id = fmt.Sprintf("%s-node-%d", executorId, i)
		node.Name = node.Id
		node.Executor = executorId
		node.Pool = nodePool
		node.Labels[testfixtures.PoolNameLabel] = nodePool
		nodes = append(nodes, node)
	}
	return &schedulerobjects.Executor{
		Id:             executorId,
		Pool:           testfixtures.TestPool,
		Nodes:          nodes,
		LastUpdateTime: testfixtures.BasetimeProto,
	}
}

func stale(executor *schedulerobjects.Executor) *schedulerobjects.Executor {
	executor.LastUpdateTime = protoutil.ToTimestamp(testfixtures.BaseTime.Add(-testConfig.ExecutorTimeout))
	return executor
}

func withAcknowledgedRun(job *jobdb.Job, executor *schedulerobjects.Executor) *schedulerobjects.Executor {
	executor.Nodes[0].StateByJobRunId = map[string]schedulerobjects.JobRunState{job.LatestRun().Id(): schedulerobjects.JobRunState_RUNNING}
	return executor
}

func withNodeOnExecutor(node int, executorId string, executor *schedulerobjects.Executor) *schedulerobjects.Executor {
	executor.Nodes[node].Executor = executorId
	return executor
}

func cordoned(executorId string) *schedulerobjects.ExecutorSettings {
	return &schedulerobjects.ExecutorSettings{ExecutorId: executorId, Cordoned: true, CordonReason: "maintenance"}
}

func leasedJobOn(executorId string, pool string) *jobdb.Job {
	return testfixtures.Test1Cpu4GiJob("q1", testfixtures.PriorityClass0).
		WithQueued(false).WithNewRun(executorId, "node", "node", pool, 0)
}

func reasonsOf(health ExecutorHealth) []ExecutorUnhealthyReason {
	var reasons []ExecutorUnhealthyReason
	for _, problem := range health.Problems {
		reasons = append(reasons, problem.Reason)
	}
	return reasons
}

func nodeIds(nodes []*internaltypes.Node) []string {
	var ids []string
	for _, node := range nodes {
		ids = append(ids, node.GetId())
	}
	return ids
}
