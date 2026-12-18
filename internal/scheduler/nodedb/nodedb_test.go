package nodedb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	"github.com/armadaproject/armada/internal/common/pointer"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/internal/common/stringinterner"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/common/util"
	schedulerconfig "github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

func TestNodeDbSchema(t *testing.T) {
	schema, _, _, _, _ := nodeDbSchema(testfixtures.TestPriorities, testfixtures.TestResourceNames)
	assert.NoError(t, schema.Validate())
}

func TestNodeDbIncludesCrossPoolPriority(t *testing.T) {
	nodeDb, err := newNodeDbWithNodes(nil)
	require.NoError(t, err)
	require.Contains(t, nodeDb.nodeDbPriorities, internaltypes.CrossPoolPriority)
	require.Contains(t, nodeDb.nodeDbPriorities, internaltypes.EvictedPriority)
	// Priorities must be ascending: EvictedPriority (-2) then CrossPoolPriority (-1) then reals.
	require.Equal(t, internaltypes.EvictedPriority, nodeDb.nodeDbPriorities[0])
	require.Equal(t, internaltypes.CrossPoolPriority, nodeDb.nodeDbPriorities[1])
	// Schema index maps must have entries for the new bucket.
	_, ok := nodeDb.indexNameByPriority[internaltypes.CrossPoolPriority]
	require.True(t, ok)
	_, ok = nodeDb.keyIndexByPriority[internaltypes.CrossPoolPriority]
	require.True(t, ok)
}

func TestUrgencyIndexMembership(t *testing.T) {
	tests := map[string]struct {
		urgencyBeforeFairsharePreemption bool
		// jobPriorityClass is the priority class of the jobs bound to the node; empty leaves it idle.
		jobPriorityClass string
		// expectUrgencyPreemptible is the node's own view of whether it holds anything preemptible,
		// which does not depend on the ordering flag.
		expectUrgencyPreemptible bool
		expectIndexed            bool
	}{
		"idle node holds nothing to urgency-preempt": {
			urgencyBeforeFairsharePreemption: true,
			expectUrgencyPreemptible:         false,
			expectIndexed:                    false,
		},
		"jobs at the highest priority cannot be urgency-preempted by anything": {
			// Every bucket is debited equally, so no incoming job could outrank these.
			urgencyBeforeFairsharePreemption: true,
			jobPriorityClass:                 testfixtures.PriorityClass6Preemptible,
			expectUrgencyPreemptible:         false,
			expectIndexed:                    false,
		},
		"jobs below the highest priority are urgency-preemptible, so the node is indexed": {
			urgencyBeforeFairsharePreemption: true,
			jobPriorityClass:                 testfixtures.PriorityClass0,
			expectUrgencyPreemptible:         true,
			expectIndexed:                    true,
		},
		"ordering disabled leaves the index empty even for a node holding preemptible jobs": {
			// The node still reports preemptible resources; only the indexing is skipped.
			urgencyBeforeFairsharePreemption: false,
			jobPriorityClass:                 testfixtures.PriorityClass0,
			expectUrgencyPreemptible:         true,
			expectIndexed:                    false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var opts []func(*NodeDb)
			if tc.urgencyBeforeFairsharePreemption {
				opts = append(opts, withUrgencyBeforeFairsharePreemption)
			}
			nodeDb, err := newNodeDbWithNodes(nil, opts...)
			require.NoError(t, err)

			var jobs []*jobdb.Job
			if tc.jobPriorityClass != "" {
				jobs = testfixtures.N1Cpu4GiJobs("A", tc.jobPriorityClass, 4)
			}
			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			txn := nodeDb.Txn(true)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, jobs, node))
			txn.Commit()

			stored, err := nodeDb.GetNode(node.GetId())
			require.NoError(t, err)
			require.Equal(t, tc.expectUrgencyPreemptible, stored.HasUrgencyPreemptibleResources())

			readTxn := nodeDb.Txn(false)
			defer readTxn.Abort()

			// The eviction-aware indexes are always populated, so a missing node below really does
			// mean it was left out of the urgency index rather than out of the NodeDb entirely.
			for _, priority := range nodeDb.realPriorities {
				it, err := readTxn.Get("nodes", nodeDb.indexNameByPriority[priority])
				require.NoError(t, err)
				require.NotNil(t, it.Next(), "eviction-aware index for priority %d should hold the node", priority)

				urgencyIt, err := readTxn.Get("nodes", nodeDb.urgencyIndexNameByPriority[priority])
				require.NoError(t, err)
				if tc.expectIndexed {
					require.NotNil(t, urgencyIt.Next(), "urgency index for priority %d should hold the node", priority)
				} else {
					require.Nil(t, urgencyIt.Next(), "urgency index for priority %d should be empty", priority)
				}
			}
		})
	}
}

// Test the accounting of total resources across all nodes.
func TestTotalResources(t *testing.T) {
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{})
	require.NoError(t, err)

	assert.False(t, nodeDb.TotalKubernetesResources().IsEmpty())
	assert.True(t, nodeDb.TotalKubernetesResources().AllZero())

	expected := testfixtures.TestNodeFactory.ResourceListFactory().MakeAllZero()
	// Upserting nodes for the first time should increase the resource count.
	nodes := testfixtures.N32CpuNodes(2, testfixtures.TestPriorities)
	for _, node := range nodes {
		expected = expected.Add(node.GetTotalResources())
	}
	txn := nodeDb.Txn(true)
	for _, node := range nodes {
		err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node)
		require.NoError(t, err)
	}
	txn.Commit()

	assert.True(t, expected.Equal(nodeDb.TotalKubernetesResources()))

	// Upserting new nodes should increase the resource count.
	nodes = testfixtures.N8GpuNodes(3, testfixtures.TestPriorities)
	for _, node := range nodes {
		expected = expected.Add(node.GetTotalResources())
	}
	txn = nodeDb.Txn(true)
	for _, node := range nodes {
		err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node)
		require.NoError(t, err)
	}
	txn.Commit()

	assert.True(t, expected.Equal(nodeDb.TotalKubernetesResources()))
}

func TestSelectNodeForPod_NodeIdLabel_Success(t *testing.T) {
	nodes := testfixtures.N32CpuNodes(2, testfixtures.TestPriorities)
	nodeId := nodes[1].GetId()
	require.NotEmpty(t, nodeId)
	db, err := newNodeDbWithNodes(nodes)
	require.NoError(t, err)
	jobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1)
	jctxs := context.JobSchedulingContextsFromJobs(jobs)
	for _, jctx := range jctxs {
		txn := db.Txn(false)
		jctx.SetAssignedNode(testfixtures.TestSimpleNode(nodeId))
		node, _, err := db.SelectNodeForJobWithTxn(txn, jctx)
		txn.Abort()
		require.NoError(t, err)
		pctx := jctx.PodSchedulingContext
		if assert.NotNil(t, node) {
			assert.Equal(t, nodeId, node.GetId())
		}
		if assert.NotNil(t, pctx) {
			assert.Equal(t, nodeId, pctx.NodeId)
			assert.Empty(t, pctx.NumExcludedNodesByReason, "got %v", pctx.NumExcludedNodesByReason)
		}
	}
}

func TestSelectNodeForPod_NodeIdLabel_Failure(t *testing.T) {
	nodes := testfixtures.N32CpuNodes(1, testfixtures.TestPriorities)
	nodeId := nodes[0].GetId()
	require.NotEmpty(t, nodeId)
	db, err := newNodeDbWithNodes(nodes)
	require.NoError(t, err)
	jobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1)
	jctxs := context.JobSchedulingContextsFromJobs(jobs)
	for _, jctx := range jctxs {
		txn := db.Txn(false)
		jctx.SetAssignedNode(testfixtures.TestSimpleNode("non-existent node"))
		node, _, err := db.SelectNodeForJobWithTxn(txn, jctx)
		txn.Abort()
		if !assert.NoError(t, err) {
			continue
		}
		assert.Nil(t, node)

		pctx := jctx.PodSchedulingContext
		require.NotNil(t, pctx)
		assert.Equal(t, "", pctx.NodeId)
		assert.Equal(t, 1, len(pctx.NumExcludedNodesByReason))
	}
}

func TestGetNodes(t *testing.T) {
	node1 := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	node2 := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node1, node2})
	require.NoError(t, err)
	nodes, err := nodeDb.GetNodes()
	require.NoError(t, err)

	assert.Len(t, nodes, 2)
	assert.True(t, slices.Contains(nodes, node1))
	assert.True(t, slices.Contains(nodes, node2))
}

func TestGetNodesWithTxn(t *testing.T) {
	node1 := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	node2 := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node1, node2})
	require.NoError(t, err)
	txn := nodeDb.Txn(true)
	nodes, err := nodeDb.GetNodesWithTxn(txn)
	require.NoError(t, err)

	assert.Len(t, nodes, 2)
	assert.True(t, slices.Contains(nodes, node1))
	assert.True(t, slices.Contains(nodes, node2))
}

func TestNodeBindingEvictionUnbinding(t *testing.T) {
	node := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node})
	require.NoError(t, err)
	entry, err := nodeDb.GetNode(node.GetId())
	require.NoError(t, err)

	job := testfixtures.Test1GpuJob("A", testfixtures.PriorityClass0)
	request := job.KubernetesResourceRequirements()

	jobId := job.Id()

	boundNode, err := nodeDb.BindJobToNode(entry, job, job.PriorityClass().Priority)
	require.NoError(t, err)

	unboundNode, err := nodeDb.UnbindJobFromNode(job, boundNode)
	require.NoError(t, err)

	unboundMultipleNode, err := nodeDb.UnbindJobsFromNode([]*jobdb.Job{job}, boundNode)
	require.NoError(t, err)

	evictedNode, err := nodeDb.EvictJobsFromNode([]*jobdb.Job{job}, boundNode)
	require.NoError(t, err)

	evictedUnboundNode, err := nodeDb.UnbindJobFromNode(job, evictedNode)
	require.NoError(t, err)

	evictedBoundNode, err := nodeDb.BindJobToNode(evictedNode, job, job.PriorityClass().Priority)
	require.NoError(t, err)

	_, err = nodeDb.EvictJobsFromNode([]*jobdb.Job{job}, entry)
	require.Error(t, err)

	_, err = nodeDb.UnbindJobFromNode(job, entry)
	require.NoError(t, err)

	_, err = nodeDb.BindJobToNode(boundNode, job, job.PriorityClass().Priority)
	require.Error(t, err)

	_, err = nodeDb.EvictJobsFromNode([]*jobdb.Job{job}, evictedNode)
	require.Error(t, err)

	assertNodeAccountingEqual(t, entry, unboundNode)
	assertNodeAccountingEqual(t, entry, evictedUnboundNode)
	assertNodeAccountingEqual(t, unboundNode, evictedUnboundNode)
	assertNodeAccountingEqual(t, boundNode, evictedBoundNode)
	assertNodeAccountingEqual(t, unboundNode, unboundMultipleNode)

	assert.True(
		t,
		armadamaps.DeepEqual(
			map[string]internaltypes.ResourceList{jobId: request},
			boundNode.AllocatedByJob(),
		),
	)
	assert.True(
		t,
		armadamaps.DeepEqual(
			map[string]internaltypes.ResourceList{jobId: request},
			evictedNode.AllocatedByJob(),
		),
	)

	expectedAllocatable := boundNode.GetTotalResources()
	expectedAllocatable = expectedAllocatable.Subtract(request)
	priority := testfixtures.TestPriorityClasses[job.PriorityClassName()].Priority
	assert.True(t, expectedAllocatable.Equal(boundNode.AllocatableAtPriority(priority)))

	assert.Empty(t, unboundNode.AllocatedByJob())
	assert.Empty(t, unboundNode.EvictedJobRunIds())
}

// With PreemptCrossPoolJobsFirst, a job whose run pool differs from the NodeDb's pool (a cross-pool
// job) is tracked at CrossPoolPriority so any home job can urgency-preempt it first, regardless of
// the priority it was bound at. A home job (run pool == NodeDb pool) keeps its real priority, and
// without PreemptCrossPoolJobsFirst every job keeps its real priority.
func TestBindCrossPoolJobBucketing(t *testing.T) {
	// The job's run always lives in pool "cpu"; the NodeDb pool determines home/away.
	const jobRunPool = "cpu"
	tests := map[string]struct {
		nodeDbPool                string
		preemptCrossPoolJobsFirst bool
		expectedPriority          int32
	}{
		"cross-pool when nodeDb pool differs": {
			nodeDbPool:                "gpu",
			preemptCrossPoolJobsFirst: true,
			expectedPriority:          internaltypes.CrossPoolPriority,
		},
		"home when nodeDb pool matches run pool": {
			nodeDbPool:                jobRunPool,
			preemptCrossPoolJobsFirst: true,
			expectedPriority:          testfixtures.TestPriorityClasses[testfixtures.PriorityClass0].Priority,
		},
		"real priority when preempting cross-pool jobs first is disabled": {
			nodeDbPool:                "gpu",
			preemptCrossPoolJobsFirst: false,
			expectedPriority:          testfixtures.TestPriorityClasses[testfixtures.PriorityClass0].Priority,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node})
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(SchedulingOptions{CrossPoolScheduling: CrossPoolScheduling{Pool: tc.nodeDbPool, PreemptCrossPoolJobsFirst: tc.preemptCrossPoolJobsFirst}})

			entry, err := nodeDb.GetNode(node.GetId())
			require.NoError(t, err)

			job := testfixtures.Test1Cpu4GiJob("queue-a", testfixtures.PriorityClass0)
			job = job.WithQueued(false).WithNewRun("executor-01", node.GetId(), node.GetName(), jobRunPool, job.PriorityClass().Priority)

			_, err = nodeDb.BindJobToNode(entry, job, job.PriorityClass().Priority)
			require.NoError(t, err)

			priority, ok := nodeDb.GetScheduledAtPriority(job.Id())
			require.True(t, ok)
			require.Equal(t, tc.expectedPriority, priority)
		})
	}
}

// Covers the pods resource path, which TestNodeBindingEvictionUnbinding does not exercise.
// Bind, evict, and unbind flow resource requirements through KubernetesResourceRequirements,
// so a regression in pod-slot accounting would surface here even though the cpu/memory/GPU
// cases look green.
func TestNodeBindingEvictionUnbinding_ReleasesPodSlot(t *testing.T) {
	resourceTypes := []schedulerconfig.ResourceType{
		{Name: "cpu", Resolution: resource.MustParse("1m")},
		{Name: "memory", Resolution: resource.MustParse("1")},
		{Name: armadaresource.PodsResourceName, Resolution: resource.MustParse("1")},
	}
	rlFactory, err := internaltypes.NewResourceListFactory(resourceTypes, nil)
	require.NoError(t, err)

	jobDb := jobdb.NewJobDbWithSchedulingKeyGenerator(
		testfixtures.TestPriorityClasses,
		testfixtures.TestDefaultPriorityClass,
		testfixtures.SchedulingKeyGenerator,
		stringinterner.New(1024),
		rlFactory,
	)
	jobDb.SetRespectNodePodLimits(true)

	nodeDb, err := NewNodeDb(
		testfixtures.TestPriorityClasses,
		resourceTypes,
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestWellKnownNodeTypes,
		rlFactory,
	)
	require.NoError(t, err)

	nodeProto := testfixtures.TestSchedulerObjectsNode(testfixtures.TestPriorities, map[string]*resource.Quantity{
		"cpu":                           pointer.MustParseResource("10"),
		"memory":                        pointer.MustParseResource("64Gi"),
		armadaresource.PodsResourceName: pointer.MustParseResource("1"),
	})
	nodeFactory := internaltypes.NewNodeFactory(
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestPriorityClasses,
		rlFactory,
	)
	node := nodeFactory.FromSchedulerObjectsNode(nodeProto)

	txn := nodeDb.Txn(true)
	require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node))
	txn.Commit()

	job := newPodsJob(t, jobDb, "jobA")
	priority := job.PriorityClass().Priority
	entry, err := nodeDb.GetNode(node.GetId())
	require.NoError(t, err)

	boundNode, err := nodeDb.BindJobToNode(entry, job, priority)
	require.NoError(t, err)
	boundPods := boundNode.AllocatableAtPriority(priority).GetByNameZeroIfMissing(armadaresource.PodsResourceName)
	assert.Equal(t, int64(0), boundPods.Value(), "bind should consume the pod slot")

	evictedNode, err := nodeDb.EvictJobsFromNode([]*jobdb.Job{job}, boundNode)
	require.NoError(t, err)
	unboundNode, err := nodeDb.UnbindJobFromNode(job, evictedNode)
	require.NoError(t, err)
	releasedPods := unboundNode.AllocatableAtPriority(priority).GetByNameZeroIfMissing(armadaresource.PodsResourceName)
	assert.Equal(t, int64(1), releasedPods.Value(), "evict+unbind should free the pod slot")

	followUp := newPodsJob(t, jobDb, "jobB")
	rebindNode, err := nodeDb.BindJobToNode(unboundNode, followUp, followUp.PriorityClass().Priority)
	require.NoError(t, err, "second job should bind after the slot is freed")
	rebindPods := rebindNode.AllocatableAtPriority(priority).GetByNameZeroIfMissing(armadaresource.PodsResourceName)
	assert.Equal(t, int64(0), rebindPods.Value(), "second bind should also consume the pod slot")
}

func newPodsJob(t *testing.T, db *jobdb.JobDb, jobId string) *jobdb.Job {
	t.Helper()
	info := &internaltypes.JobSchedulingInfo{
		PriorityClass: testfixtures.PriorityClass0,
		PodRequirements: testfixtures.TestPodReqs(v1.ResourceList{
			"cpu":    resource.MustParse("1"),
			"memory": resource.MustParse("1Gi"),
		}),
	}
	job, err := db.NewJob(jobId, "jobSet", "queue", 1, info, false, 0, false, false, false, 0, false, []string{testfixtures.TestPool}, 0)
	require.NoError(t, err)
	return job
}

func assertNodeAccountingEqual(t *testing.T, node1, node2 *internaltypes.Node) {
	assert.True(
		t,
		armadamaps.DeepEqual(node1.AllocatableByPriority(), node2.AllocatableByPriority()),
		"expected %v, but got %v",
		node1.AllocatableByPriority(),
		node2.AllocatableByPriority(),
	)
	assert.True(
		t,
		armadamaps.DeepEqual(node1.AllocatedByJob(), node2.AllocatedByJob()),
		"expected %v, but got %v",
		node1.AllocatedByJob(),
		node2.AllocatedByJob(),
	)
	assert.True(
		t,
		maps.Equal(
			node1.EvictedJobRunIds(),
			node2.EvictedJobRunIds(),
		),
		"expected %v, but got %v",
		node1.EvictedJobRunIds(),
		node2.EvictedJobRunIds(),
	)
}

func TestEviction(t *testing.T) {
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{})
	require.NoError(t, err)

	txn := nodeDb.Txn(true)
	jobs := []*jobdb.Job{
		testfixtures.Test1Cpu4GiJob("queue-alice", testfixtures.PriorityClass0),
		testfixtures.Test1Cpu4GiJob("queue-alice", testfixtures.PriorityClass3),
	}

	node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
	require.NoError(t, err)
	err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, jobs, node)
	txn.Commit()
	require.NoError(t, err)

	node, err = nodeDb.GetNode(node.GetId())
	require.NoError(t, err)
	assert.Empty(t, node.EvictedJobRunIds())
	// PriorityClass3 is non-preemptible, so its 1cpu/4Gi is deducted at every
	// priority including 28000+, not just <= 3.
	assert.Equal(t, map[int32]internaltypes.ResourceList{
		internaltypes.EvictedPriority:   testfixtures.CpuMem("30", "248Gi"),
		internaltypes.CrossPoolPriority: testfixtures.CpuMem("30", "248Gi"),
		0:                               testfixtures.CpuMem("30", "248Gi"),
		1:                               testfixtures.CpuMem("31", "252Gi"),
		2:                               testfixtures.CpuMem("31", "252Gi"),
		3:                               testfixtures.CpuMem("31", "252Gi"),
		28000:                           testfixtures.CpuMem("31", "252Gi"),
		29000:                           testfixtures.CpuMem("31", "252Gi"),
		30000:                           testfixtures.CpuMem("31", "252Gi"),
	}, node.AllocatableByPriority())

	returnedNode, err := nodeDb.EvictJobsFromNode(jobs, node)
	assert.Nil(t, err)
	assert.Empty(t, node.EvictedJobRunIds())
	assert.Equal(t, len(jobs), len(returnedNode.EvictedJobRunIds()))

	// EvictJobsFromNode returns a copy; the original node is unchanged.
	assert.Equal(t, map[int32]internaltypes.ResourceList{
		internaltypes.EvictedPriority:   testfixtures.CpuMem("30", "248Gi"),
		internaltypes.CrossPoolPriority: testfixtures.CpuMem("30", "248Gi"),
		0:                               testfixtures.CpuMem("30", "248Gi"),
		1:                               testfixtures.CpuMem("31", "252Gi"),
		2:                               testfixtures.CpuMem("31", "252Gi"),
		3:                               testfixtures.CpuMem("31", "252Gi"),
		28000:                           testfixtures.CpuMem("31", "252Gi"),
		29000:                           testfixtures.CpuMem("31", "252Gi"),
		30000:                           testfixtures.CpuMem("31", "252Gi"),
	}, node.AllocatableByPriority())

	assert.Equal(t, map[int32]internaltypes.ResourceList{
		internaltypes.EvictedPriority:   testfixtures.CpuMem("30", "248Gi"),
		internaltypes.CrossPoolPriority: testfixtures.CpuMem("32", "256Gi"),
		0:                               testfixtures.CpuMem("32", "256Gi"),
		1:                               testfixtures.CpuMem("32", "256Gi"),
		2:                               testfixtures.CpuMem("32", "256Gi"),
		3:                               testfixtures.CpuMem("32", "256Gi"),
		28000:                           testfixtures.CpuMem("32", "256Gi"),
		29000:                           testfixtures.CpuMem("32", "256Gi"),
		30000:                           testfixtures.CpuMem("32", "256Gi"),
	}, returnedNode.AllocatableByPriority())
}

func TestScheduleIndividually(t *testing.T) {
	tests := map[string]struct {
		Nodes         []*internaltypes.Node
		Jobs          []*jobdb.Job
		ExpectSuccess []bool
	}{
		"all jobs fit": {
			Nodes:         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:          testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			ExpectSuccess: testfixtures.Repeat(true, 32),
		},
		"not all jobs fit": {
			Nodes:         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:          testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 33),
			ExpectSuccess: append(testfixtures.Repeat(true, 32), testfixtures.Repeat(false, 1)...),
		},
		"unavailable resource": {
			Nodes:         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:          testfixtures.N1GpuJobs("A", testfixtures.PriorityClass0, 1),
			ExpectSuccess: testfixtures.Repeat(false, 1),
		},
		"unsupported resource": {
			Nodes: testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: testfixtures.WithRequestsJobs(
				schedulerobjects.ResourceList{
					Resources: map[string]*resource.Quantity{
						"gibberish": pointer.MustParseResource("1"),
					},
				},
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			ExpectSuccess: testfixtures.Repeat(true, 1), // we ignore unknown resource types on jobs, should never happen in practice anyway as these should fail earlier.
		},
		"preemption": {
			Nodes: testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: append(
				append(
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 32)...,
				),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32)...,
			),
			ExpectSuccess: append(testfixtures.Repeat(true, 64), testfixtures.Repeat(false, 32)...),
		},
		"taints/tolerations": {
			Nodes: testfixtures.NTainted32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: append(
				append(
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
					testfixtures.N1GpuJobs("A", testfixtures.PriorityClass0, 1)...,
				),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)...,
			),
			ExpectSuccess: []bool{false, false, true},
		},
		"node selector": {
			Nodes: append(testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{
						"key": "value",
					},
				)...),
			Jobs: testfixtures.WithNodeSelectorJobs(
				map[string]string{
					"key": "value",
				},
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 33),
			),
			ExpectSuccess: append(testfixtures.Repeat(true, 32), testfixtures.Repeat(false, 1)...),
		},
		"node selector with mismatched value": {
			Nodes: testfixtures.TestNodeFactory.AddLabels(
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				map[string]string{
					"key": "value",
				},
			),
			Jobs: testfixtures.WithNodeSelectorJobs(
				map[string]string{
					"key": "this is the wrong value",
				},
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			ExpectSuccess: testfixtures.Repeat(false, 1),
		},
		"node selector with missing label": {
			Nodes: testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: testfixtures.WithNodeSelectorJobs(
				map[string]string{
					"this label does not exist": "value",
				},
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			ExpectSuccess: testfixtures.Repeat(false, 1),
		},
		"node affinity": {
			Nodes: append(
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{
						"key": "value",
					},
				)...,
			),
			Jobs: testfixtures.WithNodeAffinityJobs(
				[]v1.NodeSelectorTerm{
					{
						MatchExpressions: []v1.NodeSelectorRequirement{
							{
								Key:      "key",
								Operator: v1.NodeSelectorOpIn,
								Values:   []string{"value"},
							},
						},
					},
				},
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 33),
			),
			ExpectSuccess: append(testfixtures.Repeat(true, 32), testfixtures.Repeat(false, 1)...),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(tc.Nodes)
			require.NoError(t, err)

			jctxs := context.JobSchedulingContextsFromJobs(tc.Jobs)

			for i, jctx := range jctxs {
				nodeDbTxn := nodeDb.Txn(true)
				gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})
				ok, _, err := nodeDb.ScheduleManyWithTxn(nodeDbTxn, gctx)
				require.NoError(t, err)

				require.Equal(t, tc.ExpectSuccess[i], ok)

				pctx := jctx.PodSchedulingContext

				if !ok {
					nodeDbTxn.Abort()
					if pctx != nil {
						assert.Equal(t, "", pctx.NodeId)
					}
					continue
				}

				nodeDbTxn.Commit()

				require.NotNil(t, pctx)
				nodeId := pctx.NodeId
				require.NotEqual(t, "", nodeId)
				job := jctx.Job
				node, err := nodeDb.GetNode(nodeId)
				require.NoError(t, err)
				require.NotNil(t, node)
				expected := job.KubernetesResourceRequirements()
				actual, ok := node.AllocatedByJob()[job.Id()]
				require.True(t, ok)
				assert.True(t, actual.Equal(expected))
			}
		})
	}
}

func TestScheduleMany(t *testing.T) {
	gangSuccess := testfixtures.WithGangAnnotationsJobs(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32))
	gangFailure := testfixtures.WithGangAnnotationsJobs(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 33))

	tests := map[string]struct {
		// Nodes to schedule across.
		Nodes []*internaltypes.Node
		// Schedule one group of jobs at a time.
		// Each group is composed of a slice of pods.
		Jobs [][]*jobdb.Job
		// For each group, whether we expect scheduling to succeed.
		ExpectSuccess []bool
	}{
		// Attempts to schedule 32. All jobs get scheduled.
		"simple success": {
			Nodes:         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:          [][]*jobdb.Job{gangSuccess},
			ExpectSuccess: []bool{true},
		},
		// Attempts to schedule 33 jobs. The overall result fails.
		"simple failure with min cardinality": {
			Nodes:         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:          [][]*jobdb.Job{gangFailure},
			ExpectSuccess: []bool{false},
		},
		"correct rollback": {
			Nodes: testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs: [][]*jobdb.Job{
				gangSuccess,
				gangFailure,
				gangSuccess,
			},
			ExpectSuccess: []bool{true, false, true},
		},
		"varying job size": {
			Nodes: testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs: [][]*jobdb.Job{
				append(
					testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1),
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32)...,
				),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			},
			ExpectSuccess: []bool{true, false},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(tc.Nodes)
			require.NoError(t, err)
			for i, jobs := range tc.Jobs {
				nodeDbTxn := nodeDb.Txn(true)
				jctxs := context.JobSchedulingContextsFromJobs(jobs)
				gctx := context.NewGangSchedulingContext(jctxs)
				ok, _, err := nodeDb.ScheduleManyWithTxn(nodeDbTxn, gctx)
				require.NoError(t, err)
				require.Equal(t, tc.ExpectSuccess[i], ok)
				if ok {
					nodeDbTxn.Commit()
				} else {
					nodeDbTxn.Abort()
					// We make no assertions about pctx in this case; if some of
					// the jobs in the gang were scheduled successfully and
					// others were not, then pctx.NodeId will be inconsistent
					// until the gang is returned back to the gang scheduler.
					continue
				}
				for _, jctx := range jctxs {
					pctx := jctx.PodSchedulingContext
					require.NotNil(t, pctx)
					assert.NotEqual(t, "", pctx.NodeId)
				}
			}
		})
	}
}

func TestDisallowedJobResources(t *testing.T) {
	tests := map[string]struct {
		disallowedJobResources []string
		job                    *jobdb.Job
		node                   *internaltypes.Node
		jobEvicted             bool
		expectScheduled        bool
	}{
		"scheduled - only using allowed resources": {
			job:             testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0),
			node:            testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			expectScheduled: true,
		},
		"not scheduled - using disallowed resources": {
			job:                    testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0),
			node:                   testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			disallowedJobResources: []string{"cpu"},
			expectScheduled:        false,
		},
		"scheduled - reschedules even if using disallowed resources": {
			job:                    testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0),
			node:                   testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			disallowedJobResources: []string{"cpu"},
			jobEvicted:             true,
			expectScheduled:        true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{tc.node})
			require.NoError(t, err)

			jctx := context.JobSchedulingContextFromJob(tc.job)
			if tc.jobEvicted {
				jctx.IsEvicted = true
				jctx.SetAssignedNode(tc.node)
			}

			nodeDbTxn := nodeDb.Txn(true)
			nodeDb.ConfigureScheduling(SchedulingOptions{DisallowedJobResources: tc.disallowedJobResources})
			node, _, err := nodeDb.SelectNodeForJobWithTxn(nodeDbTxn, jctx)
			require.NoError(t, err)

			if tc.expectScheduled {
				assert.NotNil(t, node)
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
			} else {
				assert.Nil(t, node)
				assert.Equal(t, map[string]int{disallowedResourceRequested: 1}, jctx.PodSchedulingContext.NumExcludedNodesByReason)
			}
		})
	}
}

func TestHomeNodeScheduling(t *testing.T) {
	tests := map[string]struct {
		disableHomeScheduling bool
		defaultToleration     *v1.Toleration
		addNodeTaint          bool
		addJobToleration      bool
		jobPriorityClassName  string
		expectSuccess         bool
		expectScheduledAway   bool
	}{
		"should schedule home jobs": {
			expectSuccess: true,
		},
		"should schedule home jobs - when default toleration matches node taint": {
			addNodeTaint: true,
			defaultToleration: &v1.Toleration{
				Key:      "largeJobsOnly",
				Operator: v1.TolerationOpExists,
				Effect:   v1.TaintEffectNoSchedule,
			},
			expectSuccess: true,
		},
		"should schedule home jobs - when default toleration does not match node taint": {
			addNodeTaint: true,
			defaultToleration: &v1.Toleration{
				Key:      "non-matching",
				Operator: v1.TolerationOpExists,
				Effect:   v1.TaintEffectNoSchedule,
			},
			expectSuccess: false,
		},
		"should schedule home jobs - when job toleration matches node taint": {
			expectSuccess:    true,
			addNodeTaint:     true,
			addJobToleration: true,
		},
		"should not schedule home jobs - when job toleration does not match node taint": {
			expectSuccess: false,
			addNodeTaint:  true,
		},
		"should not schedule home job - when home scheduling disabled": {
			expectSuccess:         false,
			disableHomeScheduling: true,
		},
		"should schedule away job - when home scheduling disabled - away scheduling available": {
			expectSuccess:         true,
			expectScheduledAway:   true,
			disableHomeScheduling: true,
			jobPriorityClassName:  "armada-preemptible-away",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := NewNodeDb(
				testfixtures.TestPriorityClasses,
				testfixtures.TestResources,
				testfixtures.TestIndexedTaints,
				testfixtures.TestIndexedNodeLabels,
				[]schedulerconfig.WellKnownNodeType{
					{Name: "gpu", Taints: []v1.Taint{{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule}}},
					{Name: "large", Taints: []v1.Taint{{Key: "largeJobsOnly", Value: "true", Effect: v1.TaintEffectNoSchedule}}},
				},
				testfixtures.TestResourceListFactory,
			)
			require.NoError(t, err)
			if tc.disableHomeScheduling || tc.defaultToleration != nil {
				options := SchedulingOptions{}
				if tc.disableHomeScheduling {
					options.DisableHomeScheduling = true
				}
				if tc.defaultToleration != nil {
					options.DefaultTolerations = []v1.Toleration{*tc.defaultToleration}
				}
				nodeDb.ConfigureScheduling(options)
			}

			nodeDbTxn := nodeDb.Txn(true)
			node := testfixtures.Test32CpuNode([]int32{29000, 30000})
			if tc.addNodeTaint {
				node = testfixtures.TestNodeFactory.AddTaints(
					[]*internaltypes.Node{node},
					[]v1.Taint{{Key: "largeJobsOnly", Value: "true", Effect: v1.TaintEffectNoSchedule}},
				)[0]
			}

			priorityClassName := testfixtures.PriorityClass6Preemptible
			if tc.jobPriorityClassName != "" {
				priorityClassName = tc.jobPriorityClassName
			}

			job := testfixtures.Test16Cpu128GiJob(testfixtures.TestQueue, priorityClassName)
			if tc.addJobToleration {
				job = testfixtures.Test16Cpu128GiJobWithLargeJobToleration(testfixtures.TestQueue, priorityClassName)
			}

			jctx := context.JobSchedulingContextFromJob(job)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(nodeDbTxn, nil, node))

			require.Empty(t, jctx.AdditionalTolerations)
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			ok, _, err := nodeDb.ScheduleManyWithTxn(nodeDbTxn, gctx)
			require.NoError(t, err)
			if tc.expectSuccess {
				require.True(t, ok)
				assert.NotNil(t, jctx.PodSchedulingContext)
				assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
				if tc.defaultToleration != nil {
					assert.Equal(t, *tc.defaultToleration, jctx.AdditionalTolerations[0])
				}
				assert.Equal(t, context.ScheduledWithoutPreemption, jctx.PodSchedulingContext.SchedulingMethod)
				if tc.expectScheduledAway {
					assert.True(t, jctx.PodSchedulingContext.ScheduledAway)
					assert.Equal(t, int32(29000), jctx.PodSchedulingContext.ScheduledAtPriority)
				} else {
					assert.False(t, jctx.PodSchedulingContext.ScheduledAway)
					assert.Equal(t, int32(30000), jctx.PodSchedulingContext.ScheduledAtPriority)
				}
			} else {
				require.False(t, ok)
				assert.NotNil(t, jctx.PodSchedulingContext)
				assert.False(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Empty(t, jctx.PodSchedulingContext.NodeId)
				assert.Empty(t, jctx.AdditionalTolerations)
			}
		})
	}
}

func TestPreemptionScheduling(t *testing.T) {
	tests := map[string]struct {
		registerEvictedJobs        bool
		disableFairshareScheduling bool
		disableUrgencyScheduling   bool
		expectSuccess              bool
		expectedSchedulingMethod   context.SchedulingType
	}{
		"urgency-based preemption by default": {
			expectSuccess:            true,
			expectedSchedulingMethod: context.ScheduledWithUrgencyBasedPreemption,
		},
		"no urgency-based preemption when disabled": {
			disableUrgencyScheduling: true,
			expectSuccess:            false,
		},
		"fair-share preemption by default": {
			registerEvictedJobs:      true,
			expectSuccess:            true,
			expectedSchedulingMethod: context.ScheduledWithFairSharePreemption,
		},
		"falls through to urgency-based preemption when fair-share disabled": {
			registerEvictedJobs:        true,
			disableFairshareScheduling: true,
			expectSuccess:              true,
			expectedSchedulingMethod:   context.ScheduledWithUrgencyBasedPreemption,
		},
		"fair-share preemption when urgency disabled": {
			registerEvictedJobs:      true,
			disableUrgencyScheduling: true,
			expectSuccess:            true,
			expectedSchedulingMethod: context.ScheduledWithFairSharePreemption,
		},
		"no preemption when both strategies disabled": {
			registerEvictedJobs:        true,
			disableFairshareScheduling: true,
			disableUrgencyScheduling:   true,
			expectSuccess:              false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(SchedulingOptions{
				DisableFairshareScheduling: tc.disableFairshareScheduling,
				DisableUrgencyScheduling:   tc.disableUrgencyScheduling,
			})

			// Fully allocate the node with low-priority jobs.
			txn := nodeDb.Txn(true)
			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			boundJobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, boundJobs, node))
			txn.Commit()

			if tc.registerEvictedJobs {
				node, err = nodeDb.GetNode(node.GetId())
				require.NoError(t, err)
				evictedNode, err := nodeDb.EvictJobsFromNode(boundJobs, node)
				require.NoError(t, err)

				txn = nodeDb.Txn(true)
				require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
				for i, job := range boundJobs {
					evictedJctx := context.JobSchedulingContextFromJob(job)
					evictedJctx.SetAssignedNode(evictedNode)
					require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
				}
				txn.Commit()
			}

			incoming := testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass1, 1)[0]
			jctx := context.JobSchedulingContextFromJob(incoming)
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			txn = nodeDb.Txn(true)
			ok, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			require.NoError(t, err)

			require.Equal(t, tc.expectSuccess, ok)
			require.NotNil(t, jctx.PodSchedulingContext)
			if tc.expectSuccess {
				assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
				assert.Equal(t, tc.expectedSchedulingMethod, jctx.PodSchedulingContext.SchedulingMethod)
			} else {
				assert.False(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Empty(t, jctx.PodSchedulingContext.NodeId)
			}
		})
	}
}

func TestFairshareAndUrgencyPreemption(t *testing.T) {
	tests := map[string]struct {
		urgencyBeforeFairsharePreemption bool
		disableUrgencyScheduling         bool
		urgencyPreemptibleJobs           int
		fairsharePreemptibleJobs         int
		incomingJob                      func(queue string, priorityClassName string, n int) []*jobdb.Job
		expectedSchedulingMethod         context.SchedulingType
		expectedFairsharePreemptedJobs   int
		// expectNotScheduled cases leave expectedSchedulingMethod unset.
		expectNotScheduled bool
	}{
		"only urgency-preemptible jobs / fairshare first": {
			urgencyPreemptibleJobs:         32,
			incomingJob:                    testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:       context.ScheduledWithUrgencyBasedPreemption,
			expectedFairsharePreemptedJobs: 0,
		},
		"only urgency-preemptible jobs / urgency first": {
			urgencyBeforeFairsharePreemption: true,
			urgencyPreemptibleJobs:           32,
			incomingJob:                      testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:         context.ScheduledWithUrgencyBasedPreemption,
			expectedFairsharePreemptedJobs:   0,
		},
		"only fair-share-preemptible jobs / fairshare first": {
			fairsharePreemptibleJobs:       32,
			incomingJob:                    testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:       context.ScheduledWithFairSharePreemption,
			expectedFairsharePreemptedJobs: 1,
		},
		"only fair-share-preemptible jobs / urgency first": {
			// The evicted jobs share the incoming job's priority, so urgency cannot preempt them
			// and has to fall through to fair-share even though it is tried first.
			urgencyBeforeFairsharePreemption: true,
			fairsharePreemptibleJobs:         32,
			incomingJob:                      testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:         context.ScheduledWithFairSharePreemption,
			expectedFairsharePreemptedJobs:   1,
		},
		"both strategies viable / fairshare first": {
			urgencyPreemptibleJobs:         16,
			fairsharePreemptibleJobs:       16,
			incomingJob:                    testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:       context.ScheduledWithFairSharePreemption,
			expectedFairsharePreemptedJobs: 1,
		},
		"both strategies viable / urgency first": {
			urgencyBeforeFairsharePreemption: true,
			urgencyPreemptibleJobs:           16,
			fairsharePreemptibleJobs:         16,
			incomingJob:                      testfixtures.N1Cpu4GiJobs,
			expectedSchedulingMethod:         context.ScheduledWithUrgencyBasedPreemption,
			expectedFairsharePreemptedJobs:   0,
		},
		// 32 CPU is only available as 16 CPU of urgency-preemptible PriorityClass0 jobs plus the
		// 16 CPU held by the evicted jobs, so neither strategy can place it on its own.
		"needs both strategies / fairshare first": {
			// Fair-share starts from the EvictedPriority view and only gains the evicted jobs'
			// 16 CPU, so it cannot fit the job. Urgency then reads the eviction-aware view, where
			// eviction has already given those 16 CPU back, so it accepts the node and reports no
			// preempted jobs, i.e. without committing to keeping the evicted jobs off it.
			urgencyPreemptibleJobs:         16,
			fairsharePreemptibleJobs:       16,
			incomingJob:                    testfixtures.N32Cpu256GiJobs,
			expectedSchedulingMethod:       context.ScheduledWithUrgencyBasedPreemption,
			expectedFairsharePreemptedJobs: 0,
		},
		"urgency disabled: fair-share must not borrow urgency headroom": {
			// Fitting this job needs both the 16 CPU held by evicted jobs and the 16 CPU held by
			// non-evicted PriorityClass0 jobs. Freeing the latter means urgency-preempting them,
			// which is disabled here, so the job must not be scheduled. Seeding fair-share from the
			// no-eviction view would hand it that headroom anyway and schedule the job.
			urgencyBeforeFairsharePreemption: true,
			disableUrgencyScheduling:         true,
			urgencyPreemptibleJobs:           16,
			fairsharePreemptibleJobs:         16,
			incomingJob:                      testfixtures.N32Cpu256GiJobs,
			expectNotScheduled:               true,
		},
		"needs both strategies / urgency first": {
			// Urgency reads the no-eviction view, which still counts the evicted jobs, so it
			// correctly declines. Fair-share then starts from that same view at the incoming job's
			// priority and adds the evicted jobs on top, so the job fits and all 16 are reported.
			urgencyBeforeFairsharePreemption: true,
			urgencyPreemptibleJobs:           16,
			fairsharePreemptibleJobs:         16,
			incomingJob:                      testfixtures.N32Cpu256GiJobs,
			expectedSchedulingMethod:         context.ScheduledWithFairShareAndUrgencyPreemption,
			expectedFairsharePreemptedJobs:   16,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var opts []func(*NodeDb)
			if tc.urgencyBeforeFairsharePreemption {
				opts = append(opts, withUrgencyBeforeFairsharePreemption)
			}
			nodeDb, err := newNodeDbWithNodes(nil, opts...)
			require.NoError(t, err)
			if tc.disableUrgencyScheduling {
				nodeDb.ConfigureScheduling(SchedulingOptions{
					UrgencyBeforeFairsharePreemption: tc.urgencyBeforeFairsharePreemption,
					DisableUrgencyScheduling:         true,
				})
			}

			urgencyPreemptible := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, tc.urgencyPreemptibleJobs)
			fairsharePreemptible := testfixtures.N1Cpu4GiJobs("C", testfixtures.PriorityClass1, tc.fairsharePreemptibleJobs)

			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			txn := nodeDb.Txn(true)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(
				txn, append(slices.Clone(urgencyPreemptible), fairsharePreemptible...), node))
			txn.Commit()

			// Evict the fair-share-preemptible jobs so fair-share preemption has candidates.
			if len(fairsharePreemptible) > 0 {
				stored, err := nodeDb.GetNode(node.GetId())
				require.NoError(t, err)
				evictedNode, err := nodeDb.EvictJobsFromNode(fairsharePreemptible, stored)
				require.NoError(t, err)

				txn = nodeDb.Txn(true)
				require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
				for i, job := range fairsharePreemptible {
					evictedJctx := context.JobSchedulingContextFromJob(job)
					evictedJctx.SetAssignedNode(evictedNode)
					require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
				}
				txn.Commit()
			}

			incoming := tc.incomingJob("B", testfixtures.PriorityClass1, 1)[0]
			jctx := context.JobSchedulingContextFromJob(incoming)
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			txn = nodeDb.Txn(true)
			defer txn.Abort()
			ok, preemptedJobs, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			require.NoError(t, err)

			if tc.expectNotScheduled {
				require.False(t, ok, "job should not be scheduled")
				return
			}
			require.True(t, ok, "job should be scheduled")
			require.NotNil(t, jctx.PodSchedulingContext)
			assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
			assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
			assert.Equal(t, tc.expectedSchedulingMethod, jctx.PodSchedulingContext.SchedulingMethod)
			assert.Len(t, preemptedJobs, tc.expectedFairsharePreemptedJobs)
		})
	}
}

func TestFairSharePreemption_RespectsPriorityOrder(t *testing.T) {
	tests := map[string]struct {
		evictedJobPriorityClass string
		newJobPriorityClass     string
		expectScheduled         bool
	}{
		"cannot fair-share preempt higher-priority jobs": {
			evictedJobPriorityClass: testfixtures.PriorityClass2,
			newJobPriorityClass:     testfixtures.PriorityClass1,
			expectScheduled:         false,
		},
		"can fair-share preempt equal-priority jobs": {
			evictedJobPriorityClass: testfixtures.PriorityClass1,
			newJobPriorityClass:     testfixtures.PriorityClass1,
			expectScheduled:         true,
		},
		"can fair-share preempt lower-priority jobs": {
			evictedJobPriorityClass: testfixtures.PriorityClass0,
			newJobPriorityClass:     testfixtures.PriorityClass1,
			expectScheduled:         true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)
			// Disable urgency-based preemption so that fair-share preemption is the only preemption method available
			nodeDb.ConfigureScheduling(SchedulingOptions{
				DisableUrgencyScheduling: true,
			})

			// Fully allocate the node
			txn := nodeDb.Txn(true)
			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			evictedJob := testfixtures.N1Cpu4GiJobs("A", tc.evictedJobPriorityClass, 32)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, evictedJob, node))
			txn.Commit()

			// Evict the existing job
			node, err = nodeDb.GetNode(node.GetId())
			require.NoError(t, err)
			evictedNode, err := nodeDb.EvictJobsFromNode(evictedJob, node)
			require.NoError(t, err)

			txn = nodeDb.Txn(true)
			require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
			for i, job := range evictedJob {
				evictedJctx := context.JobSchedulingContextFromJob(job)
				evictedJctx.SetAssignedNode(evictedNode)
				require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
			}
			txn.Commit()

			// Try to schedule a single incoming job that only fits if incumbents are preempted.
			incoming := testfixtures.Test1Cpu4GiJob("B", tc.newJobPriorityClass)
			jctx := context.JobSchedulingContextFromJob(incoming)
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			txn = nodeDb.Txn(true)
			defer txn.Abort()
			ok, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			require.NoError(t, err)

			require.Equal(t, tc.expectScheduled, ok)
			require.NotNil(t, jctx.PodSchedulingContext)
			if tc.expectScheduled {
				assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
				assert.Equal(t, context.ScheduledWithFairSharePreemption, jctx.PodSchedulingContext.SchedulingMethod)
			} else {
				assert.False(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Empty(t, jctx.PodSchedulingContext.NodeId)
			}
		})
	}
}

func TestPreemptedJobIsNotRescheduled(t *testing.T) {
	tests := map[string]struct {
		alreadyPreempted bool
		expectScheduled  bool
	}{
		"job not preempted schedules onto empty node": {
			alreadyPreempted: false,
			expectScheduled:  true,
		},
		"preempted job is not rescheduled despite empty node": {
			alreadyPreempted: true,
			expectScheduled:  false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
			nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node})
			require.NoError(t, err)

			job := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1)[0]
			jctx := context.JobSchedulingContextFromJob(job)
			if tc.alreadyPreempted {
				jctx.PreemptionDetails = &context.PreemptionDetails{PreemptingJob: testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass1, 1)[0]}
			}
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			txn := nodeDb.Txn(true)
			defer txn.Abort()
			ok, preemptedJobs, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			assert.NoError(t, err)
			assert.Empty(t, preemptedJobs)

			if tc.expectScheduled {
				assert.True(t, ok)
				assert.NotNil(t, jctx.PodSchedulingContext)
				assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
			} else {
				assert.False(t, ok)
				assert.Nil(t, jctx.PodSchedulingContext)
			}
		})
	}
}

func TestUrgencyFitCheckUsesUrgencyView(t *testing.T) {
	nodeDb, err := newNodeDbWithNodes(nil, withUrgencyBeforeFairsharePreemption)
	require.NoError(t, err)

	txn := nodeDb.Txn(true)
	node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
	boundJobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32)
	require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, boundJobs, node))
	txn.Commit()

	node, err = nodeDb.GetNode(node.GetId())
	require.NoError(t, err)

	evictedNode, err := nodeDb.EvictJobsFromNode(boundJobs, node)
	require.NoError(t, err)

	txn = nodeDb.Txn(true)
	require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
	txn.Commit()

	p0 := testfixtures.TestPriorityClasses[testfixtures.PriorityClass0].Priority
	p1 := testfixtures.TestPriorityClasses[testfixtures.PriorityClass1].Priority

	incoming := testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass1, 1)[0]
	jctx := context.JobSchedulingContextFromJob(incoming)
	jctx.PodSchedulingContext = &context.PodSchedulingContext{
		ScheduledAtPriority:      incoming.PriorityClass().Priority,
		PreemptedAtPriority:      internaltypes.MinPriority,
		NumExcludedNodesByReason: make(map[string]int),
	}

	readTxn := nodeDb.Txn(false)
	defer readTxn.Abort()

	it, err := readTxn.Get("nodes", "id", evictedNode.GetId())
	require.NoError(t, err)
	selected, err := nodeDb.selectNodeForPodWithItAtPriority(it, jctx, p0, false, true)
	require.NoError(t, err)
	assert.Nil(t, selected, "at p0 the urgency view still counts the 32 evicted jobs, so the node must not fit")

	it2, err := readTxn.Get("nodes", "id", evictedNode.GetId())
	require.NoError(t, err)
	selected2, err := nodeDb.selectNodeForPodWithItAtPriority(it2, jctx, p1, false, true)
	require.NoError(t, err)
	require.NotNil(t, selected2, "at p1 the urgency view frees the evicted p0 jobs, so the node must fit")
	assert.Equal(t, evictedNode.GetId(), selected2.GetId())

	it3, err := readTxn.Get("nodes", "id", evictedNode.GetId())
	require.NoError(t, err)
	selected3, err := nodeDb.selectNodeForPodWithItAtPriority(it3, jctx, p0, false, false)
	require.NoError(t, err)
	require.NotNil(t, selected3, "with urgency=false the fit-check reads AllocatableByPriority, which the give-back already freed at p0")
}

func TestMatchesConditions(t *testing.T) {
	cpu0 := resource.MustParse("0")
	cpu2 := resource.MustParse("2")
	cpu4 := resource.MustParse("4")

	tests := map[string]struct {
		conditions   []types.AwayNodeTypeCondition
		jobResources internaltypes.ResourceList
		expectMatch  bool
	}{
		"empty conditions always matches": {
			conditions:   nil,
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  true,
		},
		"empty conditions with empty resources": {
			conditions:   []types.AwayNodeTypeCondition{},
			jobResources: internaltypes.ResourceList{},
			expectMatch:  true,
		},
		"gt: job value above threshold matches": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpGreaterThan, Value: cpu2}},
			jobResources: testfixtures.Cpu("4"),
			expectMatch:  true,
		},
		"gt: job value equal to threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpGreaterThan, Value: cpu2}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  false,
		},
		"gt: job value below threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpGreaterThan, Value: cpu4}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  false,
		},
		"lt: job value below threshold matches": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpLessThan, Value: cpu4}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  true,
		},
		"lt: job value equal to threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpLessThan, Value: cpu2}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  false,
		},
		"lt: job value above threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpLessThan, Value: cpu2}},
			jobResources: testfixtures.Cpu("4"),
			expectMatch:  false,
		},
		"eq: job value equal to threshold matches": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpEqual, Value: cpu2}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  true,
		},
		"eq: job value above threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpEqual, Value: cpu2}},
			jobResources: testfixtures.Cpu("4"),
			expectMatch:  false,
		},
		"eq: job value below threshold does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "cpu", Operator: types.AwayNodeTypeConditionOpEqual, Value: cpu4}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  false,
		},
		"missing resource treated as zero - gt zero does not match": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "nvidia.com/gpu", Operator: types.AwayNodeTypeConditionOpGreaterThan, Value: cpu0}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  false,
		},
		"missing resource treated as zero - eq zero matches": {
			conditions:   []types.AwayNodeTypeCondition{{Resource: "nvidia.com/gpu", Operator: types.AwayNodeTypeConditionOpEqual, Value: cpu0}},
			jobResources: testfixtures.Cpu("2"),
			expectMatch:  true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			result := matchesCondition(tc.conditions, tc.jobResources)
			assert.Equal(t, tc.expectMatch, result)
		})
	}
}

func TestConditionalAwayNodeScheduling(t *testing.T) {
	gpuPodReqs := testfixtures.TestPodReqs(v1.ResourceList{
		"cpu":            resource.MustParse("8"),
		"memory":         resource.MustParse("128Gi"),
		"nvidia.com/gpu": resource.MustParse("1"),
	})
	gpuJobWithoutGpuToleration := testfixtures.TestJob("A", util.ULID(), testfixtures.PriorityClass7PreemptibleAwayConditional, gpuPodReqs)
	tests := map[string]struct {
		job             *jobdb.Job
		node            *internaltypes.Node
		expectScheduled bool
	}{
		"scheduled - cpu job can conditionally schedule away on gpu nodes": {
			job:             testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass7PreemptibleAwayConditional),
			node:            testfixtures.WithGpuTaint(testfixtures.Test8GpuNode(testfixtures.TestPriorities)),
			expectScheduled: true,
		},
		"not scheduled - gpu job can not conditionally schedule away on gpu nodes": {
			job:             gpuJobWithoutGpuToleration,
			node:            testfixtures.WithGpuTaint(testfixtures.Test8GpuNode(testfixtures.TestPriorities)),
			expectScheduled: false,
		},
		// Large node toleration added unconditionally
		"scheduled - cpu job schedule away on large nodes": {
			job:             testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass7PreemptibleAwayConditional),
			node:            testfixtures.WithLargeJobsOnlyTaint(testfixtures.Test8GpuNode(testfixtures.TestPriorities)),
			expectScheduled: true,
		},
		// Large node toleration added unconditionally
		"scheduled - gpu job schedule away on large nodes": {
			job:             gpuJobWithoutGpuToleration,
			node:            testfixtures.WithLargeJobsOnlyTaint(testfixtures.Test8GpuNode(testfixtures.TestPriorities)),
			expectScheduled: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{tc.node})
			require.NoError(t, err)

			jctx := context.JobSchedulingContextFromJob(tc.job)

			nodeDbTxn := nodeDb.Txn(true)
			node, _, err := nodeDb.SelectNodeForJobWithTxn(nodeDbTxn, jctx)
			require.NoError(t, err)

			if tc.expectScheduled {
				assert.NotNil(t, node)
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
				assert.True(t, jctx.PodSchedulingContext.ScheduledAway)
				assert.Equal(t, context.ScheduledWithoutPreemption, jctx.PodSchedulingContext.SchedulingMethod)
			} else {
				assert.Nil(t, node)
			}
		})
	}
}

func TestAwayNodeScheduling(t *testing.T) {
	tests := map[string]struct {
		shouldSubmitGang          bool
		disableAwayScheduling     bool
		disableGangAwayScheduling bool
		nodeTaint                 v1.Taint
		wellKnownNodeTypeTaint    v1.Taint
		expectSuccess             bool
	}{
		"should schedule away jobs": {
			shouldSubmitGang:       false,
			expectSuccess:          true,
			nodeTaint:              v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},

		"should schedule away jobs - wild card well known node type": {
			shouldSubmitGang:       false,
			expectSuccess:          true,
			nodeTaint:              v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "*", Effect: v1.TaintEffectNoSchedule},
		},
		"should schedule away jobs - gang": {
			shouldSubmitGang:       true,
			expectSuccess:          true,
			nodeTaint:              v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
		"should not schedule away jobs - when node doesn't match configured away types": {
			shouldSubmitGang:       false,
			expectSuccess:          false,
			nodeTaint:              v1.Taint{Key: "cpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
		"should not schedule away jobs - when away scheduling disabled": {
			shouldSubmitGang:       false,
			disableAwayScheduling:  true,
			expectSuccess:          false,
			nodeTaint:              v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
		"should not schedule away jobs - gang - when away scheduling disabled": {
			shouldSubmitGang:       true,
			disableAwayScheduling:  true,
			expectSuccess:          false,
			nodeTaint:              v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint: v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
		"should schedule away jobs - when gang away scheduling disabled": {
			shouldSubmitGang:          false,
			disableGangAwayScheduling: true,
			expectSuccess:             true,
			nodeTaint:                 v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint:    v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
		"should not schedule away jobs - gang - when gang away scheduling disabled": {
			shouldSubmitGang:          true,
			disableGangAwayScheduling: true,
			expectSuccess:             false,
			nodeTaint:                 v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
			wellKnownNodeTypeTaint:    v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := NewNodeDb(
				testfixtures.TestPriorityClasses,
				testfixtures.TestResources,
				testfixtures.TestIndexedTaints,
				testfixtures.TestIndexedNodeLabels,
				[]schedulerconfig.WellKnownNodeType{
					{Name: "gpu", Taints: []v1.Taint{tc.wellKnownNodeTypeTaint}},
					{Name: "large", Taints: []v1.Taint{{Key: "large", Value: "true", Effect: v1.TaintEffectNoSchedule}}},
				},
				testfixtures.TestResourceListFactory,
			)
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(SchedulingOptions{
				DisableAwayScheduling:     tc.disableAwayScheduling,
				DisableGangAwayScheduling: tc.disableGangAwayScheduling,
			})

			nodeDbTxn := nodeDb.Txn(true)
			node := testfixtures.Test32CpuNode([]int32{29000, 30000})
			node = testfixtures.TestNodeFactory.AddTaints(
				[]*internaltypes.Node{node},
				[]v1.Taint{tc.nodeTaint},
			)[0]

			jobId := util.ULID()
			job := testfixtures.TestJob(
				testfixtures.TestQueue, jobId,
				"armada-preemptible-away",
				testfixtures.Test1Cpu4GiPodReqs(),
			)
			if tc.shouldSubmitGang {
				job = testfixtures.WithGangAnnotationsJobs([]*jobdb.Job{job.DeepCopy(), job.DeepCopy()})[0]
			}

			jctx := context.JobSchedulingContextFromJob(job)
			assert.Equal(t, tc.shouldSubmitGang, jctx.Job.IsInGang())

			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(nodeDbTxn, nil, node))

			require.Empty(t, jctx.AdditionalTolerations)
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			ok, _, err := nodeDb.ScheduleManyWithTxn(nodeDbTxn, gctx)
			require.NoError(t, err)
			if tc.expectSuccess {
				require.True(t, ok)
				assert.NotNil(t, jctx.PodSchedulingContext)
				assert.True(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
				assert.True(t, jctx.PodSchedulingContext.ScheduledAway)
				assert.Equal(t, context.ScheduledWithoutPreemption, jctx.PodSchedulingContext.SchedulingMethod)
				assert.Equal(t, int32(29000), jctx.PodSchedulingContext.ScheduledAtPriority)
				if tc.wellKnownNodeTypeTaint.Value == schedulerconfig.WildCardWellKnownNodeTypeValue {
					require.Equal(
						t,
						[]v1.Toleration{{Key: "gpu", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}},
						jctx.AdditionalTolerations,
					)
				} else {
					require.Equal(
						t,
						[]v1.Toleration{{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule}},
						jctx.AdditionalTolerations,
					)
				}
			} else {
				require.False(t, ok)
				assert.NotNil(t, jctx.PodSchedulingContext)
				assert.False(t, jctx.PodSchedulingContext.IsSuccessful())
				assert.Empty(t, jctx.PodSchedulingContext.NodeId)
				assert.Empty(t, jctx.AdditionalTolerations)
			}
		})
	}
}

func TestMakeIndexedResourceResolution(t *testing.T) {
	supportedResources := []schedulerconfig.ResourceType{
		{
			Name:       "unit-resource-1",
			Resolution: resource.MustParse("1"),
		},
		{
			Name:       "unit-resource-2",
			Resolution: resource.MustParse("1"),
		},
		{
			Name:       "un-indexed-resource",
			Resolution: resource.MustParse("1"),
		},
		{
			Name:       "milli-resource-1",
			Resolution: resource.MustParse("1m"),
		},
		{
			Name:       "milli-resource-2",
			Resolution: resource.MustParse("1m"),
		},
	}

	indexedResources := []schedulerconfig.ResourceType{
		{
			Name:       "unit-resource-1",
			Resolution: resource.MustParse("1"),
		},
		{
			Name:       "unit-resource-2",
			Resolution: resource.MustParse("100"),
		},
		{
			Name:       "milli-resource-1",
			Resolution: resource.MustParse("1m"),
		},
		{
			Name:       "milli-resource-2",
			Resolution: resource.MustParse("1"),
		},
	}

	resourceListFactory, err := internaltypes.NewResourceListFactory(supportedResources, nil)
	assert.Nil(t, err)
	assert.NotNil(t, resourceListFactory)

	result, err := makeIndexedResourceResolution(indexedResources, resourceListFactory)
	assert.Nil(t, err)
	assert.Equal(t, []int64{1, 100, 1, 1000}, result)
}

func TestMakeIndexedResourceResolution_ErrorsOnUnsupportedResource(t *testing.T) {
	supportedResources := []schedulerconfig.ResourceType{
		{
			Name:       "a-resource",
			Resolution: resource.MustParse("1"),
		},
	}

	indexedResources := []schedulerconfig.ResourceType{
		{
			Name:       "non-supported-resource",
			Resolution: resource.MustParse("1"),
		},
	}

	resourceListFactory, err := internaltypes.NewResourceListFactory(supportedResources, nil)
	assert.Nil(t, err)
	assert.NotNil(t, resourceListFactory)

	result, err := makeIndexedResourceResolution(indexedResources, resourceListFactory)
	assert.NotNil(t, err)
	assert.Nil(t, result)
}

func TestMakeIndexedResourceResolution_ErrorsOnInvalidResolution(t *testing.T) {
	supportedResources := []schedulerconfig.ResourceType{
		{
			Name:       "a-resource",
			Resolution: resource.MustParse("1"),
		},
	}

	resourceListFactory, err := internaltypes.NewResourceListFactory(supportedResources, nil)
	assert.Nil(t, err)
	assert.NotNil(t, resourceListFactory)

	result, err := makeIndexedResourceResolution([]schedulerconfig.ResourceType{
		{
			Name:       "a-resource",
			Resolution: resource.MustParse("0"),
		},
	}, resourceListFactory)
	assert.NotNil(t, err)
	assert.Nil(t, result)

	result, err = makeIndexedResourceResolution([]schedulerconfig.ResourceType{
		{
			Name:       "a-resource",
			Resolution: resource.MustParse("-1"),
		},
	}, resourceListFactory)
	assert.NotNil(t, err)
	assert.Nil(t, result)

	result, err = makeIndexedResourceResolution([]schedulerconfig.ResourceType{
		{
			Name:       "a-resource",
			Resolution: resource.MustParse("0.1"), // this cannot be less than the supported resource type resolution, should error
		},
	}, resourceListFactory)
	assert.NotNil(t, err)
	assert.Nil(t, result)
}

func benchmarkUpsert(nodes []*internaltypes.Node, b *testing.B) {
	nodeDb, err := NewNodeDb(
		testfixtures.TestPriorityClasses,
		testfixtures.TestResources,
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestWellKnownNodeTypes,
		testfixtures.TestResourceListFactory,
	)
	require.NoError(b, err)
	txn := nodeDb.Txn(true)
	entries := make([]*internaltypes.Node, len(nodes))
	for i, node := range nodes {
		err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node)
		require.NoError(b, err)
		entry, err := nodeDb.GetNodeWithTxn(txn, node.GetId())
		require.NotNil(b, entry)
		require.NoError(b, err)
		entries[i] = entry
	}
	txn.Commit()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		err := nodeDb.UpsertMany(entries)
		require.NoError(b, err)
	}
}

func BenchmarkUpsert1(b *testing.B) {
	benchmarkUpsert(testfixtures.N32CpuNodes(1, testfixtures.TestPriorities), b)
}

func BenchmarkUpsert1000(b *testing.B) {
	benchmarkUpsert(testfixtures.N32CpuNodes(1000, testfixtures.TestPriorities), b)
}

func BenchmarkUpsert100000(b *testing.B) {
	benchmarkUpsert(testfixtures.N32CpuNodes(100000, testfixtures.TestPriorities), b)
}

func benchmarkScheduleMany(b *testing.B, nodes []*internaltypes.Node, jobs []*jobdb.Job) {
	nodeDb, err := NewNodeDb(
		testfixtures.TestPriorityClasses,
		testfixtures.TestResources,
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestWellKnownNodeTypes,
		testfixtures.TestResourceListFactory,
	)
	require.NoError(b, err)
	txn := nodeDb.Txn(true)
	for _, node := range nodes {
		err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node)
		require.NoError(b, err)
	}
	txn.Commit()

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		jctxs := context.JobSchedulingContextsFromJobs(jobs)
		gctx := context.NewGangSchedulingContext(jctxs)
		txn := nodeDb.Txn(true)
		_, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
		txn.Abort()
		require.NoError(b, err)
	}
}

func BenchmarkScheduleMany10CpuNodes320SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 320),
	)
}

func BenchmarkScheduleMany10CpuNodes640SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 640),
	)
}

func BenchmarkScheduleMany100CpuNodes3200SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(100, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 3200),
	)
}

func BenchmarkScheduleMany100CpuNodes6400SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(100, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 6400),
	)
}

func BenchmarkScheduleMany1000CpuNodes32000SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(1000, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32000),
	)
}

func BenchmarkScheduleMany1000CpuNodes64000SmallJobs(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.N32CpuNodes(1000, testfixtures.TestPriorities),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 64000),
	)
}

func BenchmarkScheduleMany100CpuNodes1CpuUnused(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.WithUsedResourcesNodes(
			0,
			testfixtures.Cpu("31"),
			testfixtures.N32CpuNodes(100, testfixtures.TestPriorities),
		),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 100),
	)
}

func BenchmarkScheduleMany1000CpuNodes1CpuUnused(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.WithUsedResourcesNodes(
			0,
			testfixtures.Cpu("31"),
			testfixtures.N32CpuNodes(1000, testfixtures.TestPriorities),
		),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1000),
	)
}

func BenchmarkScheduleMany10000CpuNodes1CpuUnused(b *testing.B) {
	benchmarkScheduleMany(
		b,
		testfixtures.WithUsedResourcesNodes(
			0,
			testfixtures.Cpu("31"),
			testfixtures.N32CpuNodes(10000, testfixtures.TestPriorities),
		),
		testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 10000),
	)
}

// The jobs' node affinity matches 10 of the 1000 nodes, so most candidate
// nodes fail it before a job finds one of those 10.
func BenchmarkScheduleManyWithNodeAffinity(b *testing.B) {
	benchmarkScheduleMany(
		b,
		append(
			testfixtures.N32CpuNodes(990, testfixtures.TestPriorities),
			testfixtures.TestNodeFactory.AddLabels(
				testfixtures.N32CpuNodes(10, testfixtures.TestPriorities),
				map[string]string{"key": "value"},
			)...,
		),
		testfixtures.WithNodeAffinityJobs(
			[]v1.NodeSelectorTerm{
				{
					MatchExpressions: []v1.NodeSelectorRequirement{
						{
							Key:      "key",
							Operator: v1.NodeSelectorOpIn,
							Values:   []string{"value"},
						},
					},
				},
			},
			testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 320),
		),
	)
}

func BenchmarkScheduleManyResourceConstrained(b *testing.B) {
	nodes := append(append(
		testfixtures.N32CpuNodes(500, testfixtures.TestPriorities),
		testfixtures.N8GpuNodes(1, testfixtures.TestPriorities)...),
		testfixtures.N32CpuNodes(499, testfixtures.TestPriorities)...,
	)
	benchmarkScheduleMany(
		b,
		nodes,
		testfixtures.N1GpuJobs("A", testfixtures.PriorityClass0, 1),
	)
}

func TestBindUnbind_NonPreemptibleReleasesEveryBucket(t *testing.T) {
	node := testfixtures.Test8GpuNode(testfixtures.TestPriorities)
	nodeDb, err := newNodeDbWithNodes([]*internaltypes.Node{node})
	require.NoError(t, err)
	entry, err := nodeDb.GetNode(node.GetId())
	require.NoError(t, err)

	job := testfixtures.Test1Cpu4GiJob("queue-a", testfixtures.PriorityClass2NonPreemptible)
	priority := job.PriorityClass().Priority
	require.False(t, job.PriorityClass().Preemptible, "this test is only meaningful for a non-preemptible job")

	before := entry.AllocatableByPriority()
	require.NotEmpty(t, before, "sanity check: the node must have priority buckets to compare")

	boundNode, err := nodeDb.BindJobToNode(entry, job, priority)
	require.NoError(t, err)
	for p := range before {
		assert.False(t, before[p].Equal(boundNode.AllocatableAtPriority(p)),
			"non-preemptible bind must debit every bucket, including %d", p)
	}

	unboundNode, err := nodeDb.UnbindJobFromNode(job, boundNode)
	require.NoError(t, err)
	for p := range before {
		assert.True(t, before[p].Equal(unboundNode.AllocatableAtPriority(p)),
			"unbind must restore bucket %d exactly", p)
	}
}

// withUrgencyBeforeFairsharePreemption enables urgency-before-fairshare preemption ordering.
// It has to be applied before any node is inserted, since that is what decides whether nodes are
// added to the urgency index; newNodeDbWithNodes guarantees that ordering.
func withUrgencyBeforeFairsharePreemption(nodeDb *NodeDb) {
	nodeDb.ConfigureScheduling(SchedulingOptions{UrgencyBeforeFairsharePreemption: true})
}

func newNodeDbWithNodes(nodes []*internaltypes.Node, opts ...func(*NodeDb)) (*NodeDb, error) {
	nodeDb, err := NewNodeDb(
		testfixtures.TestPriorityClasses,
		testfixtures.TestResources,
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestWellKnownNodeTypes,
		testfixtures.TestResourceListFactory,
	)
	if err != nil {
		return nil, err
	}
	for _, opt := range opts {
		opt(nodeDb)
	}
	txn := nodeDb.Txn(true)
	for _, node := range nodes {
		if err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node); err != nil {
			return nil, err
		}
	}
	txn.Commit()
	return nodeDb, nil
}

func BenchmarkNodeDbStringFromPodRequirementsNotMetReason(b *testing.B) {
	nodeDb := &NodeDb{
		podRequirementsNotMetReasonStringCache: make(map[uint64]string, 128),
	}
	reason := &UntoleratedTaint{
		Taint: v1.Taint{Key: randomString(100), Value: randomString(100), Effect: v1.TaintEffectNoSchedule},
	}
	nodeDb.stringFromPodRequirementsNotMetReason(reason)
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		nodeDb.stringFromPodRequirementsNotMetReason(reason)
	}
}

func randomString(n int) string {
	s := ""
	for i := 0; i < n; i++ {
		s += fmt.Sprint(i)
	}
	return s
}

func evictJobs(t *testing.T, nodeDb *NodeDb, jobs []*jobdb.Job, nodeId string, startIndex int) int {
	t.Helper()
	node, err := nodeDb.GetNode(nodeId)
	require.NoError(t, err)
	evictedNode, err := nodeDb.EvictJobsFromNode(jobs, node)
	require.NoError(t, err)

	txn := nodeDb.Txn(true)
	require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
	idx := startIndex
	for _, job := range jobs {
		jctx := context.JobSchedulingContextFromJob(job)
		jctx.SetAssignedNode(evictedNode)
		require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, idx, jctx))
		idx++
	}
	txn.Commit()
	return idx
}

func TestFairsharePreemption_PreemptGangSiblings(t *testing.T) {
	gang1 := testfixtures.WithGangJobDetails(
		testfixtures.N16Cpu128GiJobs("A", testfixtures.PriorityClass0, 3), "gang-1", 3, "",
	)
	gang1Job1, gang1Job2, gang1Job3 := gang1[0], gang1[1], gang1[2]

	gang2 := testfixtures.WithGangJobDetails(
		testfixtures.N32Cpu256GiJobs("A", testfixtures.PriorityClass0, 3), "gang-1", 2, "",
	)
	gang2Job1, gang2Job2 := gang2[0], gang2[1]

	type nodeWithJobs struct {
		node *internaltypes.Node
		jobs []*jobdb.Job
	}

	tests := map[string]struct {
		// Jobs will be evicted in the order they are declared here
		setup []*nodeWithJobs

		newJobs                           []*jobdb.Job
		expectedPreemptedJobIds           []string
		expectedPreemptedViaSiblingJobIds []string
	}{
		"preempt sibling on another node": {
			setup: []*nodeWithJobs{
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						gang2Job2,
					},
				},
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						gang2Job1,
					},
				},
			},
			newJobs:                           []*jobdb.Job{testfixtures.Test32Cpu256GiJob("B", testfixtures.PriorityClass0)},
			expectedPreemptedJobIds:           []string{gang2Job1.Id()},
			expectedPreemptedViaSiblingJobIds: []string{gang2Job2.Id()},
		},
		"preempt sibling on another node - 2 jobs on same node": {
			setup: []*nodeWithJobs{
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						testfixtures.Test16Cpu128GiJob("A", testfixtures.PriorityClass0), // used to fill the node
						gang1Job2,
					},
				},
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						gang1Job3,
						gang1Job1,
					},
				},
			},
			newJobs:                           []*jobdb.Job{testfixtures.Test32Cpu256GiJob("B", testfixtures.PriorityClass0)},
			expectedPreemptedJobIds:           []string{gang1Job1.Id(), gang1Job3.Id()},
			expectedPreemptedViaSiblingJobIds: []string{gang1Job2.Id()},
		},
		"preempted sibling - makes space for next scheduled job": {
			setup: []*nodeWithJobs{
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						gang1Job2,
						// This job will get preempted if the other gang job on this node isn't evicted by sibling gang preemption
						// The other gang job on the node however should get preempted when the first job schedules
						testfixtures.Test16Cpu128GiJob("A", testfixtures.PriorityClass0),
					},
				},
				{
					node: testfixtures.Test32CpuNode(testfixtures.TestPriorities),
					jobs: []*jobdb.Job{
						gang1Job3,
						gang1Job1,
					},
				},
			},
			newJobs: []*jobdb.Job{
				testfixtures.Test32Cpu256GiJob("B", testfixtures.PriorityClass0),
				testfixtures.Test16Cpu128GiJob("B", testfixtures.PriorityClass0),
			},
			expectedPreemptedJobIds:           []string{gang1Job1.Id(), gang1Job3.Id()},
			expectedPreemptedViaSiblingJobIds: []string{gang1Job2.Id()},
		},
	}

	for testName, tc := range tests {
		t.Run(testName, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(SchedulingOptions{DisableUrgencyScheduling: true})

			evictionIndex := 0
			for _, nodeDetails := range tc.setup {
				txn := nodeDb.Txn(true)
				require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nodeDetails.jobs, nodeDetails.node))
				txn.Commit()

				evictionIndex = evictJobs(t, nodeDb, nodeDetails.jobs, nodeDetails.node.GetId(), evictionIndex)
			}

			preemptedJobIds := []string{}
			preemptedBySiblingJobIds := []string{}

			for _, job := range tc.newJobs {
				jctx := context.JobSchedulingContextFromJob(job)
				gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

				txn := nodeDb.Txn(true)
				ok, preemptedJobs, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
				require.NoError(t, err)
				require.True(t, ok)

				for _, preemptedJob := range preemptedJobs {
					if preemptedJob.PreemptionDetails.CausedBySiblingPreemption() {
						preemptedBySiblingJobIds = append(preemptedBySiblingJobIds, preemptedJob.PreemptedJob.JobId)
					} else {
						preemptedJobIds = append(preemptedJobIds, preemptedJob.PreemptedJob.JobId)
					}
				}
				txn.Commit()
			}
			slices.Sort(preemptedJobIds)
			slices.Sort(preemptedBySiblingJobIds)
			slices.Sort(tc.expectedPreemptedJobIds)
			slices.Sort(tc.expectedPreemptedViaSiblingJobIds)

			assert.Equal(t, tc.expectedPreemptedJobIds, preemptedJobIds)
			assert.Equal(t, tc.expectedPreemptedViaSiblingJobIds, preemptedBySiblingJobIds)

			// Every preempted job must have been removed from the evicted index, so it
			// cannot be offered for preemption again.
			readTxn := nodeDb.Txn(false)
			defer readTxn.Abort()
			for _, jobId := range append(append([]string{}, preemptedJobIds...), preemptedBySiblingJobIds...) {
				evicted, err := readTxn.First(EvictedJobsTable, IdIndex, jobId)
				require.NoError(t, err)
				assert.Nil(t, evicted, "preempted job %s should no longer be in the evicted index", jobId)
			}
		})
	}
}

func TestPriorityCutoffFor(t *testing.T) {
	preemptible := testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass6Preemptible).
		WithQueued(false).WithNewRun("executor", "node", "node", testfixtures.TestPool, 0)
	tests := []struct {
		name     string
		job      *jobdb.Job
		expected int32
	}{
		{name: "a preemptible job holds its resources up to its priority", job: preemptible, expected: 5},
		{name: "a non-preemptible job holds its resources at every priority", job: testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass2NonPreemptible), expected: nonPreemptibleCutoff},
		{
			name:     "a preemptible job that waits for its pod to stop holds its resources at every priority",
			job:      preemptible.WithUpdatedRun(preemptible.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION})),
			expected: nonPreemptibleCutoff,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, priorityCutoffFor(tc.job, 5))
		})
	}
}

func TestCrossPoolScheduling(t *testing.T) {
	const homePool = "home"
	const crossPool = "cross"
	crossPoolTaint := v1.Taint{Key: "largeJobsOnly", Value: "true", Effect: v1.TaintEffectNoSchedule}
	crossPoolToleration := v1.Toleration{Key: "largeJobsOnly", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}
	restrictedEligibility := &CrossPoolEligibility{
		Rules:       []schedulerconfig.CrossPoolSchedulingEligibilityRule{{PriorityClass: testfixtures.PriorityClass6Preemptible}},
		Tolerations: []v1.Toleration{crossPoolToleration},
	}

	tests := map[string]struct {
		nodePool             string
		taintNode            bool
		eligibility          *CrossPoolEligibility
		jobPriorityClassName string
		expectScheduled      bool
		expectedExclusions   map[string]int
	}{
		"non-eligible job is not placed on a cross-pool node": {
			nodePool:             crossPool,
			eligibility:          restrictedEligibility,
			jobPriorityClassName: testfixtures.PriorityClass2NonPreemptible,
			expectScheduled:      false,
			expectedExclusions:   map[string]int{notEligibleForCrossPoolScheduling: 1},
		},
		"eligible job is placed on a cross-pool node": {
			nodePool:             crossPool,
			eligibility:          restrictedEligibility,
			jobPriorityClassName: testfixtures.PriorityClass6Preemptible,
			expectScheduled:      true,
		},
		"eligible job tolerates a tainted cross-pool node": {
			nodePool:             crossPool,
			taintNode:            true,
			eligibility:          restrictedEligibility,
			jobPriorityClassName: testfixtures.PriorityClass6Preemptible,
			expectScheduled:      true,
		},
		"non-eligible job is placed on a home node": {
			nodePool:             homePool,
			eligibility:          restrictedEligibility,
			jobPriorityClassName: testfixtures.PriorityClass2NonPreemptible,
			expectScheduled:      true,
		},
		"non-eligible job does not get the cross-pool tolerations": {
			nodePool:             homePool,
			taintNode:            true,
			eligibility:          restrictedEligibility,
			jobPriorityClassName: testfixtures.PriorityClass2NonPreemptible,
			expectScheduled:      false,
		},
		"any job is placed on a cross-pool node without eligibility (deprecated awayPools)": {
			nodePool:             crossPool,
			eligibility:          nil,
			jobPriorityClassName: testfixtures.PriorityClass2NonPreemptible,
			expectScheduled:      true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := testfixtures.Test32CpuNodeInPool(tc.nodePool)
			if tc.taintNode {
				node = testfixtures.TestNodeFactory.AddTaints([]*internaltypes.Node{node}, []v1.Taint{crossPoolTaint})[0]
			}
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(SchedulingOptions{CrossPoolScheduling: CrossPoolScheduling{Pool: homePool, Eligibility: tc.eligibility}})
			txn := nodeDb.Txn(true)
			defer txn.Abort()
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node))

			jctx := context.JobSchedulingContextFromJob(testfixtures.Test1Cpu4GiJob(testfixtures.TestQueue, tc.jobPriorityClassName))
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			ok, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			require.NoError(t, err)

			require.Equal(t, tc.expectScheduled, ok)
			if !tc.expectScheduled {
				assert.Empty(t, jctx.AdditionalTolerations)
				for reason, count := range tc.expectedExclusions {
					assert.Equal(t, count, jctx.PodSchedulingContext.NumExcludedNodesByReason[reason], reason)
				}
				return
			}
			assert.Equal(t, node.GetId(), jctx.PodSchedulingContext.NodeId)
			if tc.nodePool == crossPool && tc.eligibility != nil {
				assert.Contains(t, jctx.AdditionalTolerations, crossPoolToleration)
			}
		})
	}
}

func TestCrossPoolScheduling_FairSharePreemptionOntoCrossPoolNode(t *testing.T) {
	const homePool = "home"
	tests := map[string]struct {
		newJobPriorityClass string
		expectScheduled     bool
	}{
		"eligible job can fair-share preempt onto a cross-pool node": {
			newJobPriorityClass: testfixtures.PriorityClass2,
			expectScheduled:     true,
		},
		"non-eligible job cannot fair-share preempt onto a cross-pool node": {
			newJobPriorityClass: testfixtures.PriorityClass2NonPreemptible,
			expectScheduled:     false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)
			// Disable urgency-based preemption so that fair-share preemption is the only preemption method available
			nodeDb.ConfigureScheduling(SchedulingOptions{
				DisableUrgencyScheduling: true,
				CrossPoolScheduling: CrossPoolScheduling{
					Pool: homePool,
					Eligibility: &CrossPoolEligibility{
						Rules: []schedulerconfig.CrossPoolSchedulingEligibilityRule{{PriorityClass: testfixtures.PriorityClass2}},
					},
				},
			})

			// The home node is fully allocated to lower-priority jobs that are not evicted, so the incoming job
			// passes the job-priority check on it, but can only be placed by fair-share preempting the evicted
			// jobs on the cross-pool node.
			txn := nodeDb.Txn(true)
			homeNode := testfixtures.Test32CpuNodeInPool(homePool)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 32), homeNode))
			crossPoolNode := testfixtures.Test32CpuNodeInPool("cross")
			evictedJobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 32)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, evictedJobs, crossPoolNode))
			txn.Commit()

			crossPoolNode, err = nodeDb.GetNode(crossPoolNode.GetId())
			require.NoError(t, err)
			evictedNode, err := nodeDb.EvictJobsFromNode(evictedJobs, crossPoolNode)
			require.NoError(t, err)

			txn = nodeDb.Txn(true)
			require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
			for i, job := range evictedJobs {
				evictedJctx := context.JobSchedulingContextFromJob(job)
				evictedJctx.SetAssignedNode(evictedNode)
				require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
			}
			txn.Commit()

			jctx := context.JobSchedulingContextFromJob(testfixtures.Test1Cpu4GiJob("B", tc.newJobPriorityClass))
			gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})

			txn = nodeDb.Txn(true)
			defer txn.Abort()
			ok, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
			require.NoError(t, err)

			require.Equal(t, tc.expectScheduled, ok)
			if tc.expectScheduled {
				assert.Equal(t, crossPoolNode.GetId(), jctx.PodSchedulingContext.NodeId)
				assert.Equal(t, context.ScheduledWithFairSharePreemption, jctx.PodSchedulingContext.SchedulingMethod)
			}
		})
	}
}

// BenchmarkSelectNodeForNonEligibleJobWithManyCrossPoolNodes measures a job that is not eligible for cross-pool
// scheduling when the NodeDb holds many untainted nodes of another pool, none of which it may use.
func BenchmarkSelectNodeForNonEligibleJobWithManyCrossPoolNodes(b *testing.B) {
	nodes := make([]*internaltypes.Node, 10000)
	for i := range nodes {
		nodes[i] = testfixtures.Test32CpuNodeInPool("cross")
	}
	nodeDb, err := NewNodeDb(
		testfixtures.TestPriorityClasses,
		testfixtures.TestResources,
		testfixtures.TestIndexedTaints,
		testfixtures.TestIndexedNodeLabels,
		testfixtures.TestWellKnownNodeTypes,
		testfixtures.TestResourceListFactory,
	)
	require.NoError(b, err)
	nodeDb.ConfigureScheduling(SchedulingOptions{
		CrossPoolScheduling: CrossPoolScheduling{
			Pool: "home",
			Eligibility: &CrossPoolEligibility{
				Rules: []schedulerconfig.CrossPoolSchedulingEligibilityRule{{PriorityClass: testfixtures.PriorityClass6Preemptible}},
			},
		},
	})
	txn := nodeDb.Txn(true)
	for _, node := range nodes {
		require.NoError(b, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node))
	}
	txn.Commit()
	job := testfixtures.Test1Cpu4GiJob(testfixtures.TestQueue, testfixtures.PriorityClass2NonPreemptible)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		jctx := context.JobSchedulingContextFromJob(job)
		txn := nodeDb.Txn(false)
		node, _, err := nodeDb.SelectNodeForJobWithTxn(txn, jctx)
		require.NoError(b, err)
		require.Nil(b, node)
		txn.Abort()
	}
}
