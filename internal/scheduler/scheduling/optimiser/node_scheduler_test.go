package optimiser

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/pointer"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

var (
	queueA = testfixtures.SingleQueueWithPriorityFactor("A", 10)
	queueB = testfixtures.SingleQueueWithPriorityFactor("B", 10)
	queueC = testfixtures.SingleQueueWithPriorityFactor("C", 10)
	queueD = testfixtures.SingleQueueWithPriorityFactor("D", 5)
)

func TestSchedule_NodeChecks(t *testing.T) {
	job := testfixtures.Test1Cpu16GiJob("A", testfixtures.PriorityClass1)
	jobWithNodeSelector := testfixtures.WithNodeSelectorJob(map[string]string{"armadaproject.io/nodeType": "special"}, job)
	tests := map[string]struct {
		node               *internaltypes.Node
		job                *jobdb.Job
		rateLimitExhausted bool
		expectSuccess      bool
	}{
		"job matches node": {
			node:          testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			job:           job,
			expectSuccess: true,
		},
		"free capacity remains usable when preemption is rate limited": {
			node:               testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			job:                job,
			rateLimitExhausted: true,
			expectSuccess:      true,
		},
		"node has untolerated taints": {
			node:          testfixtures.TestTainted32CpuNode(testfixtures.TestPriorities),
			job:           job,
			expectSuccess: false,
		},
		"node doesn't match selector": {
			node:          testfixtures.TestTainted32CpuNode(testfixtures.TestPriorities),
			job:           jobWithNodeSelector,
			expectSuccess: false,
		},
		"node too small": {
			node: testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{
				"cpu":    pointer.MustParseResource("1"),
				"memory": pointer.MustParseResource("5Gi"),
			}),
			job:           job,
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			job := testfixtures.Test1Cpu16GiJob("A", testfixtures.PriorityClass1)
			jctx := context.JobSchedulingContextFromJob(job)
			jobDb := testfixtures.JobDb
			sctx := setUpSctx(t, []*api.Queue{queueA}, []*jobdb.Job{}, tc.node.GetAllocatableResources())
			if tc.rateLimitExhausted {
				sctx.FairsharePreemptionLimiter = rate.NewLimiter(1, 1)
				require.True(t, sctx.FairsharePreemptionLimiter.AllowN(sctx.Started, 1))
			}
			schedContext := &SchedulingContext{Sctx: sctx, Queues: map[string]*QueueContext{}}
			nodeDb, err := NewNodeDb(testfixtures.TestSchedulingConfig())
			require.NoError(t, err)
			nodeScheduler := NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, nil, false)

			result, err := nodeScheduler.Schedule(schedContext, jctx, tc.node)
			assert.NoError(t, err)

			assert.Equal(t, tc.expectSuccess, result.scheduled)
			assert.Equal(t, float64(0), result.schedulingCost)
			assert.Empty(t, result.queueCostChanges)
			assert.Empty(t, result.gangsToPreempt)
			assert.Equal(t, float64(0), result.maximumQueueImpact)
			assert.Equal(t, result.node, tc.node)
			assert.Equal(t, result.jctx, jctx)
			assert.NotEmpty(t, result.resultId)
		})
	}
}

func TestSchedule_JobChecks(t *testing.T) {
	node := testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{
		"cpu":    pointer.MustParseResource("10"),
		"memory": pointer.MustParseResource("25Gi"),
	})
	jobToSchedule := testfixtures.TestJobWithResources("A", testfixtures.PriorityClass2, v1.ResourceList{
		"cpu":    resource.MustParse("8"),
		"memory": resource.MustParse("16Gi"),
	})
	existingJob := testfixtures.TestJobWithResources("B", testfixtures.PriorityClass2, v1.ResourceList{
		"cpu":    resource.MustParse("8"),
		"memory": resource.MustParse("16Gi"),
	})

	tests := map[string]struct {
		existingJob                    *jobdb.Job
		existingJobScheduledAtPriority int32
		maximumJobSizeToPreempt        *armadaresource.ComputeResources
		expectSuccess                  bool
		expectError                    bool
	}{
		"preempts job - preempted job scheduled in current round": {
			existingJob:                    existingJob.DeepCopy().WithQueued(true),
			existingJobScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority,
			expectSuccess:                  true,
		},
		"preempts job - preempted job scheduled in previous round": {
			existingJob: existingJob.DeepCopy().WithQueued(false).WithNewRun(
				node.GetExecutor(), node.GetId(), node.GetName(), testfixtures.TestPool,
				testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority),
			expectSuccess: true,
		},
		"preempts cross-pool job": {
			existingJob: existingJob.DeepCopy().WithQueued(false).WithNewRun(
				node.GetExecutor(), node.GetId(), node.GetName(), "away",
				testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority),
			expectSuccess: true,
		},
		"will not preempt non-preemptible jobs": {
			existingJob:                    existingJob.DeepCopy().WithQueued(true).WithPriorityClass(testfixtures.TestPriorityClasses[testfixtures.PriorityClass2NonPreemptible]),
			existingJobScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority,
			expectSuccess:                  false,
		},
		"will not preempt gang jobs": {
			existingJob:                    testfixtures.WithGangAnnotationsJobs([]*jobdb.Job{existingJob.DeepCopy().WithQueued(true).DeepCopy(), existingJob.WithQueued(true).DeepCopy()})[0],
			existingJobScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority,
			expectSuccess:                  false,
		},
		"will not preempt jobs larger than maximumJobSizeToPreempt": {
			existingJob:                    existingJob.DeepCopy().WithQueued(true),
			existingJobScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority,
			maximumJobSizeToPreempt: &armadaresource.ComputeResources{
				"cpu": resource.MustParse("1"),
			},
			expectSuccess: false,
		},
		"will not preempt jobs scheduled at higher priority - preempted job scheduled in current round": {
			existingJob:                    existingJob.DeepCopy().WithQueued(true),
			existingJobScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass3].Priority,
			expectSuccess:                  false,
		},
		"will not preempt jobs scheduled at higher priority - preempted job scheduled in previous round": {
			existingJob: existingJob.DeepCopy().WithQueued(false).WithNewRun(
				node.GetExecutor(), node.GetId(), node.GetName(), testfixtures.TestPool,
				testfixtures.TestPriorityClasses[testfixtures.PriorityClass3].Priority),
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := node.DeepCopyNilKeys()
			if tc.existingJob.Queued() {
				tc.existingJob = tc.existingJob.WithNewRun(node.GetExecutor(), node.GetId(), node.GetName(), testfixtures.TestPool, tc.existingJobScheduledAtPriority)
			}
			jctx := context.JobSchedulingContextFromJob(jobToSchedule)
			nodeDb, err := NewNodeDb(testfixtures.TestSchedulingConfig())
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(nodedb.SchedulingOptions{CrossPoolScheduling: nodedb.CrossPoolScheduling{Pool: testfixtures.TestPool, PreemptCrossPoolJobsFirst: true}})
			nodeDbTxn := nodeDb.Txn(true)
			err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(nodeDbTxn, []*jobdb.Job{tc.existingJob}, node.DeepCopyNilKeys())
			require.NoError(t, err)
			nodeDbTxn.Commit()
			node, err = nodeDb.GetNode(node.GetId())
			require.NoError(t, err)
			jobDb := testfixtures.NewJobDbWithJobs([]*jobdb.Job{tc.existingJob})

			totalResource := testfixtures.CpuMem("100", "2000Gi")
			sctx := setUpSctx(t, []*api.Queue{queueA, queueB}, []*jobdb.Job{tc.existingJob}, totalResource)
			if tc.existingJob.Queued() {
				existingJctx := context.JobSchedulingContextFromJob(tc.existingJob)
				existingJctx.PodSchedulingContext = &context.PodSchedulingContext{
					ScheduledAtPriority: tc.existingJobScheduledAtPriority,
					NodeId:              node.GetId(),
				}
				_, err = sctx.AddJobSchedulingContext(existingJctx)
				require.NoError(t, err)
			}

			var maximumJobSizeToPreempt *internaltypes.ResourceList
			if tc.maximumJobSizeToPreempt != nil {
				maxJobSize := testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(*tc.maximumJobSizeToPreempt)
				maximumJobSizeToPreempt = &maxJobSize
			}
			nodeScheduler := NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, maximumJobSizeToPreempt, false)
			schedContext := FromSchedulingContext(sctx)
			schedContext.NodeDbTxn = nodeDb.Txn(false)
			defer schedContext.NodeDbTxn.Abort()

			result, err := nodeScheduler.Schedule(schedContext, jctx, node)
			assert.NoError(t, err)

			assert.Equal(t, tc.expectSuccess, result.scheduled)
			if tc.expectSuccess {
				expectedSchedulingCost := float64(0.08)
				queue := tc.existingJob.Queue()
				if !context.IsHomeJob(tc.existingJob, testfixtures.TestPool) {
					queue = context.CalculateAwayQueueName(tc.existingJob.Queue())
					expectedSchedulingCost = float64(0.00)
				}
				assert.InDelta(t, expectedSchedulingCost, result.schedulingCost, 1e-8)
				assert.InDeltaMapValues(t, map[string]float64{queue: -0.08}, result.queueCostChanges, 1e-8)
				require.Len(t, result.gangsToPreempt, 1)
				assert.Equal(t, tc.existingJob.Id(), result.gangsToPreempt[0].jobs[0].JobId)
				assert.Equal(t, float64(1), result.maximumQueueImpact)
			} else {
				assert.Equal(t, float64(0), result.schedulingCost)
				assert.Empty(t, result.queueCostChanges)
				assert.Empty(t, result.gangsToPreempt)
				assert.Equal(t, float64(0), result.maximumQueueImpact)
			}
			assert.Equal(t, result.node, node)
			assert.Equal(t, result.jctx, jctx)
			assert.NotEmpty(t, result.resultId)
		})
	}
}

func setUpSctx(t *testing.T, queues []*api.Queue, existingJobs []*jobdb.Job, totalResource internaltypes.ResourceList) *context.SchedulingContext {
	jobsByQueue := armadaslices.GroupByFunc(existingJobs, func(job *jobdb.Job) string {
		return job.Queue()
	})
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(
		totalResource,
		testfixtures.TestPool,
		testfixtures.TestSchedulingConfig(),
	)
	require.NoError(t, err)

	sctx := context.NewSchedulingContext(
		configuration.PoolConfig{Name: testfixtures.TestPool},
		fairnessCostProvider,
		nil,
		nil,
		totalResource,
		testfixtures.TestPriorityClasses,
	)

	for _, q := range queues {
		existingAllocation := map[string]internaltypes.ResourceList{}
		existingAwayAllocation := map[string]internaltypes.ResourceList{}
		for _, job := range jobsByQueue[q.Name] {
			if !job.Queued() {
				if job.LatestRun().Pool() != testfixtures.TestPool {
					if _, exists := existingAwayAllocation[job.PriorityClassName()]; !exists {
						existingAwayAllocation[job.PriorityClassName()] = internaltypes.ResourceList{}
					}
					existingAwayAllocation[job.PriorityClassName()] = existingAwayAllocation[job.PriorityClassName()].Add(job.AllResourceRequirements())
				} else {
					if _, exists := existingAllocation[job.PriorityClassName()]; !exists {
						existingAllocation[job.PriorityClassName()] = internaltypes.ResourceList{}
					}
					existingAllocation[job.PriorityClassName()] = existingAllocation[job.PriorityClassName()].Add(job.AllResourceRequirements())
				}
			}
		}

		weight := 1.0 / float64(q.PriorityFactor)
		unlimitedDemand := testfixtures.CpuMem("10000", "100000Gi")
		err := sctx.AddQueueSchedulingContext(
			q.Name, weight, weight,
			existingAllocation,
			unlimitedDemand,
			map[string]internaltypes.ResourceList{testfixtures.TestDefaultPriorityClass: unlimitedDemand},
			internaltypes.ResourceList{},
			nil,
		)
		if len(existingAwayAllocation) > 0 {
			// Add away queue if allocation exists
			err = sctx.AddQueueSchedulingContext(
				context.CalculateAwayQueueName(q.Name), weight, weight,
				existingAwayAllocation,
				internaltypes.ResourceList{},
				map[string]internaltypes.ResourceList{},
				internaltypes.ResourceList{},
				nil,
			)
		}
		require.NoError(t, err)
	}
	sctx.UpdateFairShares()
	return sctx
}

func markedScheduledOnNode(jobs []*jobdb.Job, node *internaltypes.Node) []*jobdb.Job {
	return markedScheduledOnNodeWithPool(jobs, node, testfixtures.TestPool)
}

func markedScheduledOnNodeWithPool(jobs []*jobdb.Job, node *internaltypes.Node, pool string) []*jobdb.Job {
	result := make([]*jobdb.Job, 0, len(jobs))
	for _, job := range jobs {
		result = append(result, job.WithNewRun(node.GetExecutor(), node.GetId(), node.GetName(), pool, testfixtures.TestPriorityClasses[job.PriorityClassName()].Priority))
	}
	return result
}

func TestSchedule_PreemptsExpectedJobs(t *testing.T) {
	node := testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{"cpu": pointer.MustParseResource("10")})
	bigNode := testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{"cpu": pointer.MustParseResource("18")})
	cpuMemoryNode := testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{"cpu": pointer.MustParseResource("10"), "memory": pointer.MustParseResource("10Gi")})
	jobToSchedule := createTestCpuJob("A", 8)
	smallJobToSchedule := createTestCpuJob("A", 3)
	bigJobToSchedule := createTestCpuJob("A", 12)
	tests := map[string]struct {
		jobToSchedule       *jobdb.Job
		queues              []*api.Queue
		node                *internaltypes.Node
		extraDemand         *armadaresource.ComputeResources
		extraTotalResource  *armadaresource.ComputeResources
		jobsOnNode          []*jobdb.Job
		crossPoolJobsOnNode []*jobdb.Job
		// jobsOnNode and crossPoolJobsOnNode will be concatenated, these indexes refer to the combined array
		orderedPreemptedJobIndexes []int
		expectedResult             *nodeSchedulingResult
	}{
		"preempt jobs - multiple same queue": {
			jobToSchedule:              jobToSchedule,
			queues:                     []*api.Queue{queueA, queueB},
			node:                       node,
			jobsOnNode:                 []*jobdb.Job{createTestCpuJob("B", 4), createTestCpuJob("B", 4)},
			orderedPreemptedJobIndexes: []int{1, 0}, // B2, B1 - Will preempt index 1 first, as it is the youngest
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.5, // B loses its full allocation, but only its 0.5 fair share is charged.
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"B": -0.8},
			},
		},
		"preempt jobs - multiple different queue": {
			jobToSchedule:              jobToSchedule,
			queues:                     []*api.Queue{queueA, queueB, queueC},
			node:                       node,
			jobsOnNode:                 []*jobdb.Job{createTestCpuJob("B", 2), createTestCpuJob("B", 2), createTestCpuJob("C", 2), createTestCpuJob("C", 2)},
			orderedPreemptedJobIndexes: []int{3, 1, 2}, // C2, B1, C1
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     float64(7) / 15, // B falls 2/15 below fair share; C loses its full 1/3 fair share.
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"B": -0.2, "C": -0.4},
			},
		},
		"preempt jobs - mixed queue priorities": {
			jobToSchedule: bigJobToSchedule,
			queues:        []*api.Queue{queueA, queueB, queueD},
			node:          bigNode,
			// This is so we can have all queues below fairshare, total resource is 100
			extraTotalResource:         &armadaresource.ComputeResources{"cpu": resource.MustParse("82")},
			jobsOnNode:                 armadaslices.Concatenate(createNTestCpuJob("B", 2, 3), createNTestCpuJob("D", 2, 6)),
			orderedPreemptedJobIndexes: []int{8, 7, 2, 6, 5, 1}, // D6, D5, B3, D4, D3, B2
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.12,
				maximumQueueImpact: float64(2) / 3,
				queueCostChanges:   map[string]float64{"B": -0.04, "D": -0.08},
			},
		},
		"preempt jobs - smallest first": {
			jobToSchedule:              jobToSchedule,
			queues:                     []*api.Queue{queueA, queueB},
			node:                       node,
			jobsOnNode:                 []*jobdb.Job{createTestCpuJob("B", 2), createTestCpuJob("B", 4)},
			orderedPreemptedJobIndexes: []int{0, 1}, // B1, B2
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.5,
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"B": -0.6},
			},
		},
		"preempting jobs above fairshare - 0 cost": {
			jobToSchedule:              smallJobToSchedule,
			queues:                     []*api.Queue{queueA, queueB, queueC},
			node:                       node,
			extraDemand:                &armadaresource.ComputeResources{"cpu": resource.MustParse("10")},
			jobsOnNode:                 []*jobdb.Job{createTestCpuJob("B", 2), createTestCpuJob("B", 2), createTestCpuJob("B", 4)},
			orderedPreemptedJobIndexes: []int{1}, // B2
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.0,                           // Only jobs above fairshare preempted
				maximumQueueImpact: 0.25,                          // Queue B has 8 cores scheduled, 2 cores get preempted
				queueCostChanges:   map[string]float64{"B": -0.2}, // Preempted was 2 cores, 10 cores in total nodeDb, so 0.2 cost
			},
		},
		"preempting jobs of lower priority - 0 cost": {
			jobToSchedule:              jobToSchedule,
			queues:                     []*api.Queue{queueA, queueB, queueC},
			node:                       node,
			jobsOnNode:                 []*jobdb.Job{createTestCpuJobWithPriorityClass("B", 2, testfixtures.PriorityClass0), createTestCpuJobWithPriorityClass("B", 2, testfixtures.PriorityClass0)},
			orderedPreemptedJobIndexes: []int{1}, // B2
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.0, // Only jobs scheduled at a lower priority preempted
				maximumQueueImpact: 0.5,
				queueCostChanges:   map[string]float64{"B": -0.2},
			},
		},
		"preempting cross-pool - 0 cost": {
			jobToSchedule:              jobToSchedule,
			queues:                     []*api.Queue{queueA, queueB},
			node:                       node,
			crossPoolJobsOnNode:        []*jobdb.Job{createTestCpuJob("B", 4), createTestCpuJob("B", 4)},
			orderedPreemptedJobIndexes: []int{1, 0}, // B2, B1 - Will preempt index 1 first, as it is the youngest
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.0,
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"B-away": -0.8},
			},
		},
		"preempting cross-pool before home pool": {
			jobToSchedule: jobToSchedule,
			queues:        []*api.Queue{queueA, queueB, queueC},
			node:          node,
			jobsOnNode:    []*jobdb.Job{createTestCpuJob("C", 1), createTestCpuJob("C", 1), createTestCpuJob("C", 1)},
			crossPoolJobsOnNode: []*jobdb.Job{
				createTestCpuJob("A", 1), createTestCpuJob("A", 1), createTestCpuJob("A", 1),
				createTestCpuJob("B", 1), createTestCpuJob("B", 1), createTestCpuJobWithPriorityClass("B", 1, testfixtures.PriorityClass6Preemptible),
			},
			// Will alternate through cross-pool jobs before impacting home jobs.
			// Will evict cross-pool jobs of higher priority class before home jobs
			orderedPreemptedJobIndexes: []int{8, 5, 7, 4, 6, 3, 2},
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.1,
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"A-away": -0.3, "B-away": -0.3, "C": -0.1},
			},
		},
		"preempting CPU jobs leaves memory as the queue's dominant resource": {
			jobToSchedule: jobToSchedule,
			queues:        []*api.Queue{queueA, queueB},
			node:          cpuMemoryNode,
			jobsOnNode: []*jobdb.Job{
				createTestCpuJob("B", 3), createTestCpuJob("B", 3),
				testfixtures.TestJobWithResources("B", testfixtures.PriorityClass2, v1.ResourceList{"memory": resource.MustParse("4Gi")}),
			},
			orderedPreemptedJobIndexes: []int{1, 0},
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     0.1, // B's share falls from 0.6 to 0.4, crossing its 0.5 fair share.
				maximumQueueImpact: float64(1) / 3,
				queueCostChanges:   map[string]float64{"B": -0.2},
			},
		},

		"preempt jobs - expected order": {
			jobToSchedule: jobToSchedule,
			queues:        []*api.Queue{queueA, queueB, queueC},
			node:          node,
			jobsOnNode: []*jobdb.Job{
				createTestCpuJobWithPriorityClass("B", 2, testfixtures.PriorityClass0), createTestCpuJob("B", 1), createTestCpuJob("B", 2),
				createTestCpuJob("C", 2), createTestCpuJob("C", 2), createTestCpuJob("C", 1),
			},
			orderedPreemptedJobIndexes: []int{0, 5, 1, 4, 3}, // B1 (low prio), C3 (small), B2 (small), C2, C1
			expectedResult: &nodeSchedulingResult{
				scheduled:          true,
				schedulingCost:     float64(13) / 30,
				maximumQueueImpact: 1,
				queueCostChanges:   map[string]float64{"B": -0.3, "C": -0.5},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			node := tc.node.DeepCopyNilKeys()
			jctx := context.JobSchedulingContextFromJob(tc.jobToSchedule)
			jobsOnNode := markedScheduledOnNode(tc.jobsOnNode, node)
			crossPoolJobsOnNode := markedScheduledOnNodeWithPool(tc.crossPoolJobsOnNode, node, "other-pool")
			allJobsOnNode := armadaslices.Concatenate(jobsOnNode, crossPoolJobsOnNode)

			extraCapacity := testfixtures.TestResourceListFactory.MakeAllZero()
			if tc.extraTotalResource != nil {
				extraCapacity = testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(*tc.extraTotalResource)
			}
			sctx := setUpSctx(t, tc.queues, allJobsOnNode, node.GetAllocatableResources().Add(extraCapacity))

			nodeDb, err := NewNodeDb(testfixtures.TestSchedulingConfig())
			require.NoError(t, err)
			nodeDb.ConfigureScheduling(nodedb.SchedulingOptions{CrossPoolScheduling: nodedb.CrossPoolScheduling{Pool: testfixtures.TestPool, PreemptCrossPoolJobsFirst: true}})
			nodeDbTxn := nodeDb.Txn(true)
			err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(nodeDbTxn, allJobsOnNode, node.DeepCopyNilKeys())
			require.NoError(t, err)
			nodeDbTxn.Commit()
			node, err = nodeDb.GetNode(node.GetId())
			require.NoError(t, err)
			jobDb := testfixtures.NewJobDbWithJobs(allJobsOnNode)
			nodeScheduler := NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, nil, false)
			schedContext := FromSchedulingContext(sctx)
			schedContext.NodeDbTxn = nodeDb.Txn(false)
			defer schedContext.NodeDbTxn.Abort()

			result, err := nodeScheduler.Schedule(schedContext, jctx, node)
			assert.NoError(t, err)

			expectedPreemptedJobIds := make([]string, 0, len(tc.orderedPreemptedJobIndexes))
			for _, index := range tc.orderedPreemptedJobIndexes {
				expectedPreemptedJobIds = append(expectedPreemptedJobIds, allJobsOnNode[index].Id())
			}
			preemptedJobIds := make([]string, 0, len(result.gangsToPreempt))
			for _, gang := range result.gangsToPreempt {
				for _, jctx := range gang.jobs {
					preemptedJobIds = append(preemptedJobIds, jctx.JobId)
				}
			}
			assert.Equal(t, tc.expectedResult.scheduled, result.scheduled)
			assert.InDelta(t, tc.expectedResult.schedulingCost, result.schedulingCost, 1e-8)
			assert.Equal(t, expectedPreemptedJobIds, preemptedJobIds)
			assert.InDeltaMapValues(t, tc.expectedResult.queueCostChanges, result.queueCostChanges, 1e-8)
			assert.InDelta(t, tc.expectedResult.maximumQueueImpact, result.maximumQueueImpact, 1e-8)
			assert.Equal(t, result.node, node)
			assert.Equal(t, result.jctx, jctx)
			assert.NotEmpty(t, result.resultId)
		})
	}
}

func TestSchedule_Errors_WhenInformationMissingFromState(t *testing.T) {
	node := testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{
		"cpu":    pointer.MustParseResource("10"),
		"memory": pointer.MustParseResource("25Gi"),
	})
	jobToSchedule := testfixtures.TestJobWithResources("A", testfixtures.PriorityClass2, v1.ResourceList{
		"cpu":    resource.MustParse("8"),
		"memory": resource.MustParse("16Gi"),
	})
	existingJob := testfixtures.TestJobWithResources("B", testfixtures.PriorityClass2, v1.ResourceList{
		"cpu":    resource.MustParse("8"),
		"memory": resource.MustParse("16Gi"),
	}).WithQueued(true)

	sctx := setUpSctx(t, []*api.Queue{queueA}, []*jobdb.Job{}, node.GetAllocatableResources())
	jctx := context.JobSchedulingContextFromJob(jobToSchedule)
	nodeDb, err := NewNodeDb(testfixtures.TestSchedulingConfig())
	require.NoError(t, err)
	nodeDbTxn := nodeDb.Txn(true)
	err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(nodeDbTxn, []*jobdb.Job{existingJob}, node.DeepCopyNilKeys())
	require.NoError(t, err)
	nodeDbTxn.Commit()
	node, err = nodeDb.GetNode(node.GetId())
	require.NoError(t, err)
	jobDb := testfixtures.NewJobDbWithJobs([]*jobdb.Job{})

	schedContext := FromSchedulingContext(sctx)
	nodeScheduler := NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, nil, false)
	result, err := nodeScheduler.Schedule(schedContext, jctx, node)
	require.ErrorContains(t, err, "node db transaction is nil")
	assert.Nil(t, result)
	nodeDbReadTxn := nodeDb.Txn(false)
	defer nodeDbReadTxn.Abort()
	schedContext.NodeDbTxn = nodeDbReadTxn

	result, err = nodeScheduler.Schedule(schedContext, jctx, node)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found in jobDb")
	assert.Nil(t, result)

	// Add existing job to jobdb
	txn := jobDb.WriteTxn()
	err = txn.Upsert([]*jobdb.Job{existingJob})
	assert.NoError(t, err)
	txn.Commit()
	nodeScheduler = NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, nil, false)

	result, err = nodeScheduler.Schedule(schedContext, jctx, node)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "could not find queue context")
	assert.Nil(t, result)

	// Create sctx with QueueB now included
	sctx = setUpSctx(t, []*api.Queue{queueA, queueB}, []*jobdb.Job{existingJob}, node.GetAllocatableResources())
	schedContext = FromSchedulingContext(sctx)
	schedContext.NodeDbTxn = nodeDbReadTxn
	result, err = nodeScheduler.Schedule(schedContext, jctx, node)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "could not find job context")
	assert.Nil(t, result)

	// Add existing jctx to sctx
	existingJctx := context.JobSchedulingContextFromJob(existingJob)
	_, err = sctx.AddJobSchedulingContext(existingJctx)
	assert.NoError(t, err)

	result, err = nodeScheduler.Schedule(schedContext, jctx, node)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no pod scheduling context exists on jctx")
	assert.Nil(t, result)

	// Add pctx to existing job jctx
	existingJctx.PodSchedulingContext = &context.PodSchedulingContext{
		ScheduledAtPriority: testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority,
		NodeId:              node.GetId(),
	}
	schedContext = FromSchedulingContext(sctx)
	schedContext.NodeDbTxn = nodeDbReadTxn
	result, err = nodeScheduler.Schedule(schedContext, jctx, node)
	assert.NoError(t, err)
	assert.True(t, result.scheduled)
}

func TestPreemptingNodeScheduler_IsJobPreemptionCandidate(t *testing.T) {
	running := createTestCpuJob("A", 1).WithQueued(false).WithNewRun("executor", "node", "node", testfixtures.TestPool, 0)
	tests := []struct {
		name     string
		job      *jobdb.Job
		expected bool
	}{
		{name: "a running preemptible job is a candidate", job: running, expected: true},
		{name: "a job in Stopping is not a candidate", job: running.WithUpdatedRun(running.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION})), expected: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, (&PreemptingNodeScheduler{}).isJobPreemptionCandidate(tc.job, nil))
		})
	}
}

func TestIsTooLargeToEvict(t *testing.T) {
	job := testfixtures.Test1Cpu4GiJob("test", testfixtures.PriorityClass1)

	limitLowerThanJob1 := testfixtures.CpuMem("1", "3Gi")
	limitLowerThanJob2 := testfixtures.CpuMem("0.5", "4Gi")
	limitLowerThanJob3 := testfixtures.CpuMem("0.5", "3Gi")
	limitEqualToJob := testfixtures.CpuMem("1", "4Gi")
	limitAboveJob1 := testfixtures.CpuMem("1", "8Gi")
	limitAboveJob2 := testfixtures.CpuMem("2", "4Gi")
	limitAboveJob3 := testfixtures.CpuMem("2", "8Gi")

	assert.False(t, isTooLargeToEvict(job, nil)) // Allow any job if no limit set
	assert.False(t, isTooLargeToEvict(job, &limitAboveJob1))
	assert.False(t, isTooLargeToEvict(job, &limitAboveJob2))
	assert.False(t, isTooLargeToEvict(job, &limitAboveJob3))
	assert.False(t, isTooLargeToEvict(job, &limitEqualToJob))
	assert.True(t, isTooLargeToEvict(job, &limitLowerThanJob1))
	assert.True(t, isTooLargeToEvict(job, &limitLowerThanJob2))
	assert.True(t, isTooLargeToEvict(job, &limitLowerThanJob3))
}

func TestSchedule_GangPreemption(t *testing.T) {
	// Each node holds an 8 CPU member of B's gang. A's 8 CPU job needs one
	// member's space, but preemption must account for both members.
	nodes := []*internaltypes.Node{
		testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{"cpu": pointer.MustParseResource("10")}),
		testfixtures.TestNode(testfixtures.TestPriorities, map[string]*resource.Quantity{"cpu": pointer.MustParseResource("10")}),
	}
	jobToSchedule := createTestCpuJob("A", 8)
	gang := testfixtures.WithGangAnnotationsJobs(createNTestCpuJob("B", 8, 2))
	priority := testfixtures.TestPriorityClasses[testfixtures.PriorityClass2].Priority
	maximumJobSize := testfixtures.CpuMem("8", "0")
	tests := map[string]struct {
		sibling               *jobdb.Job
		disableGangPreemption bool
		siblingEvicted        bool
		siblingStopping       bool
		higherPriority        bool
		expectPreemptions     int
	}{
		"preempt both members": {
			sibling: gang[1], expectPreemptions: 2,
		},
		"gang preemption disabled": {
			sibling: gang[1], disableGangPreemption: true,
		},
		"non-preemptible sibling prevents preemption": {
			sibling: gang[1].WithPriorityClass(testfixtures.TestPriorityClasses[testfixtures.PriorityClass2NonPreemptible]),
		},
		"higher-priority sibling prevents preemption": {
			sibling: gang[1], higherPriority: true,
		},
		"oversized sibling prevents preemption": {
			sibling: createTestCpuJob("B", 9).WithGangInfo(gang[1].GetGangInfo()),
		},
		"evicted sibling prevents preemption": {
			sibling: gang[1], siblingEvicted: true,
		},
		"a stopping sibling leaves the other member preemptible": {
			sibling: gang[1], siblingStopping: true, expectPreemptions: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodes := []*internaltypes.Node{
				nodes[0].DeepCopyNilKeys(), nodes[1].DeepCopyNilKeys(),
			}
			local := markedScheduledOnNode(gang[:1], nodes[0])[0]
			siblingPriority := priority
			if tc.higherPriority {
				siblingPriority = testfixtures.TestPriorityClasses[testfixtures.PriorityClass3].Priority
			}
			sibling := tc.sibling.WithNewRun(nodes[1].GetExecutor(), nodes[1].GetId(), nodes[1].GetName(), testfixtures.TestPool, siblingPriority)
			if tc.siblingStopping {
				sibling = sibling.WithQueued(false).WithUpdatedRun(sibling.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION}))
			}
			jobs := []*jobdb.Job{local, sibling}
			jobDb := testfixtures.NewJobDbWithJobs(jobs)
			nodeDb, err := NewNodeDb(testfixtures.TestSchedulingConfig())
			require.NoError(t, err)
			txn := nodeDb.Txn(true)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, jobs[:1], nodes[0]))
			var siblingJobs []*jobdb.Job
			if !sibling.InTerminalState() && !sibling.Queued() {
				siblingJobs = jobs[1:]
			}
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, siblingJobs, nodes[1]))
			if tc.siblingEvicted {
				evicted, err := nodeDb.EvictJobsFromNode(siblingJobs, nodes[1])
				require.NoError(t, err)
				require.NoError(t, nodeDb.UpsertWithTxn(txn, evicted))
			}
			txn.Commit()
			sctx := setUpSctx(t, []*api.Queue{queueA, queueB}, jobs, testfixtures.CpuMem("100", "2000Gi"))
			nodeScheduler := NewPreemptingNodeScheduler(jobDb.ReadTxn(), nodeDb, &maximumJobSize, !tc.disableGangPreemption)
			schedContext := FromSchedulingContext(sctx)
			schedContext.NodeDbTxn = nodeDb.Txn(false)
			defer schedContext.NodeDbTxn.Abort()

			result, err := nodeScheduler.Schedule(schedContext, context.JobSchedulingContextFromJob(jobToSchedule), nodes[0])
			require.NoError(t, err)
			assert.Equal(t, tc.expectPreemptions > 0, result.scheduled)
			if tc.expectPreemptions == 0 {
				assert.Empty(t, result.gangsToPreempt)
				return
			}
			require.Len(t, result.gangsToPreempt, 1)
			assert.Len(t, result.gangsToPreempt[0].jobs, tc.expectPreemptions)
			assert.InDelta(t, float64(tc.expectPreemptions)*0.08, result.schedulingCost, 1e-8)
			for _, jctx := range result.gangsToPreempt[0].jobs {
				assert.True(t, jctx.AssignedNode.HasJobAllocation(jctx.JobId))
			}
		})
	}
}

func NewNodeDb(config configuration.SchedulingConfig) (*nodedb.NodeDb, error) {
	nodeDb, err := nodedb.NewNodeDb(
		config.PriorityClasses,
		config.IndexedResources,
		config.IndexedTaints,
		config.IndexedNodeLabels,
		config.WellKnownNodeTypes,
		testfixtures.TestResourceListFactory,
	)
	if err != nil {
		return nil, err
	}
	return nodeDb, nil
}

func createTestCpuJob(queueName string, cpu int) *jobdb.Job {
	return createTestCpuJobWithPriorityClass(queueName, cpu, testfixtures.PriorityClass2)
}

func createTestCpuJobWithPriorityClass(queueName string, cpu int, priorityClassName string) *jobdb.Job {
	return testfixtures.TestJobWithResources(queueName, priorityClassName, v1.ResourceList{
		"cpu": resource.MustParse(strconv.Itoa(cpu)),
	})
}

func createNTestCpuJob(queueName string, cpu int, count int) []*jobdb.Job {
	result := make([]*jobdb.Job, 0, count)
	for i := 0; i < count; i++ {
		result = append(result, createTestCpuJob(queueName, cpu))
	}
	return result
}
