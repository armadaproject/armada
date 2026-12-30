package scheduling

import (
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	"golang.org/x/time/rate"
	v1 "k8s.io/api/core/v1"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	armadaconfiguration "github.com/armadaproject/armada/internal/common/constants"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/stringinterner"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	schedulerconstraints "github.com/armadaproject/armada/internal/scheduler/scheduling/constraints"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
)

func TestQueueScheduler(t *testing.T) {
	schedulingConfigWithPreferLargeJobDisabled := testfixtures.TestSchedulingConfig()
	schedulingConfigWithPreferLargeJobDisabled.EnablePreferLargeJobOrdering = false
	tests := map[string]struct {
		SchedulingConfig configuration.SchedulingConfig
		// Queues
		Queues []*api.Queue
		// Initial resource usage for all queues.
		InitialAllocatedByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList
		// Nodes to be considered by the scheduler.
		Nodes []*internaltypes.Node
		// Jobs to try scheduling.
		Jobs []*jobdb.Job
		// Indices of jobs expected to be scheduled.
		ExpectedScheduledIndices []int
		// Indices of jobs the scheduler should never have tried to schedule.
		ExpectedNeverAttemptedIndices []int
	}{
		"simple success": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 31),
		},
		"simple failure": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 33),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 31),
		},
		"multiple nodes": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			Nodes:                    testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 64),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 63),
		},
		"preempt lower-priority jobs": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1), testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 1)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 1),
		},
		"no preemption of higher-priority jobs": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass1, 1), testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 0),
		},
		"unschedulable jobs do not block schedulable jobs": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 10),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 11},
		},
		"MaximumSchedulingBurst": {
			SchedulingConfig: testfixtures.WithGlobalSchedulingRateLimiterConfig(10, 2, testfixtures.TestSchedulingConfig()),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 10),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 4),
			),
			Queues:                        testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices:      []int{0, 11},
			ExpectedNeverAttemptedIndices: []int{13, 14},
		},
		"MaximumPerQueueSchedulingBurst": {
			SchedulingConfig: testfixtures.WithPerQueueSchedulingLimiterConfig(10, 2, testfixtures.TestSchedulingConfig()),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 10),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 3),
				testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 1),
			),
			Queues:                        []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}},
			ExpectedScheduledIndices:      []int{0, 11, 14},
			ExpectedNeverAttemptedIndices: []int{13},
		},
		"MaximumSchedulingBurst is not exceeded by gangs": {
			SchedulingConfig: testfixtures.WithGlobalSchedulingRateLimiterConfig(10, 2, testfixtures.TestSchedulingConfig()),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1),
				testfixtures.WithGangAnnotationsJobs(
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
				),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 4},
		},
		"MaximumPerQueueSchedulingBurst is not exceeded by gangs": {
			SchedulingConfig: testfixtures.WithPerQueueSchedulingLimiterConfig(10, 2, testfixtures.TestSchedulingConfig()),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1),
				testfixtures.WithGangAnnotationsJobs(
					testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
				),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 4},
		},
		"MaximumResourceFractionToSchedule": {
			SchedulingConfig: testfixtures.WithRoundLimitsConfig(
				map[string]float64{"cpu": 0.5},
				testfixtures.TestSchedulingConfig(),
			),
			Queues:                        testfixtures.SingleQueuePriorityOne("A"),
			Nodes:                         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                          testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			ExpectedScheduledIndices:      testfixtures.IntRange(0, 16),
			ExpectedNeverAttemptedIndices: testfixtures.IntRange(17, 31),
		},
		"PerPriorityLimits": {
			SchedulingConfig: testfixtures.WithPerPriorityLimitsConfig(
				map[string]map[string]float64{
					testfixtures.PriorityClass0: {"cpu": 1.0 / 32.0},
					testfixtures.PriorityClass1: {"cpu": 2.0 / 32.0},
					testfixtures.PriorityClass2: {"cpu": 3.0 / 32.0},
					testfixtures.PriorityClass3: {"cpu": 4.0 / 32.0},
				},
				testfixtures.TestSchedulingConfig(),
			),
			Queues: testfixtures.SingleQueuePriorityOne("A"),
			Nodes:  testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 2),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 3),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass2, 3),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass2, 3),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass3, 4),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass3, 4),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			ExpectedScheduledIndices: armadaslices.Concatenate(
				testfixtures.IntRange(0, 0),
				testfixtures.IntRange(3, 4),
				testfixtures.IntRange(8, 10),
				testfixtures.IntRange(14, 17),
			),
		},
		"per queue, resource class, and pool cpu limit": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Queues: []*api.Queue{
				{
					Name:           "A",
					PriorityFactor: 1.0,
					ResourceLimitsByPriorityClassName: map[string]*api.PriorityClassResourceLimits{
						testfixtures.PriorityClass0: {
							MaximumResourceFractionByPool: map[string]*api.PriorityClassPoolResourceLimits{
								"pool": {
									MaximumResourceFraction: map[string]float64{"cpu": 0.5, "memory": 1.0},
								},
							},
						},
					},
				},
			},
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			ExpectedScheduledIndices: testfixtures.IntRange(0, 15),
		},
		"should scheduled largest job first - prioritiseLargerJobs enabled": {
			// Only schedule 1 to show which queue went first
			SchedulingConfig:              testfixtures.WithGlobalSchedulingRateLimiterConfig(1, 1, testfixtures.TestSchedulingConfig()),
			Nodes:                         testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                          armadaslices.Concatenate(testfixtures.N16Cpu128GiJobs("A", testfixtures.PriorityClass0, 32), testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32)),
			Queues:                        []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}},
			ExpectedScheduledIndices:      armadaslices.Concatenate(testfixtures.IntRange(0, 0)),
			ExpectedNeverAttemptedIndices: armadaslices.Concatenate(testfixtures.IntRange(1, 31), testfixtures.IntRange(33, 63)),
		},
		"should scheduled smallest job first - prioritiseLargerJobs disabled": {
			// Only schedule 1 to show which queue went first
			SchedulingConfig:         testfixtures.WithGlobalSchedulingRateLimiterConfig(1, 1, schedulingConfigWithPreferLargeJobDisabled),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N16Cpu128GiJobs("A", testfixtures.PriorityClass0, 32), testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32)),
			Queues:                   []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}},
			ExpectedScheduledIndices: armadaslices.Concatenate(testfixtures.IntRange(32, 32)),
			// Note queue A is never attempted
			ExpectedNeverAttemptedIndices: armadaslices.Concatenate(testfixtures.IntRange(0, 31), testfixtures.IntRange(34, 63)),
		},
		"fairness two queues": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32), testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32)),
			Queues:                   []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}},
			ExpectedScheduledIndices: armadaslices.Concatenate(testfixtures.IntRange(0, 15), testfixtures.IntRange(32, 47)),
		},
		"fairness three queues": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
				testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
				testfixtures.N1Cpu4GiJobs("C", testfixtures.PriorityClass0, 32),
			),
			Queues: []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}, {Name: "C", PriorityFactor: 1.0}},
			ExpectedScheduledIndices: armadaslices.Concatenate(
				testfixtures.IntRange(0, 10),
				testfixtures.IntRange(32, 42),
				testfixtures.IntRange(64, 73),
			),
		},
		"weighted fairness two queues": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 96),
				testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 96),
			),
			Queues: []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 2.0}},
			ExpectedScheduledIndices: armadaslices.Concatenate(
				testfixtures.IntRange(0, 63),
				testfixtures.IntRange(96, 127),
			),
		},
		"weighted fairness three queues": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 96),
				testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 96),
				testfixtures.N1Cpu4GiJobs("C", testfixtures.PriorityClass0, 96),
			),
			Queues: []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 2.0}, {Name: "C", PriorityFactor: 10.0}},
			ExpectedScheduledIndices: armadaslices.Concatenate(
				testfixtures.IntRange(0, 59),
				testfixtures.IntRange(96, 125),
				testfixtures.IntRange(192, 197),
			),
		},
		"fairness two queues with initial allocation": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
				testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			),
			Queues: []*api.Queue{{Name: "A", PriorityFactor: 1.0}, {Name: "B", PriorityFactor: 1.0}},
			InitialAllocatedByQueueAndPriorityClass: map[string]map[string]internaltypes.ResourceList{
				"A": {
					testfixtures.PriorityClass0: testfixtures.Cpu("100"),
				},
			},
			ExpectedScheduledIndices: testfixtures.IntRange(32, 63),
		},
		"node with no available capacity": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes: testfixtures.WithUsedResourcesNodes(
				0,
				testfixtures.Cpu("32"),
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: nil,
		},
		"node with some available capacity": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes: testfixtures.WithUsedResourcesNodes(
				0,
				testfixtures.Cpu("31"),
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			),
			Jobs:                     testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0},
		},
		"preempt used resources of lower-priority jobs": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes: testfixtures.WithUsedResourcesNodes(
				0,
				testfixtures.Cpu("32"),
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			),
			Jobs:                     testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass1, 1),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0},
		},
		"respect taints": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.NTainted32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1), testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{1},
		},
		"taints and tolerations": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.NTainted32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1), testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{1},
		},
		"Node selector": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes: armadaslices.Concatenate(
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{"foo": "foo"},
				),
			),
			Jobs:                     testfixtures.WithNodeSelectorJobs(map[string]string{"foo": "foo"}, testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 2)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0},
		},
		"taints and tolerations (indexed)": {
			SchedulingConfig:         testfixtures.WithIndexedTaintsConfig([]string{"largeJobsOnly"}, testfixtures.TestSchedulingConfig()),
			Nodes:                    testfixtures.NTainted32CpuNodes(1, testfixtures.TestPriorities),
			Jobs:                     armadaslices.Concatenate(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1), testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{1},
		},
		"Node selector (indexed)": {
			SchedulingConfig: testfixtures.WithIndexedNodeLabelsConfig([]string{"foo"}, testfixtures.TestSchedulingConfig()),
			Nodes: append(
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{"foo": "foo"},
				)...,
			),
			Jobs:                     testfixtures.WithNodeSelectorJobs(map[string]string{"foo": "foo"}, testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 2)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0},
		},
		"MaxQueueLookback": {
			SchedulingConfig: testfixtures.WithMaxQueueLookbackConfig(3, testfixtures.TestSchedulingConfig()),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 3),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
			),
			Queues:                        testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices:      []int{0},
			ExpectedNeverAttemptedIndices: []int{3, 4},
		},
		"gang success": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs:                     testfixtures.WithGangAnnotationsJobs(testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 2)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 1},
		},
		"non-consecutive gang success": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.WithAnnotationsJobs(map[string]string{
					armadaconfiguration.GangIdAnnotation:          "my-gang",
					armadaconfiguration.GangCardinalityAnnotation: "2",
				},
					testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.WithAnnotationsJobs(map[string]string{
					armadaconfiguration.GangIdAnnotation:          "my-gang",
					armadaconfiguration.GangCardinalityAnnotation: "2",
				},
					testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 1, 2},
		},
		"gang failure": {
			SchedulingConfig:         testfixtures.TestSchedulingConfig(),
			Nodes:                    testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs:                     testfixtures.WithGangAnnotationsJobs(testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 3)),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: nil,
		},
		"non-consecutive gang failure": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.WithGangJobDetails(testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1), "my-gang", 2, ""),
				testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 1),
				testfixtures.WithGangJobDetails(testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1), "my-gang", 2, ""),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{1},
		},
		"job priority": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes:            testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			Jobs: armadaslices.Concatenate(
				testfixtures.WithPriorityJobs(10, testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
				testfixtures.WithPriorityJobs(1, testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
				testfixtures.WithPriorityJobs(20, testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 1)),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{1},
		},
		"nodeAffinity node notIn": {
			SchedulingConfig: testfixtures.TestSchedulingConfig(),
			Nodes: armadaslices.Concatenate(
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{"key": "val1"},
				),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{"key": "val2"},
				),
				testfixtures.TestNodeFactory.AddLabels(
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					map[string]string{"key": "val3"},
				),
				testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
			),
			Jobs: armadaslices.Concatenate(
				testfixtures.WithNodeAffinityJobs(
					[]v1.NodeSelectorTerm{
						{
							MatchExpressions: []v1.NodeSelectorRequirement{
								{
									Key:      "key",
									Operator: v1.NodeSelectorOpNotIn,
									Values:   []string{"val1", "val2"},
								},
							},
						},
					},
					testfixtures.N32Cpu256GiJobsWithLargeJobToleration("A", testfixtures.PriorityClass0, 3),
				),
			),
			Queues:                   testfixtures.SingleQueuePriorityOne("A"),
			ExpectedScheduledIndices: []int{0, 1},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := NewNodeDb(tc.SchedulingConfig, stringinterner.New(1024))
			require.NoError(t, err)
			txn := nodeDb.Txn(true)
			for _, node := range tc.Nodes {
				err = nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node.DeepCopyNilKeys())
				require.NoError(t, err)
			}
			txn.Commit()

			totalResources := nodeDb.TotalKubernetesResources()

			queueNameToQueue := map[string]*api.Queue{}
			for _, q := range tc.Queues {
				queueNameToQueue[q.Name] = q
			}

			indexByJobId := make(map[string]int)
			for i, job := range tc.Jobs {
				if _, ok := queueNameToQueue[job.Queue()]; !ok {
					panic(fmt.Sprintf("queue %s does not exist", job.Queue()))
				}
				indexByJobId[job.Id()] = i
			}
			jobRepo := NewInMemoryJobRepository(testfixtures.TestPool, jobdb.JobPriorityComparer{})
			jobRepo.EnqueueMany(
				context.JobSchedulingContextsFromJobs(tc.Jobs),
			)

			fairnessCostProvider, err := fairness.NewDominantResourceFairness(
				totalResources,
				testfixtures.TestPool,
				tc.SchedulingConfig,
			)
			require.NoError(t, err)
			sctx := context.NewSchedulingContext(
				configuration.PoolConfig{Name: "pool"},
				fairnessCostProvider,
				rate.NewLimiter(
					rate.Limit(tc.SchedulingConfig.MaximumSchedulingRate),
					tc.SchedulingConfig.MaximumSchedulingBurst,
				),
				nil,
				totalResources,
				tc.SchedulingConfig.PriorityClasses,
			)
			for _, q := range tc.Queues {
				demand := testfixtures.TestResourceListFactory.MakeAllZero()
				for _, job := range tc.Jobs {
					if job.Queue() == q.Name {
						demand = demand.Add(job.AllResourceRequirements())
					}
				}
				weight := 1.0 / float64(q.PriorityFactor)
				err := sctx.AddQueueSchedulingContext(
					q.Name, weight, weight,
					tc.InitialAllocatedByQueueAndPriorityClass[q.Name],
					demand,
					demandAtDefaultPriorityClass(demand),
					internaltypes.ResourceList{},
					rate.NewLimiter(
						rate.Limit(tc.SchedulingConfig.MaximumPerQueueSchedulingRate),
						tc.SchedulingConfig.MaximumPerQueueSchedulingBurst,
					),
				)
				require.NoError(t, err)
			}
			sctx.UpdateFairShares()
			constraints := schedulerconstraints.NewSchedulingConstraints("pool", totalResources, tc.SchedulingConfig, tc.Queues)
			jobIteratorByQueue := make(map[string]JobContextIterator)
			for _, q := range tc.Queues {
				it := jobRepo.GetJobIterator(q.Name)
				jobIteratorByQueue[q.Name] = it
			}
			sch, err := NewQueueScheduler(
				sctx,
				constraints,
				testfixtures.TestEmptyFloatingResources,
				nodeDb, jobIteratorByQueue,
				false,
				false,
				tc.SchedulingConfig.EnablePreferLargeJobOrdering,
				tc.SchedulingConfig.GetPreemptCrossPoolJobsFirst(sctx.Pool),
				tc.SchedulingConfig.MaxQueueLookback,
				false,
				0,
				clock.RealClock{},
			)
			require.NoError(t, err)

			result, err := sch.Schedule(armadacontext.Background())
			require.NoError(t, err)

			// Check that the right jobs got scheduled.
			var actualScheduledIndices []int
			for _, jctx := range result.ScheduledJobs {
				actualScheduledIndices = append(
					actualScheduledIndices,
					indexByJobId[jctx.JobId],
				)
			}
			slices.Sort(actualScheduledIndices)
			assert.Equal(t, tc.ExpectedScheduledIndices, actualScheduledIndices, "actual scheduled indices does not match expected")

			// Check that the right job scheduling contexts were created.
			expectedScheduledIndicesByQueue := armadaslices.GroupByFunc(
				tc.ExpectedScheduledIndices,
				func(i int) string {
					return tc.Jobs[i].Queue()
				},
			)
			expectedSuccessfulOrNotAttemptedIndices := armadaslices.MapAndGroupByFuncs(
				armadaslices.Concatenate(tc.ExpectedScheduledIndices, tc.ExpectedNeverAttemptedIndices),
				func(i int) int { return i },
				func(_ int) bool { return true },
			)
			var expectedUnsuccessfulIndices []int
			for i := range tc.Jobs {
				if _, ok := expectedSuccessfulOrNotAttemptedIndices[i]; !ok {
					expectedUnsuccessfulIndices = append(expectedUnsuccessfulIndices, i)
				}
			}
			expectedUnsuccessfulIndicesByQueue := armadaslices.GroupByFunc(
				expectedUnsuccessfulIndices,
				func(i int) string {
					return tc.Jobs[i].Queue()
				},
			)
			actualSuccessfulIndicesByQueue := make(map[string][]int)
			actualUnsuccessfulIndicesByQueue := make(map[string][]int)

			queues := armadaslices.Unique(append(
				maps.Keys(sctx.QueueSchedulingContexts),
				maps.Keys(queueNameToQueue)...,
			))
			for _, queue := range queues {
				qctx := sctx.QueueSchedulingContexts[queue]
				require.NotNil(t, queue)

				is := armadaslices.Map(
					maps.Keys(qctx.SuccessfulJobSchedulingContexts),
					func(jobId string) int {
						return indexByJobId[jobId]
					},
				)
				if len(is) > 0 {
					slices.Sort(is)
					actualSuccessfulIndicesByQueue[queue] = is
				}

				is = armadaslices.Map(
					maps.Keys(qctx.UnsuccessfulJobSchedulingContexts),
					func(jobId string) int {
						return indexByJobId[jobId]
					},
				)
				if len(is) > 0 {
					slices.Sort(is)
					actualUnsuccessfulIndicesByQueue[queue] = is
				}
			}
			assert.Equal(t, expectedScheduledIndicesByQueue, actualSuccessfulIndicesByQueue, "actual successful scheduling contexts does not match expected")
			assert.Equal(t, expectedUnsuccessfulIndicesByQueue, actualUnsuccessfulIndicesByQueue, "actual unsuccessful scheduling contexts does not match expected")

			// Check that job scheduling contexts contain a node if and only if successful.
			// This node must be the same as in the result.
			for _, qctx := range sctx.QueueSchedulingContexts {
				for _, jctx := range qctx.SuccessfulJobSchedulingContexts {
					assert.NotNil(t, jctx.PodSchedulingContext)
				}
				for _, jctx := range qctx.UnsuccessfulJobSchedulingContexts {
					if jctx.PodSchedulingContext != nil {
						assert.Equal(t, "", jctx.PodSchedulingContext.NodeId)
					}
				}
			}

			// Check that each scheduled job was allocated a node.
			for _, jctx := range result.ScheduledJobs {
				nodeId := jctx.PodSchedulingContext.NodeId
				assert.NotEmpty(t, nodeId)

				node, err := nodeDb.GetNode(nodeId)
				require.NoError(t, err)
				assert.NotEmpty(t, node)

				// Check that the job can actually go onto this node.
				matches, reason, err := nodedb.StaticJobRequirementsMet(node, jctx)
				require.NoError(t, err)
				assert.Empty(t, reason)
				assert.True(t, matches)
			}

			// For jobs that could not be scheduled,
			// check that the number of excluded nodes equals the total number of nodes.
			for _, qctx := range sctx.QueueSchedulingContexts {
				for _, jctx := range qctx.UnsuccessfulJobSchedulingContexts {
					pctx := jctx.PodSchedulingContext
					if pctx == nil {
						// Skip jobs we never tried scheduling.
						continue
					}
					assert.Equal(t, nodeDb.NumNodes(), pctx.NumNodes)
					if !jctx.Job.IsInGang() {
						numExcludedNodes := 0
						for _, count := range pctx.NumExcludedNodesByReason {
							numExcludedNodes += count
						}
						assert.Equal(t, nodeDb.NumNodes(), numExcludedNodes)
					}
				}
			}

			// Check that we were given a termination reason.
			assert.NotEmpty(t, sch.schedulingContext.TerminationReason)
		})
	}
}

func TestQueueCandidateGangIteratorPQ_HomeBeforeAway(t *testing.T) {
	home := &QueueCandidateGangIteratorItem{queue: "q", proposedQueueCost: 100, priorityClassPriority: 1}
	away := &QueueCandidateGangIteratorItem{queue: context.CalculateAwayQueueName("q"), away: true, proposedQueueCost: 1, priorityClassPriority: 1000}

	// With the flag on, home sorts before away regardless of cost or priority-class priority.
	pq := QueueCandidateGangIteratorPQ{
		compareSchedulingPriority: true,
		preemptCrossPoolJobsFirst: true,
		items:                     []*QueueCandidateGangIteratorItem{home, away},
	}
	require.True(t, pq.Less(0, 1))
	require.False(t, pq.Less(1, 0))

	// With the flag off, the existing ordering (priority-class priority first) applies:
	// away has the higher priorityClassPriority (1000 > 1) so it wins.
	pq.preemptCrossPoolJobsFirst = false
	require.False(t, pq.Less(0, 1))
	require.True(t, pq.Less(1, 0))
}

func newQueueSchedulerSctx(t *testing.T, config configuration.SchedulingConfig, totalResources internaltypes.ResourceList, queues []string) *context.SchedulingContext {
	t.Helper()
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(totalResources, testfixtures.TestPool, config)
	require.NoError(t, err)
	sctx := context.NewSchedulingContext(
		configuration.PoolConfig{Name: "pool"},
		fairnessCostProvider,
		rate.NewLimiter(rate.Limit(config.MaximumSchedulingRate), config.MaximumSchedulingBurst),
		nil,
		totalResources,
		config.PriorityClasses,
	)
	for _, q := range queues {
		require.NoError(t, sctx.AddQueueSchedulingContext(
			q, 1, 1, nil,
			internaltypes.ResourceList{}, map[string]internaltypes.ResourceList{}, internaltypes.ResourceList{},
			rate.NewLimiter(rate.Limit(config.MaximumPerQueueSchedulingRate), config.MaximumPerQueueSchedulingBurst),
		))
	}
	sctx.UpdateFairShares()
	return sctx
}

func TestQueueScheduler_PreemptedJobsGetMarkedInSctx(t *testing.T) {
	config := testfixtures.TestSchedulingConfig()
	nodeDb, err := NewNodeDb(config, stringinterner.New(1024))
	require.NoError(t, err)

	// Fully allocate the node with a low-priority jobs in queue A.
	node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
	existingJobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32)
	txn := nodeDb.Txn(true)
	require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, existingJobs, node.DeepCopyNilKeys()))
	txn.Commit()

	// Evict the existing jobs and register them so they are candidates for fair-share preemption.
	dbNode, err := nodeDb.GetNode(node.GetId())
	require.NoError(t, err)
	evictedNode, err := nodeDb.EvictJobsFromNode(existingJobs, dbNode)
	require.NoError(t, err)
	txn = nodeDb.Txn(true)
	require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
	evictedJctxByJobId := make(map[string]*context.JobSchedulingContext, len(existingJobs))
	for i, job := range existingJobs {
		evictedJctx := context.JobSchedulingContextFromJob(job)
		evictedJctx.SetAssignedNode(evictedNode)
		evictedJctxByJobId[job.Id()] = evictedJctx
		require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
	}
	txn.Commit()

	sctx := newQueueSchedulerSctx(t, config, nodeDb.TotalKubernetesResources(), []string{"A", "B"})
	constraints := schedulerconstraints.NewSchedulingConstraints("pool", nodeDb.TotalKubernetesResources(), config,
		[]*api.Queue{{Name: "A"}, {Name: "B"}})

	// New job must preempt one of the existing jobs to fit on
	job := testfixtures.Test1Cpu4GiJob("B", testfixtures.PriorityClass1)
	jobRepo := NewInMemoryJobRepository(testfixtures.TestPool, jobdb.JobPriorityComparer{})
	jobRepo.EnqueueMany(context.JobSchedulingContextsFromJobs([]*jobdb.Job{job}))
	jobIteratorByQueue := map[string]JobContextIterator{
		"A": jobRepo.GetJobIterator("A"),
		"B": jobRepo.GetJobIterator("B"),
	}

	sch, err := NewQueueScheduler(sctx, constraints, testfixtures.TestEmptyFloatingResources, nodeDb, jobIteratorByQueue, false, true, config.EnablePreferLargeJobOrdering, true, config.MaxQueueLookback, false, 0, clock.RealClock{})
	require.NoError(t, err)

	result, err := sch.Schedule(armadacontext.Background())
	require.NoError(t, err)

	require.Len(t, result.ScheduledJobs, 1)
	require.Equal(t, job.Id(), result.ScheduledJobs[0].JobId)

	// Exactly one incumbent should be preempted, marked in both the jctx and the sctx.
	preemptedCount := 0
	for jobId, evictedJctx := range evictedJctxByJobId {
		markedInSctx := sctx.IsJobPreempted(jobId)
		markedInJctx := evictedJctx.GetPreemptingJob() != nil
		require.Equal(t, markedInSctx, markedInJctx, "sctx and jctx preemption marking disagree for job %s", jobId)
		if markedInJctx {
			preemptedCount++
			require.Equal(t, job.Id(), evictedJctx.GetPreemptingJob().Id())
		}
	}
	require.Equal(t, 1, preemptedCount, "expected exactly one incumbent to be preempted")
}

func TestQueueScheduler_PreemptionRateLimit(t *testing.T) {
	tests := map[string]struct {
		node *internaltypes.Node
		// These will all be evicted
		existingJobsQueueA []*jobdb.Job
		// These will all be evicted
		existingJobsQueueB []*jobdb.Job
		// New jobs to try scheduling
		newJobsQueueB                  []*jobdb.Job
		rateLimit                      *rate.Limiter
		expectedNumberNewJobsScheduled int
		expectedNumberPreemptedJobs    int
	}{
		"exhausted limit, full node: new job cannot preempt": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      rate.NewLimiter(rate.Limit(0), 0),
			expectedNumberNewJobsScheduled: 0,
			expectedNumberPreemptedJobs:    0,
		},
		"exhausted limit, free space: new job scheduled without preemption": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 31),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      rate.NewLimiter(rate.Limit(0), 0),
			expectedNumberNewJobsScheduled: 1,
			expectedNumberPreemptedJobs:    0,
		},
		"limited rate limit, full node: limited new jobs preempt via fairshare": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      rate.NewLimiter(rate.Limit(5), 5),
			expectedNumberNewJobsScheduled: 5,
			expectedNumberPreemptedJobs:    5,
		},
		"limited rate limit, partially full node: new jobs fill space perform limited fairshare preemption": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 31),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      rate.NewLimiter(rate.Limit(5), 5),
			expectedNumberNewJobsScheduled: 6,
			expectedNumberPreemptedJobs:    5,
		},
		"limited rate limit, queue with mix of new + evicted jobs - partially full node: new jobs fill space perform limited fairshare preemption": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 25),
			existingJobsQueueB:             testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 5),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      rate.NewLimiter(rate.Limit(5), 5),
			expectedNumberNewJobsScheduled: 7,
			expectedNumberPreemptedJobs:    5,
		},
		"unlimited rate limit, full node: new job preempts via fairshare": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 32),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      nil,
			expectedNumberNewJobsScheduled: 16,
			expectedNumberPreemptedJobs:    16,
		},
		"unlimited rate limit - queue with mix of new + evicted jobs - new job preempts via fairshare": {
			node:                           testfixtures.Test32CpuNode(testfixtures.TestPriorities),
			existingJobsQueueA:             testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 22),
			existingJobsQueueB:             testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 10),
			newJobsQueueB:                  testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass0, 32),
			rateLimit:                      nil,
			expectedNumberNewJobsScheduled: 6,
			expectedNumberPreemptedJobs:    6,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			config := testfixtures.TestSchedulingConfig()
			nodeDb, err := NewNodeDb(config, stringinterner.New(1024))
			require.NoError(t, err)

			existingJobs := append(tc.existingJobsQueueA, tc.existingJobsQueueB...)
			// candidates for fair-share preemption / rescheduling.
			txn := nodeDb.Txn(true)
			require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, existingJobs, tc.node))
			txn.Commit()

			dbNode, err := nodeDb.GetNode(tc.node.GetId())
			require.NoError(t, err)
			evictedNode, err := nodeDb.EvictJobsFromNode(existingJobs, dbNode)
			require.NoError(t, err)
			txn = nodeDb.Txn(true)
			require.NoError(t, nodeDb.UpsertWithTxn(txn, evictedNode))
			evictedJctxs := make([]*context.JobSchedulingContext, len(existingJobs))
			evictedJctxByQueue := make(map[string][]*context.JobSchedulingContext, 2)
			for i, job := range existingJobs {
				evictedJctx := context.JobSchedulingContextFromJob(job)
				evictedJctx.SetAssignedNode(evictedNode)
				evictedJctx.IsEvicted = true
				evictedJctxs[i] = evictedJctx
				evictedJctxByQueue[evictedJctx.Job.Queue()] = append(evictedJctxByQueue[evictedJctx.Job.Queue()], evictedJctx)
				require.NoError(t, nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, evictedJctx))
			}
			txn.Commit()

			sctx := newQueueSchedulerSctx(t, config, nodeDb.TotalKubernetesResources(), []string{"A", "B"})
			sctx.FairsharePreemptionLimiter = tc.rateLimit

			constraints := schedulerconstraints.NewSchedulingConstraints("pool", nodeDb.TotalKubernetesResources(), config,
				[]*api.Queue{{Name: "A"}, {Name: "B"}})

			evictedRepoA := NewInMemoryJobIterator(evictedJctxByQueue["A"])
			evictedRepoB := NewInMemoryJobIterator(evictedJctxByQueue["B"])

			newRepo := newMockJobRepository()
			newRepo.EnqueueMany(tc.newJobsQueueB)
			jobIteratorByQueue := map[string]JobContextIterator{
				"A": evictedRepoA,
				"B": NewMultiJobsIterator(evictedRepoB, newRepo.GetJobIterator("B")),
			}

			sch, err := NewQueueScheduler(sctx, constraints, testfixtures.TestEmptyFloatingResources, nodeDb, jobIteratorByQueue, false, true, config.EnablePreferLargeJobOrdering, true, config.MaxQueueLookback, false, 0, clock.RealClock{})
			require.NoError(t, err)

			result, err := sch.Schedule(armadacontext.Background())
			require.NoError(t, err)

			newJobsScheduled := 0
			for _, job := range result.ScheduledJobs {
				if !job.IsEvicted {
					newJobsScheduled++
				}
			}
			assert.Equal(t, tc.expectedNumberNewJobsScheduled, newJobsScheduled)

			numberPreemptedJobs := 0
			for _, jctx := range evictedJctxs {
				if jctx.GetPreemptingJob() != nil {
					numberPreemptedJobs++
				}
			}
			assert.Equal(t, tc.expectedNumberPreemptedJobs, numberPreemptedJobs)
		})
	}
}

func TestQueueScheduler_SkipsPreemptedCandidate(t *testing.T) {
	config := testfixtures.TestSchedulingConfig()
	nodeDb, err := NewNodeDb(config, stringinterner.New(1024))
	require.NoError(t, err)

	txn := nodeDb.Txn(true)
	require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, testfixtures.Test32CpuNode(testfixtures.TestPriorities)))
	txn.Commit()

	sctx := newQueueSchedulerSctx(t, config, nodeDb.TotalKubernetesResources(), []string{"A"})
	constraints := schedulerconstraints.NewSchedulingConstraints("pool", nodeDb.TotalKubernetesResources(), config,
		[]*api.Queue{{Name: "A"}})

	jobs := testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass0, 2)
	jctxs := context.JobSchedulingContextsFromJobs(jobs)
	// Mark the first job as already preempted this round; it must not be re-scheduled.
	sctx.MarkJobPreempted(jobs[0].Id())

	jobRepo := NewInMemoryJobRepository(testfixtures.TestPool, jobdb.JobPriorityComparer{})
	jobRepo.EnqueueMany(jctxs)
	jobIteratorByQueue := map[string]JobContextIterator{"A": jobRepo.GetJobIterator("A")}

	sch, err := NewQueueScheduler(sctx, constraints, testfixtures.TestEmptyFloatingResources, nodeDb, jobIteratorByQueue, false, false, config.EnablePreferLargeJobOrdering, true, config.MaxQueueLookback, false, 0, clock.RealClock{})
	require.NoError(t, err)

	result, err := sch.Schedule(armadacontext.Background())
	require.NoError(t, err)

	assert.Len(t, result.ScheduledJobs, 1)
	require.Equal(t, jobs[1].Id(), result.ScheduledJobs[0].JobId)
}

func NewNodeDb(config configuration.SchedulingConfig, stringInterner *stringinterner.StringInterner) (*nodedb.NodeDb, error) {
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

func TestQueueCandidateGangIteratorPQ_Ordering_BelowFairShare_EvenCurrentCost(t *testing.T) {
	queueA := &QueueCandidateGangIteratorItem{
		queue:             "A",
		proposedQueueCost: 2,
		currentQueueCost:  0,
		queueBudget:       5,
		itemSize:          2,
	}
	queueB := &QueueCandidateGangIteratorItem{
		queue:             "B",
		proposedQueueCost: 3,
		currentQueueCost:  0,
		queueBudget:       5,
		itemSize:          3,
	}
	queueC := &QueueCandidateGangIteratorItem{
		queue:             "C",
		proposedQueueCost: 1,
		currentQueueCost:  0,
		queueBudget:       5,
		itemSize:          1,
	}
	pq := &QueueCandidateGangIteratorPQ{prioritiseLargerJobs: true, items: []*QueueCandidateGangIteratorItem{queueA, queueB, queueC}}

	sort.Sort(pq)
	// Should be in order of biggest job as currentQueueCosts are all equal
	expectedOrder := []*QueueCandidateGangIteratorItem{queueB, queueA, queueC}
	assert.Equal(t, expectedOrder, pq.items)
}

func TestQueueCandidateGangIteratorPQ_Ordering_BelowFairShare_UnevenCurrentCost(t *testing.T) {
	queueA := &QueueCandidateGangIteratorItem{
		queue:             "A",
		proposedQueueCost: 4,
		currentQueueCost:  2,
		queueBudget:       5,
		itemSize:          2,
	}
	queueB := &QueueCandidateGangIteratorItem{
		queue:             "B",
		proposedQueueCost: 3,
		currentQueueCost:  2,
		queueBudget:       5,
		itemSize:          1,
	}
	queueC := &QueueCandidateGangIteratorItem{
		queue:             "C",
		proposedQueueCost: 2,
		currentQueueCost:  1,
		queueBudget:       5,
		itemSize:          1,
	}
	pq := &QueueCandidateGangIteratorPQ{prioritiseLargerJobs: true, items: []*QueueCandidateGangIteratorItem{queueA, queueB, queueC}}

	sort.Sort(pq)
	// Should be in order lowest current queue cost, then when current queue cost is equal it should be in order of largest job
	expectedOrder := []*QueueCandidateGangIteratorItem{queueC, queueA, queueB}
	assert.Equal(t, expectedOrder, pq.items)
}

func TestQueueCandidateGangIteratorPQ_Ordering_AboveFairShare(t *testing.T) {
	queueA := &QueueCandidateGangIteratorItem{
		queue:             "A",
		proposedQueueCost: 8,
		currentQueueCost:  6,
		queueBudget:       5,
		itemSize:          2,
	}
	queueB := &QueueCandidateGangIteratorItem{
		queue:             "B",
		proposedQueueCost: 7,
		currentQueueCost:  4,
		queueBudget:       5,
		itemSize:          3,
	}
	queueC := &QueueCandidateGangIteratorItem{
		queue:             "C",
		proposedQueueCost: 9,
		currentQueueCost:  8,
		queueBudget:       5,
		itemSize:          1,
	}
	pq := &QueueCandidateGangIteratorPQ{prioritiseLargerJobs: true, items: []*QueueCandidateGangIteratorItem{queueA, queueB, queueC}}

	sort.Sort(pq)
	// Should be in order of smallest amount over their fairshare
	expectedOrder := []*QueueCandidateGangIteratorItem{queueB, queueA, queueC}
	assert.Equal(t, expectedOrder, pq.items)
}

func TestQueueCandidateGangIteratorPQ_Ordering_MixedFairShare(t *testing.T) {
	aboveFairShare := &QueueCandidateGangIteratorItem{
		queue:             "A",
		proposedQueueCost: 8,
		currentQueueCost:  6,
		queueBudget:       5,
		itemSize:          2,
	}
	belowFairShare := &QueueCandidateGangIteratorItem{
		queue:             "B",
		proposedQueueCost: 3,
		currentQueueCost:  2,
		queueBudget:       5,
		itemSize:          1,
	}
	pq := &QueueCandidateGangIteratorPQ{prioritiseLargerJobs: true, items: []*QueueCandidateGangIteratorItem{aboveFairShare, belowFairShare}}

	sort.Sort(pq)
	expectedOrder := []*QueueCandidateGangIteratorItem{belowFairShare, aboveFairShare}
	assert.Equal(t, expectedOrder, pq.items)
}

func TestQueueCandidateGangIteratorPQ_Fallback(t *testing.T) {
	queueA := &QueueCandidateGangIteratorItem{
		queue: "A",
	}
	queueB := &QueueCandidateGangIteratorItem{
		queue: "B",
	}
	queueC := &QueueCandidateGangIteratorItem{
		queue: "C",
	}
	pq := &QueueCandidateGangIteratorPQ{prioritiseLargerJobs: true, items: []*QueueCandidateGangIteratorItem{queueB, queueC, queueA}}

	sort.Sort(pq)
	// Will fallback to ordering by queue name in the case all queues are the same sizes etc
	expectedOrder := []*QueueCandidateGangIteratorItem{queueA, queueB, queueC}
	assert.Equal(t, expectedOrder, pq.items)
}

func TestQueueCandidateGangIteratorPQ_Ordering_SchedulingPriority(t *testing.T) {
	queueA := &QueueCandidateGangIteratorItem{
		queue:                 "A",
		schedulingPriority:    29000,
		priorityClassPriority: 30000,
	}
	queueB := &QueueCandidateGangIteratorItem{
		queue:                 "B",
		schedulingPriority:    30000,
		priorityClassPriority: 30000,
	}

	tests := map[string]struct {
		shouldCompareSchedulingPriority bool
		expectedOrder                   []*QueueCandidateGangIteratorItem
	}{
		"compares scheduling priority": {
			shouldCompareSchedulingPriority: true,
			expectedOrder:                   []*QueueCandidateGangIteratorItem{queueB, queueA},
		},
		"ignores scheduling priority": {
			shouldCompareSchedulingPriority: false,
			expectedOrder:                   []*QueueCandidateGangIteratorItem{queueA, queueB},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pq := &QueueCandidateGangIteratorPQ{
				prioritiseLargerJobs:      true,
				compareSchedulingPriority: tc.shouldCompareSchedulingPriority,
				items:                     []*QueueCandidateGangIteratorItem{queueA, queueB},
			}

			sort.Sort(pq)
			assert.Equal(t, tc.expectedOrder, pq.items)
		})
	}
}

type timeoutTestSetup struct {
	config      configuration.SchedulingConfig
	nodeDb      *nodedb.NodeDb
	sctx        *context.SchedulingContext
	constraints schedulerconstraints.SchedulingConstraints
}

func setupTimeoutTest(t *testing.T, queues []*api.Queue, jobsByQueue map[string][]*jobdb.Job, numNodes int, globalTimeout time.Duration, queueTimeout time.Duration) *timeoutTestSetup {
	t.Helper()
	config := testfixtures.TestSchedulingConfig()
	config.MaxNewJobSchedulingDuration = globalTimeout
	config.MaxNewJobSchedulingDurationPerQueue = queueTimeout

	nodeDb, err := NewNodeDb(config, stringinterner.New(1024))
	require.NoError(t, err)

	txn := nodeDb.Txn(true)
	for _, node := range testfixtures.N32CpuNodes(numNodes, testfixtures.TestPriorities) {
		require.NoError(t, nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, nil, node.DeepCopyNilKeys()))
	}
	txn.Commit()
	totalResources := nodeDb.TotalKubernetesResources()

	fairnessCostProvider, err := fairness.NewDominantResourceFairness(totalResources, testfixtures.TestPool, config)
	require.NoError(t, err)

	sctx := context.NewSchedulingContext(
		*config.GetPoolConfig(testfixtures.TestPool),
		fairnessCostProvider,
		rate.NewLimiter(rate.Limit(config.MaximumSchedulingRate), config.MaximumSchedulingBurst),
		nil,
		totalResources,
		config.PriorityClasses,
	)

	for _, queue := range queues {
		jobs := jobsByQueue[queue.Name]
		demand := testfixtures.TestResourceListFactory.MakeAllZero()
		for _, job := range jobs {
			demand = demand.Add(job.AllResourceRequirements())
		}
		err = sctx.AddQueueSchedulingContext(
			queue.Name, queue.PriorityFactor, queue.PriorityFactor,
			nil, demand, demandAtDefaultPriorityClass(demand), internaltypes.ResourceList{},
			rate.NewLimiter(rate.Limit(config.MaximumPerQueueSchedulingRate), config.MaximumPerQueueSchedulingBurst),
		)
		require.NoError(t, err)
	}

	constraints := schedulerconstraints.NewSchedulingConstraints(testfixtures.TestPool, totalResources, config, queues)

	return &timeoutTestSetup{
		config:      config,
		nodeDb:      nodeDb,
		sctx:        sctx,
		constraints: constraints,
	}
}

func markJobsAsEvicted(jctxs []*context.JobSchedulingContext) {
	for _, jctx := range jctxs {
		jctx.IsEvicted = true
	}
}

func (s *timeoutTestSetup) createScheduler(clk clock.Clock, jobIteratorsByQueue map[string]JobContextIterator) (*QueueScheduler, error) {
	return NewQueueScheduler(
		s.sctx, s.constraints, nil, s.nodeDb, jobIteratorsByQueue,
		false, false, true, false, s.config.MaxQueueLookback, false, 0,
		clk,
	)
}

func createJobRepoWithJobs(jctxs ...[]*context.JobSchedulingContext) *InMemoryJobRepository {
	jobRepo := NewInMemoryJobRepository(testfixtures.TestPool, jobdb.JobPriorityComparer{})
	for _, batch := range jctxs {
		jobRepo.EnqueueMany(batch)
	}
	return jobRepo
}

func TestQueuedGangIterator(t *testing.T) {
	tests := map[string]struct {
		jctxs                 []*context.JobSchedulingContext
		maxLookback           uint
		onlyYieldEvicted      bool
		expectReturnedIndexes []int
	}{
		"iterates all jobs": {
			jctxs: []*context.JobSchedulingContext{
				createJctx(false),
				createJctx(false),
				createJctx(true),
			},
			maxLookback:           1000,
			expectReturnedIndexes: []int{0, 1, 2},
		},
		"max lookback": {
			jctxs: []*context.JobSchedulingContext{
				createJctx(false),
				createJctx(false),
				createJctx(false),
				createJctx(false),
			},
			maxLookback:           2,
			expectReturnedIndexes: []int{0, 1},
		},
		"max lookback - still returns all evicted jobs": {
			jctxs: []*context.JobSchedulingContext{
				createJctx(false),
				createJctx(false),
				createJctx(true),
				createJctx(true),
			},
			maxLookback:           1,
			expectReturnedIndexes: []int{0, 2, 3},
		},
		"only yield evicted": {
			jctxs: []*context.JobSchedulingContext{
				createJctx(false),
				createJctx(true),
				createJctx(true),
				createJctx(false),
			},
			maxLookback:           1000,
			onlyYieldEvicted:      true,
			expectReturnedIndexes: []int{1, 2},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
			it := NewQueuedGangIterator(sctx, "A", NewInMemoryJobIterator(tc.jctxs), tc.maxLookback, false)
			if tc.onlyYieldEvicted {
				it.OnlyYieldEvicted()
			}

			expected := []string{}
			for _, index := range tc.expectReturnedIndexes {
				expected = append(expected, tc.jctxs[index].JobId)
			}

			result := make([]string, 0)
			for {
				gctx, err := it.Peek()
				require.NoError(t, err)
				if gctx == nil {
					break
				}
				assert.Len(t, gctx.JobSchedulingContexts, 1)
				result = append(result, gctx.JobSchedulingContexts[0].Job.Id())
				it.Clear()
			}

			assert.Equal(t, expected, result)
		})
	}
}

func TestQueuedGangIterator_MaxLookbackSetsQueueTerminationReason(t *testing.T) {
	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
	qctx := &context.QueueSchedulingContext{Queue: "A"}
	sctx.QueueSchedulingContexts["A"] = qctx

	it := NewQueuedGangIterator(sctx, "A", NewInMemoryJobIterator([]*context.JobSchedulingContext{createJctx(false), createJctx(false)}), 1, false)
	gctx, err := it.Peek()
	require.NoError(t, err)
	require.NotNil(t, gctx)
	it.Clear()

	gctx, err = it.Peek()
	require.NoError(t, err)
	assert.Nil(t, gctx)
	assert.Equal(t, QueueMaxLookbackTerminationReason, qctx.TerminationReason)
}

func TestQueuedGangIterator_PreservesCachedFailureDiagnostics(t *testing.T) {
	jctxs := context.JobSchedulingContextsFromJobs(testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 2))
	first, next := jctxs[0], jctxs[1]
	require.Equal(t, first.Job.SchedulingKey(), next.Job.SchedulingKey())
	first.UnschedulableReason = schedulerconstraints.JobDoesNotFitUnschedulableReason
	first.PodSchedulingContext = &context.PodSchedulingContext{
		NumNodes:                 2,
		NumExcludedNodesByReason: map[string]int{"node selector mismatch": 2},
	}
	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: testfixtures.TestPool}, nil, nil, nil, testfixtures.CpuMem("100", "500Gi"), testfixtures.TestPriorityClasses)
	require.NoError(t, sctx.AddQueueSchedulingContext("A", 1, 1, nil, internaltypes.ResourceList{}, map[string]internaltypes.ResourceList{}, internaltypes.ResourceList{}, nil))
	sctx.UnfeasibleSchedulingKeys[first.Job.SchedulingKey()] = first

	it := NewQueuedGangIterator(sctx, "A", NewInMemoryJobIterator(jctxs[1:]), 100, true)
	gctx, err := it.Peek()
	require.NoError(t, err)
	assert.Nil(t, gctx)
	assert.Equal(t, first.UnschedulableReason, next.UnschedulableReason)
	require.NotNil(t, next.PodSchedulingContext)
	assert.Equal(t, 2, next.PodSchedulingContext.NumNodes)
	assert.Equal(t, map[string]int{"node selector mismatch": 2}, next.PodSchedulingContext.NumExcludedNodesByReason)
	qctx := sctx.QueueSchedulingContexts["A"]
	assert.Equal(t, next, qctx.UnsuccessfulJobSchedulingContexts[next.JobId])
	assert.Empty(t, qctx.SuccessfulJobSchedulingContexts)
	assert.Zero(t, sctx.NumScheduledJobs)
}

func TestQueuedGangIterator_OnlyYieldEvicted_TopItemEvicted(t *testing.T) {
	jctxs := []*context.JobSchedulingContext{
		createJctx(true),
		createJctx(true),
		createJctx(true),
	}

	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
	it := NewQueuedGangIterator(sctx, "A", NewInMemoryJobIterator(jctxs), 1, false)

	gctx, err := it.Peek()
	require.NoError(t, err)
	assert.Len(t, gctx.JobSchedulingContexts, 1)
	assert.Equal(t, jctxs[0].JobId, gctx.JobSchedulingContexts[0].JobId)

	it.OnlyYieldEvicted()

	// No change expected as first job is evicted
	gctx, err = it.Peek()
	require.NoError(t, err)
	assert.Len(t, gctx.JobSchedulingContexts, 1)
	assert.Equal(t, jctxs[0].JobId, gctx.JobSchedulingContexts[0].JobId)
}

func TestQueuedGangIterator_OnlyYieldEvicted_TopItemNonEvicted(t *testing.T) {
	jctxs := []*context.JobSchedulingContext{
		createJctx(false),
		createJctx(true),
		createJctx(true),
	}

	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
	it := NewQueuedGangIterator(sctx, "A", NewInMemoryJobIterator(jctxs), 1, false)

	gctx, err := it.Peek()
	require.NoError(t, err)
	assert.Len(t, gctx.JobSchedulingContexts, 1)
	assert.Equal(t, jctxs[0].JobId, gctx.JobSchedulingContexts[0].JobId)

	it.OnlyYieldEvicted()

	gctx, err = it.Peek()
	require.NoError(t, err)
	assert.Len(t, gctx.JobSchedulingContexts, 1)
	assert.Equal(t, jctxs[1].JobId, gctx.JobSchedulingContexts[0].JobId)
}

func TestQueuedGangIterator_ResumeNonEvicted(t *testing.T) {
	evictedJob := testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0)
	evictedJctx := context.JobSchedulingContextFromJob(evictedJob)
	evictedJctx.IsEvicted = true
	evictedIt := NewInMemoryJobIterator([]*context.JobSchedulingContext{evictedJctx})

	newRepo := newMockJobRepository()
	newJob := jobFromPodSpec("A", testfixtures.N1CpuPodReqs(1)[0])
	newRepo.Enqueue(newJob)
	newIt := NewQueuedJobsIterator("A", testfixtures.TestPool, jobdb.FairShareOrder, newRepo)

	combined := NewMultiJobsIterator(evictedIt, newIt)

	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
	it := NewQueuedGangIterator(sctx, "A", combined, 0, false)

	// Peek gives evicted job prior to only yield evicted
	gctx, err := it.Peek()
	require.NoError(t, err)
	assert.Equal(t, evictedJob.Id(), gctx.JobSchedulingContexts[0].JobId)

	// Evicted-only mode: only the evicted job is yielded, the new job is paused.
	it.OnlyYieldEvicted()
	gctx, err = it.Peek()
	require.NoError(t, err)
	require.NotNil(t, gctx)
	assert.Equal(t, evictedJob.Id(), gctx.JobSchedulingContexts[0].JobId)
	it.Clear()
	gctx, err = it.Peek()
	require.NoError(t, err)
	assert.Nil(t, gctx, "new job must stay paused while in evicted-only mode")

	// Resume: the paused new job is now yielded.
	it.ResumeNonEvicted()
	gctx, err = it.Peek()
	require.NoError(t, err)
	require.NotNil(t, gctx)
	assert.Equal(t, newJob.Id(), gctx.JobSchedulingContexts[0].JobId)
}

func TestQueuedGangIterator_ResumeNonEvicted_NoEvicted(t *testing.T) {
	evictedIt := NewInMemoryJobIterator([]*context.JobSchedulingContext{})

	newRepo := newMockJobRepository()
	newJob := jobFromPodSpec("A", testfixtures.N1CpuPodReqs(1)[0])
	newRepo.Enqueue(newJob)
	newIt := NewQueuedJobsIterator("A", testfixtures.TestPool, jobdb.FairShareOrder, newRepo)

	combined := NewMultiJobsIterator(evictedIt, newIt)

	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)
	it := NewQueuedGangIterator(sctx, "A", combined, 0, false)

	// Peek gives new job prior to only yield evicted
	gctx, err := it.Peek()
	require.NoError(t, err)
	assert.Equal(t, newJob.Id(), gctx.JobSchedulingContexts[0].JobId)

	// Evicted-only mode: only the evicted job is yielded, the new job is paused.
	it.OnlyYieldEvicted()
	gctx, err = it.Peek()
	require.NoError(t, err)
	assert.Nil(t, gctx, "new job must stay paused while in evicted-only mode")

	// Resume: the paused new job is now yielded.
	it.ResumeNonEvicted()
	gctx, err = it.Peek()
	require.NoError(t, err)
	require.NotNil(t, gctx)
	assert.Equal(t, newJob.Id(), gctx.JobSchedulingContexts[0].JobId)
}

func createJctx(evicted bool) *context.JobSchedulingContext {
	job := testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0)
	jctx := context.JobSchedulingContextFromJob(job)
	jctx.IsEvicted = evicted
	return jctx
}

func createGangJctx(gangId string, cardinality int) *context.JobSchedulingContext {
	job := testfixtures.Test1Cpu4GiJob("A", testfixtures.PriorityClass0).
		WithGangInfo(jobdb.CreateGangInfo(gangId, cardinality, ""))
	jctx := context.JobSchedulingContextFromJob(job)
	jctx.IsEvicted = true
	return jctx
}

func TestGangContainsPreemptedJob(t *testing.T) {
	sctx := context.NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, testfixtures.TestResourceListFactory.MakeAllZero(), testfixtures.TestPriorityClasses)

	gangJob1 := createGangJctx("gang-1", 2)
	gangJob2 := createGangJctx("gang-1", 2)
	standalone := createJctx(true)

	// No preempted jobs registered: nothing is skipped.
	assert.False(t, gangContainsPreemptedJob(sctx, []*context.JobSchedulingContext{gangJob1, gangJob2}))
	assert.False(t, gangContainsPreemptedJob(sctx, []*context.JobSchedulingContext{standalone}))

	// A gang with any preempted member is considered preempted
	sctx.MarkJobPreempted(gangJob1.JobId)
	assert.True(t, gangContainsPreemptedJob(sctx, []*context.JobSchedulingContext{gangJob1, gangJob2}))
	assert.False(t, gangContainsPreemptedJob(sctx, []*context.JobSchedulingContext{standalone}))

	// A preempted standalone job marked as preempted is considered preempted
	sctx.MarkJobPreempted(standalone.JobId)
	assert.True(t, gangContainsPreemptedJob(sctx, []*context.JobSchedulingContext{standalone}))
}

func TestQueueSchedulerTimeouts(t *testing.T) {
	tests := map[string]struct {
		globalSoftTimeout            time.Duration
		queueSoftTimeout             time.Duration
		queues                       []*api.Queue
		cancelContext                bool
		expectError                  bool
		expectedNewJobsScheduled     map[string]int
		expectedEvictedJobsScheduled map[string]int
	}{
		"global soft timeout exceeded": {
			globalSoftTimeout: 1 * time.Nanosecond,
			queues: []*api.Queue{
				{Name: "A", PriorityFactor: 100},
				{Name: "B", PriorityFactor: 1},
			},
			// 1 new job scheduled - we expect one as the bounds check happens after the first schedule
			// 50 evicted jobs scheduled
			expectedNewJobsScheduled: map[string]int{
				"A": 1,
			},
			expectedEvictedJobsScheduled: map[string]int{
				"A": 50,
				"B": 50,
			},
		},
		"queue soft timeout exceeded": {
			queueSoftTimeout: 1 * time.Nanosecond,
			queues: []*api.Queue{
				{Name: "A", PriorityFactor: 100},
				{Name: "B", PriorityFactor: 1},
			},
			// 1 new job scheduled - we expect one as the bounds check happens after the first schedule
			// 50 evicted jobs scheduled
			expectedNewJobsScheduled: map[string]int{
				"A": 1,
				"B": 1,
			},
			expectedEvictedJobsScheduled: map[string]int{
				"A": 50,
				"B": 50,
			},
		},
		"global hard timeout: returns error": {
			cancelContext: true,
			expectError:   true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jobsPerQueue := map[string][]*jobdb.Job{}
			jobIteratorsByQueue := map[string]JobContextIterator{}

			for _, queue := range tc.queues {
				// 50 evicted + 100 new jobs; with soft timeout only the 50 evicted should be scheduled
				evictedJobs := testfixtures.N1Cpu4GiJobs(queue.Name, testfixtures.PriorityClass0, 50)
				newJobs := testfixtures.N1Cpu4GiJobs(queue.Name, testfixtures.PriorityClass0, 100)

				evictedJctxs := context.JobSchedulingContextsFromJobs(evictedJobs)
				markJobsAsEvicted(evictedJctxs)

				allJobs := armadaslices.Concatenate(evictedJobs, newJobs)

				jobsPerQueue[queue.Name] = allJobs
				jobIteratorsByQueue[queue.Name] = createJobRepoWithJobs(evictedJctxs, context.JobSchedulingContextsFromJobs(newJobs)).GetJobIterator(queue.Name)
			}

			var clk clock.Clock = clock.RealClock{}
			if tc.globalSoftTimeout > 0 {
				// Step 10s per Now() call ensures soft timeout (1ns) is exceeded immediately
				clk = testfixtures.NewSteppingClock(time.Now(), 10*time.Second)
			}

			setup := setupTimeoutTest(t, tc.queues, jobsPerQueue, 10, tc.globalSoftTimeout, tc.queueSoftTimeout)
			sch, err := setup.createScheduler(clk, jobIteratorsByQueue)
			require.NoError(t, err)

			ctx := armadacontext.Background()
			if tc.cancelContext {
				var cancel func()
				ctx, cancel = armadacontext.WithCancel(ctx)
				cancel()
			}

			result, err := sch.Schedule(ctx)

			if tc.expectError {
				assert.Error(t, err)
				assert.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.NotNil(t, result)

				totalNumberJobsExpected := 0
				for _, expected := range tc.expectedNewJobsScheduled {
					totalNumberJobsExpected += expected
				}

				for _, expected := range tc.expectedEvictedJobsScheduled {
					totalNumberJobsExpected += expected
				}

				assert.Len(t, result.ScheduledJobs, totalNumberJobsExpected)
				scheduledByQueue := armadaslices.GroupByFunc(result.ScheduledJobs, func(jctx *context.JobSchedulingContext) string {
					return jctx.Job.Queue()
				})
				for queue, scheduledJobs := range scheduledByQueue {
					assert.Len(t, scheduledJobs, tc.expectedNewJobsScheduled[queue]+tc.expectedEvictedJobsScheduled[queue])
					numberNewJobsScheduled := 0
					numberEvictedJobsScheduled := 0
					for _, jctx := range scheduledJobs {
						if !jctx.IsEvicted {
							numberNewJobsScheduled++
						} else {
							numberEvictedJobsScheduled++
						}
					}
					assert.Equal(t, tc.expectedNewJobsScheduled[queue], numberNewJobsScheduled)
					assert.Equal(t, tc.expectedEvictedJobsScheduled[queue], numberEvictedJobsScheduled)
				}
			}
		})
	}
}

func demandAtDefaultPriorityClass(demand internaltypes.ResourceList) map[string]internaltypes.ResourceList {
	return map[string]internaltypes.ResourceList{
		testfixtures.TestDefaultPriorityClass: demand,
	}
}
