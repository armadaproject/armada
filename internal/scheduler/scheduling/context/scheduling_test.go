package context

import (
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/pointer"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestNewSchedulingContextDefaultsPreemptionLimiterToUnset(t *testing.T) {
	totalResources := testfixtures.TestResourceListFactory.FromNodeProto(
		map[string]*resource.Quantity{"cpu": pointer.MustParseResource("1")},
	)
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(totalResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
	require.NoError(t, err)
	sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, fairnessCostProvider, nil, nil, totalResources, testfixtures.TestPriorityClasses)

	// A nil fairshare preemption limiter means no limit; the pool is never at the rate limit.
	assert.Nil(t, sctx.FairsharePreemptionLimiter)
	assert.False(t, sctx.AtFairsharePreemptionRateLimit())
}

func TestSchedulingContextAccounting(t *testing.T) {
	totalResources := testfixtures.TestResourceListFactory.FromNodeProto(
		map[string]*resource.Quantity{"cpu": pointer.MustParseResource("1")},
	)
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(totalResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
	require.NoError(t, err)
	sctx := NewSchedulingContext(
		configuration.PoolConfig{Name: "pool"},
		fairnessCostProvider,
		nil,
		nil,
		totalResources,
		testfixtures.TestPriorityClasses,
	)
	priorityFactorByQueue := map[string]float64{"A": 1, "B": 1}
	allocatedByQueueAndPriorityClass := map[string]map[string]internaltypes.ResourceList{
		"A": {
			testfixtures.TestDefaultPriorityClass: testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(
				map[string]resource.Quantity{"cpu": resource.MustParse("1")},
			),
		},
	}
	for _, queue := range []string{"A", "B"} {
		priorityFactor := priorityFactorByQueue[queue]
		err := sctx.AddQueueSchedulingContext(
			queue, priorityFactor,
			priorityFactor,
			allocatedByQueueAndPriorityClass[queue],
			internaltypes.ResourceList{},
			demandAtDefaultPriorityClass(internaltypes.ResourceList{}),
			internaltypes.ResourceList{},
			nil,
		)
		require.NoError(t, err)
	}

	expected := sctx.AllocatedByQueueAndPriority()
	jctxs := testNSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass, 2)
	gctx := NewGangSchedulingContext(jctxs)
	_, err = sctx.AddGangSchedulingContext(gctx)
	require.NoError(t, err)

	for _, jctx := range jctxs {
		_, err := sctx.EvictJob(jctx)
		require.NoError(t, err)
	}

	actual := sctx.AllocatedByQueueAndPriority()
	assert.Equal(t, expected, actual)

	_, err = sctx.AddGangSchedulingContext(gctx)
	require.NoError(t, err)
}

func TestCalculateFairShares(t *testing.T) {
	zeroCpu := cpu(0)
	oneCpu := cpu(1)
	fortyCpu := cpu(40)
	oneHundredCpu := cpu(100)
	oneThousandCpu := cpu(1000)
	tests := map[string]struct {
		// testfixtures.TestDefaultPriorityClass is the default class. Additional classes can be added here.
		additionalPriorityClasses              map[string]types.PriorityClass
		availableResources                     internaltypes.ResourceList
		queueCtxs                              map[string]*QueueSchedulingContext
		expectedFairShares                     map[string]float64
		expectedDemandCappedAdjustedFairShares map[string]float64
		expectedUncappedAdjustedFairShares     map[string]float64
	}{
		"one queue, demand exceeds capacity": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 1.0},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 1.0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0},
		},
		"one queue, demand less than capacity": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 1.0},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0},
		},
		"two queues, equal weights, demand exceeds capacity": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
				"queueB": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.5, "queueB": 0.5},
		},
		"two queues, equal weights, demand less than capacity for both queues": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueB": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01, "queueB": 0.01},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.99, "queueB": 0.99},
		},
		"two queues, equal weights, demand less than capacity for one queue": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueB": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01, "queueB": 0.99},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.5, "queueB": 0.99},
		},
		"two queues, equal weights, demand at different priority classes": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 1.0, "queueB": 0.0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0, "queueB": 0.5},
		},
		"two queues, equal weights, demand at different priority classes 2": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01, "queueB": 0.99},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0, "queueB": 0.99},
		},
		"two queues, equal weights, competing demand at high priority class": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.5, "queueB": 0.5},
		},
		"two queues, equal weights, competing demand at low priority class": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
				"queueB": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.5, "queueB": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0, "queueB": 1.0},
		},
		"two queues, non-equal weights, demand at different priority classes. Priority class priority supersedes queue weight": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 3.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 1.0, "queueB": 0.0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0, "queueB": 0.75},
		},
		"two queues, non-equal weights, competing demand at high priority class": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 3.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.25, "queueB": 0.75},
		},
		"two queues, non equal weights, demand exceeds capacity for both queues": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
				"queueB": {Weight: 3.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.25, "queueB": 0.75},
		},
		"two queues, non equal weights, demand exceeds capacity for higher priority queue only": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueB": {Weight: 3.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01, "queueB": 0.99},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.25, "queueB": 0.99},
		},
		"two queues, non equal weights, demand exceeds capacity for lower priority queue only": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
				"queueB": {Weight: 3.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.25, "queueB": 0.75},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.99, "queueB": 0.01},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.99, "queueB": 0.75},
		},
		"three queues, equal weights. Adjusted fair share requires multiple iterations": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueB": {Weight: 1.0, Demand: fortyCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(fortyCpu)},
				"queueC": {Weight: 1.0, Demand: oneThousandCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneThousandCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 1.0 / 3, "queueB": 1.0 / 3, "queueC": 1.0 / 3},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.01, "queueB": 0.4, "queueC": 0.59},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.3808333333333333, "queueB": 0.495, "queueC": 0.59},
		},
		"three queues, non-equal weights, competing demand at different priority classes": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 2.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 2.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(oneHundredCpu, testfixtures.PriorityClass6Preemptible)},
				"queueC": {Weight: 1.0, Demand: oneHundredCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneHundredCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 0.4, "queueB": 0.4, "queueC": 0.2},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.5, "queueB": 0.5, "queueC": 0.0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 0.5, "queueB": 0.5, "queueC": 0.2},
		},
		"three queues, equal weights, competing demand at highest priority level. Multiple redistribution passes/iterations.": {
			additionalPriorityClasses: map[string]types.PriorityClass{
				testfixtures.PriorityClass6Preemptible: testfixtures.TestPriorityClasses[testfixtures.PriorityClass6Preemptible],
			},
			availableResources: cpu(96),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: cpu(12), ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(cpu(12), testfixtures.PriorityClass6Preemptible)},
				"queueB": {Weight: 1.0, Demand: cpu(36), ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(cpu(36), testfixtures.PriorityClass6Preemptible)},
				"queueC": {Weight: 1.0, Demand: cpu(96), ConstrainedDemandByPriorityClass: demandAtCustomPriorityClass(cpu(96), testfixtures.PriorityClass6Preemptible)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 32.0 / 96, "queueB": 32.0 / 96, "queueC": 32.0 / 96},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 12.0 / 96, "queueB": 36.0 / 96, "queueC": 48.0 / 96},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 35.0 / 96, "queueB": 42.0 / 96, "queueC": 48.0 / 96},
		},
		"No demand": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: zeroCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(zeroCpu)},
				"queueB": {Weight: 1.0, Demand: zeroCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(zeroCpu)},
				"queueC": {Weight: 1.0, Demand: zeroCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(zeroCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 1.0 / 3, "queueB": 1.0 / 3, "queueC": 1.0 / 3},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 0.0, "queueB": 0.0, "queueC": 0.0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0, "queueB": 1.0, "queueC": 1.0},
		},
		"No capacity": {
			availableResources: zeroCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueB": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
				"queueC": {Weight: 1.0, Demand: oneCpu, ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(oneCpu)},
			},
			expectedFairShares:                     map[string]float64{"queueA": 1.0 / 3, "queueB": 1.0 / 3, "queueC": 1.0 / 3},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"queueA": 1.0 / 3, "queueB": 1.0 / 3, "queueC": 1.0 / 3},
			expectedUncappedAdjustedFairShares:     map[string]float64{"queueA": 1.0 / 3, "queueB": 1.0 / 3, "queueC": 1.0 / 3},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(tc.availableResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)

			allPriorityClasses := map[string]types.PriorityClass{
				testfixtures.TestDefaultPriorityClass: testfixtures.TestPriorityClasses[testfixtures.TestDefaultPriorityClass],
			}
			if tc.additionalPriorityClasses != nil {
				maps.Copy(allPriorityClasses, tc.additionalPriorityClasses)
			}
			sctx := NewSchedulingContext(
				configuration.PoolConfig{Name: "pool"},
				fairnessCostProvider,
				nil,
				nil,
				tc.availableResources,
				allPriorityClasses,
			)
			for qName, q := range tc.queueCtxs {
				err = sctx.AddQueueSchedulingContext(
					qName, q.Weight, q.Weight, map[string]internaltypes.ResourceList{}, q.Demand, q.ConstrainedDemandByPriorityClass, internaltypes.ResourceList{}, nil)
				require.NoError(t, err)
			}
			sctx.UpdateFairShares()
			for qName, qctx := range sctx.QueueSchedulingContexts {
				expectedFairShare, ok := tc.expectedFairShares[qName]
				require.True(t, ok, "Expected fair share for queue %s not found", qName)
				assert.Equal(t, expectedFairShare, qctx.FairShare, "Fair share for queue %s", qName)

				expectedDemandCappedAdjustedFairShare, ok := tc.expectedDemandCappedAdjustedFairShares[qName]
				require.True(t, ok, "Expected demand capped adjusted fair share for queue %s not found", qName)
				assert.Equal(t, expectedDemandCappedAdjustedFairShare, qctx.DemandCappedAdjustedFairShare, "Demand capped adjusted fair share for queue %s", qName)

				expectedUncappedAdjustedFairShare, ok := tc.expectedUncappedAdjustedFairShares[qName]
				require.True(t, ok, "Expected uncapped adjusted fair share for queue %s not found", qName)
				assert.Equal(t, expectedUncappedAdjustedFairShare, qctx.UncappedAdjustedFairShare, "Uncapped adjusted fair share for queue %s", qName)
			}
		})
	}
}

// newHierarchy returns a two-group hierarchy: "team" (queues a, b) with teamShare of the pool, and the default group
// "other" (queue c) with the rest.
func newHierarchy(teamShare float64, teamQueueShares map[string]float64) *configuration.HierarchicalQueuesConfig {
	return &configuration.HierarchicalQueuesConfig{
		Enabled:      true,
		DefaultGroup: "other",
		Hierarchy: configuration.QueueHierarchyGroup{
			Shares: map[string]float64{"team": teamShare, "other": 1 - teamShare},
			Groups: map[string]configuration.QueueHierarchyGroup{
				"team":  {Queues: []string{"a", "b"}, Shares: teamQueueShares},
				"other": {Queues: []string{"c"}},
			},
		},
	}
}

func TestCalculateHierarchicalFairShares(t *testing.T) {
	equalGroups := newHierarchy(0.5, nil)
	smallShareTeam := newHierarchy(0.04, nil)
	fullyAllocatedDefaultGroup := newHierarchy(0.5, nil)
	fullyAllocatedDefaultGroup.Hierarchy.Groups["other"] = configuration.QueueHierarchyGroup{
		Shares: map[string]float64{"team-c": 0.5, "team-d": 0.5},
		Groups: map[string]configuration.QueueHierarchyGroup{
			"team-c": {Queues: []string{"c"}},
			"team-d": {Queues: []string{"d"}},
		},
	}
	availableResources := cpu(100)
	tests := map[string]struct {
		hierarchy                              *configuration.HierarchicalQueuesConfig
		queueCtxs                              map[string]*QueueSchedulingContext
		expectedFairShares                     map[string]float64
		expectedDemandCappedAdjustedFairShares map[string]float64
		expectedUncappedAdjustedFairShares     map[string]float64
	}{
		"siblings receive unused share before queues in other groups": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(5)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.05, "b": 0.45, "c": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.45, "c": 0.5},
		},
		"each group retains its share when all queues are contended": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
		},
		"unused group share is available to queues in other groups": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(5)},
				"b": {Weight: 1, Demand: cpu(5)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.05, "b": 0.05, "c": 0.9},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.45, "b": 0.45, "c": 0.9},
		},
		"queue weights divide the parent share under contention": {
			hierarchy: newHierarchy(0.6, nil),
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 3, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 10, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.45, "b": 0.15, "c": 0.4},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.45, "b": 0.15, "c": 0.4},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.45, "b": 0.15, "c": 0.4},
		},
		"remaining siblings split unused share in proportion to their weights": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 2, Demand: cpu(5)},
				"x": {Weight: 1, Demand: cpu(100)},
				"y": {Weight: 2, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.2, "x": 0.1, "y": 0.2},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.25, "b": 0.25, "c": 0.05, "x": 0.15, "y": 0.3},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.2, "x": 0.15, "y": 0.3},
		},
		"queues retain uncapped share when their group has no demand": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(0)},
				"b": {Weight: 1, Demand: cpu(0)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0, "b": 0, "c": 1},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.5, "b": 0.5, "c": 1},
		},
		"unlisted queues compete by weight in the default group": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
				"x": {Weight: 1, Demand: cpu(100)},
				"y": {Weight: 3, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.1, "x": 0.1, "y": 0.3},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.25, "b": 0.25, "c": 0.1, "x": 0.1, "y": 0.3},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.25, "c": 0.1, "x": 0.1, "y": 0.3},
		},
		"unlisted queue borrows the full pool when the default group has no residual share and all configured queues are idle": {
			hierarchy: fullyAllocatedDefaultGroup,
			queueCtxs: map[string]*QueueSchedulingContext{
				"x": {Weight: 1, Demand: cpu(200)},
			},
			expectedFairShares:                     map[string]float64{"x": 0},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"x": 1},
			expectedUncappedAdjustedFairShares:     map[string]float64{"x": 1},
		},
		"configured queues without a context do not affect other queues' fair shares": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"x": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.25, "b": 0.25, "x": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.25, "b": 0.25, "x": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.25, "x": 0.5},
		},
		"explicit queue share is a fraction of its parent and overrides weight": {
			hierarchy: newHierarchy(0.5, map[string]float64{"a": 0.2}),
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 4, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.1, "b": 0.4, "c": 0.5},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.1, "b": 0.4, "c": 0.5},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.1, "b": 0.4, "c": 0.5},
		},
		"small group still allocates to its children": {
			hierarchy: newHierarchy(0.001, nil),
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.0005, "b": 0.0005, "c": 0.999},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.0005, "b": 0.0005, "c": 0.999},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.0005, "b": 0.0005, "c": 0.999},
		},
		"small group splits the pool by queue weight when the larger group is idle": {
			hierarchy: smallShareTeam,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 3, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(0)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.01, "b": 0.03, "c": 0.96},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.25, "b": 0.75, "c": 0},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.25, "b": 0.75, "c": 0.96},
		},
		"small group splits the capacity left after the larger group meets demand": {
			hierarchy: smallShareTeam,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 3, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(60)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.01, "b": 0.03, "c": 0.96},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.1, "b": 0.3, "c": 0.6},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.1, "b": 0.3, "c": 0.96},
		},
		"small group retains its base share when both groups are contended": {
			hierarchy: smallShareTeam,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 3, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expectedFairShares:                     map[string]float64{"a": 0.01, "b": 0.03, "c": 0.96},
			expectedDemandCappedAdjustedFairShares: map[string]float64{"a": 0.01, "b": 0.03, "c": 0.96},
			expectedUncappedAdjustedFairShares:     map[string]float64{"a": 0.01, "b": 0.03, "c": 0.96},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pool := configuration.PoolConfig{Name: "pool", ExperimentalHierarchicalQueues: tc.hierarchy}
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(availableResources, pool.Name, configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)
			sctx := NewSchedulingContext(
				pool, fairnessCostProvider, nil, nil, availableResources,
				map[string]types.PriorityClass{
					testfixtures.TestDefaultPriorityClass: testfixtures.TestPriorityClasses[testfixtures.TestDefaultPriorityClass],
				},
			)
			for qName, q := range tc.queueCtxs {
				err := sctx.AddQueueSchedulingContext(
					qName, q.Weight, q.Weight, nil, q.Demand, demandAtDefaultPriorityClass(q.Demand), internaltypes.ResourceList{}, nil)
				require.NoError(t, err)
			}
			hierarchy := sctx.updateFairSharesViaHierarchy(sctx.QueueSchedulingContexts)
			for _, q := range hierarchy.toQueueInfos() {
				assert.InDelta(t, tc.expectedFairShares[q.queueName], q.weight, 1e-8, "Weight for queue %s", q.queueName)
			}
			require.NotPanics(t, sctx.UpdateFairShares)
			require.Len(t, sctx.QueueSchedulingContexts, len(tc.expectedFairShares))
			for qName, expectedFairShare := range tc.expectedFairShares {
				qctx := sctx.QueueSchedulingContexts[qName]
				require.NotNil(t, qctx, "Missing context for queue %s", qName)
				assert.InDelta(t, expectedFairShare, qctx.FairShare, 1e-8, "Fair share for queue %s", qName)
				assert.InDelta(t, tc.expectedDemandCappedAdjustedFairShares[qName], qctx.DemandCappedAdjustedFairShare, 1e-8, "Demand capped adjusted fair share for queue %s", qName)
				assert.InDelta(t, tc.expectedUncappedAdjustedFairShares[qName], qctx.UncappedAdjustedFairShare, 1e-8, "Uncapped adjusted fair share for queue %s", qName)
			}
		})
	}
}

func TestQueueHierarchyShares(t *testing.T) {
	equalGroups := newHierarchy(0.5, nil)
	zeroShareTeam := newHierarchy(0, nil)
	teamQueueShareOverrides := newHierarchy(0.5, map[string]float64{"a": 0.8, "b": 0.2})
	zeroShareQueue := newHierarchy(0.5, map[string]float64{"a": 0, "b": 1})
	threeLevels := newHierarchy(0.5, nil)
	threeLevels.Hierarchy.Groups["other"] = configuration.QueueHierarchyGroup{
		Shares: map[string]float64{"team-c": 0.5, "team-d": 0.5},
		Groups: map[string]configuration.QueueHierarchyGroup{
			"team-c": {Queues: []string{"c", "e"}},
			"team-d": {Queues: []string{"d"}},
		},
	}
	queueUnderPool := &configuration.HierarchicalQueuesConfig{
		Enabled:      true,
		DefaultGroup: "team",
		Hierarchy: configuration.QueueHierarchyGroup{
			Queues: []string{"q"},
			Shares: map[string]float64{"team": 0.5},
			Groups: map[string]configuration.QueueHierarchyGroup{
				"team": {Queues: []string{"a"}},
			},
		},
	}
	row := func(group, queue, pathRootToGroup, pathGroupToQueue string, share float64) QueueHierarchyShare {
		return QueueHierarchyShare{
			Group:            group,
			Queue:            queue,
			PathRootToGroup:  pathRootToGroup,
			PathGroupToQueue: pathGroupToQueue,
			Share:            share,
		}
	}
	equalGroupsAllActiveRows := []QueueHierarchyShare{
		row("pool", "a", "/pool", "/pool/team/a", 0.25),
		row("pool", "b", "/pool", "/pool/team/b", 0.25),
		row("pool", "c", "/pool", "/pool/other/c", 0.5),
		row("team", "a", "/pool/team", "/team/a", 0.5),
		row("team", "b", "/pool/team", "/team/b", 0.5),
		row("other", "c", "/pool/other", "/other/c", 1),
	}
	availableResources := cpu(100)
	tests := map[string]struct {
		hierarchy             *configuration.HierarchicalQueuesConfig
		queueCtxs             map[string]*QueueSchedulingContext
		updateFairSharesTwice bool
		// nil means QueueHierarchyShares is expected to be nil, rather than empty.
		expected []QueueHierarchyShare
	}{
		"one row per group above each queue": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: equalGroupsAllActiveRows,
		},
		"shares are plain fair shares, unaffected by demand": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(5)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: equalGroupsAllActiveRows,
		},
		"shares within a zero-share group are exact": {
			hierarchy: zeroShareTeam,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 3, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "a", "/pool", "/pool/team/a", 0),
				row("pool", "b", "/pool", "/pool/team/b", 0),
				row("pool", "c", "/pool", "/pool/other/c", 1),
				row("team", "a", "/pool/team", "/team/a", 0.25),
				row("team", "b", "/pool/team", "/team/b", 0.75),
				row("other", "c", "/pool/other", "/other/c", 1),
			},
		},
		"queue share overrides within a group": {
			hierarchy: teamQueueShareOverrides,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "a", "/pool", "/pool/team/a", 0.4),
				row("pool", "b", "/pool", "/pool/team/b", 0.1),
				row("pool", "c", "/pool", "/pool/other/c", 0.5),
				row("team", "a", "/pool/team", "/team/a", 0.8),
				row("team", "b", "/pool/team", "/team/b", 0.2),
				row("other", "c", "/pool/other", "/other/c", 1),
			},
		},
		"a queue configured with zero share reports exactly 0": {
			hierarchy: zeroShareQueue,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				// Without the conversion this would be math.SmallestNonzeroFloat64, not 0.
				row("team", "a", "/pool/team", "/team/a", 0),
				row("pool", "a", "/pool", "/pool/team/a", 0),
				row("team", "b", "/pool/team", "/team/b", 1),
				row("pool", "b", "/pool", "/pool/team/b", 0.5),
				row("pool", "c", "/pool", "/pool/other/c", 0.5),
				row("other", "c", "/pool/other", "/other/c", 1),
			},
		},
		"groups nested within groups": {
			hierarchy: threeLevels,
			queueCtxs: map[string]*QueueSchedulingContext{
				"c": {Weight: 1, Demand: cpu(100)},
				"d": {Weight: 1, Demand: cpu(100)},
				"e": {Weight: 1, Demand: cpu(100)},
			},
			// c and e are siblings at depth 3, where their paths share a backing array.
			expected: []QueueHierarchyShare{
				row("pool", "c", "/pool", "/pool/other/team-c/c", 0.125),
				row("pool", "e", "/pool", "/pool/other/team-c/e", 0.125),
				row("pool", "d", "/pool", "/pool/other/team-d/d", 0.25),
				row("other", "c", "/pool/other", "/other/team-c/c", 0.25),
				row("other", "e", "/pool/other", "/other/team-c/e", 0.25),
				row("other", "d", "/pool/other", "/other/team-d/d", 0.5),
				row("team-c", "c", "/pool/other/team-c", "/team-c/c", 0.5),
				row("team-c", "e", "/pool/other/team-c", "/team-c/e", 0.5),
				row("team-d", "d", "/pool/other/team-d", "/team-d/d", 1),
			},
		},
		"configured queues without a queue context are omitted": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "a", "/pool", "/pool/team/a", 0.5),
				row("pool", "c", "/pool", "/pool/other/c", 0.5),
				row("team", "a", "/pool/team", "/team/a", 1),
				row("other", "c", "/pool/other", "/other/c", 1),
			},
		},
		"queues not in the hierarchy are placed in the default group": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"c": {Weight: 1, Demand: cpu(100)},
				"x": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "c", "/pool", "/pool/other/c", 0.25),
				row("pool", "x", "/pool", "/pool/other/x", 0.25),
				row("other", "c", "/pool/other", "/other/c", 0.5),
				row("other", "x", "/pool/other", "/other/x", 0.5),
			},
		},
		"a group with no active queues keeps its share of the pool": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"c": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "c", "/pool", "/pool/other/c", 0.5),
				row("other", "c", "/pool/other", "/other/c", 1),
			},
		},
		"queue directly under the pool": {
			hierarchy: queueUnderPool,
			queueCtxs: map[string]*QueueSchedulingContext{
				"q": {Weight: 1, Demand: cpu(100)},
				"a": {Weight: 1, Demand: cpu(100)},
			},
			expected: []QueueHierarchyShare{
				row("pool", "q", "/pool", "/pool/q", 0.5),
				row("pool", "a", "/pool", "/pool/team/a", 0.5),
				row("team", "a", "/pool/team", "/team/a", 1),
			},
		},
		"no hierarchy": {
			hierarchy: nil,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
			},
			expected: nil,
		},
		"hierarchy with no active queues": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{},
			expected:  []QueueHierarchyShare{},
		},
		"updating fair shares again replaces rows rather than appending": {
			hierarchy: equalGroups,
			queueCtxs: map[string]*QueueSchedulingContext{
				"a": {Weight: 1, Demand: cpu(100)},
				"b": {Weight: 1, Demand: cpu(100)},
				"c": {Weight: 1, Demand: cpu(100)},
			},
			updateFairSharesTwice: true,
			expected:              equalGroupsAllActiveRows,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			pool := configuration.PoolConfig{Name: "pool", ExperimentalHierarchicalQueues: tc.hierarchy}
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(availableResources, pool.Name, configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)
			sctx := NewSchedulingContext(
				pool, fairnessCostProvider, nil, nil, availableResources,
				map[string]types.PriorityClass{
					testfixtures.TestDefaultPriorityClass: testfixtures.TestPriorityClasses[testfixtures.TestDefaultPriorityClass],
				},
			)
			for qName, q := range tc.queueCtxs {
				err := sctx.AddQueueSchedulingContext(
					qName, q.Weight, q.Weight, nil, q.Demand, demandAtDefaultPriorityClass(q.Demand), internaltypes.ResourceList{}, nil)
				require.NoError(t, err)
			}
			sctx.UpdateFairShares()
			if tc.updateFairSharesTwice {
				sctx.UpdateFairShares()
			}

			if tc.expected == nil {
				assert.Nil(t, sctx.QueueHierarchyShares)
				return
			}
			require.NotNil(t, sctx.QueueHierarchyShares)

			// Rows come from map iteration, so compare by (group, queue) rather than by position.
			type groupAndQueue struct{ group, queue string }
			actual := map[groupAndQueue]QueueHierarchyShare{}
			for _, share := range sctx.QueueHierarchyShares {
				key := groupAndQueue{share.Group, share.Queue}
				_, duplicate := actual[key]
				require.False(t, duplicate, "Duplicate row for group %s and queue %s", share.Group, share.Queue)
				actual[key] = share
			}
			require.Len(t, actual, len(tc.expected))
			for _, expected := range tc.expected {
				share, ok := actual[groupAndQueue{expected.Group, expected.Queue}]
				require.True(t, ok, "Missing row for group %s and queue %s", expected.Group, expected.Queue)
				assert.Equal(t, expected.PathRootToGroup, share.PathRootToGroup, "PathRootToGroup for group %s and queue %s", expected.Group, expected.Queue)
				assert.Equal(t, expected.PathGroupToQueue, share.PathGroupToQueue, "PathGroupToQueue for group %s and queue %s", expected.Group, expected.Queue)
				if expected.Share == 0 {
					// Zero shares must be exactly 0, not the SmallestNonzeroFloat64 placeholder used internally.
					assert.Equal(t, 0.0, share.Share, "Share for group %s and queue %s", expected.Group, expected.Queue)
				} else {
					assert.InDelta(t, expected.Share, share.Share, 1e-8, "Share for group %s and queue %s", expected.Group, expected.Queue)
				}
			}

			// The row for the pool is the queue's plain fair share, so it must match what the scheduler uses.
			for _, share := range sctx.QueueHierarchyShares {
				if share.PathRootToGroup == "/"+pool.Name {
					qctx := sctx.QueueSchedulingContexts[share.Queue]
					assert.InDelta(t, qctx.FairShare, share.Share, 1e-8, "Pool row vs FairShare for queue %s", share.Queue)
				}
			}
		})
	}
}

func TestCalculateTheoreticalShare(t *testing.T) {
	oneCpu := cpu(1)
	oneHundredCpu := cpu(100)
	oneThousandCpu := cpu(1000)
	tests := map[string]struct {
		availableResources       internaltypes.ResourceList
		queueCtxs                map[string]*QueueSchedulingContext
		basePrice                float64
		basePriority             float64
		expectedTheoreticalShare float64
	}{
		"Cluster Empty": {
			availableResources:       oneHundredCpu,
			queueCtxs:                map[string]*QueueSchedulingContext{},
			basePriority:             1.0,
			expectedTheoreticalShare: 1.0,
		},
		"One user": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu},
			},
			basePriority:             1.0,
			expectedTheoreticalShare: 0.5,
		},
		"Two users": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneThousandCpu},
				"queueB": {Weight: 1.0, Demand: oneThousandCpu},
			},
			basePriority:             1.0,
			expectedTheoreticalShare: 1.0 / 3,
		},
		"One user with lower priority": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 0.5, Demand: oneThousandCpu},
			},
			basePriority:             1.0,
			expectedTheoreticalShare: 2.0 / 3,
		},
		"One user with higher priority": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 2, Demand: oneThousandCpu},
			},
			basePriority:             1.0,
			expectedTheoreticalShare: 1.0 / 3,
		},
		"One user with a low demand": {
			availableResources: oneHundredCpu,
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {Weight: 1.0, Demand: oneCpu},
			},
			basePriority:             1.0,
			expectedTheoreticalShare: 0.99,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(tc.availableResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)
			sctx := NewSchedulingContext(
				configuration.PoolConfig{Name: "pool"},
				fairnessCostProvider,
				nil,
				nil,
				tc.availableResources,
				map[string]types.PriorityClass{
					testfixtures.TestDefaultPriorityClass: testfixtures.TestPriorityClasses[testfixtures.TestDefaultPriorityClass],
				},
			)
			for qName, q := range tc.queueCtxs {
				err = sctx.AddQueueSchedulingContext(
					qName,
					q.Weight,
					q.Weight,
					map[string]internaltypes.ResourceList{},
					q.Demand,
					demandAtDefaultPriorityClass(q.Demand),
					q.ShortJobPenalty,
					nil,
				)
				require.NoError(t, err)
			}
			theoreticalShare := sctx.CalculateTheoreticalShare(tc.basePriority)
			assert.InDelta(t, tc.expectedTheoreticalShare, theoreticalShare, 1e-6)
		})
	}
}

func TestRecordNewJobSchedulingDuration(t *testing.T) {
	tests := map[string]struct {
		gctx                                *GangSchedulingContext
		timeToRecord                        time.Duration
		initialTotalSchedulingDuration      time.Duration
		initialQueueTotalSchedulingDuration time.Duration
		expectError                         bool
	}{
		" existing queue": {
			gctx:         NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(testfixtures.Test16Cpu128GiJob("A", testfixtures.TestDefaultPriorityClass))}),
			timeToRecord: time.Second,
		},
		" adds to existing times": {
			gctx:                                NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(testfixtures.Test16Cpu128GiJob("A", testfixtures.TestDefaultPriorityClass))}),
			timeToRecord:                        time.Second,
			initialTotalSchedulingDuration:      time.Second * 5,
			initialQueueTotalSchedulingDuration: time.Second * 3,
		},
		"unknown queue": {
			gctx:         NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(testfixtures.Test16Cpu128GiJob("C", testfixtures.TestDefaultPriorityClass))}),
			timeToRecord: time.Second,
			expectError:  true,
		},
		"nil gctx": {
			gctx:         nil,
			timeToRecord: time.Second,
			expectError:  true,
		},
		"empty gctx": {
			gctx:         &GangSchedulingContext{},
			timeToRecord: time.Second,
			expectError:  true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(cpu(100), "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)
			sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, fairnessCostProvider, nil, nil, cpu(100), testfixtures.TestPriorityClasses)
			if tc.initialTotalSchedulingDuration > 0 {
				sctx.TotalNewJobSchedulingTime = tc.initialTotalSchedulingDuration
			}
			sctx.QueueSchedulingContexts = map[string]*QueueSchedulingContext{"A": {TotalNewJobSchedulingTime: tc.initialQueueTotalSchedulingDuration}, "B": {}}
			err = sctx.RecordNewJobSchedulingDuration(tc.gctx, tc.timeToRecord)
			if tc.expectError {
				assert.Error(t, err)
				assert.Equal(t, sctx.TotalNewJobSchedulingTime, tc.initialTotalSchedulingDuration)
				assert.Equal(t, sctx.QueueSchedulingContexts["A"].TotalNewJobSchedulingTime, tc.initialQueueTotalSchedulingDuration)
				assert.Equal(t, sctx.QueueSchedulingContexts["B"].TotalNewJobSchedulingTime, time.Duration(0))
			} else {
				assert.NoError(t, err)
				assert.Equal(t, sctx.TotalNewJobSchedulingTime, tc.timeToRecord+tc.initialTotalSchedulingDuration)
				assert.Equal(t, sctx.QueueSchedulingContexts["A"].TotalNewJobSchedulingTime, tc.timeToRecord+tc.initialQueueTotalSchedulingDuration)
				assert.Equal(t, sctx.QueueSchedulingContexts["B"].TotalNewJobSchedulingTime, time.Duration(0))
			}
		})
	}
}

func TestMarkJobPreempted(t *testing.T) {
	sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, cpu(100), testfixtures.TestPriorityClasses)

	// Unknown jobs are not preempted.
	assert.False(t, sctx.IsJobPreempted("job-1"))

	// Marking a job records it as preempted; other jobs are unaffected.
	sctx.MarkJobPreempted("job-1")
	assert.True(t, sctx.IsJobPreempted("job-1"))
	assert.False(t, sctx.IsJobPreempted("job-2"))

	// Marking is idempotent and additive.
	sctx.MarkJobPreempted("job-1")
	sctx.MarkJobPreempted("job-2")
	assert.True(t, sctx.IsJobPreempted("job-1"))
	assert.True(t, sctx.IsJobPreempted("job-2"))
}

func TestMarkJobPreempted_ConsumesPreemptionLimiterTokens(t *testing.T) {
	sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, cpu(100), testfixtures.TestPriorityClasses)
	sctx.FairsharePreemptionLimiter = rate.NewLimiter(rate.Limit(1), 5)
	before := sctx.FairsharePreemptionLimiter.TokensAt(sctx.Started)

	// Each newly-preempted job consumes one token.
	sctx.MarkJobPreempted("job-1")
	sctx.MarkJobPreempted("job-2")
	assert.InDelta(t, before-2, sctx.FairsharePreemptionLimiter.TokensAt(sctx.Started), 1e-9)

	// Re-marking an already-preempted job does not consume additional tokens.
	sctx.MarkJobPreempted("job-1")
	assert.InDelta(t, before-2, sctx.FairsharePreemptionLimiter.TokensAt(sctx.Started), 1e-9)
}

func TestMarkJobPreempted_PreemptionLimiterMayGoNegative(t *testing.T) {
	sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, cpu(100), testfixtures.TestPriorityClasses)
	// Budget of 1 token, but preempt 3 jobs: the bucket is allowed to go negative (retrospective limit).
	sctx.FairsharePreemptionLimiter = rate.NewLimiter(rate.Limit(1), 1)

	sctx.MarkJobPreempted("job-1")
	sctx.MarkJobPreempted("job-2")
	sctx.MarkJobPreempted("job-3")

	assert.Less(t, sctx.FairsharePreemptionLimiter.TokensAt(sctx.Started), 0.0)
}

func TestCalculateFairnessError(t *testing.T) {
	tests := map[string]struct {
		availableResources internaltypes.ResourceList
		queueCtxs          map[string]*QueueSchedulingContext
		expected           float64
	}{
		"one queue, no error": {
			availableResources: cpu(100),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {
					Allocated:                     cpu(50),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
			},
			expected: 0,
		},
		"two queues, no error": {
			availableResources: cpu(100),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {
					Allocated:                     cpu(50),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
				"queueB": {
					Allocated:                     cpu(50),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
			},
			expected: 0,
		},
		"one queue with error": {
			availableResources: cpu(100),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {
					Allocated:                     cpu(40),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
			},
			expected: 0.1,
		},
		"two queues with error": {
			availableResources: cpu(100),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {
					Allocated:                     cpu(40),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
				"queueB": {
					Allocated:                     cpu(10),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
			},
			expected: 0.5,
		},
		"above fair share is not counted": {
			availableResources: cpu(100),
			queueCtxs: map[string]*QueueSchedulingContext{
				"queueA": {
					Allocated:                     cpu(100),
					DemandCappedAdjustedFairShare: 0.5,
					UncappedAdjustedFairShare:     0.5,
				},
			},
			expected: 0.0,
		},
		"empty": {
			availableResources: cpu(100),
			queueCtxs:          map[string]*QueueSchedulingContext{},
			expected:           0.0,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			fairnessCostProvider, err := fairness.NewDominantResourceFairness(tc.availableResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
			require.NoError(t, err)
			sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, fairnessCostProvider, nil, nil, tc.availableResources, testfixtures.TestPriorityClasses)
			sctx.QueueSchedulingContexts = tc.queueCtxs
			assert.InDelta(t, tc.expected, sctx.FairnessError(), 0.00001)
		})
	}
}

func TestIsWithinFloatingResourceLimits(t *testing.T) {
	homePool := "pool"
	awayPool := "away"

	job := testfixtures.Test1Cpu4GiJob(testfixtures.TestQueue, testfixtures.PriorityClass2)
	jobWithFloatingResource := addFloatingResourceRequest("1", job)
	homeJob := jobWithFloatingResource.WithNewRun("executor-1", "node-1", "node-1", homePool, 1)
	awayJob := jobWithFloatingResource.WithNewRun("executor-1", "node-1", "node-1", awayPool, 1)

	allocatedWithinLimits := testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(map[string]resource.Quantity{"test-floating-resource": resource.MustParse("5")})
	allocatedAboveLimits := testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(map[string]resource.Quantity{"test-floating-resource": resource.MustParse("15")})

	tests := map[string]struct {
		gctx                     *GangSchedulingContext
		resources                *floatingresources.FloatingResourceTypes
		allocated                internaltypes.ResourceList
		expectSuccess            bool
		expectedReason           string
		expectedExceededResource string
	}{
		"nil gctx": {
			resources:     testfixtures.TestFloatingResources,
			allocated:     allocatedWithinLimits,
			expectSuccess: true,
		},
		"nil floating resources": {
			gctx:           NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(homeJob)}),
			allocated:      allocatedWithinLimits,
			expectSuccess:  false,
			expectedReason: "floating resource limits not provided when checking for pool pool",
		},
		"no floating resources configured for pool": {
			gctx:           NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(homeJob)}),
			resources:      testfixtures.TestEmptyFloatingResources,
			allocated:      allocatedWithinLimits,
			expectSuccess:  false,
			expectedReason: "floating resource test-floating-resource not configured for pool pool",
		},
		"gctx - within limits": {
			gctx:          NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(homeJob)}),
			resources:     testfixtures.TestFloatingResources,
			allocated:     allocatedWithinLimits,
			expectSuccess: true,
		},
		"gctx - not within limits": {
			gctx:                     NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(homeJob)}),
			resources:                testfixtures.TestFloatingResources,
			allocated:                allocatedAboveLimits,
			expectSuccess:            false,
			expectedReason:           "not enough floating resource test-floating-resource in pool pool",
			expectedExceededResource: "test-floating-resource",
		},
		"gctx - away - within limits": {
			gctx:          NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(awayJob)}),
			resources:     testfixtures.TestFloatingResources,
			allocated:     allocatedWithinLimits,
			expectSuccess: true,
		},
		"gctx - away - not within limits": {
			gctx:          NewGangSchedulingContext([]*JobSchedulingContext{JobSchedulingContextFromJob(awayJob)}),
			resources:     testfixtures.TestFloatingResources,
			allocated:     allocatedAboveLimits,
			expectSuccess: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sctx := SchedulingContext{Pool: homePool, Allocated: tc.allocated}

			ok, reason, exceededResource := sctx.IsWithinFloatingResourceLimits(tc.gctx, tc.resources)
			assert.Equal(t, tc.expectSuccess, ok)
			assert.Equal(t, tc.expectedReason, reason)
			assert.Equal(t, tc.expectedExceededResource, exceededResource)
		})
	}
}

func addFloatingResourceRequest(request string, job *jobdb.Job) *jobdb.Job {
	return testfixtures.WithRequestsJobs(
		schedulerobjects.ResourceList{
			Resources: map[string]*resource.Quantity{
				"test-floating-resource": pointer.MustParseResource(request),
			},
		},
		[]*jobdb.Job{job})[0]
}

func TestSchedulingContext_UnscheduleJob(t *testing.T) {
	tests := map[string]struct {
		isExistingJob bool
		setup         func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext)
		expectError   bool
	}{
		"unschedules a job scheduled this round": {
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
			},
		},
		"errors if job was not scheduled this round": {
			setup:       func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {},
			expectError: true,
		},
		// UnscheduleJob only reverts jobs newly scheduled this round
		"errors for a rescheduled job": {
			isExistingJob: true,
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
				_, err = sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
			},
			expectError: true,
		},
		"errors for an optimiser-preempted job": {
			isExistingJob: true,
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.PreemptJob(jctx)
				require.NoError(t, err)
			},
			expectError: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jctx := testSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass)
			sctx := createSchedulingContext(t, jctx, tc.isExistingJob)
			tc.setup(t, sctx, jctx)

			err := sctx.UnscheduleJob(jctx)
			if tc.expectError {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 0, sctx.NumScheduledJobs)
			assert.True(t, sctx.ScheduledResources.AllZero())
			assert.True(t, sctx.Allocated.AllZero())
		})
	}
}

func TestSchedulingContext_UnscheduleJob_ErrorsIfQueueContextMissing(t *testing.T) {
	jctx := testSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass)
	sctx := createSchedulingContext(t, jctx, false)
	missingQueueJctx := testSmallCpuJobSchedulingContext("unknown", testfixtures.TestDefaultPriorityClass)

	err := sctx.UnscheduleJob(missingQueueJctx)
	assert.Error(t, err)
}

func TestSchedulingContext_RemoveJob(t *testing.T) {
	tests := map[string]struct {
		isExistingJob     bool
		setup             func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext)
		expectedScheduled bool
	}{
		"scheduled this round": {
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
			},
			expectedScheduled: true,
		},
		"rescheduled this round": {
			isExistingJob: true,
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
				_, err = sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
			},
			expectedScheduled: false,
		},
		"optimiser-preempted this round": {
			isExistingJob: true,
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.PreemptJob(jctx)
				require.NoError(t, err)
			},
			expectedScheduled: false,
		},
		"evicted this round": {
			isExistingJob: true,
			setup: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
			},
			expectedScheduled: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jctx := testSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass)
			sctx := createSchedulingContext(t, jctx, tc.isExistingJob)
			tc.setup(t, sctx, jctx)

			scheduledInRound, err := sctx.RemoveJob(jctx)
			require.NoError(t, err)

			assert.Equal(t, tc.expectedScheduled, scheduledInRound)
			assert.Equal(t, 0, sctx.NumScheduledJobs)
			assert.True(t, sctx.ScheduledResources.AllZero())
			assert.Equal(t, 0, sctx.NumEvictedJobs)
			assert.True(t, sctx.EvictedResources.AllZero())
			assert.True(t, sctx.Allocated.AllZero())
		})
	}
}

func TestSchedulingContext_AllocatedExcludesAwayFloatingResources(t *testing.T) {
	newRunningJctx := func(pool string) *JobSchedulingContext {
		job := addFloatingResourceRequest("1", testfixtures.Test1Cpu4GiJob("A", testfixtures.TestDefaultPriorityClass)).
			WithQueued(false).
			WithNewRun("executor-1", "node-1", "node-1", pool, 1)
		return JobSchedulingContextFromJob(job)
	}
	assertResourcesEqual := func(t *testing.T, expected, actual internaltypes.ResourceList, msg string) {
		if expected.AllZero() {
			assert.True(t, actual.AllZero(), "%s: expected zero, got %s", msg, actual)
		} else {
			assert.True(t, expected.Equal(actual), "%s: expected %s, got %s", msg, expected, actual)
		}
	}

	tests := map[string]struct {
		apply          func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext)
		allocatedAfter bool
	}{
		"running": {
			apply:          func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {},
			allocatedAfter: true,
		},
		"evicted": {
			apply: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
			},
			allocatedAfter: false,
		},
		"evicted and rescheduled": {
			apply: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
				_, err = sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
			},
			allocatedAfter: true,
		},
		"evicted, rescheduled and removed": {
			apply: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.EvictJob(jctx)
				require.NoError(t, err)
				_, err = sctx.AddJobSchedulingContext(jctx)
				require.NoError(t, err)
				_, err = sctx.RemoveJob(jctx)
				require.NoError(t, err)
			},
			allocatedAfter: false,
		},
		"preempted": {
			apply: func(t *testing.T, sctx *SchedulingContext, jctx *JobSchedulingContext) {
				_, err := sctx.PreemptJob(jctx)
				require.NoError(t, err)
			},
			allocatedAfter: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			homeJctx := newRunningJctx("pool")
			awayJctx := newRunningJctx("other-pool")
			homeResources := homeJctx.Job.AllResourceRequirements()
			awayResources := awayJctx.Job.AllResourceRequirements()
			awayNonFloating := awayJctx.Job.KubernetesResourceRequirements()
			require.False(t, awayResources.OfType(internaltypes.Floating).AllZero())

			sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, nil, nil, nil, cpu(100), testfixtures.TestPriorityClasses)
			err := sctx.AddQueueSchedulingContext("A", 1.0, 1.0,
				map[string]internaltypes.ResourceList{testfixtures.TestDefaultPriorityClass: homeResources},
				homeResources, demandAtDefaultPriorityClass(homeResources), internaltypes.ResourceList{}, nil)
			require.NoError(t, err)
			err = sctx.AddAwayQueueSchedulingContext(CalculateAwayQueueName("A"), 1.0, 1.0,
				map[string]internaltypes.ResourceList{testfixtures.TestDefaultPriorityClass: awayResources})
			require.NoError(t, err)
			assertResourcesEqual(t, homeResources.Add(awayNonFloating), sctx.Allocated, "initial allocation")

			// The away job only changes the pool's non-floating allocation.
			tc.apply(t, sctx, awayJctx)
			expectedAllocated := homeResources
			if tc.allocatedAfter {
				expectedAllocated = expectedAllocated.Add(awayNonFloating)
			}
			assertResourcesEqual(t, expectedAllocated, sctx.Allocated, "allocation after away job")

			// The home job changes all of it.
			tc.apply(t, sctx, homeJctx)
			if !tc.allocatedAfter {
				expectedAllocated = expectedAllocated.Subtract(homeResources)
			}
			assertResourcesEqual(t, expectedAllocated, sctx.Allocated, "allocation after home job")
		})
	}
}

func TestSchedulingContext_RemoveJob_ErrorsIfQueueContextMissing(t *testing.T) {
	jctx := testSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass)
	sctx := createSchedulingContext(t, jctx, false)
	missingQueueJctx := testSmallCpuJobSchedulingContext("unknown", testfixtures.TestDefaultPriorityClass)

	_, err := sctx.RemoveJob(missingQueueJctx)
	assert.Error(t, err)
}

func createSchedulingContext(t *testing.T, jctx *JobSchedulingContext, isJobExisting bool) *SchedulingContext {
	totalResources := cpu(100)
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(
		totalResources, "pool", configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}})
	require.NoError(t, err)
	sctx := NewSchedulingContext(configuration.PoolConfig{Name: "pool"}, fairnessCostProvider, nil, nil, totalResources, testfixtures.TestPriorityClasses)

	var initialAllocation map[string]internaltypes.ResourceList
	demand := jctx.Job.AllResourceRequirements()
	if isJobExisting {
		rl := jctx.Job.AllResourceRequirements()
		initialAllocation = map[string]internaltypes.ResourceList{jctx.Job.PriorityClassName(): rl}
	}
	err = sctx.AddQueueSchedulingContext(jctx.Job.Queue(), 1.0, 1.0, initialAllocation, demand, demandAtDefaultPriorityClass(demand), internaltypes.ResourceList{}, nil)
	require.NoError(t, err)
	return sctx
}

func testNSmallCpuJobSchedulingContext(queue, priorityClassName string, n int) []*JobSchedulingContext {
	rv := make([]*JobSchedulingContext, n)
	for i := 0; i < n; i++ {
		rv[i] = testSmallCpuJobSchedulingContext(queue, priorityClassName)
	}
	return rv
}

func testSmallCpuJobSchedulingContext(queue, priorityClassName string) *JobSchedulingContext {
	job := testfixtures.Test1Cpu4GiJob(queue, priorityClassName)
	return &JobSchedulingContext{
		JobId:                          job.Id(),
		Job:                            job,
		PodRequirements:                job.PodRequirements(),
		KubernetesResourceRequirements: job.KubernetesResourceRequirements(),
	}
}

func cpu(n int) internaltypes.ResourceList {
	return testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(
		map[string]resource.Quantity{"cpu": resource.MustParse(fmt.Sprintf("%d", n))},
	)
}

func demandAtDefaultPriorityClass(demand internaltypes.ResourceList) map[string]internaltypes.ResourceList {
	return map[string]internaltypes.ResourceList{
		testfixtures.TestDefaultPriorityClass: demand,
	}
}

func demandAtCustomPriorityClass(demand internaltypes.ResourceList, priorityClass string) map[string]internaltypes.ResourceList {
	return map[string]internaltypes.ResourceList{
		priorityClass: demand,
	}
}

func TestSchedulingContext_SetQueueTerminationReason(t *testing.T) {
	sctx := &SchedulingContext{
		QueueSchedulingContexts: map[string]*QueueSchedulingContext{
			"A": {Queue: "A", TerminationReason: "queue scheduling rate limit exceeded"},
			"B": {Queue: "B"},
		},
	}
	sctx.SetQueueTerminationReason("maximum resources scheduled")
	sctx.SetQueueTerminationReason("later reason")
	assert.Equal(t, "queue scheduling rate limit exceeded", sctx.QueueSchedulingContexts["A"].TerminationReason)
	assert.Equal(t, "maximum resources scheduled", sctx.QueueSchedulingContexts["B"].TerminationReason)
}
