package metrics

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/mocks"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/pulsarutils"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/metricevents"
)

const epsilon = 1e-6

func TestReportStateTransitions(t *testing.T) {
	ctx := armadacontext.Background()
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(
		cpu(100),
		poolLabel,
		configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}},
	)
	require.NoError(t, err)
	result := scheduling.SchedulerResult{
		PoolResults: []*scheduling.PoolSchedulingResult{
			{
				Name: "pool1",
				SchedulingResult: &scheduling.SchedulingResult{
					SchedulingContext: &context.SchedulingContext{
						Pool:                 "pool1",
						FairnessCostProvider: fairnessCostProvider,
						QueueSchedulingContexts: map[string]*context.QueueSchedulingContext{
							"queue1": {
								Allocated:                        cpu(10),
								Demand:                           cpu(20),
								ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(cpu(15)),
								DemandCappedAdjustedFairShare:    0.15,
								UncappedAdjustedFairShare:        0.2,
								ShortJobPenalty:                  cpu(28),
								SuccessfulJobSchedulingContexts: map[string]*context.JobSchedulingContext{
									"job1": {
										Job: testfixtures.Test1Cpu4GiJob("queue1", testfixtures.PriorityClass0),
									},
									"job2": {
										Job: testfixtures.Test1Cpu4GiJob("queue1", testfixtures.PriorityClass0),
									},
								},
								UnsuccessfulJobSchedulingContexts: map[string]*context.JobSchedulingContext{
									"job2": {
										Job: testfixtures.Test1Cpu4GiJob("queue1", testfixtures.PriorityClass0),
									},
								},
							},
						},
					},
				},
			},
		},
	}

	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	m.ReportSchedulerResult(ctx, result)

	poolQueue := []string{"pool1", "queue1"}

	consideredJobs := testutil.ToFloat64(m.latestCycleMetrics.Load().consideredJobs.WithLabelValues(poolQueue...))
	assert.Equal(t, 3.0, consideredJobs, "consideredJobs")

	allocated := testutil.ToFloat64(m.latestCycleMetrics.Load().actualShare.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.1, allocated, epsilon, "allocated")

	demand := testutil.ToFloat64(m.latestCycleMetrics.Load().demand.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.2, demand, epsilon, "demand")

	constrainedDemand := testutil.ToFloat64(m.latestCycleMetrics.Load().constrainedDemand.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.15, constrainedDemand, epsilon, "constrainedDemand")

	shortJobPenalty := testutil.ToFloat64(m.latestCycleMetrics.Load().shortJobPenalty.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.28, shortJobPenalty, epsilon, "shortJobPenalty")

	adjustedFairShare := testutil.ToFloat64(m.latestCycleMetrics.Load().adjustedFairShare.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.15, adjustedFairShare, epsilon, "adjustedFairShare")

	uncappedAdjustedFairShare := testutil.ToFloat64(m.latestCycleMetrics.Load().uncappedAdjustedFairShare.WithLabelValues(poolQueue...))
	assert.InDelta(t, 0.2, uncappedAdjustedFairShare, epsilon, "uncappedAdjustedFairShare")

	fairnessError := testutil.ToFloat64(m.latestCycleMetrics.Load().fairnessError.WithLabelValues("pool1"))
	assert.InDelta(t, 0.05, fairnessError, epsilon, "fairnessError")
}

func TestReportQueueHierarchyShares(t *testing.T) {
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(
		cpu(100),
		poolLabel,
		configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}},
	)
	require.NoError(t, err)
	poolResult := func(pool string, shares []context.QueueHierarchyShare) *scheduling.PoolSchedulingResult {
		return &scheduling.PoolSchedulingResult{
			Name: pool,
			SchedulingResult: &scheduling.SchedulingResult{
				SchedulingContext: &context.SchedulingContext{
					Pool:                 pool,
					FairnessCostProvider: fairnessCostProvider,
					QueueHierarchyShares: shares,
				},
			},
		}
	}
	type series struct {
		labelValues []string
		value       float64
	}
	tests := map[string]struct {
		poolResults []*scheduling.PoolSchedulingResult
		expected    []series
	}{
		"one series per row": {
			poolResults: []*scheduling.PoolSchedulingResult{
				poolResult("pool1", []context.QueueHierarchyShare{
					{Group: "pool1", Queue: "a", PathRootToGroup: "/pool1", PathGroupToQueue: "/pool1/team/a", Share: 0.25},
					{Group: "team", Queue: "a", PathRootToGroup: "/pool1/team", PathGroupToQueue: "/team/a", Share: 0.5},
					{Group: "team", Queue: "b", PathRootToGroup: "/pool1/team", PathGroupToQueue: "/team/b", Share: 0.5},
				}),
			},
			expected: []series{
				{labelValues: []string{"pool1", "pool1", "a", "/pool1", "/pool1/team/a"}, value: 0.25},
				{labelValues: []string{"pool1", "team", "a", "/pool1/team", "/team/a"}, value: 0.5},
				{labelValues: []string{"pool1", "team", "b", "/pool1/team", "/team/b"}, value: 0.5},
			},
		},
		"pools are published separately": {
			poolResults: []*scheduling.PoolSchedulingResult{
				poolResult("pool1", []context.QueueHierarchyShare{
					{Group: "team", Queue: "a", PathRootToGroup: "/pool1/team", PathGroupToQueue: "/team/a", Share: 0.5},
				}),
				poolResult("pool2", []context.QueueHierarchyShare{
					{Group: "team", Queue: "a", PathRootToGroup: "/pool2/team", PathGroupToQueue: "/team/a", Share: 0.8},
				}),
			},
			expected: []series{
				{labelValues: []string{"pool1", "team", "a", "/pool1/team", "/team/a"}, value: 0.5},
				{labelValues: []string{"pool2", "team", "a", "/pool2/team", "/team/a"}, value: 0.8},
			},
		},
		"no rows publishes no series": {
			poolResults: []*scheduling.PoolSchedulingResult{poolResult("pool1", nil)},
			expected:    nil,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
			m.ReportSchedulerResult(armadacontext.Background(), scheduling.SchedulerResult{PoolResults: tc.poolResults})

			gauge := m.latestCycleMetrics.Load().queueHierarchyRelativeShare
			// Count first: reading a series with WithLabelValues creates it if it is missing.
			require.Equal(t, len(tc.expected), testutil.CollectAndCount(gauge))
			for _, expected := range tc.expected {
				value := testutil.ToFloat64(gauge.WithLabelValues(expected.labelValues...))
				assert.InDelta(t, expected.value, value, epsilon, "queueHierarchyRelativeShare %v", expected.labelValues)
			}
		})
	}
}

func TestReportOutcomes(t *testing.T) {
	now := time.Now()
	ctx := armadacontext.Background()
	result := scheduling.SchedulerResult{
		PoolResults: []*scheduling.PoolSchedulingResult{
			{
				Name:      "success",
				Outcome:   *scheduling.NewPoolSchedulingOutcome("success-reason", nil),
				StartTime: now,
				EndTime:   now.Add(time.Second * 5),
			},
			{
				Name:      "fail",
				Outcome:   *scheduling.NewPoolSchedulingOutcome("error", fmt.Errorf("failed")),
				StartTime: now,
				EndTime:   now.Add(time.Second * 2),
			},
		},
	}

	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	m.ReportSchedulerResult(ctx, result)

	successOutcome := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("success", SchedulingOutcomeSuccess, "success-reason"))
	assert.Equal(t, 1.0, successOutcome)

	errorOutcome := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("fail", SchedulingOutcomeFailure, "error"))
	assert.Equal(t, 1.0, errorOutcome)
}

func TestReportPerQueueGangStats(t *testing.T) {
	config := testfixtures.TestSchedulingConfig()
	nodeDb, err := nodedb.NewNodeDb(config.PriorityClasses, config.IndexedResources, config.IndexedTaints, config.IndexedNodeLabels, config.WellKnownNodeTypes, testfixtures.TestResourceListFactory)
	require.NoError(t, err)
	result := scheduling.SchedulerResult{
		PoolResults: []*scheduling.PoolSchedulingResult{{
			Name: "pool1",
			SchedulingResult: &scheduling.SchedulingResult{
				AdditionalSchedulingInfo: &scheduling.SchedulingInformation{
					NodeDb: nodeDb,
					StatsPerQueue: map[string]scheduling.QueueStats{
						"queue1": {
							NewGangs: scheduling.GangAttemptStats{BySchedulingType: map[context.SchedulingType]scheduling.AttemptStats{
								context.ScheduledWithoutPreemption:       {Count: 2, Time: 20 * time.Millisecond},
								context.ScheduledWithFairSharePreemption: {Count: 1, Time: 10 * time.Millisecond},
								context.None:                             {Count: 2, Time: 10 * time.Millisecond},
							}},
							ExistingGangs: scheduling.GangAttemptStats{BySchedulingType: map[context.SchedulingType]scheduling.AttemptStats{
								context.Rescheduled: {Count: 2, Time: 5 * time.Millisecond},
							}},
						},
					},
				},
			},
		}},
	}

	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	m.ReportSchedulerResult(armadacontext.Background(), result)
	cycle := m.latestCycleMetrics.Load()

	tests := map[string]struct {
		gauge    *prometheus.GaugeVec
		labels   []string
		expected float64
	}{
		"new jobs scheduled without preemption":    {cycle.gangsConsidered, []string{"pool1", "queue1", newJobType, "no-preemption"}, 2},
		"new jobs scheduled with fair share":       {cycle.gangsConsidered, []string{"pool1", "queue1", newJobType, "fairshare"}, 1},
		"new jobs failed":                          {cycle.gangsConsidered, []string{"pool1", "queue1", newJobType, "none"}, 2},
		"existing jobs rescheduled":                {cycle.gangsConsidered, []string{"pool1", "queue1", existingJobType, "rescheduled"}, 2},
		"time spent scheduling without preemption": {cycle.perQueueCycleTime, []string{"pool1", "queue1", newJobType, "no-preemption"}, 20},
		"time spent scheduling with fair share":    {cycle.perQueueCycleTime, []string{"pool1", "queue1", newJobType, "fairshare"}, 10},
		"time spent failing new jobs":              {cycle.perQueueCycleTime, []string{"pool1", "queue1", newJobType, "none"}, 10},
		"time spent rescheduling existing jobs":    {cycle.perQueueCycleTime, []string{"pool1", "queue1", existingJobType, "rescheduled"}, 5},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, testutil.ToFloat64(tc.gauge.WithLabelValues(tc.labels...)))
		})
	}
}

func TestReportSubmitCheckDuration(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")

	m.ReportSubmitCheckDuration(map[string]time.Duration{
		"queue1": 250 * time.Millisecond,
		"queue2": 50 * time.Millisecond,
		"queue3": 723 * time.Microsecond,
	})

	assertHistogramObservation(t, m.submitCheckDuration, 1, 250.0, "queue1")
	assertHistogramObservation(t, m.submitCheckDuration, 1, 50.0, "queue2")
	assertHistogramObservation(t, m.submitCheckDuration, 1, 0.723, "queue3")

	m.ReportSubmitCheckDuration(map[string]time.Duration{
		"queue1": 100 * time.Millisecond,
	})
	assertHistogramObservation(t, m.submitCheckDuration, 2, 350.0, "queue1")
	assertHistogramObservation(t, m.submitCheckDuration, 1, 50.0, "queue2")
}

func TestReportMainLoopCycle(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")

	m.ReportMainLoopCycleCompleted(100*time.Millisecond, true, Scheduling)
	m.ReportMainLoopCycleCompleted(300*time.Millisecond, true, Scheduling)
	m.ReportMainLoopCycleCompleted(70*time.Millisecond, false, Scheduling)
	m.ReportMainLoopCycleCompleted(20*time.Millisecond, true, Reconciliation)
	m.ReportMainLoopCycleCompleted(50*time.Millisecond, false, Reconciliation)

	// Each loop type / outcome combination is recorded independently.
	assertHistogramObservation(t, m.mainLoopCycleTime, 2, 400.0, string(Scheduling), SchedulingOutcomeSuccess)
	assertHistogramObservation(t, m.mainLoopCycleTime, 1, 70.0, string(Scheduling), SchedulingOutcomeFailure)
	assertHistogramObservation(t, m.mainLoopCycleTime, 1, 20.0, string(Reconciliation), SchedulingOutcomeSuccess)
	assertHistogramObservation(t, m.mainLoopCycleTime, 1, 50.0, string(Reconciliation), SchedulingOutcomeFailure)
}

func assertHistogramObservation(t *testing.T, vec *prometheus.HistogramVec, wantCount uint64, wantSumMillis float64, labelValues ...string) {
	t.Helper()
	obs, err := vec.GetMetricWithLabelValues(labelValues...)
	require.NoError(t, err)
	metric := &dto.Metric{}
	require.NoError(t, obs.(prometheus.Metric).Write(metric))
	assert.Equal(t, wantCount, metric.Histogram.GetSampleCount())
	assert.InDelta(t, wantSumMillis, metric.Histogram.GetSampleSum(), epsilon)
}

func TestResetLeaderMetrics_Counters(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	poolAndQueueAndPriorityClassTypeLabels := []string{"pool1", "queue1", "priorityClass1", "type1"}

	testResetCounter := func(vec *prometheus.CounterVec, labelValues []string) {
		vec.WithLabelValues(labelValues...).Inc()
		counterVal := testutil.ToFloat64(vec.WithLabelValues(labelValues...))
		assert.Equal(t, 1.0, counterVal)
		m.resetLeaderMetrics()
		counterVal = testutil.ToFloat64(vec.WithLabelValues(labelValues...))
		assert.Equal(t, 0.0, counterVal)
	}

	testResetCounter(m.scheduledJobs, append(poolAndQueueAndPriorityClassTypeLabels, homePlacementType))
	testResetCounter(m.preemptedJobs, poolAndQueueAndPriorityClassTypeLabels)
	testResetCounter(m.failedJobs, poolAndQueueAndPriorityClassTypeLabels)
}

func TestResetLeaderMetrics_ResetsLatestCycleMetrics(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	poolLabelValues := []string{"pool1"}
	poolQueueLabelValues := []string{"pool1", "queue1"}
	poolQueueResourceLabelValues := []string{"pool1", "queue1", "cpu"}
	nodeResourceLabelValues := []string{"pool1", "node1", "cluster1", "type1", "cpu", "", "true", "false", "pool1", CapacityClassDedicated, "", "none"}
	queueHierarchyLabelValues := []string{"pool1", "pool1", "queue1", "/pool1", "/pool1/queue1"}

	testResetGauge := func(getVec func(metrics *cycleMetrics) *prometheus.GaugeVec, labelValues []string) {
		vec := getVec(m)
		vec.WithLabelValues(labelValues...).Inc()
		counterVal := testutil.ToFloat64(vec.WithLabelValues(labelValues...))
		assert.Equal(t, 1.0, counterVal)
		m.resetLeaderMetrics()
		vec = getVec(m)
		counterVal = testutil.ToFloat64(vec.WithLabelValues(labelValues...))
		assert.Equal(t, 0.0, counterVal)
	}

	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().consideredJobs }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().fairShare }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().adjustedFairShare }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().actualShare }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().fairnessError }, []string{"pool1"})
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().demand }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().constrainedDemand }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().shortJobPenalty }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().gangsConsidered }, append(poolQueueLabelValues, newJobType, "no-preemption"))
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().gangsScheduled }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec {
		return m.latestCycleMetrics.Load().firstGangQueuePosition
	}, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec {
		return m.latestCycleMetrics.Load().lastGangQueuePosition
	}, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().perQueueCycleTime }, append(poolQueueLabelValues, newJobType, "no-preemption"))
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().loopNumber }, poolLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().evictedJobs }, poolQueueLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().evictedResources }, poolQueueResourceLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec {
		return m.latestCycleMetrics.Load().nodeAllocatableResource
	}, nodeResourceLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec {
		return m.latestCycleMetrics.Load().nodeAllocatedResource
	}, nodeResourceLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec { return m.latestCycleMetrics.Load().nodePoolSize }, poolLabelValues)
	testResetGauge(func(metrics *cycleMetrics) *prometheus.GaugeVec {
		return m.latestCycleMetrics.Load().queueHierarchyRelativeShare
	}, queueHierarchyLabelValues)
}

func TestDisableLeaderMetrics(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
	poolQueueLabelValues := []string{"pool1", "queue1"}
	poolAndQueueAndPriorityClassTypeLabels := []string{"pool1", "queue1", "priorityClass1", "type1"}

	collect := func(m *cycleMetrics) []prometheus.Metric {
		m.scheduledJobs.WithLabelValues(append(poolAndQueueAndPriorityClassTypeLabels, homePlacementType)...).Inc()
		m.preemptedJobs.WithLabelValues(poolAndQueueAndPriorityClassTypeLabels...).Inc()
		m.latestCycleMetrics.Load().consideredJobs.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().fairShare.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().adjustedFairShare.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().actualShare.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().fairnessError.WithLabelValues("pool1").Inc()
		m.latestCycleMetrics.Load().demand.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().constrainedDemand.WithLabelValues(poolQueueLabelValues...).Inc()
		m.latestCycleMetrics.Load().shortJobPenalty.WithLabelValues(poolQueueLabelValues...).Inc()

		m.scheduleCycleTime.Observe(float64(1000))
		m.scheduleCycleOutcome.WithLabelValues(SchedulingOutcomeSuccess)
		m.reconciliationCycleTime.Observe(float64(1000))
		m.ReportMainLoopCycleCompleted(20*time.Millisecond, true, Reconciliation)
		m.poolSchedulingCycleTime.WithLabelValues("pool1").Observe(float64(1000))
		m.poolSchedulingOutcome.WithLabelValues("pool1", SchedulingOutcomeSuccess, "reason")
		m.latestCycleMetrics.Load().gangsConsidered.WithLabelValues("pool1", "queue1", newJobType, "no-preemption").Inc()
		m.latestCycleMetrics.Load().gangsScheduled.WithLabelValues("pool1", "queue1").Inc()
		m.latestCycleMetrics.Load().firstGangQueuePosition.WithLabelValues("pool1", "queue1").Inc()
		m.latestCycleMetrics.Load().lastGangQueuePosition.WithLabelValues("pool1", "queue1").Inc()
		m.latestCycleMetrics.Load().perQueueCycleTime.WithLabelValues("pool1", "queue1", newJobType, "no-preemption").Inc()
		m.latestCycleMetrics.Load().loopNumber.WithLabelValues("pool1").Inc()
		m.latestCycleMetrics.Load().evictedJobs.WithLabelValues("pool1", "queue1").Inc()
		m.latestCycleMetrics.Load().evictedResources.WithLabelValues("pool1", "queue1", "cpu").Inc()
		m.latestCycleMetrics.Load().nodeAllocatableResource.WithLabelValues("pool1", "node1", "cluster1", "type1", "cpu", "", "true", "false", "pool1", CapacityClassDedicated, "", "none").Inc()
		m.latestCycleMetrics.Load().nodeAllocatedResource.WithLabelValues("pool1", "node1", "cluster1", "type1", "cpu", "", "true", "false", "pool1", CapacityClassDedicated, "", "none").Inc()
		m.latestCycleMetrics.Load().nodePoolSize.WithLabelValues("pool1").Inc()
		m.latestCycleMetrics.Load().queueHierarchyRelativeShare.WithLabelValues("pool1", "pool1", "queue1", "/pool1", "/pool1/queue1").Inc()

		ch := make(chan prometheus.Metric, 1000)
		m.collect(ch)
		collected := make([]prometheus.Metric, 0, len(ch))
		for len(ch) > 0 {
			collected = append(collected, <-ch)
		}
		return collected
	}

	// Enabled
	assert.True(t, len(collect(m)) > 2)

	// Disabled
	m.disableLeaderMetrics()
	assert.Equal(t, 2, len(collect(m)))

	// Enabled
	m.enableLeaderMetrics()
	assert.True(t, len(collect(m)) > 2)
}

func TestPublishCycleMetrics(t *testing.T) {
	ts := time.Now()
	ctx := armadacontext.Background()
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	mockPublisher := mocks.NewMockPublisher[*metricevents.Event](ctrl)
	m := newCycleMetrics(mockPublisher, "")

	fairnessCostProvider, err := fairness.NewDominantResourceFairness(
		cpu(100),
		poolLabel,
		configuration.SchedulingConfig{DominantResourceFairnessResourcesToConsider: []string{"cpu"}},
	)
	require.NoError(t, err)
	spotPrice := float64(5)
	schedulerResult := scheduling.SchedulerResult{
		PoolResults: []*scheduling.PoolSchedulingResult{
			{
				Name: "pool1",
				SchedulingResult: &scheduling.SchedulingResult{
					SchedulingContext: &context.SchedulingContext{
						Pool:                 "pool1",
						Finished:             ts,
						FairnessCostProvider: fairnessCostProvider,
						TotalResources:       cpu(100),
						QueueSchedulingContexts: map[string]*context.QueueSchedulingContext{
							"queue1": {
								Queue:                            "queue1",
								Allocated:                        cpu(10),
								Demand:                           cpu(20),
								ConstrainedDemandByPriorityClass: demandAtDefaultPriorityClass(cpu(15)),
								BillableResource:                 cpu(9),
							},
						},
						SpotPrice: &spotPrice,
					},
				},
			},
			{
				// Failed pools should have no data to publish and fail the other pools sending data
				Name:             "pool2",
				Outcome:          *scheduling.NewPoolSchedulingOutcome("error", fmt.Errorf("error")),
				SchedulingResult: nil,
			},
		},
	}

	expectedMetrics := &metricevents.QueueMetrics{
		ActualShare:       0.1,
		Demand:            0.2,
		ConstrainedDemand: 0.15,
		DemandByResourceType: map[string]*resource.Quantity{
			"cpu":                    mustParseResourcePtr("20"),
			"memory":                 mustParseResourcePtr("0"),
			"nvidia.com/gpu":         mustParseResourcePtr("0"),
			"test-floating-resource": mustParseResourcePtr("0"),
		},
		ConstrainedDemandByResourceType: map[string]*resource.Quantity{
			"cpu":                    mustParseResourcePtr("15"),
			"memory":                 mustParseResourcePtr("0"),
			"nvidia.com/gpu":         mustParseResourcePtr("0"),
			"test-floating-resource": mustParseResourcePtr("0"),
		},
		BillableAllocationByResourceType: map[string]*resource.Quantity{
			"cpu":                    mustParseResourcePtr("9"),
			"memory":                 mustParseResourcePtr("0"),
			"nvidia.com/gpu":         mustParseResourcePtr("0"),
			"test-floating-resource": mustParseResourcePtr("0"),
		},
	}

	mockPublisher.EXPECT().PublishMessages(ctx, gomock.Any()).DoAndReturn(func(ctx *armadacontext.Context, events ...*metricevents.Event) error {
		require.Equal(t, 1, len(events))
		actual := events[0].GetCycleMetrics()
		assert.Equal(t, "pool1", actual.Pool)

		require.Equal(t, spotPrice, actual.SpotPrice)
		require.Equal(t, protoutil.ToTimestamp(ts), actual.CycleTime)
		queueMetrics := actual.GetQueueMetrics()["queue1"]
		require.NotNil(t, queueMetrics)

		assert.Equal(t, expectedMetrics.ActualShare, queueMetrics.ActualShare)
		assert.Equal(t, expectedMetrics.Demand, queueMetrics.Demand)
		assert.Equal(t, expectedMetrics.ConstrainedDemand, queueMetrics.ConstrainedDemand)
		require.Equal(t, protoutil.ToTimestamp(ts), actual.CycleTime)

		require.Equal(t, len(expectedMetrics.DemandByResourceType), len(queueMetrics.DemandByResourceType))
		for r, q := range expectedMetrics.DemandByResourceType {
			actualQty := *queueMetrics.DemandByResourceType[r]
			assert.True(t, q.Equal(actualQty),
				"DemandByResourceType for resource type %s are not equal.  Expected %s, got %s", r, q.String(), actualQty.String())
		}

		require.Equal(t, len(expectedMetrics.ConstrainedDemandByResourceType), len(queueMetrics.ConstrainedDemandByResourceType))
		for r, q := range expectedMetrics.ConstrainedDemandByResourceType {
			actualQty := *queueMetrics.ConstrainedDemandByResourceType[r]
			assert.True(t, q.Equal(actualQty),
				"ConstrainedDemandByResourceType for resource type %s are not equal.  Expected %s, got %s", r, q.String(), actualQty.String())
		}
		require.Equal(t, len(expectedMetrics.BillableAllocationByResourceType), len(queueMetrics.BillableAllocationByResourceType))
		for r, q := range expectedMetrics.BillableAllocationByResourceType {
			actualQty := *queueMetrics.BillableAllocationByResourceType[r]
			assert.True(t, q.Equal(actualQty),
				"BillableAllocationByResourceType for resource type %s are not equal.  Expected %s, got %s", r, q.String(), actualQty.String())
		}

		return nil
	})
	m.publishCycleMetrics(ctx, schedulerResult)
}

func TestReportPoolSchedulingOutcomes(t *testing.T) {
	m := newCycleMetrics(pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")

	type outcome struct {
		pool              string
		schedulingOutcome *scheduling.PoolSchedulingOutcome
	}
	outcomes := []outcome{
		{
			pool:              "pool-1",
			schedulingOutcome: scheduling.NewPoolSchedulingOutcome(scheduling.PoolSchedulingTerminationReasonError, fmt.Errorf("error")),
		},
		{
			pool:              "pool-2",
			schedulingOutcome: scheduling.NewPoolSchedulingOutcome(scheduling.PoolSchedulingTerminationReasonCompleted, nil),
		},
		{
			pool:              "pool-3",
			schedulingOutcome: scheduling.NewPoolSchedulingOutcome(scheduling.PoolSchedulingTerminationReasonTimeout, nil),
		},
		{
			pool:              "pool-4",
			schedulingOutcome: scheduling.NewPoolSchedulingOutcome(scheduling.PoolSchedulingTerminationReasonRateLimit, nil),
		},
	}

	for _, outcome := range outcomes {
		m.ReportPoolSchedulingOutcome(outcome.pool, *outcome.schedulingOutcome)
	}

	failureCount := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("pool-1", SchedulingOutcomeFailure, string(scheduling.PoolSchedulingTerminationReasonError)))
	assert.Equal(t, 1.0, failureCount, "failure outcome metric does not match")

	completedCount := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("pool-2", SchedulingOutcomeSuccess, string(scheduling.PoolSchedulingTerminationReasonCompleted)))
	assert.Equal(t, 1.0, completedCount, "completed outcome metric does not match")

	timeoutCount := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("pool-3", SchedulingOutcomeSuccess, string(scheduling.PoolSchedulingTerminationReasonTimeout)))
	assert.Equal(t, 1.0, timeoutCount, "timeout outcome metric does not match")

	rateLimitCount := testutil.ToFloat64(m.poolSchedulingOutcome.WithLabelValues("pool-4", SchedulingOutcomeSuccess, string(scheduling.PoolSchedulingTerminationReasonRateLimit)))
	assert.Equal(t, 1.0, rateLimitCount, "rate limit outcome metric does not match")
}

func mustParseResourcePtr(qtyStr string) *resource.Quantity {
	q := resource.MustParse(qtyStr)
	return &q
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
