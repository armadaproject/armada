package metrics

import (
	"fmt"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	log "github.com/armadaproject/armada/internal/common/logging"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/pulsarutils"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/pkg/metricevents"
)

var (
	poolLabels                             = []string{poolLabel}
	poolAndPriorityLabels                  = []string{poolLabel, priorityLabel}
	poolAndQueueLabels                     = []string{poolLabel, queueLabel}
	poolAndQueueAndPriorityClassTypeLabels = []string{poolLabel, queueLabel, priorityClassLabel, typeLabel}
	poolAndShapeLabels                     = []string{poolLabel, jobShapeLabel}
	poolAndShapeAndReasonLabels            = []string{poolLabel, jobShapeLabel, unschedulableReasonLabel}
	poolQueueAndResourceLabels             = []string{poolLabel, queueLabel, resourceLabel}
	poolQueueHierarchyLabels               = []string{poolLabel, groupLabel, queueLabel, pathRootToGroupLabel, pathGroupToQueueLabel}
	poolAndOutcomeLabels                   = []string{poolLabel, outcomeLabel, terminationReasonLabel}
	poolAndStageLabels                     = []string{poolLabel, stageLabel}
	loopTypeAndOutcomeLabels               = []string{typeLabel, outcomeLabel}
	nodeLabels                             = []string{poolLabel, nodeLabel, clusterLabel, nodeTypeLabel, resourceLabel, reservationLabel, schedulableLabel, overAllocatedLabel, physicalPoolLabel, capacityClassLabel, scalableUnitLabel, nodeCategoryLabel}
	defaultType                            = "unknown"
	homePlacementType                      = "home"
	awayPlacementType                      = "away"
	reconcilerFailureType                  = "reconciler"
)

type LoopType string

const (
	Reconciliation LoopType = "reconciliation"
	Scheduling     LoopType = "scheduling"
)

type perCycleMetrics struct {
	consideredJobs               *prometheus.GaugeVec
	fairShare                    *prometheus.GaugeVec
	adjustedFairShare            *prometheus.GaugeVec
	uncappedAdjustedFairShare    *prometheus.GaugeVec
	actualShare                  *prometheus.GaugeVec
	billableResource             *prometheus.GaugeVec
	fairnessError                *prometheus.GaugeVec
	demand                       *prometheus.GaugeVec
	constrainedDemand            *prometheus.GaugeVec
	shortJobPenalty              *prometheus.GaugeVec
	queueWeight                  *prometheus.GaugeVec
	rawQueueWeight               *prometheus.GaugeVec
	gangsConsidered              *prometheus.GaugeVec
	gangsScheduled               *prometheus.GaugeVec
	firstGangQueuePosition       *prometheus.GaugeVec
	lastGangQueuePosition        *prometheus.GaugeVec
	perQueueCycleTime            *prometheus.GaugeVec
	loopNumber                   *prometheus.GaugeVec
	evictedJobs                  *prometheus.GaugeVec
	evictedResources             *prometheus.GaugeVec
	spotPrice                    *prometheus.GaugeVec
	spotPriceOverride            *prometheus.GaugeVec
	indicativeShare              *prometheus.GaugeVec
	nodePreemptibility           *prometheus.GaugeVec
	protectedFractionOfFairShare *prometheus.GaugeVec
	nodeAllocatableResource      *prometheus.GaugeVec
	nodeAllocatedResource        *prometheus.GaugeVec
	indicativePrice              *prometheus.GaugeVec
	indicativePriceSchedulable   *prometheus.GaugeVec
	idealisedScheduledValue      *prometheus.GaugeVec
	idealisedAllocatedResource   *prometheus.GaugeVec
	realisedScheduledValue       *prometheus.GaugeVec
	nodePoolSize                 *prometheus.GaugeVec
	queueHierarchyRelativeShare  *prometheus.GaugeVec
}

func newPerCycleMetrics() *perCycleMetrics {
	consideredJobs := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "considered_jobs",
			Help: "Number of jobs considered",
		},
		poolAndQueueLabels,
	)

	fairShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "fair_share",
			Help: "Fair share of each queue",
		},
		poolAndQueueLabels,
	)

	adjustedFairShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "adjusted_fair_share",
			Help: "Adjusted Fair share of each queue",
		},
		poolAndQueueLabels,
	)

	uncappedAdjustedFairShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "uncapped_adjusted_fair_share",
			Help: "Adjusted Fair share of each queue, not capped by demand",
		},
		poolAndQueueLabels,
	)

	actualShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "actual_share",
			Help: "Actual Fair share of each queue",
		},
		poolAndQueueLabels,
	)

	demand := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "demand",
			Help: "Demand of each queue",
		},
		poolAndQueueLabels,
	)

	constrainedDemand := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "constrained_demand",
			Help: "Constrained demand of each queue and pool.  This differs from demand in that it limits demand by scheduling constraints",
		},
		poolAndQueueLabels,
	)

	shortJobPenalty := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "short_job_penalty",
			Help: "Short job penalty for each queue. This is the resource used by jobs that started recently and exited soon after they started.",
		},
		poolAndQueueLabels,
	)

	queueWeight := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "queue_weight",
			Help: "Queue weight after overrides, or base share of the pool for hierarchical queues",
		},
		poolAndQueueLabels,
	)

	rawQueueWeight := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "raw_queue_weight",
			Help: "Weight of the queue before multipliers have been applied",
		},
		poolAndQueueLabels,
	)

	fairnessError := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "fairness_error",
			Help: "Cumulative delta between adjusted fair share and actual share for all users who are below their fair share",
		},
		[]string{poolLabel},
	)

	gangsConsidered := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "gangs_considered",
			Help: "Number of gangs considered in this scheduling cycle",
		},
		poolAndQueueLabels,
	)

	gangsScheduled := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "gangs_scheduled",
			Help: "Number of gangs scheduled in this scheduling cycle",
		},
		poolAndQueueLabels,
	)

	firstGangQueuePosition := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "first_gang_queue_position",
			Help: "First position in the scheduling loop where a gang was considered",
		},
		poolAndQueueLabels,
	)

	lastGangQueuePosition := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "last_gang_queue_position",
			Help: "Last position in the scheduling loop where a gang was considered",
		},
		poolAndQueueLabels,
	)

	perQueueCycleTime := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "per_queue_schedule_cycle_times",
			Help: "Per queue cycle time when in a scheduling round.",
		},
		poolAndQueueLabels,
	)

	loopNumber := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "loop_number",
			Help: "Number of scheduling loops in this cycle",
		},
		poolLabels,
	)

	evictedJobs := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "evicted_jobs",
			Help: "Number of jobs evicted in this cycle",
		},
		poolAndQueueLabels,
	)

	evictedResources := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "evicted_resources",
			Help: "Resources evicted in this cycle",
		},
		poolQueueAndResourceLabels,
	)

	billableResources := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "billable_resources",
			Help: "Resources billable for in this cycle",
		},
		poolQueueAndResourceLabels,
	)

	spotPrice := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "spot_price",
			Help: "spot price for given pool",
		},
		poolLabels,
	)

	spotPriceOverride := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "spot_price_override",
			Help: "spot price override applied to the price-setting queue under second-price billing",
		},
		poolAndQueueLabels,
	)

	indicativeShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "indicative_share",
			Help: "indicative share for some priority in the given pool",
		},
		poolAndPriorityLabels,
	)

	nodePreemptibility := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "node_preemptibility",
			Help: "is it possible to clear this node by preempting any jobs on it?",
		},
		[]string{poolLabel, nodeLabel, clusterLabel, nodeTypeLabel, "isPreemptible", "reason"},
	)

	protectedFractionOfFairShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "protected_fraction_of_fair_share",
			Help: "config value protectedFractionOfFairShare - will evict preemptible jobs if actual_share / max(fair_share, adjusted_fair_share) is greater than this",
		},
		[]string{poolLabel},
	)

	nodeAllocatableResource := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "node_allocatable_resource",
			Help: "Resource that can be allocated to Armada jobs on this node",
		},
		nodeLabels,
	)

	nodeAllocatedResource := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "node_allocated_resource",
			Help: "Resource allocated by Armada jobs on this node",
		},
		nodeLabels,
	)

	indicativePrice := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "indicative_price",
			Help: "indicative price for configured job in pool",
		},
		poolAndShapeLabels,
	)

	indicativePriceSchedulable := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "indicative_price_is_schedulable",
			Help: "determines whether defined job is at all schedulable",
		},
		poolAndShapeAndReasonLabels,
	)

	idealisedScheduledValue := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "idealised_scheduled_value",
			Help: "Idealised value scheduled per queue",
		},
		poolAndQueueLabels,
	)

	idealisedAllocatedResource := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "idealised_allocated_resource",
			Help: "Idealised value scheduled per queue",
		},
		[]string{poolLabel, queueLabel, resourceLabel},
	)

	realisedScheduledValue := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "realised_scheduled_value",
			Help: "Realised value scheduled per queue",
		},
		poolAndQueueLabels,
	)

	nodePoolSize := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "node_pool_size",
			Help: "Number of nodes in each pool",
		},
		poolLabels,
	)

	queueHierarchyRelativeShare := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: ArmadaSchedulerMetricsPrefix + "queue_hierarchy_relative_share",
			Help: "Queue's fairshare within each group of the queue hierarchy. Only populated for pools with hierarchical queues enabled",
		},
		poolQueueHierarchyLabels,
	)

	return &perCycleMetrics{
		consideredJobs:               consideredJobs,
		fairShare:                    fairShare,
		adjustedFairShare:            adjustedFairShare,
		uncappedAdjustedFairShare:    uncappedAdjustedFairShare,
		actualShare:                  actualShare,
		demand:                       demand,
		constrainedDemand:            constrainedDemand,
		shortJobPenalty:              shortJobPenalty,
		queueWeight:                  queueWeight,
		rawQueueWeight:               rawQueueWeight,
		fairnessError:                fairnessError,
		gangsConsidered:              gangsConsidered,
		gangsScheduled:               gangsScheduled,
		firstGangQueuePosition:       firstGangQueuePosition,
		lastGangQueuePosition:        lastGangQueuePosition,
		perQueueCycleTime:            perQueueCycleTime,
		loopNumber:                   loopNumber,
		evictedJobs:                  evictedJobs,
		evictedResources:             evictedResources,
		billableResource:             billableResources,
		spotPrice:                    spotPrice,
		spotPriceOverride:            spotPriceOverride,
		indicativeShare:              indicativeShare,
		nodePreemptibility:           nodePreemptibility,
		protectedFractionOfFairShare: protectedFractionOfFairShare,
		nodeAllocatableResource:      nodeAllocatableResource,
		nodeAllocatedResource:        nodeAllocatedResource,
		indicativePrice:              indicativePrice,
		indicativePriceSchedulable:   indicativePriceSchedulable,
		idealisedScheduledValue:      idealisedScheduledValue,
		idealisedAllocatedResource:   idealisedAllocatedResource,
		realisedScheduledValue:       realisedScheduledValue,
		nodePoolSize:                 nodePoolSize,
		queueHierarchyRelativeShare:  queueHierarchyRelativeShare,
	}
}

type cycleMetrics struct {
	leaderMetricsEnabled bool
	scalableUnitLabelKey string

	scheduledJobs           *prometheus.CounterVec
	preemptedJobs           *prometheus.CounterVec
	failedJobs              *prometheus.CounterVec
	poolSchedulingOutcome   *prometheus.CounterVec
	poolSchedulingCycleTime *prometheus.HistogramVec
	poolSchedulingStageTime *prometheus.HistogramVec
	schedulingDuration      prometheus.Histogram
	scheduleCycleOutcome    *prometheus.CounterVec
	scheduleCycleTime       prometheus.Histogram
	mainLoopCycleTime       *prometheus.HistogramVec
	reconciliationCycleTime prometheus.Histogram
	submitCheckDuration     *prometheus.HistogramVec
	latestCycleMetrics      atomic.Pointer[perCycleMetrics]
	metricsPublisher        pulsarutils.Publisher[*metricevents.Event]
}

func newCycleMetrics(publisher pulsarutils.Publisher[*metricevents.Event], scalableUnitLabelKey string) *cycleMetrics {
	scheduledJobs := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "scheduled_jobs",
			Help: "Number of events scheduled",
		},
		append(poolAndQueueAndPriorityClassTypeLabels, "placement_type"),
	)

	preemptedJobs := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "preempted_jobs",
			Help: "Number of jobs preempted",
		},
		poolAndQueueAndPriorityClassTypeLabels,
	)

	failedJobs := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "failed_jobs",
			Help: "Number of jobs failed",
		},
		poolAndQueueAndPriorityClassTypeLabels,
	)

	scheduleCycleTime := prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "schedule_cycle_times",
			Help:    "Cycle time when in a scheduling round.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
	)

	scheduleCycleOutcome := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "schedule_outcome",
			Help: "Count of scheduling cycles completed by outcome",
		},
		[]string{outcomeLabel},
	)

	mainLoopCycleTime := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "main_loop_cycle_time",
			Help:    "Time taken for a main loop iteration, by loop type and outcome, in milliseconds.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
		loopTypeAndOutcomeLabels,
	)

	reconciliationCycleTime := prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "reconciliation_cycle_times",
			Help:    "Cycle time when in a scheduling round.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
	)

	schedulingDuration := prometheus.NewHistogram(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "scheduling_cycle_times",
			Help:    "Time taken for the scheduling algo to schedule on all pools, in milliseconds.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
	)

	poolSchedulingOutcome := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "pool_scheduling_outcome",
			Help: "Number of scheduling attempts per pool by outcome",
		},
		poolAndOutcomeLabels,
	)

	poolSchedulingCycleTime := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "pool_scheduling_cycle_times",
			Help:    "Time taken to schedule on a given pool.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
		poolLabels,
	)

	poolSchedulingStageTime := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "pool_scheduling_stage_time",
			Help:    "Time taken by setup/dataloading and processing/scheduling within a pool cycle.",
			Buckets: prometheus.ExponentialBuckets(10.0, 1.1, 110),
		},
		poolAndStageLabels,
	)

	submitCheckDuration := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "submit_check_times",
			Help:    "Time spent in submit check per queue per scheduling cycle, in milliseconds.",
			Buckets: prometheus.ExponentialBuckets(0.5, 1.5, 25),
		},
		[]string{queueLabel},
	)

	cycleMetrics := &cycleMetrics{
		leaderMetricsEnabled:    true,
		scalableUnitLabelKey:    scalableUnitLabelKey,
		scheduledJobs:           scheduledJobs,
		preemptedJobs:           preemptedJobs,
		failedJobs:              failedJobs,
		poolSchedulingOutcome:   poolSchedulingOutcome,
		poolSchedulingCycleTime: poolSchedulingCycleTime,
		poolSchedulingStageTime: poolSchedulingStageTime,
		schedulingDuration:      schedulingDuration,
		scheduleCycleTime:       scheduleCycleTime,
		scheduleCycleOutcome:    scheduleCycleOutcome,
		mainLoopCycleTime:       mainLoopCycleTime,
		reconciliationCycleTime: reconciliationCycleTime,
		submitCheckDuration:     submitCheckDuration,
		latestCycleMetrics:      atomic.Pointer[perCycleMetrics]{},
		metricsPublisher:        publisher,
	}
	cycleMetrics.latestCycleMetrics.Store(newPerCycleMetrics())
	return cycleMetrics
}

func (m *cycleMetrics) enableLeaderMetrics() {
	m.leaderMetricsEnabled = true
}

func (m *cycleMetrics) disableLeaderMetrics() {
	m.resetLeaderMetrics()
	m.leaderMetricsEnabled = false
}

func (m *cycleMetrics) resetLeaderMetrics() {
	m.preemptedJobs.Reset()
	m.scheduledJobs.Reset()
	m.failedJobs.Reset()
	m.poolSchedulingOutcome.Reset()
	m.latestCycleMetrics.Store(newPerCycleMetrics())
}

func (m *cycleMetrics) ReportMainLoopCycleCompleted(cycleTime time.Duration, success bool, loopType LoopType) {
	result := SchedulingOutcomeSuccess
	if !success {
		result = SchedulingOutcomeFailure
	}
	m.mainLoopCycleTime.WithLabelValues(string(loopType), result).Observe(float64(cycleTime.Milliseconds()))
}

func (m *cycleMetrics) ReportScheduleCycleTime(cycleTime time.Duration) {
	m.scheduleCycleTime.Observe(float64(cycleTime.Milliseconds()))
}

func (m *cycleMetrics) ReportScheduleCycleOutcome(success bool) {
	result := SchedulingOutcomeSuccess
	if !success {
		result = SchedulingOutcomeFailure
	}
	m.scheduleCycleOutcome.WithLabelValues(result).Inc()
}

func (m *cycleMetrics) ReportReconcileCycleTime(cycleTime time.Duration) {
	m.reconciliationCycleTime.Observe(float64(cycleTime.Milliseconds()))
}

func (m *cycleMetrics) ReportJobPreemptedWithType(job *jobdb.Job, preemptionType context.PreemptionType) {
	if job.LatestRun() == nil {
		return
	}
	m.preemptedJobs.WithLabelValues(job.LatestRun().Pool(), job.Queue(), job.PriorityClassName(), string(preemptionType)).Inc()
}

func (m *cycleMetrics) ReportPoolSchedulingOutcome(pool string, outcome scheduling.PoolSchedulingOutcome) {
	terminationReason := string(outcome.TerminationReason())
	result := SchedulingOutcomeSuccess
	if !outcome.Success() {
		result = SchedulingOutcomeFailure
	}
	m.poolSchedulingOutcome.WithLabelValues(pool, result, terminationReason).Inc()
}

func (m *cycleMetrics) ReportPoolSchedulingCycleTime(pool string, cycleTime time.Duration) {
	m.poolSchedulingCycleTime.WithLabelValues(pool).Observe(float64(cycleTime.Milliseconds()))
}

func (m *cycleMetrics) ReportPoolSchedulingStageTime(pool string, stage string, duration time.Duration) {
	if duration <= 0 {
		return
	}
	m.poolSchedulingStageTime.WithLabelValues(pool, stage).Observe(float64(duration.Milliseconds()))
}

func (m *cycleMetrics) ReportSubmitCheckDuration(durations map[string]time.Duration) {
	for queue, duration := range durations {
		m.submitCheckDuration.WithLabelValues(queue).Observe(float64(duration) / float64(time.Millisecond))
	}
}

func (m *cycleMetrics) ReportSchedulerResult(ctx *armadacontext.Context, result scheduling.SchedulerResult) {
	currentCycle := newPerCycleMetrics()

	m.schedulingDuration.Observe(float64(result.GetDuration().Milliseconds()))

	for _, poolResult := range result.PoolResults {
		m.ReportPoolSchedulingOutcome(poolResult.Name, poolResult.Outcome)
		m.ReportPoolSchedulingCycleTime(poolResult.Name, poolResult.GetDuration())
		m.ReportPoolSchedulingStageTime(poolResult.Name, setupStage, poolResult.SetupTime)
		m.ReportPoolSchedulingStageTime(poolResult.Name, processingStage, poolResult.ProcessingTime)
		if poolResult.ReconciliationResult != nil {
			for _, info := range poolResult.ReconciliationResult.FailedJobs {
				m.failedJobs.WithLabelValues(poolResult.Name, info.Job.Queue(), info.Job.PriorityClassName(), reconcilerFailureType).Inc()
			}
			for _, info := range poolResult.ReconciliationResult.PreemptedJobs {
				m.ReportJobPreemptedWithType(info.Job, context.PreemptedViaNodeReconciler)
			}
		}

		if poolResult.SchedulingResult != nil {
			schedulingResult := poolResult.SchedulingResult

			pool := poolResult.Name
			schedContext := schedulingResult.SchedulingContext
			if schedContext != nil {
				for queue, queueContext := range schedContext.QueueSchedulingContexts {
					jobsConsidered := float64(len(queueContext.UnsuccessfulJobSchedulingContexts) + len(queueContext.SuccessfulJobSchedulingContexts))
					actualShare := schedContext.FairnessCostProvider.UnweightedCostFromAllocation(queueContext.GetAllocation())
					demand := schedContext.FairnessCostProvider.UnweightedCostFromAllocation(queueContext.Demand)
					constrainedDemand := schedContext.FairnessCostProvider.UnweightedCostFromAllocation(internaltypes.RlMapSumValues(queueContext.ConstrainedDemandByPriorityClass))
					shortJobPenalty := schedContext.FairnessCostProvider.UnweightedCostFromAllocation(queueContext.ShortJobPenalty)

					currentCycle.consideredJobs.WithLabelValues(pool, queue).Set(jobsConsidered)
					currentCycle.fairShare.WithLabelValues(pool, queue).Set(queueContext.FairShare)
					currentCycle.adjustedFairShare.WithLabelValues(pool, queue).Set(queueContext.DemandCappedAdjustedFairShare)
					currentCycle.uncappedAdjustedFairShare.WithLabelValues(pool, queue).Set(queueContext.UncappedAdjustedFairShare)
					currentCycle.actualShare.WithLabelValues(pool, queue).Set(actualShare)
					currentCycle.demand.WithLabelValues(pool, queue).Set(demand)
					currentCycle.constrainedDemand.WithLabelValues(pool, queue).Set(constrainedDemand)
					currentCycle.shortJobPenalty.WithLabelValues(pool, queue).Set(shortJobPenalty)
					currentCycle.queueWeight.WithLabelValues(pool, queue).Set(queueContext.Weight)
					currentCycle.rawQueueWeight.WithLabelValues(pool, queue).Set(queueContext.RawWeight)
					currentCycle.idealisedScheduledValue.WithLabelValues(pool, queue).Set(queueContext.IdealisedValue)
					currentCycle.realisedScheduledValue.WithLabelValues(pool, queue).Set(queueContext.RealisedValue)
					if override := queueContext.GetBillablePriceOverride(); override != nil {
						currentCycle.spotPriceOverride.WithLabelValues(pool, queue).Set(*override)
					}
					for _, r := range queueContext.GetBillableResource().GetAll() {
						currentCycle.billableResource.WithLabelValues(pool, queue, r.Name).Set(r.Value.AsApproximateFloat64())
					}
					for _, r := range queueContext.IdealisedAllocated.GetAll() {
						currentCycle.idealisedAllocatedResource.WithLabelValues(pool, queue, r.Name).Set(r.Value.AsApproximateFloat64())
					}
				}
				currentCycle.fairnessError.WithLabelValues(pool).Set(schedContext.FairnessError())
				currentCycle.spotPrice.WithLabelValues(pool).Set(schedContext.GetSpotPrice())
				for priority, share := range schedContext.ExperimentalIndicativeShares {
					currentCycle.indicativeShare.WithLabelValues(pool, strconv.Itoa(priority)).Set(share)
				}
				for _, queueHierarchyShare := range schedContext.QueueHierarchyShares {
					currentCycle.queueHierarchyRelativeShare.WithLabelValues(
						pool, queueHierarchyShare.Group, queueHierarchyShare.Queue,
						queueHierarchyShare.PathRootToGroup, queueHierarchyShare.PathGroupToQueue).Set(queueHierarchyShare.Share)
				}
			}

			schedulingStats := schedulingResult.AdditionalSchedulingInfo

			if schedulingStats != nil {
				for queue, s := range schedulingStats.StatsPerQueue {
					currentCycle.gangsConsidered.WithLabelValues(pool, queue).Set(float64(s.GangsConsidered))
					currentCycle.gangsScheduled.WithLabelValues(pool, queue).Set(float64(s.GangsScheduled))
					currentCycle.firstGangQueuePosition.WithLabelValues(pool, queue).Set(float64(s.FirstGangConsideredQueuePosition))
					currentCycle.lastGangQueuePosition.WithLabelValues(pool, queue).Set(float64(s.LastGangScheduledQueuePosition))
					currentCycle.perQueueCycleTime.WithLabelValues(pool, queue).Set(float64(s.Time.Milliseconds()))
				}

				currentCycle.loopNumber.WithLabelValues(pool).Set(float64(schedulingStats.LoopNumber))

				if schedulingStats.EvictorResult != nil {
					for queue, s := range schedulingStats.EvictorResult.GetStatsPerQueue() {
						currentCycle.evictedJobs.WithLabelValues(pool, queue).Set(float64(s.EvictedJobCount))

						for _, r := range s.EvictedResources.GetAll() {
							currentCycle.evictedResources.WithLabelValues(pool, queue, r.Name).Set(r.Value.AsApproximateFloat64())
						}
					}

					for _, nodePreemptiblityStats := range schedulingStats.EvictorResult.NodePreemptiblityStats {
						currentCycle.nodePreemptibility.WithLabelValues(
							pool,
							nodePreemptiblityStats.NodeName,
							nodePreemptiblityStats.Cluster,
							nodePreemptiblityStats.NodeType,
							fmt.Sprintf("%t", nodePreemptiblityStats.Preemptible),
							nodePreemptiblityStats.Reason).Set(1.0)
					}
				}

				nodes, err := schedulingStats.NodeDb.GetNodes()
				if err != nil {
					log.Errorf("unable to generate node stats as failed to get nodes from nodeDb %s", err)
				} else {
					currentCycle.nodePoolSize.WithLabelValues(pool).Set(float64(len(nodes)))
					for _, node := range nodes {
						isSchedulable := strconv.FormatBool(!node.IsUnschedulable())
						isOverallocated := strconv.FormatBool(node.IsOverAllocated())
						nodeCapacityClass := CapacityClassDedicated
						if pool != node.GetPool() {
							nodeCapacityClass = CapacityClassShared
						}
						scalableUnit := ""
						if m.scalableUnitLabelKey != "" {
							scalableUnit, _ = node.GetLabelValue(m.scalableUnitLabelKey)
						}
						nodeCategory := CategoriseNodeByTaints(node.GetNodeTaints())
						for _, resource := range node.GetAllocatableResources().GetAll() {
							currentCycle.nodeAllocatableResource.WithLabelValues(pool, node.GetName(), node.GetExecutor(), node.GetReportingNodeType(), resource.Name, node.GetReservation(),
								isSchedulable, isOverallocated, node.GetPool(), nodeCapacityClass, scalableUnit, nodeCategory).Set(resource.Value.AsApproximateFloat64())
						}

						allocated := node.GetAllocatableResources().Subtract(node.AllocatableAtPriority(internaltypes.EvictedPriority))
						for _, resource := range allocated.GetAll() {
							allocatableValue := math.Max(resource.Value.AsApproximateFloat64(), 0)
							currentCycle.nodeAllocatedResource.WithLabelValues(pool, node.GetName(), node.GetExecutor(), node.GetReportingNodeType(), resource.Name, node.GetReservation(),
								isSchedulable, isOverallocated, node.GetPool(), nodeCapacityClass, scalableUnit, nodeCategory).Set(allocatableValue)
						}
					}
				}

				currentCycle.protectedFractionOfFairShare.WithLabelValues(pool).Set(schedulingStats.ProtectedFractionOfFairShare)

				for name, pricingInfo := range schedulingStats.MarketDrivenIndicativePrices {
					if pricingInfo.Evaluated {
						currentCycle.indicativePrice.WithLabelValues(pool, name).Set(pricingInfo.Price)
						if pricingInfo.Schedulable {
							currentCycle.indicativePriceSchedulable.WithLabelValues(pool, name, pricingInfo.UnschedulableReason).Set(1.0)
						} else {
							currentCycle.indicativePriceSchedulable.WithLabelValues(pool, name, pricingInfo.UnschedulableReason).Set(0.0)
						}
					} else {
						currentCycle.indicativePrice.WithLabelValues(pool, name).Set(math.NaN())
						currentCycle.indicativePriceSchedulable.WithLabelValues(pool, name, pricingInfo.UnschedulableReason).Set(math.NaN())
					}
				}
			}

			for _, jobCtx := range schedulingResult.ScheduledJobs {
				schedulingType := defaultType
				placementType := defaultType
				if jobCtx.PodSchedulingContext != nil {
					if jobCtx.PodSchedulingContext.SchedulingMethod != "" {
						schedulingType = string(jobCtx.PodSchedulingContext.SchedulingMethod)
					}
					placementType = homePlacementType
					if jobCtx.PodSchedulingContext.ScheduledAway {
						placementType = awayPlacementType
					}
				}

				m.scheduledJobs.WithLabelValues(pool, jobCtx.Job.Queue(), jobCtx.Job.PriorityClassName(), schedulingType, placementType).Inc()
			}

			for _, jobCtx := range schedulingResult.PreemptedJobs {
				if jobCtx.Job == nil || jobCtx.Job.LatestRun() == nil {
					log.Errorf("could not report preempted job metrics for job %s as it was missing run information", jobCtx.JobId)
					continue
				}
				preemptionType := defaultType
				if jobCtx.PreemptionType != "" {
					preemptionType = string(jobCtx.PreemptionType)
				}
				runPool := jobCtx.Job.LatestRun().Pool()
				m.preemptedJobs.WithLabelValues(runPool, jobCtx.Job.Queue(), jobCtx.Job.PriorityClassName(), preemptionType).Inc()
			}
		}
	}

	m.latestCycleMetrics.Store(currentCycle)

	m.publishCycleMetrics(ctx, result)
}

func (m *cycleMetrics) describe(ch chan<- *prometheus.Desc) {
	if m.leaderMetricsEnabled {
		m.scheduledJobs.Describe(ch)
		m.preemptedJobs.Describe(ch)
		m.failedJobs.Describe(ch)
		m.poolSchedulingOutcome.Describe(ch)
		m.poolSchedulingCycleTime.Describe(ch)
		m.poolSchedulingStageTime.Describe(ch)
		m.schedulingDuration.Describe(ch)
		m.scheduleCycleTime.Describe(ch)
		m.scheduleCycleOutcome.Describe(ch)
		m.submitCheckDuration.Describe(ch)

		cycleMetrics := newPerCycleMetrics()
		cycleMetrics.consideredJobs.Describe(ch)
		cycleMetrics.fairShare.Describe(ch)
		cycleMetrics.adjustedFairShare.Describe(ch)
		cycleMetrics.uncappedAdjustedFairShare.Describe(ch)
		cycleMetrics.actualShare.Describe(ch)
		cycleMetrics.fairnessError.Describe(ch)
		cycleMetrics.demand.Describe(ch)
		cycleMetrics.constrainedDemand.Describe(ch)
		cycleMetrics.shortJobPenalty.Describe(ch)
		cycleMetrics.queueWeight.Describe(ch)
		cycleMetrics.rawQueueWeight.Describe(ch)
		cycleMetrics.gangsConsidered.Describe(ch)
		cycleMetrics.gangsScheduled.Describe(ch)
		cycleMetrics.firstGangQueuePosition.Describe(ch)
		cycleMetrics.lastGangQueuePosition.Describe(ch)
		cycleMetrics.perQueueCycleTime.Describe(ch)
		cycleMetrics.loopNumber.Describe(ch)
		cycleMetrics.evictedJobs.Describe(ch)
		cycleMetrics.evictedResources.Describe(ch)
		cycleMetrics.billableResource.Describe(ch)
		cycleMetrics.spotPrice.Describe(ch)
		cycleMetrics.spotPriceOverride.Describe(ch)
		cycleMetrics.indicativeShare.Describe(ch)
		cycleMetrics.nodePreemptibility.Describe(ch)
		cycleMetrics.protectedFractionOfFairShare.Describe(ch)
		cycleMetrics.nodeAllocatableResource.Describe(ch)
		cycleMetrics.nodeAllocatedResource.Describe(ch)
		cycleMetrics.indicativePrice.Describe(ch)
		cycleMetrics.indicativePriceSchedulable.Describe(ch)
		cycleMetrics.idealisedScheduledValue.Describe(ch)
		cycleMetrics.idealisedAllocatedResource.Describe(ch)
		cycleMetrics.realisedScheduledValue.Describe(ch)
		cycleMetrics.nodePoolSize.Describe(ch)
		cycleMetrics.queueHierarchyRelativeShare.Describe(ch)
	}

	m.mainLoopCycleTime.Describe(ch)
	m.reconciliationCycleTime.Describe(ch)
}

func (m *cycleMetrics) collect(ch chan<- prometheus.Metric) {
	if m.leaderMetricsEnabled {
		m.scheduledJobs.Collect(ch)
		m.preemptedJobs.Collect(ch)
		m.failedJobs.Collect(ch)
		m.poolSchedulingOutcome.Collect(ch)
		m.poolSchedulingCycleTime.Collect(ch)
		m.poolSchedulingStageTime.Collect(ch)
		m.schedulingDuration.Collect(ch)
		m.scheduleCycleTime.Collect(ch)
		m.scheduleCycleOutcome.Collect(ch)
		m.submitCheckDuration.Collect(ch)

		currentCycle := m.latestCycleMetrics.Load()
		currentCycle.consideredJobs.Collect(ch)
		currentCycle.fairShare.Collect(ch)
		currentCycle.adjustedFairShare.Collect(ch)
		currentCycle.uncappedAdjustedFairShare.Collect(ch)
		currentCycle.actualShare.Collect(ch)
		currentCycle.fairnessError.Collect(ch)
		currentCycle.demand.Collect(ch)
		currentCycle.constrainedDemand.Collect(ch)
		currentCycle.shortJobPenalty.Collect(ch)
		currentCycle.rawQueueWeight.Collect(ch)
		currentCycle.queueWeight.Collect(ch)
		currentCycle.gangsConsidered.Collect(ch)
		currentCycle.gangsScheduled.Collect(ch)
		currentCycle.firstGangQueuePosition.Collect(ch)
		currentCycle.lastGangQueuePosition.Collect(ch)
		currentCycle.perQueueCycleTime.Collect(ch)
		currentCycle.loopNumber.Collect(ch)
		currentCycle.evictedJobs.Collect(ch)
		currentCycle.evictedResources.Collect(ch)
		currentCycle.billableResource.Collect(ch)
		currentCycle.spotPrice.Collect(ch)
		currentCycle.spotPriceOverride.Collect(ch)
		currentCycle.indicativeShare.Collect(ch)
		currentCycle.nodePreemptibility.Collect(ch)
		currentCycle.protectedFractionOfFairShare.Collect(ch)
		currentCycle.nodeAllocatableResource.Collect(ch)
		currentCycle.nodeAllocatedResource.Collect(ch)
		currentCycle.indicativePrice.Collect(ch)
		currentCycle.indicativePriceSchedulable.Collect(ch)
		currentCycle.idealisedScheduledValue.Collect(ch)
		currentCycle.idealisedAllocatedResource.Collect(ch)
		currentCycle.realisedScheduledValue.Collect(ch)
		currentCycle.nodePoolSize.Collect(ch)
		currentCycle.queueHierarchyRelativeShare.Collect(ch)
	}

	m.mainLoopCycleTime.Collect(ch)
	m.reconciliationCycleTime.Collect(ch)
}

func (m *cycleMetrics) publishCycleMetrics(ctx *armadacontext.Context, result scheduling.SchedulerResult) {
	events := make([]*metricevents.Event, 0, len(result.PoolResults))

	// convenience function to convert k8s qty struct to pointers as demanded by proto
	toQtyPtr := func(q resource.Quantity) *resource.Quantity {
		return &q
	}

	for _, pr := range result.PoolResults {
		if pr.GetSchedulingContext() == nil {
			continue
		}
		sc := pr.GetSchedulingContext()
		queueMetrics := make(map[string]*metricevents.QueueMetrics, len(sc.QueueSchedulingContexts))
		for qName, qCtx := range sc.QueueSchedulingContexts {
			queueMetrics[qName] = &metricevents.QueueMetrics{
				ActualShare:                      sc.FairnessCostProvider.UnweightedCostFromAllocation(qCtx.GetAllocation()),
				Demand:                           sc.FairnessCostProvider.UnweightedCostFromAllocation(qCtx.Demand),
				ConstrainedDemand:                sc.FairnessCostProvider.UnweightedCostFromAllocation(internaltypes.RlMapSumValues(qCtx.ConstrainedDemandByPriorityClass)),
				DemandByResourceType:             armadamaps.MapValues(qCtx.Demand.ToMap(), toQtyPtr),
				ConstrainedDemandByResourceType:  armadamaps.MapValues(internaltypes.RlMapSumValues(qCtx.ConstrainedDemandByPriorityClass).ToMap(), toQtyPtr),
				ShortJobPenalty:                  sc.FairnessCostProvider.UnweightedCostFromAllocation(qCtx.ShortJobPenalty),
				BillableAllocationByResourceType: armadamaps.MapValues(qCtx.GetBillableResource().ToMap(), toQtyPtr),
			}
			if override := qCtx.GetBillablePriceOverride(); override != nil {
				queueMetrics[qName].BillablePriceOverrideOptional = &metricevents.QueueMetrics_BillablePriceOverride{
					BillablePriceOverride: *override,
				}
			}
		}
		events = append(events, &metricevents.Event{
			Created: protoutil.ToTimestamp(sc.Finished),
			Event: &metricevents.Event_CycleMetrics{CycleMetrics: &metricevents.CycleMetrics{
				Pool:                 sc.Pool,
				QueueMetrics:         queueMetrics,
				AllocatableResources: armadamaps.MapValues(sc.TotalResources.ToMap(), toQtyPtr),
				SpotPrice:            sc.GetSpotPrice(),
				CycleTime:            protoutil.ToTimestamp(sc.Finished),
			}},
		})
	}
	err := m.metricsPublisher.PublishMessages(ctx, events...)
	if err != nil {
		ctx.Logger().WithError(err).Warn("Error publishing cycle metrics")
	}
}
