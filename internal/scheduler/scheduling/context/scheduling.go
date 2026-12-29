package context

import (
	"cmp"
	"fmt"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/openconfig/goyang/pkg/indent"
	"github.com/pkg/errors"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	"golang.org/x/time/rate"

	"github.com/armadaproject/armada/internal/common/armadaerrors"
	log "github.com/armadaproject/armada/internal/common/logging"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	schedulingtypes "github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
)

// SchedulingContext contains information necessary for scheduling and records what happened in a scheduling round.
type SchedulingContext struct {
	// Time at which the scheduling cycle started.
	Started time.Time
	// Time at which the scheduling cycle finished.
	Finished time.Time
	// Pool for which we're currently scheduling jobs.
	Pool string
	// PriorityClasses stores all available priority classes, by name. schedulingtypes.PriorityClass includes priority
	// and preemptibility metadata.
	PriorityClasses map[string]schedulingtypes.PriorityClass
	// Determines how fairness is computed.
	FairnessCostProvider fairness.FairnessCostProvider
	// Limits job scheduling rate globally across all queues.
	// Use the "Started" time to ensure limiter state remains constant within each scheduling round.
	Limiter *rate.Limiter
	// Limits the rate of fairshare preemptions for this pool, counting one token per preempted job.
	// nil means no limit (the pool is not configured with a fairshare preemption rate limit).
	// Use the "Started" time to ensure limiter state remains constant within each scheduling round.
	FairsharePreemptionLimiter *rate.Limiter
	// Sum of queue weights across all queues.
	WeightSum float64
	// Per-queue scheduling contexts.
	QueueSchedulingContexts map[string]*QueueSchedulingContext
	// Total resources across all clusters in this pool available at the start of the scheduling cycle.
	TotalResources internaltypes.ResourceList
	// Allocated resources across all clusters in this pool.
	// Floating resources of away jobs are excluded, as they count against the limits of the pool they were scheduled from.
	Allocated internaltypes.ResourceList
	// Resources assigned across all queues during this scheduling cycle.
	ScheduledResources internaltypes.ResourceList
	// Resources evicted across all queues during this scheduling cycle.
	EvictedResources internaltypes.ResourceList
	// Total number of successfully scheduled jobs.
	NumScheduledJobs int
	// Total number of successfully scheduled gangs.
	NumScheduledGangs int
	// Total number of evicted jobs.
	NumEvictedJobs int
	// TODO(reports): Count the number of evicted gangs.
	// Reason for why the scheduling round finished.
	TerminationReason string
	// Used to efficiently generate scheduling keys.
	SchedulingKeyGenerator *internaltypes.SchedulingKeyGenerator
	// Record of job scheduling requirements known to be unfeasible.
	// Used to immediately reject new jobs with identical requirements.
	// Maps to the JobSchedulingContext of a previous job attempted to schedule with the same key.
	UnfeasibleSchedulingKeys map[internaltypes.SchedulingKey]*JobSchedulingContext
	// Ids of jobs preempted during this scheduling round (e.g. via fair-share preemption).
	// Such jobs must not be re-offered as scheduling candidates
	PreemptedJobIds              map[string]bool
	ExperimentalIndicativeShares map[int]float64
	SpotPrice                    *float64
	// Time spent scheduling new jobs in this round.
	TotalNewJobSchedulingTime time.Duration
	// QueueHierarchy defines the queue hierarchy for this Pool. nil if no hierarchy is set.
	QueueHierarchy *queueHierarchyNode
	// QueueHierarchyShares is set by UpdateFairShares. nil if no hierarchy is set.
	QueueHierarchyShares []QueueHierarchyShare
}

func NewSchedulingContext(
	pool configuration.PoolConfig,
	fairnessCostProvider fairness.FairnessCostProvider,
	limiter *rate.Limiter,
	fairsharePreemptionLimiter *rate.Limiter,
	totalResources internaltypes.ResourceList,
	priorityClasses map[string]schedulingtypes.PriorityClass,
) *SchedulingContext {
	return NewSchedulingContextAt(pool, fairnessCostProvider, limiter, fairsharePreemptionLimiter, totalResources, priorityClasses, time.Now())
}

// NewSchedulingContextAt creates a context at the supplied policy time.
func NewSchedulingContextAt(
	pool configuration.PoolConfig,
	fairnessCostProvider fairness.FairnessCostProvider,
	limiter *rate.Limiter,
	fairsharePreemptionLimiter *rate.Limiter,
	totalResources internaltypes.ResourceList,
	priorityClasses map[string]schedulingtypes.PriorityClass,
	started time.Time,
) *SchedulingContext {
	var hierarchy *queueHierarchyNode
	if pool.ExperimentalHierarchicalQueues != nil && pool.ExperimentalHierarchicalQueues.Enabled {
		hierarchy = queueHierarchyNodeFromPoolHierarchy(
			pool.ExperimentalHierarchicalQueues.Hierarchy,
			pool.Name,
			pool.ExperimentalHierarchicalQueues.DefaultGroup,
		)
	}

	return &SchedulingContext{
		Started:                      started,
		Pool:                         pool.Name,
		FairnessCostProvider:         fairnessCostProvider,
		Limiter:                      limiter,
		FairsharePreemptionLimiter:   fairsharePreemptionLimiter,
		QueueSchedulingContexts:      make(map[string]*QueueSchedulingContext),
		TotalResources:               totalResources,
		ScheduledResources:           internaltypes.ResourceList{},
		EvictedResources:             internaltypes.ResourceList{},
		SchedulingKeyGenerator:       internaltypes.NewSchedulingKeyGenerator(),
		UnfeasibleSchedulingKeys:     make(map[internaltypes.SchedulingKey]*JobSchedulingContext),
		PreemptedJobIds:              make(map[string]bool),
		ExperimentalIndicativeShares: make(map[int]float64),
		PriorityClasses:              priorityClasses,
		QueueHierarchy:               hierarchy,
	}
}

func (sctx *SchedulingContext) ClearUnfeasibleSchedulingKeys() {
	sctx.UnfeasibleSchedulingKeys = make(map[internaltypes.SchedulingKey]*JobSchedulingContext)
}

func (sctx *SchedulingContext) SetQueueTerminationReason(reason string) {
	for _, qctx := range sctx.QueueSchedulingContexts {
		qctx.SetTerminationReason(reason)
	}
}

func (sctx *SchedulingContext) GetSpotPrice() float64 {
	if sctx.SpotPrice == nil {
		return 0
	}
	return *sctx.SpotPrice
}

func (sctx *SchedulingContext) AddQueueSchedulingContext(
	queue string,
	weight float64,
	rawWeight float64,
	initialAllocatedByPriorityClass map[string]internaltypes.ResourceList,
	demand internaltypes.ResourceList,
	constrainedDemand map[string]internaltypes.ResourceList,
	shortJobPenalty internaltypes.ResourceList,
	limiter *rate.Limiter,
) error {
	return sctx.addQueueSchedulingContext(queue, weight, rawWeight, initialAllocatedByPriorityClass, demand, constrainedDemand, shortJobPenalty, limiter, false)
}

// AddAwayQueueSchedulingContext adds the context of an away queue, whose floating resources aren't added to sctx.Allocated.
func (sctx *SchedulingContext) AddAwayQueueSchedulingContext(
	queue string,
	weight float64,
	rawWeight float64,
	initialAllocatedByPriorityClass map[string]internaltypes.ResourceList,
) error {
	return sctx.addQueueSchedulingContext(queue, weight, rawWeight, initialAllocatedByPriorityClass, internaltypes.ResourceList{}, map[string]internaltypes.ResourceList{}, internaltypes.ResourceList{}, nil, true)
}

func (sctx *SchedulingContext) addQueueSchedulingContext(
	queue string,
	weight float64,
	rawWeight float64,
	initialAllocatedByPriorityClass map[string]internaltypes.ResourceList,
	demand internaltypes.ResourceList,
	constrainedDemand map[string]internaltypes.ResourceList,
	shortJobPenalty internaltypes.ResourceList,
	limiter *rate.Limiter,
	away bool,
) error {
	if _, ok := sctx.QueueSchedulingContexts[queue]; ok {
		return errors.WithStack(&armadaerrors.ErrInvalidArgument{
			Name:    "queue",
			Value:   queue,
			Message: fmt.Sprintf("there already exists a context for queue %s", queue),
		})
	}
	if initialAllocatedByPriorityClass == nil {
		initialAllocatedByPriorityClass = map[string]internaltypes.ResourceList{}
	} else {
		initialAllocatedByPriorityClass = maps.Clone(initialAllocatedByPriorityClass)
	}
	allocated := internaltypes.ResourceList{}
	for _, rl := range initialAllocatedByPriorityClass {
		allocated = allocated.Add(rl)
	}
	sctx.WeightSum += weight
	if away {
		sctx.Allocated = sctx.Allocated.Add(allocated.OfType(internaltypes.Kubernetes))
	} else {
		sctx.Allocated = sctx.Allocated.Add(allocated)
	}

	qctx := &QueueSchedulingContext{
		SchedulingContext:                 sctx,
		Created:                           sctx.Started,
		Queue:                             queue,
		Away:                              away,
		Weight:                            weight,
		RawWeight:                         rawWeight,
		Limiter:                           limiter,
		Allocated:                         allocated,
		ShortJobPenalty:                   shortJobPenalty,
		Demand:                            demand,
		ConstrainedDemandByPriorityClass:  constrainedDemand,
		AllocatedByPriorityClass:          initialAllocatedByPriorityClass,
		ScheduledResourcesByPriorityClass: make(map[string]internaltypes.ResourceList, len(initialAllocatedByPriorityClass)),
		EvictedResourcesByPriorityClass:   make(map[string]internaltypes.ResourceList, len(initialAllocatedByPriorityClass)),
		PreemptedByOptimiserResourceByPriorityClass: make(map[string]internaltypes.ResourceList, len(initialAllocatedByPriorityClass)),
		SuccessfulJobSchedulingContexts:             make(map[string]*JobSchedulingContext),
		UnsuccessfulJobSchedulingContexts:           make(map[string]*JobSchedulingContext),
		RescheduledJobSchedulingContexts:            make(map[string]*JobSchedulingContext),
		PreemptedByOptimiserJobSchedulingContexts:   make(map[string]*JobSchedulingContext),
		EvictedJobsById:                             make(map[string]bool),
	}
	sctx.QueueSchedulingContexts[queue] = qctx
	return nil
}

func (sctx *SchedulingContext) String() string {
	return sctx.ReportString(0)
}

// GetQueue is necessary to implement the fairness.QueueRepository interface.
func (sctx *SchedulingContext) GetQueue(queue string) (fairness.Queue, bool) {
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	return qctx, ok
}

type queueInfo struct {
	*fairShareInfo
	// Name of queue
	queueName string
	// Weight of this queue, or zero if this queue already has all its constrainedDemandShare.
	weight float64
}

// defaultQueueInfoFromQueueSchedulingContext returns queueInfo populated from the provided QueueSchedulingContext.
// This method does not make any attempt to allocate share.
func (sctx *SchedulingContext) defaultQueueInfoFromQueueSchedulingContext(qctx *QueueSchedulingContext, priorityClassLevels []int32) *queueInfo {
	// We need to determine constrained demand cost by priority level in order to allocate share properly.
	// This involves first merging demand by level, then taking the unweighted cost.
	//  - In general, cost(d1+d2) != cost(d1) + cost(d2)
	constrainedDemandByPriorityClassLevel := armadamaps.DefaultMapFromKeys(priorityClassLevels, internaltypes.ResourceList{})
	for priorityClass, classDefinition := range sctx.PriorityClasses {
		demand, demandExists := qctx.ConstrainedDemandByPriorityClass[priorityClass]
		if demandExists {
			sum := constrainedDemandByPriorityClassLevel[classDefinition.Priority].Add(demand)

			if !constrainedDemandByPriorityClassLevel[classDefinition.Priority].Exceeds(sum) {
				constrainedDemandByPriorityClassLevel[classDefinition.Priority] = sum
			} else {
				// In rare cases, we may see numeric overflows. In these cases, we'll set demand to max.
				constrainedDemandByPriorityClassLevel[classDefinition.Priority] = sctx.TotalResources.Factory().MakeAllMax()
			}
		}
	}

	constrainedDemandShareByPriorityClassLevel := armadamaps.DefaultMapFromKeys(priorityClassLevels, 1.0)
	for priorityClassLevel, constrainedDemand := range constrainedDemandByPriorityClassLevel {
		if !sctx.TotalResources.AllZero() {
			constrainedDemandShareByPriorityClassLevel[priorityClassLevel] = sctx.FairnessCostProvider.UnweightedCostFromAllocation(constrainedDemand)
		}
	}

	return &queueInfo{
		queueName: qctx.Queue,
		weight:    qctx.Weight,
		fairShareInfo: &fairShareInfo{
			demandCappedAdjustedFairShareByPriorityClassLevel: armadamaps.DefaultMapFromKeys(priorityClassLevels, 0.0),
			uncappedAdjustedFairShare:                         0,
			fairShare:                                         qctx.Weight / sctx.WeightSum,
			constrainedDemandShareByPriorityClassLevel:        constrainedDemandShareByPriorityClassLevel,
			achievedDemandByPriorityClassLevel:                armadamaps.DefaultMapFromKeys(priorityClassLevels, false),
			spareShare:                                        0,
		},
	}
}

// UpdateFairShares updates FairShare/DemandCappedAdjustedFairShare/UncappedAdjustedFairShare for every
// QueueSchedulingContext associated with this SchedulingContext. This works by calculating a FairShare as
// queue_weight/sum_of_all_queue_weights then DemandCappedAdjustedFairShare/UncappedAdjustedFairShare
// by resharing any unused capacity (as determined by a queue's demand).
func (sctx *SchedulingContext) UpdateFairShares() {
	var queueInfos []*queueInfo
	// TODO we'll want to merge these code paths eventually
	if sctx.QueueHierarchy != nil {
		hierarchy := sctx.updateFairSharesViaHierarchy(sctx.QueueSchedulingContexts)
		sctx.QueueHierarchyShares = hierarchy.toQueueHierarchyShares()
		queueInfos = hierarchy.toQueueInfos()
	} else {
		queueInfos = sctx.updateFairShares(sctx.QueueSchedulingContexts)
	}
	for _, q := range queueInfos {
		qtx := sctx.QueueSchedulingContexts[q.queueName]
		qtx.Weight = q.weight
		qtx.FairShare = q.fairShare
		qtx.DemandCappedAdjustedFairShare = armadaslices.Sum(maps.Values(q.demandCappedAdjustedFairShareByPriorityClassLevel))
		qtx.UncappedAdjustedFairShare = q.uncappedAdjustedFairShare
	}
}

// RecordNewJobSchedulingDuration adds to the counters of how much time has been spent scheduling new jobs
func (sctx *SchedulingContext) RecordNewJobSchedulingDuration(gctx *GangSchedulingContext, duration time.Duration) error {
	if gctx == nil || len(gctx.JobSchedulingContexts) <= 0 {
		return errors.Errorf("failed recording new job scheduling duration: empty gctx provided")
	}
	jctx := gctx.JobSchedulingContexts[0]

	if duration < 0 {
		log.Errorf("requested to record a negative job scheduling duration for job %s - defaulting to 0", jctx.JobId)
		duration = time.Duration(0)
	}

	queue := gctx.Queue
	if !jctx.IsHomeJob(sctx.Pool) {
		queue = CalculateAwayQueueName(jctx.Job.Queue())
	}

	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return errors.Errorf("failed recording new job scheduling duration for gang with job %s: no context for queue %s", jctx.JobId, queue)
	}

	sctx.TotalNewJobSchedulingTime += duration
	qctx.TotalNewJobSchedulingTime += duration

	return nil
}

// CalculateTheoreticalShare calculates the maximum potential adjustedFairShare share of a new queue at a given priority.
func (sctx *SchedulingContext) CalculateTheoreticalShare(priority float64) float64 {
	qctxs := maps.Clone(sctx.QueueSchedulingContexts)
	queueName := util.NewULID()
	qctxs[queueName] = &QueueSchedulingContext{
		Queue:                            queueName,
		Weight:                           1 / priority,
		ConstrainedDemandByPriorityClass: armadamaps.DefaultMapFromKeys(maps.Keys(sctx.PriorityClasses), sctx.TotalResources.Factory().MakeAllMax()), // Infinite demand
	}
	queueInfos := sctx.updateFairShares(qctxs)
	for _, q := range queueInfos {
		if q.queueName == queueName {
			return armadaslices.Sum(maps.Values(q.demandCappedAdjustedFairShareByPriorityClassLevel))
		}
	}
	return math.NaN()
}

func (sctx *SchedulingContext) distinctPriorityClassLevelsDescending() []int32 {
	distinctPriorityClassLevels := []int32{}
	for _, priorityClass := range sctx.PriorityClasses {
		distinctPriorityClassLevels = append(distinctPriorityClassLevels, priorityClass.Priority)
	}

	distinctPriorityClassLevels = armadaslices.Unique(distinctPriorityClassLevels)
	slices.SortFunc(distinctPriorityClassLevels, func(a, b int32) int {
		return cmp.Compare(b, a)
	})
	return distinctPriorityClassLevels
}

// defaultQueueInfoWithHierarchy constructs the queueInfoWithHierarchy tree that fair share will be distributed over.
func (sctx *SchedulingContext) defaultQueueInfoWithHierarchy(
	qctxs map[string]*QueueSchedulingContext,
	hierarchyNode *queueHierarchyNode,
	distinctQueuesInHierarchy map[string]bool,
	priorityClassLevels []int32,
	remainingShare float64,
) *queueInfoWithHierarchy {
	node := &queueInfoWithHierarchy{
		queueHierarchyNode: hierarchyNode,
		fairShareInfo: &fairShareInfo{
			fairShare: remainingShare,
			constrainedDemandShareByPriorityClassLevel:        armadamaps.DefaultMapFromKeys(priorityClassLevels, 0.0),
			demandCappedAdjustedFairShareByPriorityClassLevel: armadamaps.DefaultMapFromKeys(priorityClassLevels, 0.0),
			uncappedAdjustedFairShare:                         0,
			achievedDemandByPriorityClassLevel:                armadamaps.DefaultMapFromKeys(priorityClassLevels, false),
		},
		children: make(map[*queueInfoWithHierarchy]float64),
	}

	// Determine weight of child queues with no share override
	queuesWithNoShareOverride := map[string]float64{}
	for name, childNode := range hierarchyNode.children {
		if _, ok := hierarchyNode.shareOverrides[name]; childNode.isQueue && !ok {
			qctx, ok := qctxs[name]
			if !ok {
				// Can safely continue with 0 share for queue, since it doesn't have a context
				continue
			}
			queuesWithNoShareOverride[name] = qctx.Weight
		}
	}
	if hierarchyNode.defaultNode {
		for queue, qctx := range qctxs {
			// Storing weights of queues not defined anywhere in hierarchy
			if _, ok := distinctQueuesInHierarchy[queue]; !ok {
				queuesWithNoShareOverride[queue] = qctx.Weight
			}
		}
	}

	// Setting children for node, including queues that should come under the default node
	remainingShareAtLevel := 1.0 - armadaslices.Sum(maps.Values(hierarchyNode.shareOverrides))
	totalWeightOfQueuesWithNoShareOverride := armadaslices.Sum(maps.Values(queuesWithNoShareOverride))
	for name, childNode := range hierarchyNode.children {
		share := hierarchyNode.shareOverrides[name]
		if weight, ok := queuesWithNoShareOverride[name]; childNode.isQueue && ok {
			share = remainingShareAtLevel * (weight / totalWeightOfQueuesWithNoShareOverride)
		}

		// Share can be zero if a sub-tree is explicitly allocated 0 share of parent OR if another child is
		// allocated 100% of the parent. In these cases, we set share to some small fraction to ensure that unused
		// share can still be distributed to these sub-trees.
		if share == 0.0 {
			share = math.SmallestNonzeroFloat64
		}
		if _, ok := qctxs[name]; !ok && childNode.isQueue {
			// We want to exclude queues that are defined in the hierarchy but don't have a queue definition
			// - This can happen if a queue was deleted and the hierarchy was not subsequently updated
			// - OR if a queue is inactive/has no demand
			continue
		}
		node.children[sctx.defaultQueueInfoWithHierarchy(qctxs, childNode, distinctQueuesInHierarchy, priorityClassLevels, remainingShare*share)] = share
	}

	// Adding as children queues not defined anywhere in hierarchy
	if hierarchyNode.defaultNode {
		for queue, qctx := range qctxs {
			if _, ok := distinctQueuesInHierarchy[queue]; !ok {
				share := remainingShareAtLevel * (qctx.Weight / totalWeightOfQueuesWithNoShareOverride)
				if share == 0.0 {
					share = math.SmallestNonzeroFloat64
				}
				child := sctx.defaultQueueInfoWithHierarchy(
					qctxs,
					&queueHierarchyNode{
						name:    queue,
						isQueue: true,
					},
					distinctQueuesInHierarchy,
					priorityClassLevels,
					remainingShare*share,
				)
				node.children[child] = share
			}
		}
	}

	// Set demand for node
	if sctx.TotalResources.AllZero() {
		node.constrainedDemandShareByPriorityClassLevel = armadamaps.DefaultMapFromKeys(priorityClassLevels, 1.0)
	} else if node.isQueue {
		qctx := qctxs[node.name]

		// We need to determine constrained demand cost by priority level in order to allocate share properly.
		// This involves first merging demand by level, then taking the unweighted cost.
		//  - In general, cost(d1+d2) != cost(d1) + cost(d2)
		constrainedDemandByPriorityClassLevel := armadamaps.DefaultMapFromKeys(priorityClassLevels, internaltypes.ResourceList{})
		for priorityClass, classDefinition := range sctx.PriorityClasses {
			demand, demandExists := qctx.ConstrainedDemandByPriorityClass[priorityClass]
			if demandExists {
				sum := constrainedDemandByPriorityClassLevel[classDefinition.Priority].Add(demand)

				if !constrainedDemandByPriorityClassLevel[classDefinition.Priority].Exceeds(sum) {
					constrainedDemandByPriorityClassLevel[classDefinition.Priority] = sum
				} else {
					// In rare cases, we may see numeric overflows. In these cases, we'll set demand to max.
					constrainedDemandByPriorityClassLevel[classDefinition.Priority] = sctx.TotalResources.Factory().MakeAllMax()
				}
			}
		}

		for priorityClassLevel, constrainedDemand := range constrainedDemandByPriorityClassLevel {
			node.constrainedDemandShareByPriorityClassLevel[priorityClassLevel] = sctx.FairnessCostProvider.UnweightedCostFromAllocation(constrainedDemand)
		}
	} else {
		for child := range node.children {
			for _, level := range priorityClassLevels {
				node.constrainedDemandShareByPriorityClassLevel[level] += child.constrainedDemandShareByPriorityClassLevel[level]
			}
		}
	}
	return node
}

func (sctx *SchedulingContext) updateFairSharesViaHierarchy(qctxs map[string]*QueueSchedulingContext) *queueInfoWithHierarchy {
	priorityClassLevels := sctx.distinctPriorityClassLevelsDescending()
	hierarchy := sctx.defaultQueueInfoWithHierarchy(qctxs, sctx.QueueHierarchy, sctx.QueueHierarchy.distinctQueues(), priorityClassLevels, 1.0)
	hierarchy.updateFairShares(priorityClassLevels)
	return hierarchy
}

// UpdateFairShares updates FairShare/DemandCappedAdjustedFairShare/UncappedAdjustedFairShare for every
// QueueSchedulingContext associated with the SchedulingContext. This works by calculating a FairShare
// as queue_weight/sum_of_all_queue_weights and a DemandCappedAdjustedFairShare/UncappedAdjustedFairShare
// by re-sharing any unused capacity (as determined by a queue's demand).
func (sctx *SchedulingContext) updateFairShares(qctxs map[string]*QueueSchedulingContext) []*queueInfo {
	const maxIterations = 10

	priorityClassLevels := sctx.distinctPriorityClassLevelsDescending()
	queueInfos := make([]*queueInfo, 0, len(qctxs))
	for _, qctx := range qctxs {
		queueInfos = append(queueInfos, sctx.defaultQueueInfoFromQueueSchedulingContext(qctx, priorityClassLevels))
	}

	// We do this so that we get deterministic output
	slices.SortFunc(queueInfos, func(a, b *queueInfo) int {
		return strings.Compare(a.queueName, b.queueName)
	})

	highestPriorityClassLevel := priorityClassLevels[0]
	unallocated := 1.0 // this is the proportion of the cluster that we can share each time

	// We want to distribute share by numeric priority level, descending
	for _, priorityClassLevel := range priorityClassLevels {
		// We will reshare unused capacity until we've reshared 99% of all capacity or we've completed 5 iteration
		for i := 0; i < maxIterations && unallocated > 0.01; i++ {
			totalWeight := 0.0
			for _, q := range queueInfos {
				if q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
					continue
				}
				totalWeight += q.weight
			}

			// When computing uncappedAdjustedFairShare, we assume infinite demand at the highest (by numeric priority)
			//  priority class. There are limitations to this approach, but this most closely aligns to the existing
			//  definition.
			if priorityClassLevel == highestPriorityClassLevel {
				for _, q := range queueInfos {

					// Add this queue's share to uncappedAdjustedFairShare.
					// UncappedAdjustedFairShare means "the share of the pool this queue would get it if had infinite demand"
					// This measure is designed to not punish queues for being undemanding.
					totalWeightInclThisQueue := totalWeight
					if q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
						// this queue was not added when calculating totalWeight above so add now
						totalWeightInclThisQueue += q.weight
					}

					// Subtract spareShare here as it makes no sense to give this queue's spareShare back to this queue,
					// it would not have a spareShare if it really had infinite demand.
					q.uncappedAdjustedFairShare += (q.weight / totalWeightInclThisQueue) * (unallocated - q.spareShare)
				}
			}

			if totalWeight <= 0.0 {
				break
			}

			for _, q := range queueInfos {
				// Add this queue's share to demandCappedAdjustedFairShare.
				// DemandCappedAdjustedFairShare means "the share of the pool this queue should get with current demand"
				if !q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
					q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] += (q.weight / totalWeight) * unallocated
				}
			}

			unallocated = 0.0
			for _, q := range queueInfos {
				spareShare := q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] - q.constrainedDemandShareByPriorityClassLevel[priorityClassLevel]
				if spareShare > 0 {
					q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] = q.constrainedDemandShareByPriorityClassLevel[priorityClassLevel]
					q.achievedDemandByPriorityClassLevel[priorityClassLevel] = true
					q.spareShare = spareShare
					unallocated += spareShare
				} else {
					q.spareShare = 0
				}
			}
		}
	}

	return queueInfos
}

func (sctx *SchedulingContext) ReportString(verbosity int32) string {
	var sb strings.Builder
	w := tabwriter.NewWriter(&sb, 1, 1, 1, ' ', 0)
	fmt.Fprintf(w, "Started:\t%s\n", sctx.Started)
	fmt.Fprintf(w, "Finished:\t%s\n", sctx.Finished)
	fmt.Fprintf(w, "Duration:\t%s\n", sctx.Finished.Sub(sctx.Started))
	fmt.Fprintf(w, "Termination reason:\t%s\n", sctx.TerminationReason)
	fmt.Fprintf(w, "Total capacity:\t%s\n", sctx.TotalResources.String())
	fmt.Fprintf(w, "Scheduled resources:\t%s\n", sctx.ScheduledResources.String())
	fmt.Fprintf(w, "Preempted resources:\t%s\n", sctx.EvictedResources.String())
	fmt.Fprintf(w, "Number of gangs scheduled:\t%d\n", sctx.NumScheduledGangs)
	fmt.Fprintf(w, "Number of jobs scheduled:\t%d\n", sctx.NumScheduledJobs)
	fmt.Fprintf(w, "Number of jobs preempted:\t%d\n", sctx.NumEvictedJobs)
	scheduled := armadamaps.Filter(
		sctx.QueueSchedulingContexts,
		func(_ string, qctx *QueueSchedulingContext) bool {
			return len(qctx.SuccessfulJobSchedulingContexts) > 0
		},
	)
	if verbosity <= 0 {
		fmt.Fprintf(w, "Scheduled queues:\t%v\n", maps.Keys(scheduled))
	} else {
		fmt.Fprint(w, "Scheduled queues:\n")
		for queueName, qctx := range scheduled {
			fmt.Fprintf(w, "\t%s:\n", queueName)
			fmt.Fprint(w, indent.String("\t\t", qctx.ReportString(verbosity-2)))
		}
	}
	preempted := armadamaps.Filter(
		sctx.QueueSchedulingContexts,
		func(_ string, qctx *QueueSchedulingContext) bool {
			return len(qctx.EvictedJobsById) > 0
		},
	)
	if verbosity <= 0 {
		fmt.Fprintf(w, "Preempted queues:\t%v\n", maps.Keys(preempted))
	} else {
		fmt.Fprint(w, "Preempted queues:\n")
		for queueName, qctx := range preempted {
			fmt.Fprintf(w, "\t%s:\n", queueName)
			fmt.Fprint(w, indent.String("\t\t", qctx.ReportString(verbosity-2)))
		}
	}
	w.Flush()
	return sb.String()
}

func (sctx *SchedulingContext) AddGangSchedulingContext(gctx *GangSchedulingContext) (bool, error) {
	allJobsEvictedInThisRound := true
	allJobsSuccessful := true
	for _, jctx := range gctx.JobSchedulingContexts {
		evictedInThisRound, err := sctx.AddJobSchedulingContext(jctx)
		if err != nil {
			return false, err
		}
		allJobsEvictedInThisRound = allJobsEvictedInThisRound && evictedInThisRound
		allJobsSuccessful = allJobsSuccessful && jctx.IsSuccessful()
	}
	if allJobsSuccessful && !allJobsEvictedInThisRound {
		sctx.NumScheduledGangs++
	}
	return allJobsEvictedInThisRound, nil
}

// AddJobSchedulingContext adds a job scheduling context.
// Automatically updates scheduled resources.
func (sctx *SchedulingContext) AddJobSchedulingContext(jctx *JobSchedulingContext) (bool, error) {
	queue := jctx.Job.Queue()
	if !jctx.IsHomeJob(sctx.Pool) {
		queue = CalculateAwayQueueName(jctx.Job.Queue())
	}
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return false, errors.Errorf("failed adding job %s to scheduling context: no context for queue %s", jctx.JobId, queue)
	}
	evictedInThisRound, err := qctx.addJobSchedulingContext(jctx)
	if err != nil {
		return false, err
	}
	if jctx.IsSuccessful() {
		if evictedInThisRound {
			sctx.EvictedResources = sctx.EvictedResources.Subtract(jctx.Job.AllResourceRequirements())
			sctx.NumEvictedJobs--
		} else {
			sctx.ScheduledResources = sctx.ScheduledResources.Add(jctx.Job.AllResourceRequirements())
			sctx.NumScheduledJobs++
		}
		sctx.Allocated = sctx.Allocated.Add(poolAllocatedResources(qctx, jctx))
	}
	return evictedInThisRound, nil
}

func (sctx *SchedulingContext) EvictGang(gctx *GangSchedulingContext) (bool, error) {
	allJobsScheduledInThisRound := true
	for _, jctx := range gctx.JobSchedulingContexts {
		scheduledInThisRound, err := sctx.EvictJob(jctx)
		if err != nil {
			return false, err
		}
		allJobsScheduledInThisRound = allJobsScheduledInThisRound && scheduledInThisRound
	}
	if allJobsScheduledInThisRound {
		sctx.NumScheduledGangs--
	}
	return allJobsScheduledInThisRound, nil
}

func (sctx *SchedulingContext) UnscheduleJob(jctx *JobSchedulingContext) error {
	queue := sctx.resolveQueueName(jctx.Job)
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return errors.Errorf("failed unscheduling job %s: no context for queue %s", jctx.JobId, queue)
	}

	scheduledInThisRound := qctx.UnscheduleJob(jctx)
	if !scheduledInThisRound {
		return errors.Errorf("failed unscheduling job %s: job is not marked as scheduled", jctx.JobId)
	}

	sctx.ScheduledResources = sctx.ScheduledResources.Subtract(jctx.Job.AllResourceRequirements())
	sctx.NumScheduledJobs--
	sctx.Allocated = sctx.Allocated.Subtract(poolAllocatedResources(qctx, jctx))

	return nil
}

func (sctx *SchedulingContext) RemoveJob(jctx *JobSchedulingContext) (bool, error) {
	queue := sctx.resolveQueueName(jctx.Job)
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return false, errors.Errorf("failed removing job %s from scheduling context: no context for queue %s", jctx.JobId, queue)
	}

	scheduledInThisRound, rescheduledInThisRound, evictedInRound := qctx.RemoveJob(jctx)
	if scheduledInThisRound {
		sctx.ScheduledResources = sctx.ScheduledResources.Subtract(jctx.Job.AllResourceRequirements())
		sctx.NumScheduledJobs--
	}

	if scheduledInThisRound || rescheduledInThisRound {
		sctx.Allocated = sctx.Allocated.Subtract(poolAllocatedResources(qctx, jctx))
	}

	if evictedInRound {
		sctx.EvictedResources = sctx.EvictedResources.Subtract(jctx.Job.AllResourceRequirements())
		sctx.NumEvictedJobs--
	}

	return scheduledInThisRound, nil
}

// QueueContextExists returns true if we know about the queue associated with the job. An example of when this can
// return false is when a job is running on a node
func (sctx *SchedulingContext) QueueContextExists(job *jobdb.Job) bool {
	queue := sctx.resolveQueueName(job)
	_, ok := sctx.QueueSchedulingContexts[queue]
	return ok
}

// MarkJobPreempted records that the job with the given id was preempted during this scheduling round.
// Preempted jobs must not be re-scheduled; see IsJobPreempted.
// Each newly-preempted job consumes one token from the pool's fairshare preemption rate limiter.
// This is retrospective (the bucket may go negative) and idempotent: re-marking a job does not
// consume additional tokens.
func (sctx *SchedulingContext) MarkJobPreempted(jobId string) {
	if sctx.PreemptedJobIds[jobId] {
		return
	}
	sctx.PreemptedJobIds[jobId] = true
	if sctx.FairsharePreemptionLimiter != nil {
		sctx.FairsharePreemptionLimiter.ReserveN(sctx.Started, 1)
	}
}

// IsJobPreempted reports whether the job with the given id was preempted during this scheduling round.
func (sctx *SchedulingContext) IsJobPreempted(jobId string) bool {
	return sctx.PreemptedJobIds[jobId]
}

func (sctx *SchedulingContext) AtFairsharePreemptionRateLimit() bool {
	if sctx.FairsharePreemptionLimiter == nil {
		return false
	}
	return sctx.FairsharePreemptionLimiter.TokensAt(sctx.Started) < 1
}

func (sctx *SchedulingContext) PreemptJob(jctx *JobSchedulingContext) (bool, error) {
	queue := sctx.resolveQueueName(jctx.Job)
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return false, errors.Errorf("failed preempting job %s to scheduling context: no context for queue %s", jctx.JobId, queue)
	}

	scheduledInThisRound, err := qctx.preemptJob(jctx)
	if err != nil {
		return false, err
	}

	if scheduledInThisRound {
		sctx.ScheduledResources = sctx.ScheduledResources.Subtract(jctx.Job.AllResourceRequirements())
		sctx.NumScheduledJobs--
	}

	sctx.Allocated = sctx.Allocated.Subtract(poolAllocatedResources(qctx, jctx))
	return scheduledInThisRound, nil
}

func (sctx *SchedulingContext) EvictJob(jctx *JobSchedulingContext) (bool, error) {
	queue := sctx.resolveQueueName(jctx.Job)
	qctx, ok := sctx.QueueSchedulingContexts[queue]
	if !ok {
		return false, errors.Errorf("failed adding job %s to scheduling context: no context for queue %s", jctx.JobId, queue)
	}

	scheduledInThisRound, err := qctx.evictJob(jctx.Job)
	if err != nil {
		return false, err
	}

	if scheduledInThisRound {
		sctx.ScheduledResources = sctx.ScheduledResources.Subtract(jctx.Job.AllResourceRequirements())
		sctx.NumScheduledJobs--
	} else {
		sctx.EvictedResources = sctx.EvictedResources.Add(jctx.Job.AllResourceRequirements())
		sctx.NumEvictedJobs++
	}
	sctx.Allocated = sctx.Allocated.Subtract(poolAllocatedResources(qctx, jctx))
	return scheduledInThisRound, nil
}

// poolAllocatedResources returns the resources jctx adds to sctx.Allocated. Away jobs' floating resources are excluded,
// as they count against the limits of the pool they were scheduled from.
func poolAllocatedResources(qctx *QueueSchedulingContext, jctx *JobSchedulingContext) internaltypes.ResourceList {
	if qctx.Away {
		return jctx.Job.KubernetesResourceRequirements()
	}
	return jctx.Job.AllResourceRequirements()
}

// IsWithinFloatingResourceLimits returns false, and the reason, if scheduling gctx would take the pool over its floating
// resource limits. If a limit was exceeded, it also returns the name of the exceeded resource.
func (sctx *SchedulingContext) IsWithinFloatingResourceLimits(gctx *GangSchedulingContext, resourceLimits *floatingresources.FloatingResourceTypes) (bool, string, string) {
	if gctx == nil || !gctx.RequestsFloatingResources {
		return true, "", ""
	}

	if resourceLimits == nil {
		return false, fmt.Sprintf("floating resource limits not provided when checking for pool %s", sctx.Pool), ""
	}

	isAway := false
	for _, jctx := range gctx.JobSchedulingContexts {
		if !jctx.IsHomeJob(sctx.Pool) {
			isAway = true
			break
		}
	}
	// If the gang is from another pool, then the floating resource limit check will have already been performed on that pool
	// Gangs from another pool can only be re-scheduled so shouldn't breach any limits
	if isAway {
		return true, "", ""
	}

	if ok, reason := resourceLimits.IsConfiguredForPool(sctx.Pool, gctx.TotalResourceRequests); !ok {
		return false, reason, ""
	}

	return resourceLimits.WithinLimits(sctx.Pool, sctx.Allocated)
}

// ClearJobSpecs zeroes out job specs to reduce memory usage.
func (sctx *SchedulingContext) ClearJobSpecs() {
	for _, qctx := range sctx.QueueSchedulingContexts {
		qctx.ClearJobSpecs()
	}
}

func (sctx *SchedulingContext) SuccessfulJobSchedulingContexts() []*JobSchedulingContext {
	totalCount := 0
	for _, qctx := range sctx.QueueSchedulingContexts {
		totalCount += len(qctx.SuccessfulJobSchedulingContexts)
	}
	jctxs := make([]*JobSchedulingContext, 0, totalCount)
	for _, qctx := range sctx.QueueSchedulingContexts {
		for _, jctx := range qctx.SuccessfulJobSchedulingContexts {
			jctxs = append(jctxs, jctx)
		}
	}
	return jctxs
}

// AllocatedByQueueAndPriority returns map from queue name and priority to resources allocated.
func (sctx *SchedulingContext) AllocatedByQueueAndPriority() map[string]map[string]internaltypes.ResourceList {
	rv := make(
		map[string]map[string]internaltypes.ResourceList,
		len(sctx.QueueSchedulingContexts),
	)
	for queue, qctx := range sctx.QueueSchedulingContexts {
		if !internaltypes.RlMapAllZero(qctx.AllocatedByPriorityClass) {
			rv[queue] = maps.Clone(qctx.AllocatedByPriorityClass)
		}
	}
	return rv
}

// FairnessError returns the cumulative delta between adjusted fair share and actual share for all users who
// are below their fair share
func (sctx *SchedulingContext) FairnessError() float64 {
	fairnessError := 0.0
	for _, qctx := range sctx.QueueSchedulingContexts {
		actualShare := sctx.FairnessCostProvider.UnweightedCostFromAllocation(qctx.GetAllocation())
		delta := qctx.DemandCappedAdjustedFairShare - actualShare
		if delta > 0 {
			fairnessError += delta
		}
	}
	return fairnessError
}

func (sctx *SchedulingContext) resolveQueueName(job *jobdb.Job) string {
	queue := job.Queue()
	if !IsHomeJob(job, sctx.Pool) {
		queue = CalculateAwayQueueName(job.Queue())
	}
	return queue
}
