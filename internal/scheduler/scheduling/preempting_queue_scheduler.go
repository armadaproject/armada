package scheduling

import (
	"context"
	"math"
	"reflect"
	"time"

	"github.com/benbjohnson/immutable"
	"github.com/hashicorp/go-memdb"
	"github.com/pkg/errors"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	schedulerconstraints "github.com/armadaproject/armada/internal/scheduler/scheduling/constraints"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/optimiser"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/pricer"
)

// PreemptingQueueScheduler is a scheduler that makes a unified decisions on which jobs to preempt and schedule.
// Uses QueueScheduler as a building block.
type PreemptingQueueScheduler struct {
	schedulingContext                *schedulercontext.SchedulingContext
	constraints                      schedulerconstraints.SchedulingConstraints
	floatingResourceTypes            *floatingresources.FloatingResourceTypes
	protectedFractionOfFairShare     float64
	maxQueueLookBack                 uint
	preferLargeJobOrdering           bool
	preemptCrossPoolJobsFirst        bool
	protectUncappedAdjustedFairShare bool
	jobRepo                          jobdb.JobRepository
	nodeDb                           *nodedb.NodeDb
	optimiserConfig                  *configuration.OptimiserConfig
	optimiserEnabled                 bool
	marketConfig                     *configuration.MarketSchedulingConfig
	marketDriven                     bool
	clock                            clock.Clock
}

func NewPreemptingQueueScheduler(
	sctx *schedulercontext.SchedulingContext,
	constraints schedulerconstraints.SchedulingConstraints,
	floatingResourceTypes *floatingresources.FloatingResourceTypes,
	config configuration.SchedulingConfig,
	jobRepo jobdb.JobRepository,
	nodeDb *nodedb.NodeDb,
	optimiserEnabled bool,
	clk clock.Clock,
) *PreemptingQueueScheduler {
	marketConfig := config.GetMarketConfig(sctx.Pool)
	marketDriven := marketConfig != nil && marketConfig.Enabled

	return &PreemptingQueueScheduler{
		schedulingContext:                sctx,
		constraints:                      constraints,
		floatingResourceTypes:            floatingResourceTypes,
		protectedFractionOfFairShare:     config.GetProtectedFractionOfFairShare(sctx.Pool),
		preferLargeJobOrdering:           config.EnablePreferLargeJobOrdering,
		preemptCrossPoolJobsFirst:        config.GetPreemptCrossPoolJobsFirst(sctx.Pool),
		protectUncappedAdjustedFairShare: config.GetProtectUncappedAdjustedFairShare(sctx.Pool),
		maxQueueLookBack:                 config.MaxQueueLookback,
		jobRepo:                          jobRepo,
		nodeDb:                           nodeDb,
		optimiserConfig:                  config.GetOptimiserConfig(sctx.Pool),
		optimiserEnabled:                 optimiserEnabled,
		marketConfig:                     marketConfig,
		marketDriven:                     marketDriven,
		clock:                            clk,
	}
}

// Schedule
// - preempts jobs belonging to queues with total allocation above their fair share and
// - schedules new jobs belonging to queues with total allocation less than their fair share.
func (sch *PreemptingQueueScheduler) Schedule(ctx *armadacontext.Context) (*SchedulingResult, error) {
	defer func() {
		sch.schedulingContext.Finished = sch.clock.Now()
	}()

	preemptedJobsById := make(map[string]*schedulercontext.JobSchedulingContext)
	scheduledJobsById := make(map[string]*schedulercontext.JobSchedulingContext)

	// Evict preemptible jobs.
	ctx.Logger().WithField("stage", "scheduling-algo").Infof("Evicting preemptible jobs")
	evictorResult, inMemoryJobRepo, err := sch.evict(
		armadacontext.WithLogField(ctx, "stage", "evict for resource balancing"),
		NewNodeEvictor(
			sch.jobRepo,
			sch.nodeDb,
			func(ctx *armadacontext.Context, job *jobdb.Job) (bool, string) {
				if job.LatestRun().Pool() != sch.schedulingContext.Pool {
					return false, "" // Cross-pool home-away job. These are usually preempted via urgency-based preemption, so don't fill in cantPreemptReason.
				}
				if !sch.schedulingContext.QueueContextExists(job) {
					ctx.Warnf("No queue context found for job %s.  This job cannot be evicted", job.Id())
					return false, "invalid_queue"
				}
				if job.Annotations() == nil {
					ctx.Errorf("can't evict job %s: annotations not initialised", job.Id())
					return false, "missing_annotations"
				}
				if job.NodeSelector() == nil {
					ctx.Errorf("can't evict job %s: nodeSelector not initialised", job.Id())
					return false, "missing_node_selector"
				}
				if sch.marketDriven {
					return true, ""
				}
				if !job.PriorityClass().Preemptible {
					return false, "job_not_preemptible"
				}

				if qctx, ok := sch.schedulingContext.QueueSchedulingContexts[job.Queue()]; ok {
					actualShare := sch.schedulingContext.FairnessCostProvider.UnweightedCostFromAllocation(qctx.GetAllocation())
					fairShare := math.Max(qctx.DemandCappedAdjustedFairShare, qctx.FairShare)
					if sch.protectUncappedAdjustedFairShare {
						fairShare = qctx.UncappedAdjustedFairShare
					}
					fractionOfFairShare := actualShare / fairShare
					if fractionOfFairShare <= sch.protectedFractionOfFairShare {
						return false, "below_protected_fair_share"
					}
				}
				return true, ""
			},
		),
	)
	if err != nil {
		return nil, err
	}
	ctx.Logger().WithField("stage", "scheduling-algo").Info("Finished evicting preemptible jobs")
	for _, jctx := range evictorResult.EvictedJctxsByJobId {
		preemptedJobsById[jctx.JobId] = jctx
	}

	// Re-schedule evicted jobs/schedule new jobs.
	ctx.Logger().WithField("stage", "scheduling-algo").Info("Performing initial scheduling of jobs onto nodes")
	schedulerResult, err := sch.schedule(
		armadacontext.WithLogField(ctx, "stage", "re-schedule after balancing eviction"),
		inMemoryJobRepo,
		sch.jobRepo,
		false,
		false,
	)
	if err != nil {
		return nil, err
	}
	ctx.Logger().WithField("stage", "scheduling-algo").Info("Finished initial scheduling of jobs onto nodes")
	for _, jctx := range schedulerResult.ScheduledJobs {
		if _, ok := preemptedJobsById[jctx.JobId]; ok {
			delete(preemptedJobsById, jctx.JobId)
		} else {
			scheduledJobsById[jctx.JobId] = jctx
		}
	}

	// Evict jobs on oversubscribed nodes.
	ctx.Logger().WithField("stage", "scheduling-algo").Info("Evicting jobs from oversubscribed nodes")
	reevictResult, inMemoryJobRepo, err := sch.evict(
		armadacontext.WithLogField(ctx, "stage", "evict oversubscribed"),
		NewOversubscribedEvictor(
			sch.schedulingContext,
			sch.jobRepo,
			sch.nodeDb,
		),
	)
	if err != nil {
		return nil, err
	}
	ctx.Logger().WithField("stage", "scheduling-algo").Info("Finished evicting jobs from oversubscribed nodes")
	scheduledAndEvictedJobsById := armadamaps.FilterKeys(
		reevictResult.EvictedJctxsByJobId,
		func(jobId string) bool {
			_, ok := scheduledJobsById[jobId]
			return ok
		},
	)
	for jobId, jctx := range reevictResult.EvictedJctxsByJobId {
		if _, ok := scheduledJobsById[jobId]; ok {
			delete(scheduledJobsById, jobId)
		} else {
			preemptedJobsById[jobId] = jctx
		}
	}

	// Re-schedule evicted jobs/schedule new jobs.
	// Only necessary if a non-zero number of jobs were evicted.
	if len(reevictResult.EvictedJctxsByJobId) > 0 {
		ctx.Logger().WithField("stage", "scheduling-algo").Info("Performing second scheduling ")
		rescheduleSchedulerResult, rescheduleErr := sch.schedule(
			armadacontext.WithLogField(ctx, "stage", "schedule after oversubscribed eviction"),
			inMemoryJobRepo,
			// Only evicted jobs should be scheduled in this round.
			nil,
			true, // Since no new jobs are considered in this round, the scheduling key check brings no benefit.
			true, // when choosing which queue to consider use the priority class of the next job
		)
		if rescheduleErr != nil {
			return nil, rescheduleErr
		}
		ctx.Logger().WithField("stage", "scheduling-algo").Info("Finished second scheduling pass")
		for _, jctx := range rescheduleSchedulerResult.ScheduledJobs {
			if _, ok := preemptedJobsById[jctx.JobId]; ok {
				delete(preemptedJobsById, jctx.JobId)
			} else {
				scheduledJobsById[jctx.JobId] = jctx
			}
			delete(scheduledAndEvictedJobsById, jctx.JobId)
		}
	}

	// TODO Decide if we want the optimiser in a market driven world, for now disabled
	if sch.optimiserConfig != nil && sch.optimiserEnabled && !sch.marketDriven {
		optimisingSchedulerResult, err := sch.runOptimiser(ctx)
		if err != nil {
			return nil, err
		}
		for _, jctx := range optimisingSchedulerResult.ScheduledJobs {
			if _, ok := preemptedJobsById[jctx.JobId]; ok {
				// TODO Should this ever happen? We shouldn't ever be rescheduling evicted jobs here
				delete(preemptedJobsById, jctx.JobId)
			} else {
				scheduledJobsById[jctx.JobId] = jctx
			}
		}
		for _, jctx := range optimisingSchedulerResult.PreemptedJobs {
			if _, ok := scheduledJobsById[jctx.JobId]; ok {
				// Scheduled and preempted in same round, no need to actually preempt the job
				delete(scheduledJobsById, jctx.JobId)
			} else {
				preemptedJobsById[jctx.JobId] = jctx
			}
		}
	}

	indicativePrices := IndicativeGangPricesByJobShape{}
	if sch.marketDriven && sch.marketConfig.GangsToPrice != nil {
		indicativePrices, err = sch.runPricer(ctx)
		if err != nil {
			ctx.Logger().WithField("stage", "scheduling-algo").Error("Could not determine indicative prices for pool")
		}
	}

	preemptedJobs := maps.Values(preemptedJobsById)
	scheduledJobs := maps.Values(scheduledJobsById)
	ctx.Logger().WithField("stage", "scheduling-algo").Infof("Unbinding %d preempted and %d evicted jobs", len(preemptedJobs), len(maps.Values(scheduledAndEvictedJobsById)))
	if err := sch.unbindJobs(
		append(
			slices.Clone(preemptedJobs),
			maps.Values(scheduledAndEvictedJobsById)...,
		),
	); err != nil {
		return nil, err
	}
	ctx.Logger().WithField("stage", "scheduling-algo").Infof("Finished unbinding preempted and evicted jobs")

	PopulatePreemptionDescriptions(sch.marketDriven, sch.schedulingContext.Pool, preemptedJobs, scheduledJobs)
	schedulercontext.PrintJobSchedulingDetails(ctx, "Evicted job details", maps.Values(scheduledAndEvictedJobsById))
	schedulercontext.PrintJobSummary(ctx, "Preempting running jobs;", preemptedJobs)
	schedulercontext.PrintJobSummary(ctx, "Scheduling new jobs;", scheduledJobs)
	// TODO: Show failed jobs.

	// Fill queues that never hit a limit once, after all scheduling passes are done.
	sch.schedulingContext.SetQueueTerminationReason(noRemainingCandidateJobsTerminationReason)

	schedulingStats := &SchedulingInformation{
		StatsPerQueue:                schedulerResult.AdditionalSchedulingInfo.StatsPerQueue,
		LoopNumber:                   schedulerResult.AdditionalSchedulingInfo.LoopNumber,
		EvictorResult:                evictorResult,
		ProtectedFractionOfFairShare: sch.protectedFractionOfFairShare,
		NodeDb:                       sch.nodeDb,
		MarketDrivenIndicativePrices: indicativePrices,
	}

	return &SchedulingResult{
		PreemptedJobs:            preemptedJobs,
		ScheduledJobs:            scheduledJobs,
		SchedulingContext:        sch.schedulingContext,
		AdditionalSchedulingInfo: schedulingStats,
	}, nil
}

func (sch *PreemptingQueueScheduler) evict(ctx *armadacontext.Context, evictor *Evictor) (*EvictorResult, *InMemoryJobRepository, error) {
	var jobComparator immutable.Comparer[*jobdb.Job] = jobdb.JobPriorityComparer{}
	if sch.marketDriven {
		jobComparator = jobdb.MarketJobPriorityComparer{Pool: sch.schedulingContext.Pool}
	}
	if evictor == nil {
		return &EvictorResult{}, NewInMemoryJobRepository(sch.schedulingContext.Pool, jobComparator), nil
	}
	txn := sch.nodeDb.Txn(true)
	defer txn.Abort()

	// Evict using the provided evictor.
	result, err := evictor.Evict(ctx, txn)
	if err != nil {
		return nil, nil, err
	}

	ctx.Infof("Evicting for pool %s (most may get re-scheduled this cycle so they won't necessarily be preempted) %s", sch.schedulingContext.Pool, result.SummaryString())

	if err := sch.nodeDb.UpsertManyWithTxn(txn, maps.Values(result.AffectedNodesById)); err != nil {
		return nil, nil, err
	}

	// Evict any remaining jobs in partially evicted gangs.
	// Add any changes to the result of the first evictor.
	gangEvictorResult, err := sch.evictGangs(ctx, txn, result)
	if err != nil {
		return nil, nil, err
	}
	ctx.Infof("Evicting remains of partially evicted gangs for pool %s (most may get re-scheduled this cycle so they won't necessarily be preempted) %s", sch.schedulingContext.Pool, gangEvictorResult.SummaryString())
	if err := sch.nodeDb.UpsertManyWithTxn(txn, maps.Values(gangEvictorResult.AffectedNodesById)); err != nil {
		return nil, nil, err
	}
	maps.Copy(result.EvictedJctxsByJobId, gangEvictorResult.EvictedJctxsByJobId)
	maps.Copy(result.AffectedNodesById, gangEvictorResult.AffectedNodesById)
	maps.Copy(result.NodeIdByJobId, gangEvictorResult.NodeIdByJobId)

	err = sch.setEvictedGangCardinality(result)
	if err != nil {
		return nil, nil, err
	}
	evictedJctxs := maps.Values(result.EvictedJctxsByJobId)
	for _, jctx := range evictedJctxs {
		if _, err := sch.schedulingContext.EvictJob(jctx); err != nil {
			return nil, nil, err
		}
	}
	if err := sch.evictionAssertions(result); err != nil {
		return nil, nil, err
	}

	inMemoryJobRepo := NewInMemoryJobRepository(sch.schedulingContext.Pool, jobComparator)
	inMemoryJobRepo.EnqueueMany(evictedJctxs)
	txn.Commit()

	if err := sch.nodeDb.Reset(); err != nil {
		return nil, nil, err
	}
	if err := sch.addEvictedJobsToNodeDb(ctx, inMemoryJobRepo); err != nil {
		return nil, nil, err
	}
	return result, inMemoryJobRepo, nil
}

// When evicting jobs, gangs may have been partially evicted.
// Here, we evict all jobs in any gang for which at least one job was already evicted.
func (sch *PreemptingQueueScheduler) evictGangs(ctx *armadacontext.Context, txn *memdb.Txn, previousEvictorResult *EvictorResult) (*EvictorResult, error) {
	gangJobIds, gangNodeIds, err := sch.collectIdsForGangEviction(previousEvictorResult)
	if err != nil {
		return nil, err
	}
	evictor := NewFilteredEvictor(
		sch.jobRepo,
		sch.nodeDb,
		gangNodeIds,
		gangJobIds,
		"gang_eviction_not_required",
	)
	if evictor == nil {
		// No gangs to evict.
		return &EvictorResult{}, nil
	}

	result, err := evictor.Evict(ctx, txn)
	return result, err
}

// Collect job ids for any gangs that were partially evicted and the ids of nodes those jobs are on.
func (sch *PreemptingQueueScheduler) collectIdsForGangEviction(evictorResult *EvictorResult) (map[string]bool, map[string]bool, error) {
	allGangJobIds := make(map[string]bool, len(evictorResult.EvictedJctxsByJobId))
	gangNodeIds := make(map[string]bool, len(evictorResult.EvictedJctxsByJobId))
	seenGangs := make(map[string]bool, len(evictorResult.EvictedJctxsByJobId))
	for _, jctx := range evictorResult.EvictedJctxsByJobId {
		if !jctx.Job.IsInGang() {
			// Not a gang job.
			continue
		}
		gangId := jctx.Job.GetGangInfo().Id()
		if seenGangs[gangId] {
			// Gang already processed.
			continue
		}

		activeGangJobs, err := sch.getActiveGangJobs(jctx.Job.Queue(), gangId)
		if err != nil {
			return nil, nil, err
		}
		if len(activeGangJobs) == 0 {
			return nil, nil, errors.Errorf("no jobs found for gang %s", gangId)
		}

		for _, gangJob := range activeGangJobs {
			allGangJobIds[gangJob.Id()] = true

			if gangJob.Queued() {
				// Queued jobs (e.g. requeued after executor return) are not on any node.
				// If rescheduled this round, use the scheduling context for the new node.
				if nodeId, err := getNodeIdFromSchedulingContext(sch.schedulingContext, gangJob); err == nil {
					gangNodeIds[nodeId] = true
				}
				continue
			}

			// Running job — use the node from its active run.
			if gangJob.LatestRun() != nil {
				gangNodeIds[gangJob.LatestRun().NodeId()] = true
			} else {
				return nil, nil, errors.Errorf("gang job %s is not queued and has no latest run", gangJob.Id())
			}
		}
		seenGangs[gangId] = true
	}
	return allGangJobIds, gangNodeIds, nil
}

func getNodeIdFromSchedulingContext(sctx *schedulercontext.SchedulingContext, job *jobdb.Job) (string, error) {
	qctx, present := sctx.QueueSchedulingContexts[job.Queue()]
	if !present {
		return "", errors.Errorf("unable to find queue scheduling context for job %s - %s ", job.Id(), job.Queue())
	}

	jctx, present := qctx.SuccessfulJobSchedulingContexts[job.Id()]
	if !present {
		return "", errors.Errorf("unable to find successful job scheduling context for job %s - %s ", job.Id(), job.Queue())
	}

	if jctx.PodSchedulingContext == nil {
		return "", errors.Errorf("pod scheduling context missing for successfully scheduled job %s - %s ", job.Id(), job.Queue())
	}

	if jctx.PodSchedulingContext.NodeId == "" {
		return "", errors.Errorf("node id not set on successfully scheduled pod scheduling context %s - %s ", job.Id(), job.Queue())
	}

	return jctx.PodSchedulingContext.NodeId, nil
}

func (sch *PreemptingQueueScheduler) getActiveGangJobs(queue string, gangId string) ([]*jobdb.Job, error) {
	gangJobs, err := sch.jobRepo.GetGangJobsByGangId(queue, gangId)
	if err != nil {
		return nil, err
	}
	// A member that waits for its pod to stop ends soon, and nothing evicts or schedules it again.
	activeGangJobs := armadaslices.Filter(gangJobs, func(j *jobdb.Job) bool {
		return !j.InTerminalState() && !j.Stopping()
	})
	return activeGangJobs, nil
}

// Some jobs in a gang may have terminated since the gang was scheduled.
// For these gangs, we need to set the gang cardinality to the number of jobs in the gang yet to terminate.
// Otherwise, the evicted gang jobs will not be schedulable, since some gang jobs will be considered missing.
func (sch *PreemptingQueueScheduler) setEvictedGangCardinality(evictorResult *EvictorResult) error {
	seenGangs := make(map[string]int, len(evictorResult.EvictedJctxsByJobId))
	for _, jctx := range evictorResult.EvictedJctxsByJobId {
		if !jctx.Job.IsInGang() {
			// Not a gang job.
			continue
		}

		if _, exists := seenGangs[jctx.Job.GetGangInfo().Id()]; !exists {
			activeGangJobs, err := sch.getActiveGangJobs(jctx.Job.Queue(), jctx.Job.GetGangInfo().Id())
			if err != nil {
				return err
			}
			seenGangs[jctx.Job.GetGangInfo().Id()] = len(activeGangJobs)
		}

		cardinality := seenGangs[jctx.Job.GetGangInfo().Id()]
		// Override cardinality with the number of active jobs in this gang.
		jctx.CurrentGangCardinality = cardinality
	}
	return nil
}

func (sch *PreemptingQueueScheduler) evictionAssertions(evictorResult *EvictorResult) error {
	for _, qctx := range sch.schedulingContext.QueueSchedulingContexts {
		if internaltypes.RlMapHasNegativeValues(qctx.AllocatedByPriorityClass) {
			return errors.Errorf(
				"negative allocation for queue %s after eviction: %s",
				qctx.Queue,
				internaltypes.RlMapToString(qctx.AllocatedByPriorityClass),
			)
		}
	}
	evictedJctxsByGangId := make(map[string][]*schedulercontext.JobSchedulingContext, len(evictorResult.EvictedJctxsByJobId))
	for jobId, jctx := range evictorResult.EvictedJctxsByJobId {
		if jctx.Job.IsInGang() {
			evictedJctxsByGangId[jctx.Job.GetGangInfo().Id()] = append(evictedJctxsByGangId[jctx.Job.GetGangInfo().Id()], jctx)
		}
		if !jctx.IsEvicted {
			return errors.New("evicted job %s is not marked as such")
		}
		if nodeId := jctx.GetAssignedNodeId(); nodeId != "" {
			if _, ok := evictorResult.AffectedNodesById[nodeId]; !ok {
				return errors.Errorf("node id %s targeted by job %s is not marked as affected", nodeId, jobId)
			}
		} else {
			return errors.Errorf("evicted job %s is missing target node id selector: job nodeSelector %v", jobId, jctx.AdditionalNodeSelectors)
		}
	}
	seenGangs := make(map[string]int, len(evictedJctxsByGangId))
	for gangId, evictedJctxs := range evictedJctxsByGangId {
		if len(evictedJctxs) < 1 {
			continue
		}
		representativeJctx := evictedJctxs[0]
		if _, exists := seenGangs[gangId]; !exists {
			activeGangJobs, err := sch.getActiveGangJobs(representativeJctx.Job.Queue(), gangId)
			if err != nil {
				return err
			}
			// Exclude queued jobs that were not evicted (e.g. requeued after executor return).
			// They are not on any node and cannot be evicted.
			evictedJobIds := make(map[string]bool, len(evictedJctxs))
			for _, jctx := range evictedJctxs {
				evictedJobIds[jctx.Job.Id()] = true
			}
			expectedEvictions := len(activeGangJobs)
			for _, j := range activeGangJobs {
				if j.Queued() && !evictedJobIds[j.Id()] {
					expectedEvictions--
				}
			}
			seenGangs[gangId] = expectedEvictions
		}

		activeGangJobCount := seenGangs[gangId]

		if len(evictedJctxs) != activeGangJobCount {
			return errors.Errorf(
				"gang %s was partially evicted: %d out of %d jobs evicted",
				gangId, len(evictedJctxs), activeGangJobCount,
			)
		}
	}
	return nil
}

type MinimalQueueRepository struct {
	queues map[string]MinimalQueue
}

func (qr *MinimalQueueRepository) GetQueue(name string) (fairness.Queue, bool) {
	queue, ok := qr.queues[name]
	return queue, ok
}

func NewMinimalQueueRepositoryFromSchedulingContext(sctx *schedulercontext.SchedulingContext) *MinimalQueueRepository {
	queues := make(map[string]MinimalQueue, len(sctx.QueueSchedulingContexts))
	for name, qctx := range sctx.QueueSchedulingContexts {
		queues[name] = MinimalQueue{allocation: qctx.Allocated, shortJobPenalty: qctx.ShortJobPenalty, weight: qctx.Weight}
	}
	return &MinimalQueueRepository{queues: queues}
}

type MinimalQueue struct {
	allocation      internaltypes.ResourceList
	shortJobPenalty internaltypes.ResourceList
	weight          float64
}

func (q MinimalQueue) GetAllocation() internaltypes.ResourceList {
	return q.allocation
}

func (q MinimalQueue) GetAllocationInclShortJobPenalty() internaltypes.ResourceList {
	return q.allocation.Add(q.shortJobPenalty)
}

func (q MinimalQueue) GetWeight() float64 {
	return q.weight
}

// addEvictedJobsToNodeDb adds evicted jobs to the NodeDb.
// Needed to enable the nodeDb accounting for these when preempting.
func (sch *PreemptingQueueScheduler) addEvictedJobsToNodeDb(_ *armadacontext.Context, inMemoryJobRepo *InMemoryJobRepository) error {
	sctx := sch.schedulingContext
	gangItByQueue := make(map[string]*QueuedGangIterator)
	for _, qctx := range sch.schedulingContext.QueueSchedulingContexts {
		gangItByQueue[qctx.Queue] = NewQueuedGangIterator(
			sch.schedulingContext,
			qctx.Queue,
			inMemoryJobRepo.GetJobIterator(qctx.Queue),
			0,
			false,
		)
	}
	qr := NewMinimalQueueRepositoryFromSchedulingContext(sch.schedulingContext)
	var candidateGangIterator CandidateGangIterator
	var err error
	if sch.marketDriven {
		candidateGangIterator, err = NewMarketCandidateGangIterator(sctx.Pool, qr, gangItByQueue, sch.preemptCrossPoolJobsFirst)
		if err != nil {
			return err
		}
	} else {
		candidateGangIterator, err = NewCostBasedCandidateGangIterator(sctx.Pool, qr, sctx.FairnessCostProvider, gangItByQueue, false, sch.preferLargeJobOrdering, sch.preemptCrossPoolJobsFirst)
		if err != nil {
			return err
		}
	}
	txn := sch.nodeDb.Txn(true)
	defer txn.Abort()
	i := 0
	for {
		if gctx, _, err := candidateGangIterator.Peek(); err != nil {
			return err
		} else if gctx == nil {
			break
		} else {
			for _, jctx := range gctx.JobSchedulingContexts {
				if err := sch.nodeDb.AddEvictedJobSchedulingContextWithTxn(txn, i, jctx); err != nil {
					return err
				}
				i++
			}
			q := qr.queues[gctx.Queue]
			q.allocation = q.allocation.Add(gctx.TotalResourceRequests)
			qr.queues[gctx.Queue] = q
		}
		if err := candidateGangIterator.Clear(); err != nil {
			return err
		}
	}
	txn.Commit()
	return nil
}

func (sch *PreemptingQueueScheduler) runPricer(ctx *armadacontext.Context) (IndicativeGangPricesByJobShape, error) {
	nodeScheduler := pricer.NewMinPriceNodeScheduler(sch.jobRepo)
	gangScheduler := pricer.NewGangPricer(nodeScheduler, sch.jobRepo, sch.nodeDb)
	marketDrivenPricer := NewMarketDrivenIndicativePricer(
		sch.jobRepo,
		gangScheduler,
		sch.constraints,
		sch.floatingResourceTypes,
	)
	sch.schedulingContext.ClearUnfeasibleSchedulingKeys()

	timeoutContext, cancel := armadacontext.WithTimeout(ctx, sch.marketConfig.GangIndicativePricingTimeout)
	defer cancel()

	before := time.Now()
	result, err := marketDrivenPricer.Price(timeoutContext, sch.schedulingContext, sch.jobRepo, sch.marketConfig.GangsToPrice)
	ctx.Logger().WithField("stage", "scheduling-algo").Infof(
		"Gang Pricer tooks %.2f seconds to price %d gangs in %s pool",
		time.Now().Sub(before).Seconds(),
		len(sch.marketConfig.GangsToPrice),
		sch.schedulingContext.Pool,
	)
	return result, err
}

func (sch *PreemptingQueueScheduler) runOptimiser(ctx *armadacontext.Context) (*SchedulingResult, error) {
	factory := sch.schedulingContext.TotalResources.Factory()
	var maximumJobSizeToPreempt *internaltypes.ResourceList
	if sch.optimiserConfig.MaximumJobSizeToPreempt != nil {
		maxJobSize := factory.FromJobResourceListIgnoreUnknown(*sch.optimiserConfig.MaximumJobSizeToPreempt)
		maximumJobSizeToPreempt = &maxJobSize
	}
	var minimumJobSizeToSchedule *internaltypes.ResourceList
	if sch.optimiserConfig.MinimumJobSizeToSchedule != nil {
		minJobSize := factory.FromJobResourceListIgnoreUnknown(*sch.optimiserConfig.MinimumJobSizeToSchedule)
		minimumJobSizeToSchedule = &minJobSize
	}

	nodeScheduler := optimiser.NewPreemptingNodeScheduler(sch.jobRepo, sch.nodeDb, maximumJobSizeToPreempt, sch.optimiserConfig.AllowGangPreemption)
	optimisingScheduler := optimiser.NewFairnessOptimisingScheduler(nodeScheduler, sch.jobRepo, sch.nodeDb, sch.optimiserConfig.MinimumFairnessImprovementPercentage, sch.optimiserConfig.AllowGangPreemption)
	optimisingQueueScheduler := NewOptimisingQueueScheduler(
		sch.jobRepo,
		optimisingScheduler,
		sch.constraints,
		sch.floatingResourceTypes,
		sch.maxQueueLookBack,
		sch.preferLargeJobOrdering,
		minimumJobSizeToSchedule,
		sch.optimiserConfig.MaximumJobsPerRound,
		sch.optimiserConfig.MaximumResourceFractionToSchedule,
	)
	sch.schedulingContext.ClearUnfeasibleSchedulingKeys()

	timeoutContext, cancel := armadacontext.WithTimeout(ctx, sch.optimiserConfig.Timeout)
	defer cancel()

	result, err := optimisingQueueScheduler.Schedule(timeoutContext, sch.schedulingContext)
	if err != nil {
		// This is deliberately defensive to guard against the experimental optimiser causing the main scheduler issues
		if errors.Is(err, context.DeadlineExceeded) {
			ctx.Warnf("optimiser timed out, configured timeout %s", sch.optimiserConfig.Timeout)
			return &SchedulingResult{
				PreemptedJobs: []*schedulercontext.JobSchedulingContext{},
				ScheduledJobs: []*schedulercontext.JobSchedulingContext{},
			}, nil
		}
		return nil, err
	}
	return result, nil
}

func (sch *PreemptingQueueScheduler) schedule(
	ctx *armadacontext.Context,
	inMemoryJobRepo *InMemoryJobRepository,
	jobRepo jobdb.JobRepository,
	skipUnsuccessfulSchedulingKeyCheck bool,
	compareSchedulingPriority bool,
) (*SchedulingResult, error) {
	sortOrder := jobdb.FairShareOrder
	if sch.marketDriven {
		sortOrder = jobdb.PriceOrder
	}
	jobIteratorByQueue := make(map[string]JobContextIterator, len(sch.schedulingContext.QueueSchedulingContexts))
	for _, qctx := range sch.schedulingContext.QueueSchedulingContexts {
		evictedIt := inMemoryJobRepo.GetJobIterator(qctx.Queue)
		if jobRepo == nil || reflect.ValueOf(jobRepo).IsNil() {
			jobIteratorByQueue[qctx.Queue] = evictedIt
		} else {
			queueIt := NewQueuedJobsIterator(qctx.Queue, sch.schedulingContext.Pool, sortOrder, jobRepo)
			if sch.marketDriven {
				jobIteratorByQueue[qctx.Queue] = NewMarketDrivenMultiJobsIterator(sch.schedulingContext.Pool, evictedIt, queueIt)
			} else {
				jobIteratorByQueue[qctx.Queue] = NewMultiJobsIterator(evictedIt, queueIt)
			}
		}
	}

	// Reset the scheduling keys cache after evicting jobs.
	sch.schedulingContext.ClearUnfeasibleSchedulingKeys()

	spotPriceCutoff := float64(0)
	if sch.marketConfig != nil {
		spotPriceCutoff = sch.marketConfig.SpotPriceCutoff
	}

	sched, err := NewQueueScheduler(
		sch.schedulingContext,
		sch.constraints,
		sch.floatingResourceTypes,
		sch.nodeDb,
		jobIteratorByQueue,
		skipUnsuccessfulSchedulingKeyCheck,
		compareSchedulingPriority,
		sch.preferLargeJobOrdering,
		sch.preemptCrossPoolJobsFirst,
		sch.maxQueueLookBack,
		sch.marketDriven,
		spotPriceCutoff,
		clock.RealClock{},
	)
	if err != nil {
		return nil, err
	}
	result, err := sched.Schedule(ctx)
	if err != nil {
		return nil, err
	}
	if len(result.PreemptedJobs) != 0 {
		return nil, errors.New("unexpected preemptions during scheduling")
	}
	return result, nil
}

// Unbind any preempted from the nodes they were evicted (and not re-scheduled) on.
func (sch *PreemptingQueueScheduler) unbindJobs(jctxs []*schedulercontext.JobSchedulingContext) error {
	for nodeId, jobsOnNode := range armadaslices.MapAndGroupByFuncs(
		jctxs,
		func(jctx *schedulercontext.JobSchedulingContext) string {
			return jctx.AssignedNode.GetId()
		},
		func(jcxt *schedulercontext.JobSchedulingContext) *jobdb.Job {
			return jcxt.Job
		},
	) {
		node, err := sch.nodeDb.GetNode(nodeId)
		if err != nil {
			return err
		}
		node, err = sch.nodeDb.UnbindJobsFromNode(jobsOnNode, node)
		if err != nil {
			return err
		}
		if err := sch.nodeDb.Upsert(node); err != nil {
			return err
		}
	}
	return nil
}
