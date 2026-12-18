package scheduling

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/pkg/errors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	"golang.org/x/time/rate"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	log "github.com/armadaproject/armada/internal/common/logging"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	"github.com/armadaproject/armada/internal/common/observability/observe"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/priorityoverride"
	"github.com/armadaproject/armada/internal/scheduler/queue"
	"github.com/armadaproject/armada/internal/scheduler/reports"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	schedulerconstraints "github.com/armadaproject/armada/internal/scheduler/scheduling/constraints"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/fairness"
	"github.com/armadaproject/armada/pkg/api"
)

// SchedulingAlgo is the interface between the Pulsar-backed scheduler and the
// algorithm deciding which jobs to schedule and preempt.
type SchedulingAlgo interface {
	// Schedule should assign jobs to nodes.
	// Any jobs that are scheduled should be marked as such in the JobDb using the transaction provided.
	Schedule(*armadacontext.Context, *jobdb.Txn) (*SchedulerResult, error)
}

// FairSchedulingAlgo is a SchedulingAlgo based on PreemptingQueueScheduler.
type FairSchedulingAlgo struct {
	schedulingConfig            configuration.SchedulingConfig
	stateValidator              JobRunNodeReconciler
	executorRepository          database.ExecutorRepository
	queueCache                  queue.QueueCache
	queueOverrideProvider       priorityoverride.Provider
	schedulingContextRepository *reports.SchedulingContextRepository
	// Global job scheduling rate-limiter.
	limiter *rate.Limiter
	// Per-queue job scheduling rate-limiters.
	limiterByQueue map[string]*rate.Limiter
	// Per-pool fairshare preemption rate-limiters
	// No rate limiter for a pool means no preemption limit
	preemptionLimiterByPool      map[string]*rate.Limiter
	lastOptimiserRoundTimeByPool map[string]time.Time
	// Max amount of time each scheduling round is allowed to take (hard timeout).
	maxSchedulingDuration time.Duration
	clock                 clock.Clock
	resourceListFactory   *internaltypes.ResourceListFactory
	floatingResourceTypes *floatingresources.FloatingResourceTypes
	shortJobPenalty       *ShortJobPenalty
	tracer                trace.Tracer
	// Whether to compare the queued aggregate against the scan; scan wins.
	compareQueuedAggregateDemand bool
	// Whether queued demand is sourced from the aggregate.
	useQueuedAggregateDemand bool
	// Whether to compare the running aggregate against the scan.
	compareRunningAggregateDemand bool
	// Whether running demand is sourced from the aggregate.
	useRunningAggregateDemand bool
}

// FairSchedulingAlgoOption configures a scheduling algorithm at construction.
type FairSchedulingAlgoOption func(*FairSchedulingAlgo)

// WithPolicyClock supplies policy time for tests and future replay callers:
// the time used for rate-limit token refill, executor eligibility, optimiser
// cadence and scheduling context timestamps. The clock must be non-nil.
// Production callers use the default real clock.
// Computation budgets and deadlines use real time.
func WithPolicyClock(clk clock.Clock) FairSchedulingAlgoOption {
	return func(algo *FairSchedulingAlgo) { algo.clock = clk }
}

func NewFairSchedulingAlgo(
	config configuration.SchedulingConfig,
	maxSchedulingDuration time.Duration,
	executorRepository database.ExecutorRepository,
	queueCache queue.QueueCache,
	schedulingContextRepository *reports.SchedulingContextRepository,
	resourceListFactory *internaltypes.ResourceListFactory,
	floatingResourceTypes *floatingresources.FloatingResourceTypes,
	queueOverrideProvider priorityoverride.Provider,
	shortJobPenalty *ShortJobPenalty,
	stateValidator JobRunNodeReconciler,
	options ...FairSchedulingAlgoOption,
) (*FairSchedulingAlgo, error) {
	if _, ok := config.PriorityClasses[config.DefaultPriorityClassName]; !ok {
		return nil, errors.Errorf(
			"defaultPriorityClassName %s does not correspond to a priority class; priorityClasses is %v",
			config.DefaultPriorityClassName, config.PriorityClasses,
		)
	}
	algo := &FairSchedulingAlgo{
		schedulingConfig:              config,
		executorRepository:            executorRepository,
		queueCache:                    queueCache,
		queueOverrideProvider:         queueOverrideProvider,
		schedulingContextRepository:   schedulingContextRepository,
		limiter:                       rate.NewLimiter(rate.Limit(config.MaximumSchedulingRate), config.MaximumSchedulingBurst),
		limiterByQueue:                make(map[string]*rate.Limiter),
		preemptionLimiterByPool:       initialisePerPoolRateLimiters(config.Pools),
		lastOptimiserRoundTimeByPool:  make(map[string]time.Time, len(config.Pools)),
		maxSchedulingDuration:         maxSchedulingDuration,
		clock:                         clock.RealClock{},
		resourceListFactory:           resourceListFactory,
		floatingResourceTypes:         floatingResourceTypes,
		shortJobPenalty:               shortJobPenalty,
		stateValidator:                stateValidator,
		tracer:                        otel.Tracer("armada.scheduler.fair_scheduling_algo"),
		compareQueuedAggregateDemand:  config.ExperimentalAggregateDemand.Compare,
		useQueuedAggregateDemand:      config.ExperimentalAggregateDemand.Use,
		compareRunningAggregateDemand: config.ExperimentalRunningAggregate.Compare,
		useRunningAggregateDemand:     config.ExperimentalRunningAggregate.Use,
	}
	for _, option := range options {
		option(algo)
	}
	if algo.clock == nil {
		return nil, errors.New("nil policy clock")
	}
	return algo, nil
}

// Schedule assigns jobs to nodes in the same way as the old lease call.
// It iterates over each executor in turn (using lexicographical order) and assigns the jobs using a LegacyScheduler, before moving onto the next executor.
// It maintains state of which executors it has considered already and may take multiple Schedule() calls to consider all executors if scheduling is slow.
// Newly leased jobs are updated as such in the jobDb using the transaction provided and are also returned to the caller.
//
// This function must always return a non-nil SchedulerResult, even when returning an error.
// The result contains PoolSchedulingOutcomes that track which pools succeeded or failed,
// and callers depend on this for metrics reporting.
func (l *FairSchedulingAlgo) Schedule(
	ctx *armadacontext.Context,
	txn *jobdb.Txn,
) (*SchedulerResult, error) {
	goCtx, span := l.tracer.Start(ctx, "scheduler.schedule", trace.WithAttributes(
		attribute.Int("armada.scheduler.pool_count", len(l.schedulingConfig.Pools)),
		attribute.Bool("armada.scheduler.disabled", l.schedulingConfig.DisableScheduling),
	))
	defer span.End()

	var cancel context.CancelFunc
	if l.maxSchedulingDuration != 0 {
		ctx, cancel = armadacontext.WithTimeout(armadacontext.WithContext(ctx, goCtx), l.maxSchedulingDuration)
		defer cancel()
	}

	// Error immediately if priority overrides are not ready
	if !l.queueOverrideProvider.Ready() {
		return nil, observe.Error(span, errors.New("queue overrides is not ready"))
	}

	schedulerResult := &SchedulerResult{
		PoolResults: make([]*PoolSchedulingResult, 0, len(l.schedulingConfig.Pools)),
		StartTime:   l.clock.Now(),
	}

	// Exit immediately if scheduling is disabled.
	if l.schedulingConfig.DisableScheduling {
		l.appendSchedulingDisabledResults(ctx, schedulerResult)
		span.SetAttributes(attribute.Int("armada.scheduler.pool_results", len(schedulerResult.PoolResults)))
		return schedulerResult, nil
	}

	executors, err := l.executorRepository.GetExecutors(ctx)
	if err != nil {
		return nil, observe.Error(span, err)
	}

	shortJobPenalty := l.shortJobPenalty.Snapshot()

	reconciliationByPool, err := l.reconcilePools(ctx, txn, executors)
	if err != nil {
		return nil, observe.Error(span, err)
	}

	for _, pool := range l.schedulingConfig.Pools {
		startTime := l.clock.Now()
		reconciliation, ok := reconciliationByPool[pool.Name]
		if !ok {
			return nil, observe.Error(span, fmt.Errorf("no reconciliation result for pool %s", pool.Name))
		}
		var outcome *PoolSchedulingOutcome
		var schedulingResult *SchedulingResult
		if reconciliation.Err() != nil {
			outcome = reconciliation.Outcome()
		} else {
			outcome, schedulingResult, err = l.runPoolSchedulingRound(ctx, pool, txn, executors, shortJobPenalty)
			if err != nil {
				return nil, observe.Error(span, err)
			}
		}
		endTime := l.clock.Now()

		if outcome == nil {
			return nil, observe.Errorf(span, "unexpectedly got nil scheduling result for pool %s", pool.Name)
		}

		// If pools are not configured to fail independently, cause total scheduling round failure on pool failure
		if !outcome.Success() {
			if l.schedulingConfig.DisableIndependentPoolFailures {
				return nil, observe.Error(span, outcome.Error())
			} else {
				ctx.Logger().WithStacktrace(outcome.Error()).Errorf("scheduling on pool %s failed but continuing as the error was non-fatal - error %s", pool.Name, outcome.Error())
			}
		}

		poolResult := &PoolSchedulingResult{
			Name:                 pool.Name,
			ReconciliationResult: reconciliation.Result(),
			SchedulingResult:     schedulingResult,
			StartTime:            startTime,
			EndTime:              endTime,
			Outcome:              *outcome,
		}

		schedulerResult.PoolResults = append(schedulerResult.PoolResults, poolResult)
	}
	schedulerResult.EndTime = l.clock.Now()
	span.SetAttributes(attribute.Int("armada.scheduler.pool_results", len(schedulerResult.PoolResults)))
	return schedulerResult, nil
}

func (l *FairSchedulingAlgo) appendSchedulingDisabledResults(ctx *armadacontext.Context, schedulerResult *SchedulerResult) {
	for _, pool := range l.schedulingConfig.Pools {
		startTime := l.clock.Now()
		ctx.Infof("not scheduling on pool %s as scheduling is disabled", pool.Name)
		schedulerResult.PoolResults = append(schedulerResult.PoolResults, &PoolSchedulingResult{
			Name:                 pool.Name,
			ReconciliationResult: emptyReconciliationResult(),
			StartTime:            startTime,
			EndTime:              l.clock.Now(),
			Outcome:              *NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonSchedulingDisabled, nil),
		})
	}
}

func (l *FairSchedulingAlgo) runPoolSchedulingRound(
	ctx *armadacontext.Context,
	pool configuration.PoolConfig,
	txn *jobdb.Txn,
	executors []*schedulerobjects.Executor,
	shortJobPenalty *ShortJobPenaltySnapshot,
) (*PoolSchedulingOutcome, *SchedulingResult, error) {
	select {
	case <-ctx.Done():
		return NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonTimeout, fmt.Errorf("scheduling round hit global maximum scheduling duration")), nil, nil
	default:
	}

	// It is important to pass the validated executors here
	// This is because the validation ensures those nodes are inline with the jobs
	// If we use a different copy of nodes (possibly more to date copy) it may no longer align with the jobs/runs
	fsctx, err := l.newFairSchedulingAlgoContext(ctx, txn, executors, pool, shortJobPenalty)
	if err != nil {
		return NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonSchedulingDisabled, errors.WithMessagef(err, "failed to create scheduling algo context")), nil, nil
	}

	if fsctx.nodeDb.NumNodes() <= 0 {
		ctx.Infof("Skipping pool %s as it has no active nodes", pool.Name)
		fsctx.schedulingContext.Finished = l.clock.Now()
		return NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonCompleted, nil),
			&SchedulingResult{
				SchedulingContext: fsctx.schedulingContext,
				ScheduledJobs:     []*schedulercontext.JobSchedulingContext{},
				PreemptedJobs:     []*schedulercontext.JobSchedulingContext{},
				AdditionalSchedulingInfo: &SchedulingInformation{
					NodeDb: fsctx.nodeDb,
				},
			}, nil
	}

	start := time.Now()
	schedulingResult, sctx, err := l.SchedulePool(ctx, fsctx, pool)
	if err != nil {
		ctx.Infof("Scheduled on pool %s in %v - failed with error %s", pool.Name, time.Now().Sub(start), err)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonTimeout, err), nil, nil
		} else if err != nil {
			return NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonError, errors.WithMessagef(err, "failed scheduling on pool %s", pool.Name)), nil, nil
		}
	}

	ctx.Infof("Scheduled on pool %s in %v", pool.Name, time.Now().Sub(start))
	if l.schedulingContextRepository != nil {
		l.schedulingContextRepository.StoreSchedulingContext(sctx)
	}

	preemptedJobs := PreemptedJobsFromSchedulingResult(schedulingResult)
	scheduledJobs := ScheduledJobsFromSchedulingResult(schedulingResult)

	terminationReason := terminationReasonFromString(sctx.TerminationReason)
	if err := txn.Upsert(preemptedJobs); err != nil {
		return nil, nil, err
	}
	if err := txn.Upsert(scheduledJobs); err != nil {
		return nil, nil, err
	}

	return NewPoolSchedulingOutcome(terminationReason, nil), schedulingResult, nil
}

type FairSchedulingAlgoContext struct {
	queues            map[string]*api.Queue
	pool              string
	nodeDb            *nodedb.NodeDb
	schedulingContext *schedulercontext.SchedulingContext
	Txn               *jobdb.Txn
}

type gangKey struct {
	queue  string
	gangId string
}

func (l *FairSchedulingAlgo) reconcilePools(ctx *armadacontext.Context, txn *jobdb.Txn, executors []*schedulerobjects.Executor) (map[string]*PoolReconciliationResult, error) {
	invalidJobsByPool := l.reconcileLeasedJobs(txn, executors)
	configByPool := poolConfigSliceToMap(l.schedulingConfig.Pools)

	results := make(map[string]*ReconciliationResult, len(l.schedulingConfig.Pools))
	outcomes := make(map[string]*PoolSchedulingOutcome, len(l.schedulingConfig.Pools))
	var allPreempted, allFailed []*FailedReconciliationResult
	for pool, invalidJobs := range invalidJobsByPool {
		config, present := configByPool[pool]
		if !present {
			continue
		}

		reconciliationResult, err := l.reconcilePoolJobs(config, txn, invalidJobs)
		if err != nil {
			outcomes[pool] = NewPoolSchedulingOutcome(PoolSchedulingTerminationReasonError, err)
			continue
		}

		ctx.Infof("Finished reconciling runs with nodes for pool %s, preempting %d jobs and failing %d jobs", pool, len(reconciliationResult.PreemptedJobs), len(reconciliationResult.FailedJobs))
		allPreempted = append(allPreempted, reconciliationResult.PreemptedJobs...)
		allFailed = append(allFailed, reconciliationResult.FailedJobs...)
		results[pool] = reconciliationResult
	}

	if err := txn.Upsert(JobsFromFailedReconciliationResults(allPreempted)); err != nil {
		return nil, err
	}
	if err := txn.Upsert(JobsFromFailedReconciliationResults(allFailed)); err != nil {
		return nil, err
	}

	poolResults := make(map[string]*PoolReconciliationResult, len(l.schedulingConfig.Pools))
	for _, pool := range l.schedulingConfig.Pools {
		poolResults[pool.Name] = NewPoolReconciliationResult(results[pool.Name], outcomes[pool.Name])
	}
	return poolResults, nil
}

func (l *FairSchedulingAlgo) reconcileLeasedJobs(txn *jobdb.Txn, executors []*schedulerobjects.Executor) map[string][]*FailedReconciliationResult {
	invalid := l.stateValidator.ReconcileJobRuns(txn, executors)
	byPool := make(map[string][]*FailedReconciliationResult, len(l.schedulingConfig.Pools))
	for _, r := range invalid {
		if r.Job.LatestRun() == nil {
			continue
		}
		pool := r.Job.LatestRun().Pool()
		byPool[pool] = append(byPool[pool], r)
	}
	return byPool
}

func (l *FairSchedulingAlgo) reconcilePoolJobs(config configuration.PoolConfig, txn *jobdb.Txn, invalidJobs []*FailedReconciliationResult) (*ReconciliationResult, error) {
	result := &ReconciliationResult{
		FailedJobs:    []*FailedReconciliationResult{},
		PreemptedJobs: []*FailedReconciliationResult{},
	}

	if config.ExperimentalRunReconciliation == nil || !config.ExperimentalRunReconciliation.Enabled {
		return result, nil
	}

	jobsUpdated := make(map[string]*jobdb.Job, len(invalidJobs))
	gangsPreempted := make(map[gangKey][]*FailedReconciliationResult, len(invalidJobs))
	for _, invalidJobInfo := range invalidJobs {
		job := invalidJobInfo.Job
		if job.InTerminalState() || job.Queued() || job.LatestRun() == nil {
			continue
		}
		job = markAsFailedReconciliation(l.clock, job)
		jobsUpdated[job.Id()] = job

		if job.PriorityClass().Preemptible {
			result.PreemptedJobs = append(result.PreemptedJobs, &FailedReconciliationResult{Job: job, Reason: invalidJobInfo.Reason})

			key := gangKey{job.Queue(), job.GetGangInfo().Id()}
			gangsPreempted[key] = append(gangsPreempted[key], invalidJobInfo)
		} else {
			result.FailedJobs = append(result.FailedJobs, &FailedReconciliationResult{Job: job, Reason: invalidJobInfo.Reason})
		}
	}

	for gang, failedReconciliations := range gangsPreempted {
		jobs, err := txn.GetGangJobsByGangId(gang.queue, gang.gangId)
		if err != nil {
			return nil, fmt.Errorf("failed to process failed reconciliation gang jobs because - %w", err)
		}

		for _, job := range jobs {
			_, alreadyProcessed := jobsUpdated[job.Id()]
			if alreadyProcessed || job.InTerminalState() || job.Stopping() || !job.PriorityClass().Preemptible {
				continue
			}

			job = markAsFailedReconciliation(l.clock, job)
			reasons := armadaslices.Map(failedReconciliations, func(result *FailedReconciliationResult) string {
				return fmt.Sprintf("%s: %s", result.Job.Id(), result.Reason)
			})
			reason := fmt.Sprintf("other jobs in the gang failed reconciliation (%s)", strings.Join(reasons, ","))
			result.PreemptedJobs = append(result.PreemptedJobs, &FailedReconciliationResult{Job: job, Reason: reason})
			jobsUpdated[job.Id()] = job
		}
	}

	return result, nil
}

func markAsFailedReconciliation(clock clock.Clock, job *jobdb.Job) *jobdb.Job {
	run := job.LatestRun().WithRunning(false).WithFailed(true)
	if job.PriorityClass().Preemptible {
		now := clock.Now()
		run = run.WithPreemptedTime(&now)
	}
	return job.WithQueued(false).WithFailed(true).WithUpdatedRun(run)
}

func (l *FairSchedulingAlgo) newFairSchedulingAlgoContext(ctx *armadacontext.Context, txn *jobdb.Txn, executors []*schedulerobjects.Executor, currentPool configuration.PoolConfig, shortJobPenalty *ShortJobPenaltySnapshot) (*FairSchedulingAlgoContext, error) {
	queues, err := l.queueCache.GetAll(ctx)
	if err != nil {
		return nil, err
	}

	queueByName := armadamaps.FromSlice(queues,
		func(queue *api.Queue) string { return queue.Name },
		func(queue *api.Queue) *api.Queue { return queue })

	poolsSchedulingOntoCurrentPool := []string{}
	for _, otherPool := range l.schedulingConfig.Pools {
		if slices.Contains(otherPool.GetCrossPoolSchedulingPools(), currentPool.Name) {
			poolsSchedulingOntoCurrentPool = append(poolsSchedulingOntoCurrentPool, otherPool.Name)
		}
	}
	allPools := []string{currentPool.Name}
	allPools = append(allPools, currentPool.GetCrossPoolSchedulingPools()...)
	allPools = append(allPools, poolsSchedulingOntoCurrentPool...)
	allPools = armadaslices.Unique(allPools)

	activeExecutorsSet := armadamaps.FromSlice(executors,
		func(ex *schedulerobjects.Executor) string { return ex.Id },
		func(_ *schedulerobjects.Executor) bool { return true })
	jobSchedulingInfo, err := l.newCalculateJobSchedulingInfo(ctx,
		txn,
		activeExecutorsSet,
		queueByName,
		nil,
		currentPool.Name,
		poolsSchedulingOntoCurrentPool,
		allPools,
		shortJobPenalty)
	if err != nil {
		return nil, err
	}
	inUsePriorityClasses := l.buildInUsePriorityClasses(jobSchedulingInfo.inUsePriorityClasses)

	nodeFactory := internaltypes.NewNodeFactory(
		l.schedulingConfig.IndexedTaints,
		l.schedulingConfig.IndexedNodeLabels,
		inUsePriorityClasses,
		l.resourceListFactory,
	)

	// Filter out any executor that isn't acknowledging jobs in a timely fashion
	// Note that we do this after aggregating allocation across clusters for fair share.
	healthyExecutors := l.filterStaleExecutors(ctx, executors)
	healthyExecutors = l.filterLaggingExecutors(ctx, healthyExecutors, jobSchedulingInfo.jobsByExecutorId)
	executorSettings, err := l.executorRepository.GetExecutorSettings(ctx)
	if err != nil {
		return nil, err
	}
	healthyExecutors = l.filterCordonedExecutors(ctx, healthyExecutors, executorSettings)

	nodes := nodeFactory.FromSchedulerObjectsExecutors(healthyExecutors, func(errMes string) {
		ctx.Error(errMes)
	})

	currentPoolJobs := jobSchedulingInfo.jobsByPool[currentPool.Name]
	otherPoolsJobs := []*jobdb.Job{}

	for _, pool := range l.schedulingConfig.Pools {
		if currentPool.Name == pool.Name {
			continue
		}
		if slices.Contains(pool.GetCrossPoolSchedulingPools(), currentPool.Name) {
			// Jobs of pools scheduling onto the current pool's nodes need to be considered in the current scheduling round
			// This is so the jobs are available for eviction, if a home job needs to take their place
			currentPoolJobs = append(currentPoolJobs, jobSchedulingInfo.jobsByPool[pool.Name]...)
		} else {
			// Jobs not used by the current pool belong to other pools we aren't currently considering
			// Add them here, so their resource can made unallocatable in the nodeDb, preventing us scheduling over them
			// The cases this is needed (a node has jobs from multiple pools is)
			// - The pool of the node was changed, but still has jobs running from the pool it was previously in
			// - A node running home jobs and cross-pool away jobs. In this case when scheduling the cross-pool away jobs
			//   we need to not schedule over resource used by the home jobs
			otherPoolsJobs = append(otherPoolsJobs, jobSchedulingInfo.jobsByPool[pool.Name]...)
		}
	}

	crossPoolNames := currentPool.GetCrossPoolSchedulingPools()
	poolNodes := armadaslices.Filter(nodes, func(node *internaltypes.Node) bool {
		return node.GetPool() == currentPool.Name || slices.Contains(crossPoolNames, node.GetPool())
	})

	nodeDb, err := l.constructNodeDb(inUsePriorityClasses, currentPool, currentPoolJobs, otherPoolsJobs, poolNodes)
	if err != nil {
		return nil, err
	}

	totalResources := nodeDb.TotalKubernetesResources()
	totalResources = totalResources.Add(l.floatingResourceTypes.GetTotalAvailableForPool(currentPool.Name))

	schedulingContext, err := l.constructSchedulingContext(
		currentPool,
		totalResources,
		jobSchedulingInfo.demandByQueueAndPriorityClass(),
		jobSchedulingInfo.allocatedByQueueAndPriorityClass,
		jobSchedulingInfo.awayAllocatedByQueueAndPriorityClass,
		jobSchedulingInfo.shortJobPenaltyByQueue,
		queueByName,
	)
	if err != nil {
		return nil, err
	}

	return &FairSchedulingAlgoContext{
		queues:            queueByName,
		pool:              currentPool.Name,
		nodeDb:            nodeDb,
		schedulingContext: schedulingContext,
		Txn:               txn,
	}, nil
}

func getQueuedJobs(txn *jobdb.Txn, pools []string) []*jobdb.Job {
	if len(pools) == 0 {
		return []*jobdb.Job{}
	}
	// Shortcut if only one pool which is the most common case
	if len(pools) == 1 {
		return txn.GetQueuedJobsByPool(pools[0])
	}

	jobsCount := 0
	jobsByPool := make([][]*jobdb.Job, len(pools))
	for i, pool := range pools {
		jobs := txn.GetQueuedJobsByPool(pool)
		jobsByPool[i] = jobs
		jobsCount += len(jobs)
	}

	queuedJobs := make([]*jobdb.Job, 0, jobsCount)
	seen := make(map[string]struct{}, jobsCount)

	for _, jobs := range jobsByPool {
		for _, job := range jobs {
			id := job.Id()
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			queuedJobs = append(queuedJobs, job)
		}
	}

	return queuedJobs
}

type jobSchedulingInfo struct {
	jobsByExecutorId                     map[string][]*jobdb.Job
	jobsByPool                           map[string][]*jobdb.Job
	jobsByNodeId                         map[string][]*jobdb.Job
	allocatedByQueueAndPriorityClass     map[string]map[string]internaltypes.ResourceList
	awayAllocatedByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList
	shortJobPenaltyByQueue               map[string]internaltypes.ResourceList
	inUsePriorityClasses                 map[string]bool
	queuedDemandByQueueAndPriorityClass  map[string]map[string]internaltypes.ResourceList
	runningDemandByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList
}

// computeQueuedAggregateDemand reports whether queued aggregate demand is needed.
func (l *FairSchedulingAlgo) computeQueuedAggregateDemand() bool {
	return l.compareQueuedAggregateDemand || l.useQueuedAggregateDemand
}

// queuedScanRequired reports whether queued jobs must be fetched and scanned.
func (l *FairSchedulingAlgo) queuedScanRequired() bool {
	return scanRequired(l.useQueuedAggregateDemand, l.compareQueuedAggregateDemand)
}

// runningScanRequired reports whether running jobs must be fetched and scanned.
func (l *FairSchedulingAlgo) runningScanRequired() bool {
	return scanRequired(l.useRunningAggregateDemand, l.compareRunningAggregateDemand)
}

// scanRequired reports whether the scan is needed: always unless the aggregate
// is used, and also when comparing the aggregate against the scan.
func scanRequired(useAggregate, compareAggregate bool) bool {
	return !useAggregate || compareAggregate
}

// newCalculateJobSchedulingInfo returns the per-round scheduling info.
// jobs overrides the transaction scan when non-nil; production passes nil and
// only the job categories whose scan is required are fetched.
func (l *FairSchedulingAlgo) newCalculateJobSchedulingInfo(
	ctx *armadacontext.Context,
	txn *jobdb.Txn,
	activeExecutorsSet map[string]bool,
	queues map[string]*api.Queue,
	jobs []*jobdb.Job,
	currentPool string,
	awayAllocationPools []string,
	allPools []string,
	shortJobPenalty *ShortJobPenaltySnapshot,
) (*jobSchedulingInfo, error) {
	// One lookup shared by Use and Compare.
	var aggregateDemand map[string]map[string]internaltypes.ResourceList
	if l.computeQueuedAggregateDemand() {
		lookupStart := time.Now()
		aggregateDemand = queuedDemandFromAggregate(txn, queues, currentPool)
		observeJobAggregateLookupDuration(currentPool, time.Since(lookupStart).Seconds())
	}

	// Running scheduling info, derived from the aggregate.
	var aggregateRunningInfo *jobdb.SchedulingInfo
	if l.compareRunningAggregateDemand || l.useRunningAggregateDemand {
		knownQueues := make(map[string]bool, len(queues))
		for name := range queues {
			knownQueues[name] = true
		}
		runningLookupStart := time.Now()
		aggregateRunningInfo = txn.CalculateSchedulingInfo(activeExecutorsSet, currentPool, awayAllocationPools, allPools, knownQueues)
		observeJobAggregateRunningLookupDuration(currentPool, time.Since(runningLookupStart).Seconds())
	}

	// The scan is timed in isolation: the aggregate lookups and the comparisons
	// are excluded, so the scheduling-info duration reflects the scan itself.
	scanStart := time.Now()

	info := l.newJobSchedulingInfo(queues, activeExecutorsSet, shortJobPenalty.GetPenaltiesForPool(currentPool))
	if jobs != nil {
		if err := l.addJobsToSchedulingInfo(ctx, info, activeExecutorsSet, queues, jobs, currentPool, awayAllocationPools, allPools); err != nil {
			return nil, err
		}
	} else {
		if l.queuedScanRequired() {
			queuedJobs := getQueuedJobs(txn, allPools)
			if err := l.addJobsToSchedulingInfo(ctx, info, activeExecutorsSet, queues, queuedJobs, currentPool, awayAllocationPools, allPools); err != nil {
				return nil, err
			}
		}
		if l.runningScanRequired() {
			leasedJobs := txn.GetAllLeasedJobs()
			if err := l.addJobsToSchedulingInfo(ctx, info, activeExecutorsSet, queues, leasedJobs, currentPool, awayAllocationPools, allPools); err != nil {
				return nil, err
			}
		}
	}
	scanDuration := time.Since(scanStart).Seconds()
	if l.compareQueuedAggregateDemand {
		observeJobAggregateSchedulingInfoDuration(currentPool, scanDuration)
		compareScannedDemandWithAggregate(ctx, queuedAggregateComparison, aggregateDemand, currentPool, info.queuedDemandByQueueAndPriorityClass)
	}
	if l.compareRunningAggregateDemand {
		observeJobAggregateRunningSchedulingInfoDuration(currentPool, scanDuration)
		compareScannedDemandWithAggregate(ctx, runningAggregateComparison, aggregateRunningInfo.DemandByQueueAndPriorityClass, currentPool, info.runningDemandByQueueAndPriorityClass)
	}
	if l.useQueuedAggregateDemand {
		// Queued demand and its in-use priority classes come from the aggregate.
		info.queuedDemandByQueueAndPriorityClass = aggregateDemand
		for _, byPriorityClass := range aggregateDemand {
			for pc := range byPriorityClass {
				info.inUsePriorityClasses[pc] = true
			}
		}
	}
	if l.useRunningAggregateDemand {
		info.runningDemandByQueueAndPriorityClass = aggregateRunningInfo.DemandByQueueAndPriorityClass
		info.allocatedByQueueAndPriorityClass = aggregateRunningInfo.AllocatedByQueueAndPriorityClass
		info.awayAllocatedByQueueAndPriorityClass = aggregateRunningInfo.AwayAllocatedByQueueAndPriorityClass
		info.jobsByPool = aggregateRunningInfo.JobsByPool
		info.jobsByExecutorId = aggregateRunningInfo.JobsByExecutorId
		info.jobsByNodeId = aggregateRunningInfo.JobsByNodeId
		for pc := range aggregateRunningInfo.InUsePriorityClasses {
			info.inUsePriorityClasses[pc] = true
		}
	}
	return info, nil
}

func (l *FairSchedulingAlgo) newJobSchedulingInfo(
	queues map[string]*api.Queue,
	activeExecutorsSet map[string]bool,
	shortJobPenaltyByQueue map[string]internaltypes.ResourceList,
) *jobSchedulingInfo {
	return &jobSchedulingInfo{
		jobsByExecutorId:                     make(map[string][]*jobdb.Job, len(activeExecutorsSet)),
		jobsByPool:                           make(map[string][]*jobdb.Job, len(l.schedulingConfig.Pools)),
		jobsByNodeId:                         make(map[string][]*jobdb.Job),
		allocatedByQueueAndPriorityClass:     make(map[string]map[string]internaltypes.ResourceList, len(queues)),
		awayAllocatedByQueueAndPriorityClass: make(map[string]map[string]internaltypes.ResourceList, len(queues)),
		shortJobPenaltyByQueue:               shortJobPenaltyByQueue,
		inUsePriorityClasses:                 make(map[string]bool, len(l.schedulingConfig.PriorityClasses)),
		queuedDemandByQueueAndPriorityClass:  make(map[string]map[string]internaltypes.ResourceList, len(queues)),
		runningDemandByQueueAndPriorityClass: make(map[string]map[string]internaltypes.ResourceList, len(queues)),
	}
}

func (l *FairSchedulingAlgo) calculateJobSchedulingInfo(ctx *armadacontext.Context, activeExecutorsSet map[string]bool,
	queues map[string]*api.Queue, jobs []*jobdb.Job, currentPool string, awayAllocationPools []string, allPools []string,
	shortJobPenalty *ShortJobPenaltySnapshot,
) (*jobSchedulingInfo, error) {
	info := l.newJobSchedulingInfo(queues, activeExecutorsSet, shortJobPenalty.GetPenaltiesForPool(currentPool))
	if err := l.addJobsToSchedulingInfo(ctx, info, activeExecutorsSet, queues, jobs, currentPool, awayAllocationPools, allPools); err != nil {
		return nil, err
	}
	return info, nil
}

func (l *FairSchedulingAlgo) addJobsToSchedulingInfo(ctx *armadacontext.Context, info *jobSchedulingInfo,
	activeExecutorsSet map[string]bool, queues map[string]*api.Queue, jobs []*jobdb.Job, currentPool string,
	awayAllocationPools []string, allPools []string,
) error {
	allPoolsSet := util.StringListToSet(allPools)
	awayAllocationPoolsSet := util.StringListToSet(awayAllocationPools)

	for _, job := range jobs {
		queue, present := queues[job.Queue()]
		if !present {
			ctx.Errorf("job %s has queue %s, this queue does not exist", job.Id(), job.Queue())
			continue
		}

		if job.InTerminalState() {
			continue
		}
		// The resources of a job that stops for a preemption belong to the job that replaces it.
		// The job stays in jobsByPool and jobsByExecutorId, so that the checks of its run see it.
		resourcesReleased := job.StoppingForPreemption()

		info.inUsePriorityClasses[job.PriorityClassName()] = true

		// Mark a queue being active for a given pool.  A queue is defined as being active if it has a job running
		// on a pool or if a queued job is eligible for that pool
		pools := job.Pools()

		if !job.Queued() && job.LatestRun() != nil {
			pool := job.LatestRun().Pool()
			pools = []string{pool}
		}

		if slices.Contains(pools, currentPool) {
			if job.Queued() {
				queueResources, ok := info.queuedDemandByQueueAndPriorityClass[job.Queue()]
				if !ok {
					queueResources = make(map[string]internaltypes.ResourceList, len(l.schedulingConfig.PriorityClasses))
					info.queuedDemandByQueueAndPriorityClass[job.Queue()] = queueResources
				}
				if !queue.Cordoned {
					pcName := job.PriorityClassName()
					queueResources[pcName] = queueResources[pcName].Add(job.AllResourceRequirements())
				}
			} else if !resourcesReleased {
				queueResources, ok := info.runningDemandByQueueAndPriorityClass[job.Queue()]
				if !ok {
					queueResources = make(map[string]internaltypes.ResourceList, len(l.schedulingConfig.PriorityClasses))
					info.runningDemandByQueueAndPriorityClass[job.Queue()] = queueResources
				}
				pcName := job.PriorityClassName()
				queueResources[pcName] = queueResources[pcName].Add(job.AllResourceRequirements())
			}
		}

		if job.Queued() || job.LatestRun() == nil {
			continue
		}
		run := job.LatestRun()
		executorId := run.Executor()
		if executorId == "" {
			return errors.Errorf("run %s of job %s is not queued but is not assigned to an executor", run.Id(), job.Id())
		}
		nodeId := run.NodeId()
		if nodeId == "" {
			return errors.Errorf("run %s of job %s is not queued but has no nodeId associated with it", run.Id(), job.Id())
		}

		pool := job.LatestRun().Pool()
		info.jobsByPool[pool] = append(info.jobsByPool[pool], job)
		info.jobsByNodeId[nodeId] = append(info.jobsByNodeId[nodeId], job)

		matches := false
		for _, pool := range pools {
			if allPoolsSet[pool] {
				matches = true
				break
			}
		}
		if !matches {
			continue
		}

		if _, isActive := activeExecutorsSet[executorId]; isActive && !resourcesReleased {
			if pool == currentPool {
				allocation := info.allocatedByQueueAndPriorityClass[queue.Name]
				if allocation == nil {
					allocation = make(map[string]internaltypes.ResourceList, len(l.schedulingConfig.PriorityClasses))
					info.allocatedByQueueAndPriorityClass[queue.Name] = allocation
				}
				allocation[job.PriorityClassName()] = allocation[job.PriorityClassName()].Add(job.AllResourceRequirements())
			} else if awayAllocationPoolsSet[pool] {
				awayAllocation := info.awayAllocatedByQueueAndPriorityClass[queue.Name]
				if awayAllocation == nil {
					awayAllocation = make(map[string]internaltypes.ResourceList, len(l.schedulingConfig.PriorityClasses))
					info.awayAllocatedByQueueAndPriorityClass[queue.Name] = awayAllocation
				}
				awayAllocation[job.PriorityClassName()] = awayAllocation[job.PriorityClassName()].Add(job.AllResourceRequirements())
			}
		}

		info.jobsByExecutorId[executorId] = append(info.jobsByExecutorId[executorId], job)
	}
	return nil
}

func (si *jobSchedulingInfo) demandByQueueAndPriorityClass() map[string]map[string]internaltypes.ResourceList {
	demandByQueueAndPriorityClass := make(map[string]map[string]internaltypes.ResourceList, len(si.queuedDemandByQueueAndPriorityClass)+len(si.runningDemandByQueueAndPriorityClass))
	for queueName, byPriorityClass := range si.runningDemandByQueueAndPriorityClass {
		queueResources, ok := demandByQueueAndPriorityClass[queueName]
		if !ok {
			queueResources = map[string]internaltypes.ResourceList{}
			demandByQueueAndPriorityClass[queueName] = queueResources
		}
		for pcName, rl := range byPriorityClass {
			queueResources[pcName] = queueResources[pcName].Add(rl)
		}
	}
	for queueName, byPriorityClass := range si.queuedDemandByQueueAndPriorityClass {
		queueResources, ok := demandByQueueAndPriorityClass[queueName]
		if !ok {
			queueResources = map[string]internaltypes.ResourceList{}
			demandByQueueAndPriorityClass[queueName] = queueResources
		}
		for pcName, rl := range byPriorityClass {
			queueResources[pcName] = queueResources[pcName].Add(rl)
		}
	}

	return demandByQueueAndPriorityClass
}

func (l *FairSchedulingAlgo) buildInUsePriorityClasses(inUse map[string]bool) map[string]types.PriorityClass {
	cfg := l.schedulingConfig.PriorityClasses
	result := make(map[string]types.PriorityClass, len(inUse)+1)
	if def, ok := cfg[l.schedulingConfig.DefaultPriorityClassName]; ok {
		result[l.schedulingConfig.DefaultPriorityClassName] = def
	}
	for name := range inUse {
		if pc, ok := cfg[name]; ok {
			result[name] = pc
		}
	}
	return result
}

func (l *FairSchedulingAlgo) constructNodeDb(
	priorityClasses map[string]types.PriorityClass,
	poolConfig configuration.PoolConfig,
	currentPoolJobs []*jobdb.Job,
	otherPoolsJobs []*jobdb.Job,
	nodes []*internaltypes.Node,
) (*nodedb.NodeDb, error) {
	nodeDbConfig := NodeDbIndexConfiguration{
		IndexedResources:   l.schedulingConfig.IndexedResources,
		IndexedTaints:      l.schedulingConfig.IndexedTaints,
		IndexedNodeLabels:  l.schedulingConfig.IndexedNodeLabels,
		WellKnownNodeTypes: l.schedulingConfig.WellKnownNodeTypes,
		EnableUrgencyBeforeFairsharePreemptionOrdering: l.schedulingConfig.EnableUrgencyBeforeFairSharePreemptionOrdering,
	}

	return ConstructNodeDb(nodeDbConfig, l.resourceListFactory, priorityClasses, poolConfig, currentPoolJobs, otherPoolsJobs, nodes)
}

type NodeDbIndexConfiguration struct {
	IndexedResources                               []configuration.ResourceType
	IndexedTaints                                  []string
	IndexedNodeLabels                              []string
	WellKnownNodeTypes                             []configuration.WellKnownNodeType
	EnableUrgencyBeforeFairsharePreemptionOrdering bool
}

func ConstructNodeDb(
	config NodeDbIndexConfiguration,
	resourceListFactory *internaltypes.ResourceListFactory,
	priorityClasses map[string]types.PriorityClass,
	poolConfig configuration.PoolConfig,
	currentPoolJobs []*jobdb.Job,
	otherPoolsJobs []*jobdb.Job,
	nodes []*internaltypes.Node,
) (*nodedb.NodeDb, error) {
	nodeDb, err := nodedb.NewNodeDb(
		priorityClasses,
		config.IndexedResources,
		config.IndexedTaints,
		config.IndexedNodeLabels,
		config.WellKnownNodeTypes,
		resourceListFactory,
	)
	if err != nil {
		return nil, err
	}

	nodeDb.ConfigureScheduling(nodedb.SchedulingOptions{
		DisableHomeScheduling:      poolConfig.DisableHomeScheduling,
		DisableAwayScheduling:      poolConfig.DisableAwayScheduling,
		DisableGangAwayScheduling:  poolConfig.DisableGangAwayScheduling,
		DisableFairshareScheduling: poolConfig.DisableFairshareScheduling,
		DisableUrgencyScheduling:   poolConfig.DisableUrgencyScheduling,
		DisallowedJobResources:     poolConfig.ExperimentalUnscheduledResources,
		DefaultTolerations:         poolConfig.GetDefaultJobTolerations(),

		UrgencyBeforeFairsharePreemption: config.EnableUrgencyBeforeFairsharePreemptionOrdering,
		CrossPoolScheduling: nodedb.CrossPoolScheduling{
			Pool:                      poolConfig.Name,
			PreemptCrossPoolJobsFirst: poolConfig.ShouldPreemptCrossPoolJobsFirst(),
			Eligibility:               crossPoolEligibility(poolConfig),
		},
	})

	if err := populateNodeDb(poolConfig, nodeDb, currentPoolJobs, otherPoolsJobs, nodes); err != nil {
		return nil, err
	}

	return nodeDb, nil
}

// crossPoolEligibility returns nil for pools without crossPoolScheduling (including the deprecated awayPools),
// so any of their jobs may be placed on any node.
func crossPoolEligibility(poolConfig configuration.PoolConfig) *nodedb.CrossPoolEligibility {
	if poolConfig.CrossPoolScheduling == nil {
		return nil
	}
	return &nodedb.CrossPoolEligibility{
		Rules:       poolConfig.CrossPoolScheduling.Eligibility,
		Tolerations: poolConfig.CrossPoolScheduling.Tolerations,
	}
}

func (l *FairSchedulingAlgo) constructSchedulingContext(
	pool configuration.PoolConfig,
	totalCapacity internaltypes.ResourceList,
	demandByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList,
	allocationByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList,
	awayAllocationByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList,
	shortJobPenaltyByQueue map[string]internaltypes.ResourceList,
	queues map[string]*api.Queue,
) (*schedulercontext.SchedulingContext, error) {
	fairnessCostProvider, err := fairness.NewDominantResourceFairness(totalCapacity, pool.Name, l.schedulingConfig)
	if err != nil {
		return nil, err
	}
	sctx := schedulercontext.NewSchedulingContextAt(
		pool,
		fairnessCostProvider,
		l.limiter,
		l.preemptionLimiterByPool[pool.Name],
		totalCapacity,
		l.schedulingConfig.PriorityClasses,
		l.clock.Now(),
	)
	constraints := schedulerconstraints.NewSchedulingConstraints(
		pool.Name,
		totalCapacity,
		l.schedulingConfig,
		maps.Values(queues),
	)

	for _, queue := range queues {
		demand, hasDemand := demandByQueueAndPriorityClass[queue.Name]
		if !hasDemand {
			// To ensure fair share is computed only from active queues, i.e., queues with jobs queued or running.
			continue
		}
		constrainedDemand := constraints.CapResources(queue.Name, demand)

		var allocatedByPriorityClass map[string]internaltypes.ResourceList
		if allocationByQueueAndPriorityClass != nil {
			allocatedByPriorityClass = allocationByQueueAndPriorityClass[queue.Name]
		}
		var rawWeight float64 = 1
		if queue.PriorityFactor > 0 {
			rawWeight = 1 / queue.PriorityFactor
		}

		weight := rawWeight
		overridePriority, ok, err := l.queueOverrideProvider.Override(pool.Name, queue.Name)
		if err != nil {
			return nil, err
		}
		if ok && overridePriority > 0 {
			weight = 1 / overridePriority
		}

		queueLimiter, ok := l.limiterByQueue[queue.Name]
		if !ok {
			queueLimiter = rate.NewLimiter(
				rate.Limit(l.schedulingConfig.MaximumPerQueueSchedulingRate),
				l.schedulingConfig.MaximumPerQueueSchedulingBurst,
			)
			l.limiterByQueue[queue.Name] = queueLimiter
		}

		if err := sctx.AddQueueSchedulingContext(queue.Name, weight, rawWeight, allocatedByPriorityClass, internaltypes.RlMapSumValues(demand), constrainedDemand, shortJobPenaltyByQueue[queue.Name], queueLimiter); err != nil {
			return nil, err
		}
	}

	for _, queue := range queues {
		allocation, hasAllocation := awayAllocationByQueueAndPriorityClass[queue.Name]
		if !hasAllocation {
			// To ensure fair share is computed only from active queues, i.e., queues with jobs queued or running.
			continue
		}

		var rawWeight float64 = 1
		if queue.PriorityFactor > 0 {
			rawWeight = 1 / queue.PriorityFactor
		}
		weight := rawWeight
		overridePriority, ok, err := l.queueOverrideProvider.Override(pool.Name, queue.Name)
		if err != nil {
			return nil, err
		}
		if ok && overridePriority > 0 {
			weight = 1 / overridePriority
		}

		if err := sctx.AddQueueSchedulingContext(schedulercontext.CalculateAwayQueueName(queue.Name), weight, rawWeight, allocation, internaltypes.ResourceList{}, map[string]internaltypes.ResourceList{}, internaltypes.ResourceList{}, nil); err != nil {
			return nil, err
		}
	}

	sctx.UpdateFairShares()

	return sctx, nil
}

func initialisePerPoolRateLimiters(pools []configuration.PoolConfig) map[string]*rate.Limiter {
	limiterByPool := make(map[string]*rate.Limiter, len(pools))
	for _, pool := range pools {
		if pool.FairsharePreemptionRateLimit == nil {
			continue
		}
		limiterByPool[pool.Name] = rate.NewLimiter(
			rate.Limit(pool.FairsharePreemptionRateLimit.MaximumRate),
			pool.FairsharePreemptionRateLimit.MaximumBurst,
		)
	}
	return limiterByPool
}

// SchedulePool schedules jobs on nodes that belong to a given pool.
func (l *FairSchedulingAlgo) SchedulePool(
	ctx *armadacontext.Context,
	fsctx *FairSchedulingAlgoContext,
	pool configuration.PoolConfig,
) (*SchedulingResult, *schedulercontext.SchedulingContext, error) {
	totalResources := fsctx.schedulingContext.TotalResources
	constraints := schedulerconstraints.NewSchedulingConstraints(pool.Name, totalResources, l.schedulingConfig, maps.Values(fsctx.queues))
	shouldRunOptimiser := l.shouldRunOptimiser(pool)

	if shouldRunOptimiser {
		defer l.updateOptimiserLastRunTime(pool)
	}

	resourceUnits := l.resourceListFactory.MakeAllZero()
	if pool.ExperimentalMarketScheduling != nil && pool.ExperimentalMarketScheduling.Enabled {
		snapshot := fsctx.Txn.GetBidPriceSnapshot()
		if snapshot != nil {
			if poolResourceUnits, ok := snapshot.ResourceUnits[pool.Name]; ok {
				resourceUnits = poolResourceUnits
			} else {
				ctx.Warnf("Pool %s has no resource unit defined", pool.Name)
			}
		} else {
			ctx.Warnf("No price snapshot found when processing pool %s", pool.Name)
		}
	}

	// Calculate "Idealised value" on every queue.  This is a metric that is useful on market-driven pools in order
	// to determine the value of the jobs we schedule vs the value we theoretically could have scheduled.
	nodes, err := fsctx.nodeDb.GetNodes()
	if err != nil {
		return nil, nil, err
	}
	idealisedShareErr := CalculateIdealisedValue(
		ctx,
		fsctx.schedulingContext,
		nodes,
		fsctx.Txn,
		constraints,
		l.floatingResourceTypes,
		l.schedulingConfig,
		l.resourceListFactory,
		resourceUnits,
	)
	if idealisedShareErr != nil {
		log.WithStacktrace(idealisedShareErr).Warnf("failed to calculated idealised share for pool %s - %s", fsctx.pool, idealisedShareErr)
	}

	scheduler := NewPreemptingQueueScheduler(
		fsctx.schedulingContext,
		constraints,
		l.floatingResourceTypes,
		l.schedulingConfig,
		fsctx.Txn,
		fsctx.nodeDb,
		shouldRunOptimiser,
		l.clock,
	)

	ctx.Infof(
		"Scheduling on pool %s with capacity %s protectedFractionOfFairShare %f protectUncappedAdjustedFairShare %t",
		pool.Name,
		totalResources.String(),
		l.schedulingConfig.GetProtectedFractionOfFairShare(pool.Name),
		l.schedulingConfig.GetProtectUncappedAdjustedFairShare(pool.Name),
	)

	result, err := scheduler.Schedule(ctx)
	if err != nil {
		return nil, nil, err
	}
	for i, jctx := range result.PreemptedJobs {
		jobDbJob := jctx.Job
		now := l.clock.Now()
		if run := jobDbJob.LatestRun(); run != nil {
			jobDbJob = jobDbJob.WithUpdatedRun(run.WithRunning(false).WithFailed(true).WithPreemptedTime(&now))
		} else {
			return nil, nil, errors.Errorf("attempting to preempt job %s with no associated runs", jobDbJob.Id())
		}
		result.PreemptedJobs[i].Job = jobDbJob.WithQueued(false).WithFailed(true)
	}
	for i, jctx := range result.ScheduledJobs {
		jobDbJob := jctx.Job
		jobId := jobDbJob.Id()
		node, err := fsctx.nodeDb.GetNode(jctx.PodSchedulingContext.NodeId)
		if err != nil {
			return nil, nil, err
		}
		priority, ok := fsctx.nodeDb.GetScheduledAtPriority(jobId)
		if !ok {
			return nil, nil, errors.Errorf("job %s not mapped to a priority", jobId)
		}
		result.ScheduledJobs[i].Job = jobDbJob.
			WithQueuedVersion(jobDbJob.QueuedVersion()+1).
			WithQueued(false).
			WithNewRun(node.GetExecutor(), node.GetId(), node.GetName(), pool.Name, priority)
	}

	for _, priority := range l.schedulingConfig.ExperimentalIndicativeShare.BasePriorities {
		fsctx.schedulingContext.ExperimentalIndicativeShares[priority] = fsctx.schedulingContext.CalculateTheoreticalShare(float64(priority))
	}

	// We only calculate value for market driven pools
	marketConfig := l.schedulingConfig.GetMarketConfig(pool.Name)
	if marketConfig != nil && marketConfig.Enabled {
		realisedValueByQueue := valueFromSchedulingResult(fsctx.schedulingContext, resourceUnits)
		for qName, qCtx := range fsctx.schedulingContext.QueueSchedulingContexts {
			qCtx.RealisedValue = realisedValueByQueue[qName]
		}

	}

	return result, fsctx.schedulingContext, nil
}

func (l *FairSchedulingAlgo) shouldRunOptimiser(pool configuration.PoolConfig) bool {
	if pool.ExperimentalOptimiser == nil || !pool.ExperimentalOptimiser.Enabled {
		return false
	}

	timeOfLastOptimiserRun, ok := l.lastOptimiserRoundTimeByPool[pool.Name]
	if !ok {
		return true
	} else if l.clock.Since(timeOfLastOptimiserRun) > pool.ExperimentalOptimiser.Interval {
		return true
	}
	return false
}

func (l *FairSchedulingAlgo) updateOptimiserLastRunTime(pool configuration.PoolConfig) {
	l.lastOptimiserRoundTimeByPool[pool.Name] = l.clock.Now()
}

// populateNodeDb adds all the nodes and jobs associated with a particular pool to the nodeDb.
func populateNodeDb(poolConfig configuration.PoolConfig, nodeDb *nodedb.NodeDb, currentPoolJobs []*jobdb.Job, otherPoolsJobs []*jobdb.Job, nodes []*internaltypes.Node) error {
	txn := nodeDb.Txn(true)
	defer txn.Abort()

	nodesById := armadaslices.GroupByFuncUnique(
		nodes,
		func(node *internaltypes.Node) string { return node.GetId() },
	)
	jobsByNodeId := make(map[string][]*jobdb.Job, len(nodes))
	allocatedByNodeId := make(map[string]internaltypes.ResourceList, len(nodes))
	allocatedToOtherPoolsByNodeId := make(map[string]internaltypes.ResourceList, len(nodes))
	for _, job := range currentPoolJobs {
		// The node gives the resources of a job that stops for a preemption to the job that replaces it.
		if job.InTerminalState() || !job.HasRuns() || job.StoppingForPreemption() {
			continue
		}
		nodeId := job.LatestRun().NodeId()
		if _, ok := nodesById[nodeId]; !ok {
			// Don't log errors for away jobs, as by design they may be scheduled on nodes that don't exist in this pool
			// TODO move this check to the reconciler
			if job.LatestRun().Pool() == poolConfig.Name {
				log.Errorf(
					"job %s assigned to node %s on executor %s, but no such node found",
					job.Id(), nodeId, job.LatestRun().Executor(),
				)
			}

			continue
		}
		jobsByNodeId[nodeId] = append(jobsByNodeId[nodeId], job)
		allocatedByNodeId[nodeId] = allocatedByNodeId[nodeId].Add(job.KubernetesResourceRequirements())
	}
	for _, job := range otherPoolsJobs {
		if job.InTerminalState() || !job.HasRuns() || job.StoppingForPreemption() {
			continue
		}
		nodeId := job.LatestRun().NodeId()
		_, ok := nodesById[nodeId]
		if !ok {
			// Job is allocated to a node which isn't part of this pool, ignore it
			continue
		}

		allocatedByNodeId[nodeId] = allocatedByNodeId[nodeId].Add(job.KubernetesResourceRequirements())
		allocatedToOtherPoolsByNodeId[nodeId] = allocatedToOtherPoolsByNodeId[nodeId].Add(job.KubernetesResourceRequirements())
	}

	for _, node := range nodes {
		if node.IsUnschedulable() && len(jobsByNodeId[node.GetId()]) == 0 {
			// Don't add nodes that cannot be scheduled on into the nodedb
			// - For efficiency
			// - So the resource of the node is not counted for fairshare
			// NOTE - Unschedulable nodes with jobs already scheduled on to them still need to be added to the nodeDb,
			//         so the jobs can be rescheduled onto them if evicted
			continue
		}
		allocatedToNode, exists := allocatedByNodeId[node.GetId()]
		if exists {
			if allocatedToNode.Exceeds(node.GetAllocatableResources()) {
				node = node.WithOverAllocated(true)
				node = node.WithSchedulable(false)
			}
		}

		allocatedToOtherPools, exists := allocatedToOtherPoolsByNodeId[node.GetId()]
		if exists {
			// Mark resource used by jobs of other pools as unallocatable so we don't double schedule this resource
			node = node.MarkResourceUnallocatable(allocatedToOtherPools)
		}

		if err := nodeDb.CreateAndInsertWithJobDbJobsWithTxn(txn, jobsByNodeId[node.GetId()], node); err != nil {
			return err
		}
	}
	txn.Commit()
	return nil
}

// filterCordonedExecutors returns all executors which aren't marked as cordoned from the provided executorSettings
func (l *FairSchedulingAlgo) filterCordonedExecutors(ctx *armadacontext.Context, executors []*schedulerobjects.Executor, executorSettings []*schedulerobjects.ExecutorSettings) []*schedulerobjects.Executor {
	settingsMap := map[string]*schedulerobjects.ExecutorSettings{}
	for _, es := range executorSettings {
		settingsMap[es.ExecutorId] = es
	}
	notCordoned := func(e *schedulerobjects.Executor) bool {
		settings, ok := settingsMap[e.Id]
		cordoned := ok && settings.Cordoned
		if cordoned {
			ctx.Infof("Ignoring executor %s as it was cordoned for reason: %s", e.Id, settings.CordonReason)
		}
		return !cordoned
	}
	return armadaslices.Filter(executors, notCordoned)
}

// filterStaleExecutors returns all executors which have sent a lease request within the duration given by l.schedulingConfig.ExecutorTimeout.
// This ensures that we don't continue to assign jobs to executors that are no longer active.
func (l *FairSchedulingAlgo) filterStaleExecutors(ctx *armadacontext.Context, executors []*schedulerobjects.Executor) []*schedulerobjects.Executor {
	activeExecutors := make([]*schedulerobjects.Executor, 0, len(executors))
	cutoff := l.clock.Now().Add(-l.schedulingConfig.ExecutorTimeout)
	for _, executor := range executors {
		lastUpdateTime := protoutil.ToStdTime(executor.LastUpdateTime)
		if lastUpdateTime.After(cutoff) {
			activeExecutors = append(activeExecutors, executor)
		} else {
			ctx.Infof("Ignoring executor %s because it hasn't heartbeated since %s", executor.Id, executor.LastUpdateTime)
		}
	}
	return activeExecutors
}

// filterLaggingExecutors returns all executors with <= l.schedulingConfig.MaxUnacknowledgedJobsPerExecutor unacknowledged jobs,
// where unacknowledged means the executor has not echoed the job since it was scheduled.
//
// Used to rate-limit scheduling onto executors that can't keep up.
func (l *FairSchedulingAlgo) filterLaggingExecutors(
	ctx *armadacontext.Context,
	executors []*schedulerobjects.Executor,
	leasedJobsByExecutor map[string][]*jobdb.Job,
) []*schedulerobjects.Executor {
	activeExecutors := make([]*schedulerobjects.Executor, 0, len(executors))
	for _, executor := range executors {
		leasedJobs := leasedJobsByExecutor[executor.Id]
		executorRuns := executor.AllRuns()
		executorRunIds := make(map[string]bool, len(executorRuns))
		for _, run := range executorRuns {
			executorRunIds[run] = true
		}

		var numUnacknowledgedJobs uint
		for _, leasedJob := range leasedJobs {
			// The executor already acknowledged the run of a job that stops, and the lease API
			// never sends that run again.
			if leasedJob.HasRuns() && !leasedJob.InTerminalState() && !leasedJob.Stopping() {
				if !executorRunIds[leasedJob.LatestRun().Id()] {
					numUnacknowledgedJobs++
				}
			}
		}
		if numUnacknowledgedJobs <= l.schedulingConfig.MaxUnacknowledgedJobsPerExecutor {
			activeExecutors = append(activeExecutors, executor)
		} else {
			ctx.Warnf(
				"%d unacknowledged jobs on executor %s exceeds limit of %d; executor will not be considered for scheduling",
				numUnacknowledgedJobs, executor.Id, l.schedulingConfig.MaxUnacknowledgedJobsPerExecutor,
			)
		}
	}
	return activeExecutors
}
