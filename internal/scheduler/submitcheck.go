package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	lru "github.com/hashicorp/golang-lru"
	"golang.org/x/exp/maps"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/queue"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/scheduling"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/constraints"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

type schedulingResult struct {
	isSchedulable bool
	pools         []string
	reason        string
}

type eligibilityDetails struct {
	reasons []string
	err     error
}

func (d *eligibilityDetails) reject(pool, format string, args ...any) {
	if d != nil {
		d.reasons = append(d.reasons, "pool "+pool+" "+fmt.Sprintf(format, args...))
	}
}

type deadline time.Time

func newDeadline(limit time.Duration, now time.Time) deadline {
	if limit <= 0 {
		return deadline{}
	}
	return deadline(now.Add(limit))
}

func (d deadline) exceeded(now time.Time) bool {
	return !time.Time(d).IsZero() && now.After(time.Time(d))
}

type schedulerState struct {
	nodeDbByPool              map[string]*nodedb.NodeDb
	constraintsByPool         map[string]constraints.SchedulingConstraints
	jobSchedulingResultsCache *lru.Cache
}

type SubmitScheduleChecker interface {
	Check(ctx *armadacontext.Context, jobs []*jobdb.Job) (map[string]schedulingResult, map[string]time.Duration, error)
}

type SubmitChecker struct {
	schedulingConfig       configuration.SchedulingConfig
	submitCheckConfig      configuration.SubmitCheckConfig
	poolsBySubmissionGroup map[string][]string
	executorRepository     database.ExecutorRepository
	queueCache             queue.QueueCache
	floatingResourceTypes  *floatingresources.FloatingResourceTypes
	resourceListFactory    *internaltypes.ResourceListFactory
	state                  atomic.Pointer[schedulerState]
	clock                  clock.Clock // can  be  overridden for testing
}

func NewSubmitChecker(
	schedulingConfig configuration.SchedulingConfig,
	submitCheckConfig configuration.SubmitCheckConfig,
	executorRepository database.ExecutorRepository,
	queueCache queue.QueueCache,
	floatingResourceTypes *floatingresources.FloatingResourceTypes,
	resourceListFactory *internaltypes.ResourceListFactory,
) *SubmitChecker {
	poolsBySubmissionGroup := map[string][]string{}
	for _, pool := range schedulingConfig.Pools {
		if _, exists := poolsBySubmissionGroup[pool.GetSubmissionGroup()]; !exists {
			poolsBySubmissionGroup[pool.GetSubmissionGroup()] = []string{}
		}
		poolsBySubmissionGroup[pool.GetSubmissionGroup()] = append(poolsBySubmissionGroup[pool.GetSubmissionGroup()], pool.Name)
	}
	return &SubmitChecker{
		schedulingConfig:       schedulingConfig,
		submitCheckConfig:      submitCheckConfig,
		poolsBySubmissionGroup: poolsBySubmissionGroup,
		executorRepository:     executorRepository,
		queueCache:             queueCache,
		floatingResourceTypes:  floatingResourceTypes,
		resourceListFactory:    resourceListFactory,
		clock:                  clock.RealClock{},
	}
}

func (srv *SubmitChecker) Initialise(ctx *armadacontext.Context) error {
	err := srv.updateExecutors(ctx)
	if err != nil {
		ctx.Logger().WithStacktrace(err).Errorf("Error initialising submit checker")
	}

	return err
}

func (srv *SubmitChecker) Run(ctx *armadacontext.Context) error {
	ctx.Infof("Will refresh executor state every %s", srv.schedulingConfig.ExecutorUpdateFrequency)
	if err := srv.updateExecutors(ctx); err != nil {
		ctx.Logger().WithStacktrace(err).Error("Failed updating executors")
	}

	ticker := time.NewTicker(srv.schedulingConfig.ExecutorUpdateFrequency)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := srv.updateExecutors(ctx); err != nil {
				ctx.Logger().WithStacktrace(err).Error("Failed updating executors")
			}
		}
	}
}

func (srv *SubmitChecker) updateExecutors(ctx *armadacontext.Context) error {
	queues, err := srv.queueCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("failed fetching queues from queue cache - %s", err)
	}
	executors, err := srv.executorRepository.GetExecutors(ctx)
	if err != nil {
		return fmt.Errorf("failed fetching executors from db - %s", err)
	}

	ctx.Infof("Retrieved %d executors", len(executors))
	jobSchedulingResultsCache, err := lru.New(10000)
	if err != nil {
		// This should never happen as lru.New only returns an error if it is initialised with a negative size
		panic(err)
	}

	nodeFactory := internaltypes.NewNodeFactory(
		srv.schedulingConfig.IndexedTaints,
		srv.schedulingConfig.IndexedNodeLabels,
		srv.schedulingConfig.PriorityClasses,
		srv.resourceListFactory)

	nodeDbByPool := map[string]*nodedb.NodeDb{}
	constraintsByPool := map[string]constraints.SchedulingConstraints{}

	allNodes := []*internaltypes.Node{}
	for _, ex := range executors {
		nodes := nodeFactory.FromSchedulerObjectsExecutors(
			[]*schedulerobjects.Executor{ex},
			func(s string) { ctx.Error(s) })
		// Treat cordoned nodes as available.
		nodes = nodeFactory.RemoveCordonTaints(nodes)
		allNodes = append(allNodes, nodes...)
	}

	nodesByPool := armadaslices.GroupByFunc(allNodes, func(n *internaltypes.Node) string {
		return n.GetPool()
	})

	for _, pool := range srv.schedulingConfig.Pools {
		poolNodes := nodesByPool[pool.Name]

		for _, awayPool := range pool.AwayPools {
			poolNodes = append(poolNodes, nodesByPool[awayPool.Name]...)
		}

		nodeDbConfig := scheduling.NodeDbIndexConfiguration{
			IndexedResources:   srv.schedulingConfig.IndexedResources,
			IndexedNodeLabels:  srv.schedulingConfig.IndexedNodeLabels,
			IndexedTaints:      srv.schedulingConfig.IndexedTaints,
			WellKnownNodeTypes: srv.schedulingConfig.WellKnownNodeTypes,
			EnableUrgencyBeforeFairsharePreemptionOrdering: srv.schedulingConfig.EnableUrgencyBeforeFairSharePreemptionOrdering,
		}

		nodeDb, err := scheduling.ConstructNodeDb(nodeDbConfig, srv.resourceListFactory, srv.schedulingConfig.PriorityClasses, pool, nil, nil, poolNodes)
		if err != nil {
			return fmt.Errorf("failed constructing nodedb for pool %s - %s", pool.Name, err)
		}

		nodeDbByPool[pool.Name] = nodeDb

		totalResources := nodeDb.TotalKubernetesResources()
		totalResources = totalResources.Add(srv.floatingResourceTypes.GetTotalAvailableForPool(pool.Name))
		constraintsByPool[pool.Name] = constraints.NewSchedulingConstraints(
			pool.Name,
			totalResources,
			srv.schedulingConfig,
			queues,
		)
	}

	srv.state.Store(&schedulerState{
		nodeDbByPool:              nodeDbByPool,
		constraintsByPool:         constraintsByPool,
		jobSchedulingResultsCache: jobSchedulingResultsCache,
	})

	return nil
}

func (srv *SubmitChecker) getPoolsBySubmissionGroup(submissionGroup string) []string {
	return srv.poolsBySubmissionGroup[submissionGroup]
}

func (srv *SubmitChecker) Check(ctx *armadacontext.Context, jobs []*jobdb.Job) (map[string]schedulingResult, map[string]time.Duration, error) {
	start := srv.clock.Now()
	state := srv.state.Load()
	if state == nil {
		return nil, nil, fmt.Errorf("executor state not loaded")
	}

	globalDeadline := newDeadline(srv.submitCheckConfig.MaxDuration, start)

	jobsByQueue := armadaslices.GroupByFunc(jobs, func(job *jobdb.Job) string {
		return job.Queue()
	})

	results := make(map[string]schedulingResult, len(jobs))
	queueDurations := make(map[string]time.Duration, len(jobsByQueue))

	for queue, jobsInQueue := range jobsByQueue {
		if globalDeadline.exceeded(srv.clock.Now()) {
			break
		}

		queueStart := srv.clock.Now()
		queueDeadline := newDeadline(srv.submitCheckConfig.MaxDurationPerQueue, queueStart)

		jobsByGang := map[string][]*jobdb.Job{}
		for _, job := range jobsInQueue {
			if job.IsInGang() {
				gid := job.GetGangInfo().Id()
				jobsByGang[gid] = append(jobsByGang[gid], job)
			}
		}
		processedGangs := map[string]bool{}

		for _, job := range jobsInQueue {
			if queueDeadline.exceeded(srv.clock.Now()) || globalDeadline.exceeded(srv.clock.Now()) {
				break
			}

			if !job.IsInGang() {
				results[job.Id()] = srv.getIndividualSchedulingResult(job, state)
			} else {
				gangId := job.GetGangInfo().Id()
				if processedGangs[gangId] {
					continue
				}
				gangResult := srv.getGangSchedulingResult(jobsByGang[gangId], state)
				for _, gj := range jobsByGang[gangId] {
					results[gj.Id()] = gangResult
				}
				processedGangs[gangId] = true
			}
		}

		queueDurations[queue] = srv.clock.Since(queueStart)
	}
	ctx.Infof("Checked %d/%d jobs in %s", len(results), len(jobs), srv.clock.Since(start))
	return results, queueDurations, nil
}

// CheckJobEligibility applies the production placement and queue-limit checks for
// an already validated individual job. Empty pools with a nil error indicate
// that the job does not fit this configuration. The check uses the latest
// loaded executor snapshot.
// Replay needs a complete eligibility result, so a pool error fails this
// check even when another pool can place the job.
func (srv *SubmitChecker) CheckJobEligibility(ctx *armadacontext.Context, job *jobdb.Job) (pools []string, reason string, err error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	state := srv.state.Load()
	if state == nil {
		return nil, "", fmt.Errorf("executor state not loaded")
	}
	if job.IsInGang() {
		return nil, "", fmt.Errorf("individual eligibility check requires a job outside a gang")
	}
	gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{context.JobSchedulingContextFromJob(job)})
	var details eligibilityDetails
	result := srv.getSchedulingResult(gctx, state, &details)
	if err := errors.Join(details.err, ctx.Err()); err != nil {
		return nil, "", err
	}
	if result.isSchedulable {
		return result.pools, "", nil
	}
	return nil, strings.Join(details.reasons, "; "), nil
}

func (srv *SubmitChecker) getIndividualSchedulingResult(job *jobdb.Job, state *schedulerState) schedulingResult {
	// Mark this job context as "not in a gang" for the individual scheduling check.
	job = job.WithGangInfo(jobdb.BasicJobGangInfo())
	jctx := context.JobSchedulingContextFromJob(job)
	schedulingKey := jctx.Job.SchedulingKey()

	if obj, ok := state.jobSchedulingResultsCache.Get(schedulingKey); ok {
		return obj.(schedulingResult)
	}

	gctx := context.NewGangSchedulingContext([]*context.JobSchedulingContext{jctx})
	result := srv.getSchedulingResult(gctx, state, nil)

	state.jobSchedulingResultsCache.Add(schedulingKey, result)

	return result
}

func (srv *SubmitChecker) getGangSchedulingResult(gangJobs []*jobdb.Job, state *schedulerState) schedulingResult {
	for _, job := range gangJobs {
		if result := srv.getIndividualSchedulingResult(job, state); !result.isSchedulable {
			return result
		}
	}
	jctxs := context.JobSchedulingContextsFromJobs(gangJobs)
	gctx := context.NewGangSchedulingContext(jctxs)
	return srv.getSchedulingResult(gctx, state, nil)
}

// Check if a set of jobs can be scheduled onto some cluster.
// TODO: there are a number of things this won't catch:
//   - Gang jobs that will use more than the allowed capacity limit
func (srv *SubmitChecker) getSchedulingResult(originalGangCtx *context.GangSchedulingContext, state *schedulerState, details *eligibilityDetails) schedulingResult {
	successfulPools := map[string]bool{}
	var sb strings.Builder

	for _, pool := range srv.schedulingConfig.Pools {

		if successfulPools[pool.Name] {
			continue
		}

		sb.WriteString(fmt.Sprintf("pool %s:\n", pool.Name))

		if originalGangCtx.RequestsFloatingResources {
			rr := originalGangCtx.TotalResourceRequests
			if ok, reason := srv.floatingResourceTypes.WithinLimits(pool.Name, rr); !ok {
				details.reject(pool.Name, "exceeds floating resource limits")
				sb.WriteString(fmt.Sprintf("job/gang requests floating resources %s but %s\n", rr.OfType(internaltypes.Floating).String(), reason))
				sb.WriteString("\n---\n")
				continue
			}
		}

		c := state.constraintsByPool[pool.Name]
		if c != nil {
			queueLimit := c.GetQueueResourceLimit(originalGangCtx.Queue, originalGangCtx.PriorityClassName())
			if !queueLimit.IsEmpty() && originalGangCtx.TotalResourceRequests.Exceeds(queueLimit) {
				details.reject(pool.Name, "exceeds queue/priority resource limit %s", queueLimit)
				sb.WriteString(fmt.Sprintf("job/gang requests resources %s which exceeds the total limit of %s for its queue/priority class\n", originalGangCtx.TotalResourceRequests, queueLimit))
				sb.WriteString("\n---\n")
				continue
			}
		}

		gctx := copyGangContext(originalGangCtx)
		nodeDb := state.nodeDbByPool[pool.Name]

		txn := nodeDb.Txn(true)
		ok, _, err := nodeDb.ScheduleManyWithTxn(txn, gctx)
		txn.Abort()

		if err != nil {
			if details != nil {
				details.err = errors.Join(details.err, fmt.Errorf("pool %s: %w", pool.Name, err))
			}
			sb.WriteString(err.Error())
			sb.WriteString("\n")
			continue
		}

		if ok {
			if !gctx.JobSchedulingContexts[0].PodSchedulingContext.ScheduledAway || len(pool.AwayPools) > 0 {
				for _, pool := range srv.getPoolsBySubmissionGroup(pool.GetSubmissionGroup()) {
					successfulPools[pool] = true
				}
			} else {
				details.reject(pool.Name, "disallows away placement")
			}
			continue
		}

		details.reject(pool.Name, "cannot place the job on its nodes")
		numSuccessfullyScheduled := 0
		for _, jctx := range gctx.JobSchedulingContexts {
			if jctx.PodSchedulingContext.IsSuccessful() {
				numSuccessfullyScheduled++
			}
		}

		if len(gctx.JobSchedulingContexts) == 1 {
			pctx := gctx.JobSchedulingContexts[0].PodSchedulingContext
			if pctx == nil {
				continue
			}
			sb.WriteString(pctx.String())
			sb.WriteString("\n")
			sb.WriteString("---")
			sb.WriteString("\n")
		} else {
			sb.WriteString(
				fmt.Sprintf(
					": %d out of %d pods schedulable\n",
					numSuccessfullyScheduled, len(gctx.JobSchedulingContexts),
				),
			)
		}
	}
	if len(successfulPools) > 0 {
		return schedulingResult{isSchedulable: true, pools: maps.Keys(successfulPools)}
	}
	return schedulingResult{isSchedulable: false, reason: sb.String()}
}

func copyGangContext(gctx *context.GangSchedulingContext) *context.GangSchedulingContext {
	jctxs := make([]*context.JobSchedulingContext, len(gctx.JobSchedulingContexts))
	for i, jctx := range gctx.JobSchedulingContexts {
		jctxs[i] = context.JobSchedulingContextFromJob(jctx.Job)
	}
	return context.NewGangSchedulingContext(jctxs)
}
