package scheduler

import (
	"fmt"
	"maps"
	"math"
	"strings"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/errormatch"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/leaderelection"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/kubernetesobjects/affinity"
	"github.com/armadaproject/armada/internal/scheduler/metrics"
	"github.com/armadaproject/armada/internal/scheduler/pricing"
	"github.com/armadaproject/armada/internal/scheduler/publisher"
	"github.com/armadaproject/armada/internal/scheduler/queue"
	"github.com/armadaproject/armada/internal/scheduler/retry"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/scheduling"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/runner"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

// retryPolicyGangSkippedCounter counts jobs skipped by the retry engine
// because they belong to a gang. A job counts when a policy name resolved for
// its queue, from an attached policy or the default, even when the cache does
// not hold that policy.
var retryPolicyGangSkippedCounter = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "armada_scheduler_retry_policy_gang_skipped_total",
		Help: "Retry policy gang skips by policy. A job in a gang is never retried by the engine even when a policy rule matches.",
	},
	[]string{"policy"},
)

// Scheduler is the main Armada scheduler.
// It periodically performs the following cycle:
// 1. Update state from postgres (via the jobRepository).
// 2. Determine if leader and exit if not.
// 3. Generate any necessary eventSequences resulting from the state update.
// 4. Expire any jobs assigned to clusters that have timed out.
// 5. Schedule jobs.
// 6. Publish any Armada eventSequences resulting from the scheduling cycle.
type Scheduler struct {
	// Provides job updates from Postgres.
	jobRepository database.JobRepository
	// Used to determine whether a cluster is active.
	executorRepository database.ExecutorRepository
	// Is used to schedule new jobs
	runner runner.SchedulingRunner
	// Tells us if we are leader. Only the leader may schedule jobs.
	leaderController leaderelection.LeaderController
	// This is used to check if jobs are still schedulable.
	// Useful when we are adding node anti-affinities.
	submitChecker SubmitScheduleChecker
	// This is used to check if gangs jobs are valid before considering their jobs validated
	gangValidator SubmitGangValidator
	// Responsible for publishing messages to Pulsar. Only the leader publishes.
	publisher publisher.Publisher
	// Minimum duration between scheduler cycles.
	cyclePeriod time.Duration
	// Minimum duration between Schedule() calls - calls that actually schedule new jobs.
	schedulePeriod time.Duration
	// Maximum number of times a job can be attempted before being considered failed.
	maxAttemptedRuns uint
	// The label used when setting node anti affinities.
	nodeIdLabel string
	// If an executor fails to report in for this amount of time,
	// all jobs assigned to that executor are cancelled.
	executorTimeout time.Duration
	// Used to penalize short-running jobs by pretending they
	// ran for some minimum length when calculating costs.
	shortJobPenalty *scheduling.ShortJobPenalty
	// Used for timing decisions (e.g., sleep).
	// Injected here so that we can mock it out for testing.
	clock clock.WithTicker
	// Stores active jobs (i.e. queued or running).
	jobDb *jobdb.JobDb
	// Highest offset we've read from Postgres on the jobs table.
	jobsSerial int64
	// Highest offset we've read from Postgres on the job runs table.
	runsSerial int64
	// Function that is called every time a cycle is completed. Useful for testing.
	onCycleCompleted func()
	// Prometheus metrics which report the state of the scheduler
	metrics *metrics.Metrics
	// If true, enable scheduler assertions.
	// In particular, assert that the jobDb is in a valid state at the end of each cycle.
	enableAssertions bool
	// The service which provides up-to-date prices for price bands / jobs
	bidPriceProvider pricing.BidPriceProvider
	// A list of the pools that are market driven
	// Used to know which jobs need update when updating job prices
	marketDrivenPools []string
	// Used to look up queue state (e.g., cordoned status)
	queueCache queue.QueueCache
	// Retry policy configuration. When retryPolicyConfig.Enabled is true, the
	// scheduler consults the engine on every run failure. When false, the
	// engine is never consulted.
	retryPolicyConfig configuration.RetryPolicyConfig
	// Compiled retry-policy lookup, populated by the cache loop.
	retryPolicyCache retry.PolicyCache
	retryEngine      *retry.Engine
	// The executors that had a database row in the last expiry check. It is nil before the first check of a leader term.
	// When an executor leaves this set, the expiry check scans all leased jobs.
	knownExecutors map[string]time.Time
	// If true, a preemption or a cancellation of a job with an active run requests the stop of the run.
	// The job then ends after the pod of the run stops.
	awaitPodTermination bool
}

func NewScheduler(
	jobDb *jobdb.JobDb,
	jobRepository database.JobRepository,
	executorRepository database.ExecutorRepository,
	runner runner.SchedulingRunner,
	leaderController leaderelection.LeaderController,
	publisher publisher.Publisher,
	submitChecker SubmitScheduleChecker,
	gangValidator SubmitGangValidator,
	cyclePeriod time.Duration,
	schedulePeriod time.Duration,
	executorTimeout time.Duration,
	shortJobPenalty *scheduling.ShortJobPenalty,
	maxAttemptedRuns uint,
	nodeIdLabel string,
	metrics *metrics.Metrics,
	bidPriceProvider pricing.BidPriceProvider,
	marketDrivenPools []string,
	queueCache queue.QueueCache,
	retryPolicyConfig configuration.RetryPolicyConfig,
	retryPolicyCache retry.PolicyCache,
	awaitPodTermination bool,
) (*Scheduler, error) {
	if retryPolicyCache == nil {
		// Always non-nil so callers in the failure path do not need a nil
		// check. NoopPolicyCache reports every name as missing, which makes
		// the engine call fall through to the legacy path.
		retryPolicyCache = retry.NoopPolicyCache{}
	}
	return &Scheduler{
		jobRepository:       jobRepository,
		executorRepository:  executorRepository,
		runner:              runner,
		leaderController:    leaderController,
		publisher:           publisher,
		submitChecker:       submitChecker,
		gangValidator:       gangValidator,
		jobDb:               jobDb,
		clock:               clock.RealClock{},
		cyclePeriod:         cyclePeriod,
		schedulePeriod:      schedulePeriod,
		executorTimeout:     executorTimeout,
		bidPriceProvider:    bidPriceProvider,
		shortJobPenalty:     shortJobPenalty,
		maxAttemptedRuns:    maxAttemptedRuns,
		nodeIdLabel:         nodeIdLabel,
		jobsSerial:          -1,
		runsSerial:          -1,
		metrics:             metrics,
		marketDrivenPools:   marketDrivenPools,
		queueCache:          queueCache,
		retryPolicyConfig:   retryPolicyConfig,
		retryPolicyCache:    retryPolicyCache,
		retryEngine:         retry.NewEngine(retryPolicyConfig.GlobalMaxRetries),
		awaitPodTermination: awaitPodTermination,
	}, nil
}

func (s *Scheduler) EnableAssertions() {
	s.enableAssertions = true
}

// Run enters the scheduling loop, which will continue until ctx is cancelled.
func (s *Scheduler) Run(ctx *armadacontext.Context) error {
	ctx.Infof("starting scheduler with cycle time %s", s.cyclePeriod)
	defer ctx.Info("scheduler stopped")

	// JobDb initialisation.
	start := s.clock.Now()
	s.shortJobPenalty.SetNow(start)
	if err := s.initialise(ctx); err != nil {
		return err
	}
	ctx.Infof("JobDb initialised in %s", s.clock.Since(start))

	ticker := s.clock.NewTicker(s.cyclePeriod)
	prevLeaderToken := leaderelection.InvalidLeaderToken()

	lastScheduleStart := time.Time{}
	cycleNumber := 0
	for {
		select {
		case <-ctx.Done():
			ctx.Infof("context cancelled; returning.")
			return ctx.Err()
		case <-ticker.C():
			func() {
				start := s.clock.Now()
				s.shortJobPenalty.SetNow(start)
				cycleNumber++
				ctx := armadacontext.WithLogField(ctx, "cycleNumber", cycleNumber)

				ctx.Logger().Infof("starting scheduler cycle")
				defer func(ctx *armadacontext.Context) {
					ctx.Logger().Infof("finished scheduler cycle")
				}(ctx)

				leaderToken := s.leaderController.GetToken()
				fullUpdate := false
				ctx.Infof("received leaderToken; leader status is %t", leaderToken.Leader())

				// If we are becoming leader then we must ensure we have caught up to all Pulsar messages
				if leaderToken.Leader() && leaderToken != prevLeaderToken {
					ctx.Infof("becoming leader")
					syncContext, cancel := armadacontext.WithTimeout(ctx, 5*time.Minute)
					err := s.ensureDbUpToDate(syncContext, 1*time.Second)
					if err != nil {
						ctx.Logger().WithStacktrace(err).Error("could not become leader")
						leaderToken = leaderelection.InvalidLeaderToken()
					} else {
						fullUpdate = true
					}
					s.runner.Reset()
					cancel()
				}

				// Run a scheduler cycle.
				//
				// We trigger a new cycle when the elapsed time since last cycle start is > schedulePeriod
				// The reason we measure since start time, is so when the scheduling cycles are long,
				//  we retrigger a new cycle immediately without gap
				shouldTriggerScheduling := s.clock.Now().Sub(lastScheduleStart) >= s.schedulePeriod
				if !shouldTriggerScheduling {
					ctx.Info("Won't start scheduling this cycle; still within schedulePeriod")
				}
				shouldGetSchedulerResult := s.runner.IsAsync() || shouldTriggerScheduling
				schedulingAttempted, err := s.cycle(ctx, fullUpdate, leaderToken, shouldGetSchedulerResult, cycleNumber)

				cycleTime := s.clock.Since(start)
				loopType := metrics.Reconciliation

				if schedulingAttempted {
					loopType = metrics.Scheduling
					// Only the leader does real scheduling rounds.
					s.metrics.ReportScheduleCycleTime(cycleTime)
					s.metrics.ReportScheduleCycleOutcome(err == nil)
					ctx.Infof("scheduling cycle completed in %s", cycleTime)
				} else {
					s.metrics.ReportReconcileCycleTime(cycleTime)
					ctx.Infof("reconciliation cycle completed in %s", cycleTime)
				}
				s.metrics.ReportMainLoopCycleCompleted(cycleTime, err == nil, loopType)

				if err != nil {
					// If there is an error, we can't guarantee that the scheduler-internal state is consistent
					// with what was published (scheduling decisions may have been partially published) and we
					// must invalidate the held leader token to trigger flushing Pulsar at the next cycle.
					//
					// TODO: Once the Pulsar client supports transactions, we can guarantee consistency even in case of errors.
					ctx.Logger().WithStacktrace(err).Error("cycle failure")
					leaderToken = leaderelection.InvalidLeaderToken()
				}

				if !s.runner.IsAsync() {
					if shouldTriggerScheduling {
						lastScheduleStart = start
					}
				} else {
					if shouldTriggerScheduling && s.leaderController.ValidateToken(leaderToken) {
						triggered := s.runner.Trigger()
						if triggered {
							lastScheduleStart = start
						}
					}
				}

				prevLeaderToken = leaderToken
				if s.onCycleCompleted != nil {
					s.onCycleCompleted()
				}
			}()
		}
	}
}

// cycle runs one iteration of the scheduling loop.
//
// Each iteration of the scheduler is functionally equivalent to the following:
//  1. Load the entire scheduler state, consisting of jobs, runs, and errors, from the persistent schedulerDb.
//  2. Generate job state transitions, which we can be seen as performing a mapping
//     (job_0, runs_0) -> (job_0', runs_0')
//     ...
//     (job_n, runs_n) -> (job_n', runs_n'),
//     where runs_i is the set of jobs associated with job_i, and there are n+1 jobs.
//     These mappings come in two categories:
//     - Triggered by an external event, e.g., jobs with a successful run should be marked as successful.
//     - Triggered by a scheduling decision, e.g., a scheduled job should have an additional run associated with it.
//  3. Generate eventSequences encoding these state transition and publish these to Pulsar.
//  4. Wait for these Pulsar eventSequences to be persisted to the schedulerDb.
//
// For performance reasons, the actual cycle differs from the above in three ways:
//   - In each cycle, we only load jobs, runs, and errors that have changed since the last cycle.
//     For unchanged jobs, runs, and errors, we rely on an in-memory cache maintained between cycles, i.e., the jobDb.
//   - Similarly, we only perform job state transitions for jobs with changed jobs and runs.
//     This is unless updateAll is true, in which case we perform state transitions for all jobs.
//     This is necessary for the first cycle after a leader failover.
//   - Instead of waiting for eventSequences to be persisted at the end of each cycle, the jobDb is updated directly.
//     This means we can start the next cycle immediately after one cycle finishes.
//     As state transitions are persisted and read back from the schedulerDb over later cycles,
//     there is no change to the jobDb, since the correct changes have already been made.
func (s *Scheduler) cycle(ctx *armadacontext.Context, updateAll bool, leaderToken leaderelection.LeaderToken, shouldGetSchedulingResult bool, cycleNumber int) (bool, error) {
	ctx.Logger().Infof("starting cycle")
	defer func(ctx *armadacontext.Context) {
		ctx.Logger().Infof("finished cycle")
	}(ctx)
	// Update job state.
	ctx.Info("Syncing internal state with database")
	updatedJobs, jsts, newJobsSerial, newRunsSerial, err := s.syncState(ctx, false)
	if err != nil {
		return false, err
	}
	ctx.Info("Finished syncing state")

	// Only the leader may make decisions; exit if not leader.
	// Only export metrics if leader.
	if !s.leaderController.ValidateToken(leaderToken) {
		ctx.Info("Not the leader so will not attempt to schedule")
		s.metrics.DisableLeaderMetrics()
		// Non-leaders generate no events to publish, so the at-least-once-publish concern
		// that gates the cursor advance on the leader path does not apply here. Advance the
		// cursors so that the next cycle does not re-fetch the same window of DB rows.
		s.jobsSerial = newJobsSerial
		s.runsSerial = newRunsSerial
		return false, nil
	} else {
		s.metrics.EnableLeaderMetrics()
	}

	// If we've been asked to generate messages for all jobs, do so.
	// Otherwise, generate messages only for jobs updated this cycle.
	txn := s.jobDb.WriteTxn()
	defer txn.Abort()
	if updateAll {
		updatedJobs = txn.GetAll()
		// A new leader term does not know which executors left or joined, so the executor list starts again. The stop
		// check of a stopping job reads this list, and the first expiry check of the term fills it.
		s.knownExecutors = nil
	}

	// Load error messages for any failed runs.
	// TODO(albin): An unbounded number of job runs may fail between subsequent cycles.
	//              E.g., if 1M runs fail and each one generates a 12KiB error message, we'd need to load 12GiB of errors.
	//              (Each pod can produce at most 12KiB of errors; see
	//              https://kubernetes.io/docs/tasks/debug/debug-application/determine-reason-pod-failure/#customizing-the-termination-message)
	//              If so, the scheduler may not be able to progress until a human manually deleted those errors.
	failedRunIds := make([]string, 0, len(updatedJobs))
	for _, job := range updatedJobs {
		run := job.LatestRun()
		if run != nil && run.Failed() {
			failedRunIds = append(failedRunIds, run.Id())
		}
	}
	ctx.Info("Fetching job run errors")
	jobRepoRunErrorsByRunId, err := s.jobRepository.FetchJobRunErrors(ctx, failedRunIds)
	if err != nil {
		return false, err
	}
	ctx.Infof("Fetched %d job run errors", len(jobRepoRunErrorsByRunId))

	// Update metrics.
	if s.metrics.LeaderMetricsEnabled() {
		s.metrics.ReportStateTransitions(jsts, jobRepoRunErrorsByRunId)
	}

	// Generate any eventSequences that came out of synchronising the db state.
	ctx.Info("Generating update messages based on reconciliation changes")
	events, err := s.generateUpdateMessages(ctx, txn, updatedJobs, jobRepoRunErrorsByRunId)
	if err != nil {
		return false, err
	}
	ctx.Infof("Finished generating updates messages, generating %d events", len(events))

	// Validate that any new jobs can be scheduled
	validationEvents, err := s.submitCheck(ctx, txn)
	if err != nil {
		return false, err
	}
	events = append(events, validationEvents...)

	// Expire any jobs running on clusters that haven't heartbeated within the configured deadline.
	ctx.Info("Looking for jobs to expire")
	expirationEvents, err := s.expireJobsIfNecessary(ctx, txn)
	if err != nil {
		return false, err
	}
	ctx.Infof("Finished looking for jobs to expire, generating %d events", len(expirationEvents))
	events = append(events, expirationEvents...)

	start := s.clock.Now()
	err = s.updateJobPrices(ctx, txn)
	if err != nil {
		return false, err
	}
	ctx.Logger().Infof("updating job prices in %s", s.clock.Now().Sub(start))

	var schedulerResult *scheduling.SchedulerResult
	if shouldGetSchedulingResult {
		var result *scheduling.SchedulerResult
		result, err = s.runner.GetSchedulerResult(ctx, txn)
		if err != nil {
			return true, err
		}
		if result != nil {
			var resultEvents []*armadaevents.EventSequence
			resultEvents, err = s.eventsFromSchedulerResult(result)
			if err != nil {
				return true, err
			}
			events = append(events, resultEvents...)
			schedulerResult = result
		}
	}

	// Publish to Pulsar.
	isLeader := func() bool {
		return s.leaderController.ValidateToken(leaderToken)
	}
	start = s.clock.Now()
	ctx.Infof("Starting to publish %d eventSequences to pulsar", len(events))
	if err = s.publisher.PublishMessages(ctx, events, isLeader); err != nil {
		return schedulerResult != nil, err
	}
	ctx.Infof("Published %d eventSequences to pulsar in %s", len(events), s.clock.Since(start))

	// Now that the events have been published, advance the in-memory cursors so that the next
	// cycle will not re-fetch the same updates. If publishing had failed, the cursors would not
	// have been advanced and the next cycle would re-fetch the same updates and regenerate the
	// corresponding events.
	s.jobsSerial = newJobsSerial
	s.runsSerial = newRunsSerial

	// Optionally assert that the jobDb is in a valid state and then commit.
	if s.enableAssertions {
		ctx.Infof("Performing assertions on current state")
		if err := txn.Assert(false); err != nil {
			return schedulerResult != nil, err
		}
	}
	ctx.Info("Committing cycle transaction")
	txn.Commit()
	ctx.Info("Completed committing cycle transaction")

	if s.metrics.LeaderMetricsEnabled() && schedulerResult != nil {
		s.metrics.ReportSchedulerResult(ctx, *schedulerResult)

		for _, jctx := range schedulerResult.GetAllScheduledJobs() {
			s.metrics.ReportJobLeasedStateTransition(jctx.Job)
		}
		s.reportPreemptedStateTransitions(schedulerResult)
	}

	return schedulerResult != nil, nil
}

// reportPreemptedStateTransitions reports the state transition of each job that a decision preempted and ended. A
// job with a stop request reports its transition when it ends after its pod stops.
func (s *Scheduler) reportPreemptedStateTransitions(result *scheduling.SchedulerResult) {
	for _, jctx := range result.GetAllPreemptedJobs() {
		if jctx.Job.LatestRun().StopRequest() == nil {
			s.metrics.ReportJobPreemptedStateTransition(jctx.Job, jctx.PreemptionType)
		}
	}
	for _, reconciled := range result.GetCombinedReconciliationResult().PreemptedJobs {
		if reconciled.Job.LatestRun().StopRequest() == nil {
			s.metrics.ReportJobPreemptedStateTransition(reconciled.Job, schedulercontext.PreemptedViaNodeReconciler)
		}
	}
}

// syncState updates jobs in jobDb to match state in postgres and returns all updated jobs along with
// the new jobsSerial and runsSerial cursor values that should be applied once the resulting events
// have been published successfully.
func (s *Scheduler) syncState(ctx *armadacontext.Context, initial bool) ([]*jobdb.Job, []jobdb.JobStateTransitions, int64, int64, error) {
	txn := s.jobDb.WriteTxn()
	defer txn.Abort()

	var updatedJobs []database.Job
	var updatedRuns []database.Run
	var err error

	newJobsSerial := s.jobsSerial
	newRunsSerial := s.runsSerial

	if initial {
		// Load initial jobs from the jobRepo.
		initialJobs, initialRuns, maxJobSerial, maxRunSerial, fetchErr := s.jobRepository.FetchInitialJobs(ctx)
		if fetchErr != nil {
			return nil, nil, 0, 0, fmt.Errorf("fetching initial jobs: %w", fetchErr)
		}

		if len(initialJobs) > 0 {
			updatedJobs = initialJobs
		} else if maxJobSerial != nil {
			newJobsSerial = *maxJobSerial // Allow the next sync to start from the highest serial possible.
		}

		if len(initialRuns) > 0 {
			updatedRuns = initialRuns
		} else if maxRunSerial != nil {
			newRunsSerial = *maxRunSerial // Allow the next sync to start from the highest serial possible.
		}

	} else {
		// Load new and updated jobs from the jobRepo.
		updatedJobs, updatedRuns, err = s.jobRepository.FetchJobUpdates(ctx, s.jobsSerial, s.runsSerial)
		if err != nil {
			return nil, nil, 0, 0, fmt.Errorf("fetching job updates: %w", err)
		}
	}

	// Update serial to include these updates.
	if len(updatedJobs) > 0 {
		newJobsSerial = updatedJobs[len(updatedJobs)-1].Serial
	}
	if len(updatedRuns) > 0 {
		newRunsSerial = updatedRuns[len(updatedRuns)-1].Serial
	}

	// Reconcile any differences between the updated jobs and runs.
	jsts, err := s.jobDb.ReconcileDifferences(txn, updatedJobs, updatedRuns)
	if err != nil {
		return nil, nil, 0, 0, err
	}

	// Upsert updated jobs (including associated runs).
	jobDbJobs := make([]*jobdb.Job, 0, len(jsts))
	for _, jst := range jsts {
		jobDbJobs = append(jobDbJobs, jst.Job)
	}
	if err := txn.Upsert(jobDbJobs); err != nil {
		return nil, nil, 0, 0, err
	}

	// Delete jobs in a terminal state.
	idsOfJobsToDelete := make([]string, 0)
	for _, j := range jobDbJobs {
		if j.InTerminalState() {
			idsOfJobsToDelete = append(idsOfJobsToDelete, j.Id())
		}
	}
	ctx.Logger().Infof("Deleting %d terminal jobs out of %d updated jobs", len(idsOfJobsToDelete), len(jobDbJobs))
	if err := txn.BatchDelete(idsOfJobsToDelete); err != nil {
		return nil, nil, 0, 0, err
	}

	txn.Commit()

	// The cursor advance is deliberately not applied to s.jobsSerial / s.runsSerial here.
	// The caller must only apply the returned values once the events generated for these
	// updates have been published to Pulsar successfully; otherwise a transient publish
	// failure would advance the cursor past events that were never delivered, leaving
	// affected jobs as zombies until the next scheduler restart.
	return jobDbJobs, jsts, newJobsSerial, newRunsSerial, nil
}

func (s *Scheduler) updateJobPrices(ctx *armadacontext.Context, txn *jobdb.Txn) error {
	if len(s.marketDrivenPools) == 0 {
		return nil
	}

	updatedBids, err := s.bidPriceProvider.GetBidPrices(ctx)
	if err != nil {
		return err
	}

	// The provider caches the snapshot between refreshes, so most cycles see the same one.
	// A matching, non-empty Id guarantees identical content, so we can skip all the work.
	previousSnapshot := txn.GetBidPriceSnapshot()
	if previousSnapshot != nil && previousSnapshot.Id != uuid.Nil && previousSnapshot.Id == updatedBids.Id {
		ctx.Logger().Infof("bid price snapshot %s unchanged, skipping job price update", updatedBids.Id)
		return nil
	}

	// Only jobs whose (queue, band) price actually changed need re-pricing.
	changedKeys := updatedBids.ChangedPriceKeys(previousSnapshot)
	if len(changedKeys) == 0 {
		ctx.Logger().Infof("no bid price changes, skipping job price update")
	} else {
		hasMarketDrivenPool := func(j *jobdb.Job) bool {
			for _, pool := range j.Pools() {
				if slices.Contains(s.marketDrivenPools, pool) {
					return true
				}
			}
			return false
		}

		jobs := txn.GetAll()
		updatedJobs := make([]*jobdb.Job, 0)
		for _, job := range jobs {
			if !hasMarketDrivenPool(job) {
				continue
			}
			if !changedKeys[pricing.PriceKey{Queue: job.Queue(), Band: job.GetPriceBand()}] {
				continue
			}
			updatedPrice, present := updatedBids.GetPrice(job.Queue(), job.GetPriceBand())
			if !present {
				// The key changed but has no price in the new snapshot - for now leave the stale price in place
				// TODO Decide if we want to clear the price for these jobs
				continue
			}
			updatedJobs = append(updatedJobs, job.WithBidPrices(updatedPrice))
		}

		ctx.Logger().Infof("updating the prices of %d jobs", len(updatedJobs))
		err = txn.Upsert(updatedJobs)
		if err != nil {
			return err
		}
	}

	ctx.Logger().Infof("updating bid price snapshot (id=%s)", updatedBids.Id)
	err = txn.SetBidPriceSnapshot(&updatedBids)
	if err != nil {
		return err
	}
	return nil
}

// newSchedulingInfoForRetry returns a copy of the job's scheduling info with
// the version bumped, ready for a retry mutation to modify in place.
func newSchedulingInfoForRetry(job *jobdb.Job) (*internaltypes.JobSchedulingInfo, error) {
	newSchedulingInfo := job.JobSchedulingInfo().DeepCopy()
	newSchedulingInfo.Version = job.JobSchedulingInfo().Version + 1
	if newSchedulingInfo.PodRequirements == nil {
		return nil, errors.Errorf("no pod scheduling requirement found for job %s", job.Id())
	}
	return newSchedulingInfo, nil
}

func (s *Scheduler) createSchedulingInfoWithNodeAntiAffinityForAttemptedRuns(job *jobdb.Job) (*internaltypes.JobSchedulingInfo, error) {
	newSchedulingInfo, err := newSchedulingInfoForRetry(job)
	if err != nil {
		return nil, err
	}
	podRequirements := newSchedulingInfo.PodRequirements
	newAffinity := podRequirements.Affinity
	if newAffinity == nil {
		newAffinity = &v1.Affinity{}
	}

	for _, run := range job.AllRuns() {
		if run.RunAttempted() {
			err := affinity.AddNodeAntiAffinity(newAffinity, s.nodeIdLabel, run.NodeName())
			if err != nil {
				return nil, err
			}
		}
	}
	podRequirements.Affinity = newAffinity
	return newSchedulingInfo, nil
}

func (s *Scheduler) addNodeAntiAffinitiesForAttemptedRunsIfSchedulable(ctx *armadacontext.Context, job *jobdb.Job) (*jobdb.Job, bool, error) {
	schedulingInfoWithNodeAntiAffinity, err := s.createSchedulingInfoWithNodeAntiAffinityForAttemptedRuns(job)
	if err != nil {
		return nil, false, err
	}

	job, err = job.WithJobSchedulingInfo(schedulingInfoWithNodeAntiAffinity)
	if err != nil {
		// should never happen - requirements haven't changed
		panic(err)
	}
	results, _, err := s.submitChecker.Check(ctx, []*jobdb.Job{job})
	if err != nil {
		return nil, false, err
	}
	result, ok := results[job.Id()]
	isSchedulable := false
	if ok {
		isSchedulable = result.isSchedulable
	}
	return job, isSchedulable, nil
}

// createSchedulingInfoWithMemoryBump grows the job's aggregate memory and its
// cumulative mutation record together. It returns nil info when the bump kind
// differs from the record's kind: the record is the total transformation of
// the original spec, and only one kind is supported at a time, so the bump is
// skipped for this retry.
func createSchedulingInfoWithMemoryBump(job *jobdb.Job, bump retry.ResourceBump) (*internaltypes.JobSchedulingInfo, error) {
	newSchedulingInfo, err := newSchedulingInfoForRetry(job)
	if err != nil {
		return nil, err
	}
	podRequirements := newSchedulingInfo.PodRequirements

	record := newSchedulingInfo.ResourceMutations
	if record == nil {
		record = &internaltypes.RetryResourceMutations{}
	}
	if bump.Factor > 0 {
		if record.MemoryStatic != "" {
			return nil, nil
		}
		if record.MemoryFactor == 0 {
			record.MemoryFactor = 1
		}
		record.MemoryFactor *= bump.Factor
	} else {
		if record.MemoryFactor != 0 {
			return nil, nil
		}
		total := *bump.Static
		if record.MemoryStatic != "" {
			accumulated, err := resource.ParseQuantity(record.MemoryStatic)
			if err != nil {
				return nil, errors.Errorf("job %s has an unparseable accumulated memory bump %q: %s", job.Id(), record.MemoryStatic, err)
			}
			total.Add(accumulated)
		}
		record.MemoryStatic = total.String()
	}
	newSchedulingInfo.ResourceMutations = record

	for _, resources := range []v1.ResourceList{
		podRequirements.ResourceRequirements.Requests,
		podRequirements.ResourceRequirements.Limits,
	} {
		if current, ok := resources[v1.ResourceMemory]; ok {
			if bump.Factor > 0 {
				// Round up. The executor applies the cumulative factor to the
				// original spec and rounds down, so rounding up here keeps the
				// reservation at or above the pod's request.
				resources[v1.ResourceMemory] = *resource.NewQuantity(int64(math.Ceil(float64(current.Value())*bump.Factor)), current.Format)
			} else {
				grown := current.DeepCopy()
				grown.Add(*bump.Static)
				resources[v1.ResourceMemory] = grown
			}
		}
	}
	return newSchedulingInfo, nil
}

// applyMemoryBumpIfSchedulable applies the bump and checks that the grown job
// still fits a node. A kind-mismatch skip returns the job unchanged and
// schedulable, so the retry proceeds without the bump. It mirrors addNodeAntiAffinitiesForAttemptedRunsIfSchedulable:
// the returned job replaces the original when schedulable, otherwise the caller
// fails the job. When the bump is skipped for this retry the job is returned
// unchanged and reported schedulable.
func (s *Scheduler) applyMemoryBumpIfSchedulable(ctx *armadacontext.Context, job *jobdb.Job, bump retry.ResourceBump) (*jobdb.Job, bool, error) {
	newSchedulingInfo, err := createSchedulingInfoWithMemoryBump(job, bump)
	if err != nil {
		return nil, false, err
	}
	if newSchedulingInfo == nil {
		ctx.Warnf("skipping memory bump for job %s: the bump kind differs from the job's accumulated record", job.Id())
		return job, true, nil
	}
	bumpedJob, err := job.WithJobSchedulingInfo(newSchedulingInfo)
	if err != nil {
		return nil, false, err
	}
	results, _, err := s.submitChecker.Check(ctx, []*jobdb.Job{bumpedJob})
	if err != nil {
		return nil, false, err
	}
	result, ok := results[bumpedJob.Id()]
	isSchedulable := ok && result.isSchedulable
	return bumpedJob, isSchedulable, nil
}

func (s *Scheduler) eventsFromSchedulerResult(result *scheduling.SchedulerResult) ([]*armadaevents.EventSequence, error) {
	return EventsFromSchedulerResult(result, s.clock.Now())
}

// EventsFromSchedulerResult generates necessary EventSequences from the provided SchedulerResult.
// A preempted job with a stop request gets a JobRunStopRequested and does not end.
func EventsFromSchedulerResult(result *scheduling.SchedulerResult, time time.Time) ([]*armadaevents.EventSequence, error) {
	scheduledJobs := result.GetAllScheduledJobs()
	preemptedJobs := result.GetAllPreemptedJobs()
	eventSequences := make([]*armadaevents.EventSequence, 0, len(scheduledJobs)+len(preemptedJobs))
	eventSequences, err := AppendEventSequencesFromPreemptedJobs(eventSequences, preemptedJobs, time)
	if err != nil {
		return nil, err
	}
	eventSequences, err = AppendEventSequencesFromScheduledJobs(eventSequences, scheduledJobs)
	if err != nil {
		return nil, err
	}

	eventSequences, err = AppendEventSequencesFromReconciliationFailureJobs(eventSequences, result.GetCombinedReconciliationResult(), time)
	if err != nil {
		return nil, err
	}

	return eventSequences, nil
}

// AppendEventSequencesFromPreemptedJobs appends the events of the preempted jobs. For a job with a stop request on
// its latest run, it appends the JobRunStopRequested instead.
func AppendEventSequencesFromPreemptedJobs(eventSequences []*armadaevents.EventSequence, jctxs []*schedulercontext.JobSchedulingContext, time time.Time) ([]*armadaevents.EventSequence, error) {
	for _, jctx := range jctxs {
		run := jctx.Job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to generate preempted eventSequences for job %s with no associated runs", jctx.JobId)
		}
		if run.StopRequest() != nil {
			eventSequences = append(eventSequences, eventSequenceFromStopRequest(jctx.Job, time))
			continue
		}
		requestor := ptr.Deref(run.PreemptUser(), "")
		eventSequences = append(eventSequences, &armadaevents.EventSequence{
			Queue:      jctx.Job.Queue(),
			JobSetName: jctx.Job.Jobset(),
			UserId:     requestor,
			Events: createEventsForPreemptedJob(
				jctx.JobId,
				run.Id(),
				preemptingJobId(jctx.GetPreemptingJob()),
				jctx.PreemptionDescription,
				requestor,
				jctx.PreemptionType,
				time,
				time,
			),
		})
	}
	return eventSequences, nil
}

func createEventsForFailedJob(jobId string, runId string, error *armadaevents.Error, time time.Time) []*armadaevents.EventSequence_Event {
	return []*armadaevents.EventSequence_Event{
		{
			Created: protoutil.ToTimestamp(time),
			Event: &armadaevents.EventSequence_Event_JobRunErrors{
				JobRunErrors: &armadaevents.JobRunErrors{
					RunId:  runId,
					JobId:  jobId,
					Errors: []*armadaevents.Error{error},
				},
			},
		},
		{
			Created: protoutil.ToTimestamp(time),
			Event: &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId:  jobId,
					Errors: []*armadaevents.Error{error},
				},
			},
		},
	}
}

func preemptingJobId(preemptingJob *jobdb.Job) string {
	if preemptingJob == nil {
		return ""
	}
	return preemptingJob.Id()
}

// createEventsForLeaseExpiredRetry emits the same event shape the failed-run
// retry path uses: a non-terminal JobErrors so the api stream surfaces the
// lease expiry with retryable=true, followed by JobRequeued so the job is
// re-leased instead of terminally failed.
func createEventsForLeaseExpiredRetry(job *jobdb.Job, leaseExpiredError *armadaevents.Error, policyName string, time time.Time) []*armadaevents.EventSequence_Event {
	return []*armadaevents.EventSequence_Event{
		{
			// Terminate the expired run in the DB so a returning executor is
			// told to cancel it instead of treating it as still active.
			Created: protoutil.ToTimestamp(time),
			Event: &armadaevents.EventSequence_Event_JobRunErrors{
				JobRunErrors: &armadaevents.JobRunErrors{
					RunId:  job.LatestRun().Id(),
					JobId:  job.Id(),
					Errors: []*armadaevents.Error{leaseExpiredError},
				},
			},
		},
		{
			Created: protoutil.ToTimestamp(time),
			Event: &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId: job.Id(),
					Errors: []*armadaevents.Error{
						{
							Terminal:           false,
							Reason:             leaseExpiredError.Reason,
							FailureCategory:    leaseExpiredError.FailureCategory,
							FailureSubcategory: leaseExpiredError.FailureSubcategory,
							RetryPolicyName:    policyName,
						},
					},
				},
			},
		},
		jobRequeuedEvent(job, protoutil.ToTimestamp(time)),
	}
}

// jobRequeuedEvent returns the event that queues the job again with its scheduling info and queued version.
func jobRequeuedEvent(job *jobdb.Job, created *types.Timestamp) *armadaevents.EventSequence_Event {
	return &armadaevents.EventSequence_Event{
		Created: created,
		Event: &armadaevents.EventSequence_Event_JobRequeued{
			JobRequeued: &armadaevents.JobRequeued{
				JobId:                job.Id(),
				SchedulingInfo:       internaltypes.ToSchedulerObjectsJobSchedulingInfo(job.JobSchedulingInfo()),
				UpdateSequenceNumber: job.QueuedVersion(),
			},
		},
	}
}

// reprioritisedJobEvent returns the event that gives the job its priority.
func reprioritisedJobEvent(job *jobdb.Job, created *types.Timestamp) *armadaevents.EventSequence_Event {
	return &armadaevents.EventSequence_Event{
		Created: created,
		Event: &armadaevents.EventSequence_Event_ReprioritisedJob{
			ReprioritisedJob: &armadaevents.ReprioritisedJob{
				JobId:     job.Id(),
				Priority:  job.Priority(),
				Requestor: ptr.Deref(job.ReprioritiseUser(), ""),
			},
		},
	}
}

// createEventsForPreemptedJob returns the events that end a preempted job. The two run-level events
// carry runEnd and JobErrors carries jobEnd.
func createEventsForPreemptedJob(jobId string, runId string, preemptingJobId string, reason string, requestor string, preemptionType schedulercontext.PreemptionType, runEnd time.Time, jobEnd time.Time) []*armadaevents.EventSequence_Event {
	if preemptionType == "" {
		preemptionType = schedulercontext.Unknown
	}
	return []*armadaevents.EventSequence_Event{
		{
			Created: protoutil.ToTimestamp(runEnd),
			Event: &armadaevents.EventSequence_Event_JobRunPreempted{
				JobRunPreempted: &armadaevents.JobRunPreempted{
					PreemptedRunId:  runId,
					PreemptedJobId:  jobId,
					Reason:          reason,
					PreemptingJobId: preemptingJobId,
					Requestor:       requestor,
				},
			},
		},
		{
			Created: protoutil.ToTimestamp(runEnd),
			Event: &armadaevents.EventSequence_Event_JobRunErrors{
				JobRunErrors: &armadaevents.JobRunErrors{
					RunId: runId,
					JobId: jobId,
					Errors: []*armadaevents.Error{
						{
							Terminal:           true,
							FailureCategory:    errormatch.CategoryPreemption,
							FailureSubcategory: string(preemptionType),
							Reason: &armadaevents.Error_JobRunPreemptedError{
								JobRunPreemptedError: &armadaevents.JobRunPreemptedError{
									Reason: reason,
								},
							},
						},
					},
				},
			},
		},
		{
			Created: protoutil.ToTimestamp(jobEnd),
			Event: &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId: jobId,
					Errors: []*armadaevents.Error{
						{
							Terminal:           true,
							FailureCategory:    errormatch.CategoryPreemption,
							FailureSubcategory: string(preemptionType),
							Reason: &armadaevents.Error_JobRunPreemptedError{
								JobRunPreemptedError: &armadaevents.JobRunPreemptedError{
									Reason: reason,
								},
							},
						},
					},
				},
			},
		},
	}
}

// AppendEventSequencesFromReconciliationFailureJobs appends the events of the jobs that failed reconciliation.
// For a preempted job with a stop request, it appends the JobRunStopRequested instead.
func AppendEventSequencesFromReconciliationFailureJobs(eventSequences []*armadaevents.EventSequence, reconciliationResult *scheduling.ReconciliationResult, time time.Time) ([]*armadaevents.EventSequence, error) {
	if reconciliationResult == nil {
		return eventSequences, nil
	}
	for _, jobInfo := range reconciliationResult.FailedJobs {
		run := jobInfo.Job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to generate reconciliation failed eventSequences for job %s with no associated runs", jobInfo.Job.Id())
		}
		reconciliationError := &armadaevents.Error{
			Terminal: true,
			Reason: &armadaevents.Error_ReconciliationError{
				ReconciliationError: &armadaevents.ReconciliationError{
					Message: jobInfo.Reason,
				},
			},
		}
		es := &armadaevents.EventSequence{
			Queue:      jobInfo.Job.Queue(),
			JobSetName: jobInfo.Job.Jobset(),
			Events:     createEventsForFailedJob(jobInfo.Job.Id(), run.Id(), reconciliationError, time),
		}
		eventSequences = append(eventSequences, es)
	}

	for _, jobInfo := range reconciliationResult.PreemptedJobs {
		run := jobInfo.Job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to generate reconciliation preemption eventSequences for job %s with no associated runs", jobInfo.Job.Id())
		}
		if run.StopRequest() != nil {
			eventSequences = append(eventSequences, eventSequenceFromStopRequest(jobInfo.Job, time))
			continue
		}
		requestor := ptr.Deref(run.PreemptUser(), "")
		es := &armadaevents.EventSequence{
			Queue:      jobInfo.Job.Queue(),
			JobSetName: jobInfo.Job.Jobset(),
			UserId:     requestor,
			Events:     createEventsForPreemptedJob(jobInfo.Job.Id(), run.Id(), "", jobInfo.Reason, requestor, schedulercontext.PreemptedViaNodeReconciler, time, time),
		}
		eventSequences = append(eventSequences, es)
	}

	return eventSequences, nil
}

// eventSequenceFromStopRequest returns the JobRunStopRequested of the stop request on the latest run of the job.
// The requestor of the stop request is the user of the sequence.
func eventSequenceFromStopRequest(job *jobdb.Job, time time.Time) *armadaevents.EventSequence {
	run := job.LatestRun()
	stopRequest := run.StopRequest()
	return &armadaevents.EventSequence{
		Queue:      job.Queue(),
		JobSetName: job.Jobset(),
		UserId:     stopRequest.Requestor,
		Events:     []*armadaevents.EventSequence_Event{createEventForStopRequest(job.Id(), run.Id(), stopRequest, time)},
	}
}

// createEventForStopRequest returns the JobRunStopRequested that records the stop request of a run.
func createEventForStopRequest(jobId string, runId string, stopRequest *jobdb.StopRequest, now time.Time) *armadaevents.EventSequence_Event {
	return &armadaevents.EventSequence_Event{
		Created: protoutil.ToTimestamp(now),
		Event: &armadaevents.EventSequence_Event_JobRunStopRequested{
			JobRunStopRequested: &armadaevents.JobRunStopRequested{
				JobId:           jobId,
				RunId:           runId,
				Cause:           stopRequest.Cause,
				Reason:          stopRequest.Reason,
				Requestor:       stopRequest.Requestor,
				PreemptionType:  stopRequest.PreemptionType,
				PreemptingJobId: stopRequest.PreemptingJobId,
			},
		},
	}
}

func AppendEventSequencesFromScheduledJobs(eventSequences []*armadaevents.EventSequence, jctxs []*schedulercontext.JobSchedulingContext) ([]*armadaevents.EventSequence, error) {
	for _, jctx := range jctxs {
		job := jctx.Job
		run := job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to generate lease eventSequences for job %s with no associated runs", job.Id())
		}
		runCreationTime := time.Unix(0, job.ActiveRunTimestamp())
		scheduledAtPriority, hasScheduledAtPriority := job.ScheduledAtPriority()
		eventSequences = append(eventSequences, &armadaevents.EventSequence{
			Queue:      job.Queue(),
			JobSetName: job.Jobset(), // TODO: Rename to JobSet.
			Events: []*armadaevents.EventSequence_Event{
				{
					Created: protoutil.ToTimestamp(runCreationTime),
					Event: &armadaevents.EventSequence_Event_JobRunLeased{
						JobRunLeased: &armadaevents.JobRunLeased{
							RunId:      run.Id(),
							JobId:      job.Id(),
							ExecutorId: run.Executor(),
							// NodeId here refers to the unique identifier of the node in an executor cluster,
							// which is referred to as the NodeName within the scheduler.
							NodeId:                 run.NodeName(),
							UpdateSequenceNumber:   job.QueuedVersion(),
							HasScheduledAtPriority: hasScheduledAtPriority,
							ScheduledAtPriority:    scheduledAtPriority,
							PodRequirementsOverlay: &schedulerobjects.PodRequirements{
								Tolerations: armadaslices.Map(jctx.AdditionalTolerations, func(t v1.Toleration) *v1.Toleration {
									return &t
								}),
								Annotations: getGangNodeUniformityAnnotations(jctx),
								// The scheduler serves a mutated job's lease with a rewritten pod
								// spec: the original submit message plus the job's total resource
								// growth. The executor receives the finished spec.
								ResourceMutations: internaltypes.RetryResourceMutationsToProto(job.JobSchedulingInfo().ResourceMutations),
							},
							Pool: run.Pool(),
						},
					},
				},
			},
		})
	}
	return eventSequences, nil
}

// evaluateRetryPolicy returns the engine's verdict, the name of the policy that
// produced it, and a `decided` flag. `decided=false` means the engine did not
// run (no policy assigned, policy missing from cache, or no run-error yet) and
// the caller must fall through to legacy behaviour. `decided=true` is
// authoritative: the engine's verdict wins, and policyName identifies the
// policy it applied.
func (s *Scheduler) evaluateRetryPolicy(
	ctx *armadacontext.Context,
	job *jobdb.Job,
	runError *armadaevents.Error,
	queueRetryPolicies map[string]string,
) (result retry.Result, policyName string, decided bool) {
	// A queue's attached policy wins. Otherwise fall back to the fleet-wide
	// default policy, if one is configured.
	policyName = queueRetryPolicies[job.Queue()]
	if policyName == "" {
		policyName = s.retryPolicyConfig.DefaultPolicyName
	}
	if policyName == "" {
		return retry.Result{}, "", false
	}

	// Gangs are excluded from policy-based retry: gang-aware retry needs to
	// aggregate failures across all members and restart them together. Count and
	// log the skip once a policy is known to apply, so operators can see how
	// often policies would have retried gangs.
	if job.IsInGang() {
		retryPolicyGangSkippedCounter.WithLabelValues(policyName).Inc()
		ctx.Debugf("retry policy %q skipped for gang job %s on queue %s: gang-aware retry is not yet supported", policyName, job.Id(), job.Queue())
		return retry.Result{}, "", false
	}

	// Fail-fast jobs opt out of policy retries entirely, on both the failure
	// path and the lease-expiry path (which has no call-site guard). They fail
	// terminally on their first failure regardless of the queue's policy.
	if job.Annotations()[constants.FailFastAnnotation] == "true" {
		return retry.Result{}, "", false
	}

	policy, ok := s.retryPolicyCache.Get(policyName)
	if !ok {
		ctx.Warnf("retry policy %q referenced by queue %q not found in cache; falling back to legacy behaviour", policyName, job.Queue())
		return retry.Result{}, "", false
	}
	if runError == nil {
		// Rare race with the ingester. Let the legacy path surface its
		// "out of sync" error if applicable.
		return retry.Result{}, "", false
	}

	// Lease returns bypass the retry engine even when they carry a failure
	// category: attempted returns use the legacy attempt limit, not policy
	// budgets. A returned lease does not guarantee that no containers ran.
	if _, ok := runError.Reason.(*armadaevents.Error_PodLeaseReturned); ok {
		return retry.Result{}, "", false
	}

	result = s.retryEngine.Evaluate(policy, runError, retry.Counts{Failures: job.FailureCount()})
	ctx.Debugf("retry decision for job %s queue=%s policy=%s: ShouldRetry=%v Reason=%q",
		job.Id(), job.Queue(), policyName, result.ShouldRetry, result.Reason)
	return result, policyName, true
}

// applyRetryMutations prepares a job that a retry queues again. It returns false when the mutated job fits no node,
// and for an engine retry it then records the reason in result.
//
// A memory bump grows the job before it re-enters the queue: the scheduling info aggregate for placement and
// accounting, and the cumulative record the lease pipeline applies to the pod spec. Both change together or not at
// all. If the bumped job fits no node, it fails terminally instead of queueing forever.
//
// Node anti-affinity steers a retry away from every node it failed on. The lease-return retry path always applies it.
// Engine retries apply it only when the matched rule opts in via mutate.affinity.avoidSameNode, because the
// schedulability probe costs a per-job SubmitChecker.Check, which is expensive under mass failure. An opted-in retry
// behaves like a lease-return retry: the job fails if the anti-affinity makes it unschedulable.
func (s *Scheduler) applyRetryMutations(ctx *armadacontext.Context, job *jobdb.Job, lastRun *jobdb.JobRun, result *retry.Result, engineDecided bool) (*jobdb.Job, bool, error) {
	if memoryBump := result.Mutation.Resources.Memory; !memoryBump.IsZero() {
		bumpedJob, schedulable, err := s.applyMemoryBumpIfSchedulable(ctx, job, memoryBump)
		if err != nil {
			return nil, false, errors.Errorf("unable to apply memory bump for job %s because %s", job.Id(), err)
		}
		if !schedulable {
			result.Decision = retry.DecisionRetryUnschedulable
			result.Reason = "retry granted, but the job grown by the rule's memory bump fits no node"
			return job, false, nil
		}
		job = bumpedJob
	}

	if lastRun.RunAttempted() && (!engineDecided || result.Mutation.Affinity.AvoidSameNode) {
		jobWithAntiAffinity, schedulable, err := s.addNodeAntiAffinitiesForAttemptedRunsIfSchedulable(ctx, job)
		if err != nil {
			return nil, false, errors.Errorf("unable to set node anti-affinity for job %s because %s", job.Id(), err)
		}
		if !schedulable {
			if engineDecided {
				result.Decision = retry.DecisionRetryUnschedulable
				result.Reason = "retry granted, but no untried node fits the job"
			}
			return job, false, nil
		}
		job = jobWithAntiAffinity
	}
	return job, true, nil
}

// runErrorDetail renders the human-readable detail of a run error (the pod
// message and per-container exit codes) so a policy-driven terminal failure
// keeps the original cause instead of only the policy verdict. It returns an
// empty string for reasons that carry no such detail.
func runErrorDetail(runError *armadaevents.Error) string {
	podError := runError.GetPodError()
	if podError == nil {
		return ""
	}
	var parts []string
	if msg := podError.GetMessage(); msg != "" {
		parts = append(parts, msg)
	}
	for _, containerError := range podError.GetContainerErrors() {
		name := containerError.GetObjectMeta().GetName()
		if name == "" {
			name = "container"
		}
		parts = append(parts, fmt.Sprintf("%s exited with code %d: %s", name, containerError.GetExitCode(), containerError.GetMessage()))
	}
	return strings.Join(parts, "\n")
}

// generateUpdateMessages generates EventSequences representing the state changes on updated jobs.
// If there are no state changes then an empty slice will be returned.
func (s *Scheduler) generateUpdateMessages(ctx *armadacontext.Context, txn *jobdb.Txn, updatedJobs []*jobdb.Job, jobRunErrors map[string]*armadaevents.Error) ([]*armadaevents.EventSequence, error) {
	queueRetryPolicies := s.buildQueueRetryPolicyMap(ctx)

	// Generate any eventSequences that came out of synchronising the db state.
	var events []*armadaevents.EventSequence
	for _, job := range updatedJobs {
		jobEvents, err := s.generateUpdateMessagesFromJob(ctx, job, jobRunErrors, queueRetryPolicies, txn)
		if err != nil {
			return nil, err
		}
		if jobEvents != nil {
			events = append(events, jobEvents)
		}
	}
	return events, nil
}

// buildQueueRetryPolicyMap returns a map of queue-name -> retry-policy-name.
// It returns nil when the feature flag is off or the queue cache is
// unavailable. Callers treat a missing entry as "no policy", and a nil map
// behaves the same.
func (s *Scheduler) buildQueueRetryPolicyMap(ctx *armadacontext.Context) map[string]string {
	if !s.retryPolicyConfig.Enabled {
		return nil
	}
	queues, err := s.queueCache.GetAll(ctx)
	if err != nil {
		ctx.Warnf("retry policy lookup: queue cache unavailable, falling back to legacy behaviour: %v", err)
		return nil
	}
	m := make(map[string]string, len(queues))
	for _, q := range queues {
		if len(q.RetryPolicies) == 0 {
			continue
		}
		// A queue may list several policies in precedence order. Only the first
		// is evaluated. Debug level because this map is rebuilt every cycle.
		if len(q.RetryPolicies) > 1 {
			ctx.Debugf("queue %q lists %d retry policies; evaluating only the first (%q)", q.Name, len(q.RetryPolicies), q.RetryPolicies[0])
		}
		m[q.Name] = q.RetryPolicies[0]
	}
	return m
}

// generateUpdateMessages generates an EventSequence representing the state changes for a single job.
// If there are no state changes it returns nil.
func (s *Scheduler) generateUpdateMessagesFromJob(ctx *armadacontext.Context, job *jobdb.Job, jobRunErrors map[string]*armadaevents.Error, queueRetryPolicies map[string]string, txn *jobdb.Txn) (*armadaevents.EventSequence, error) {
	var events []*armadaevents.EventSequence_Event

	// Is the job already in a terminal state? If so then don't send any more messages
	if job.InTerminalState() {
		return nil, nil
	}

	// The scheduler made its last decision about a job with a stop request. Only the stop of the run ends it.
	if job.Stopping() {
		return s.generateUpdateMessagesFromStoppingJob(ctx, job, queueRetryPolicies, txn)
	}

	origJob := job

	if job.RequestedPriority() != job.Priority() {
		job = job.WithPriority(job.RequestedPriority())
		events = append(events, reprioritisedJobEvent(job, s.now()))
	}

	// Has the job been requested cancelled. If so, cancel the job
	if job.CancelRequested() {
		var cancelEvents []*armadaevents.EventSequence_Event
		job, cancelEvents = s.cancelJob(job)
		events = append(events, cancelEvents...)
	} else if job.CancelByJobsetRequested() {
		cancelRequest := &armadaevents.EventSequence_Event{
			Created: s.now(),
			Event: &armadaevents.EventSequence_Event_CancelJob{
				CancelJob: &armadaevents.CancelJob{
					JobId:     job.Id(),
					Requestor: ptr.Deref(job.CancelUser(), ""),
				},
			},
		}
		events = append(events, cancelRequest)

		var cancelEvents []*armadaevents.EventSequence_Event
		job, cancelEvents = s.cancelJob(job)
		events = append(events, cancelEvents...)
	} else if job.HasRuns() {
		lastRun := job.LatestRun()
		// InTerminalState states. Can only have one of these
		if lastRun.Succeeded() {
			job = job.WithSucceeded(true).WithQueued(false)
			jobSucceeded := &armadaevents.EventSequence_Event{
				Created: s.now(),
				Event: &armadaevents.EventSequence_Event_JobSucceeded{
					JobSucceeded: &armadaevents.JobSucceeded{
						JobId: job.Id(),
					},
				},
			}
			events = append(events, jobSucceeded)
		} else if lastRun.Failed() && !job.Queued() {
			failFast := job.Annotations()[constants.FailFastAnnotation] == "true"
			requeueJob := !failFast && lastRun.Returned() && job.NumAttempts() < s.maxAttemptedRuns
			runError := jobRunErrors[lastRun.Id()]

			// A decided engine verdict overrides the maxAttemptedRuns logic
			// and suppresses its "Maximum number of attempts ..." message.
			// evaluateRetryPolicy applies the failFast and gang opt-outs
			// internally, so both call sites reach it and the gang-skip
			// metric stays consistent.
			// enginePolicyName is recorded on the emitted event so the decision
			// is attributable downstream.
			var engineResult retry.Result
			var enginePolicyName string
			var engineDecided bool
			if s.retryPolicyConfig.Enabled {
				engineResult, enginePolicyName, engineDecided = s.evaluateRetryPolicy(ctx, job, runError, queueRetryPolicies)
				if engineDecided {
					requeueJob = engineResult.ShouldRetry
				}
			}

			if requeueJob {
				var err error
				job, requeueJob, err = s.applyRetryMutations(ctx, job, lastRun, &engineResult, engineDecided)
				if err != nil {
					return nil, err
				}
			}

			// Record the outcome after the mutation gates, so a granted retry
			// the scheduler abandoned counts as what actually happened.
			if engineDecided {
				s.metrics.ReportRetryPolicyDecision(job, enginePolicyName, string(engineResult.Decision))
			}

			if requeueJob {
				// Emit a non-terminal JobErrors so the api stream surfaces an
				// intermediate failure with retryable=true. Only engine-driven
				// retries emit this. Legacy lease-return retries do not.
				if engineDecided && runError != nil {
					retryError := &armadaevents.Error{
						Terminal:           false,
						Reason:             runError.Reason,
						FailureCategory:    runError.FailureCategory,
						FailureSubcategory: runError.FailureSubcategory,
						RetryPolicyName:    enginePolicyName,
					}
					events = append(events, &armadaevents.EventSequence_Event{
						Created: s.now(),
						Event: &armadaevents.EventSequence_Event_JobErrors{
							JobErrors: &armadaevents.JobErrors{
								JobId:  job.Id(),
								Errors: []*armadaevents.Error{retryError},
							},
						},
					})
				}

				job = job.WithQueued(true)
				job = job.WithQueuedVersion(job.QueuedVersion() + 1)

				events = append(events, jobRequeuedEvent(job, s.now()))
			} else {
				if runError == nil {
					return nil, errors.Errorf(
						"no run error found for run %s (job id = %s), this must mean we're out of sync with the database",
						lastRun.Id(), job.Id(),
					)
				}

				job = job.WithFailed(true).WithQueued(false)
				if engineDecided {
					// Wrap the engine reason (e.g. "policy retry limit
					// exceeded (3/3)") in MaxRunsExceeded to reuse the existing
					// terminal-failure path. Preserve FailureCategory and
					// FailureSubcategory, and append the original run error so
					// the terminal event keeps the pod's message and exit codes
					// rather than only the policy verdict.
					message := fmt.Sprintf("Retry policy: %s", engineResult.Reason)
					if detail := runErrorDetail(runError); detail != "" {
						message += "\n\nFinal run error:\n" + detail
					}
					runError = &armadaevents.Error{
						Terminal:           true,
						FailureCategory:    runError.GetFailureCategory(),
						FailureSubcategory: runError.GetFailureSubcategory(),
						Reason: &armadaevents.Error_MaxRunsExceeded{
							MaxRunsExceeded: &armadaevents.MaxRunsExceeded{
								Message: message,
							},
						},
					}
				} else if lastRun.Returned() {
					errorMessage := fmt.Sprintf("Maximum number of attempts (%d) reached - this job will no longer be retried", s.maxAttemptedRuns)
					if job.NumAttempts() < s.maxAttemptedRuns {
						errorMessage = fmt.Sprintf("Job was attempted %d times, and has been tried once on all nodes it can run on - this job will no longer be retried", job.NumAttempts())
					}
					if failFast {
						errorMessage = fmt.Sprintf("Job has fail fast flag set - this job will no longer be retried")
					}

					if runError.GetPodLeaseReturned() != nil && runError.GetPodLeaseReturned().GetMessage() != "" {
						errorMessage += "\n\n" + "Final run error:"
						errorMessage += "\n" + runError.GetPodLeaseReturned().GetMessage()
					}

					runError = &armadaevents.Error{
						Terminal:           true,
						FailureCategory:    errormatch.CategoryInternal,
						FailureSubcategory: errormatch.SubcategoryMaxRunsExceeded,
						Reason: &armadaevents.Error_MaxRunsExceeded{
							MaxRunsExceeded: &armadaevents.MaxRunsExceeded{
								Message: errorMessage,
							},
						},
					}
				}
				jobErrors := &armadaevents.EventSequence_Event{
					Created: s.now(),
					Event: &armadaevents.EventSequence_Event_JobErrors{
						JobErrors: &armadaevents.JobErrors{
							JobId:  job.Id(),
							Errors: []*armadaevents.Error{runError},
						},
					},
				}

				events = append(events, jobErrors)
			}
		} else if lastRun.PreemptRequested() && lastRun.StopRequest() == nil && job.PriorityClass().Preemptible {
			// A stop request on the run shows that the scheduler already handled its preemption request. A retry queues the
			// job again with that run as its latest run.
			reason := "Preempted - preemption requested via API"
			if lastRun.PreemptReason() != nil && *lastRun.PreemptReason() != "" {
				reason = *lastRun.PreemptReason()
			}
			requestor := ptr.Deref(lastRun.PreemptUser(), "")
			if s.awaitPodTermination && job.HasActiveRun() {
				var stopRequested *armadaevents.EventSequence_Event
				job, stopRequested = s.requestRunStop(job, &jobdb.StopRequest{
					Cause:          armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
					Reason:         reason,
					Requestor:      requestor,
					PreemptionType: string(schedulercontext.PreemptedViaApi),
				})
				events = append(events, stopRequested)
			} else {
				now := s.clock.Now()
				job = job.WithQueued(false).WithFailed(true).WithUpdatedRun(lastRun.WithoutTerminal().WithRunning(false).WithFailed(true).WithPreemptedTime(&now))
				events = append(events, createEventsForPreemptedJob(job.Id(), lastRun.Id(), "", reason, requestor, schedulercontext.PreemptedViaApi, now, now)...)
				s.metrics.ReportJobPreemptedStateTransition(job, schedulercontext.PreemptedViaApi)
			}
			s.metrics.ReportJobPreemptedWithType(job, schedulercontext.PreemptedViaApi)
		}
	}

	if !origJob.Equal(job) {
		if job.InTerminalState() {
			s.shortJobPenalty.ReportFinishedJob(job)
		}
		if err := txn.Upsert([]*jobdb.Job{job}); err != nil {
			return nil, err
		}
	}

	if len(events) > 0 {
		return &armadaevents.EventSequence{
			Queue:      job.Queue(),
			JobSetName: job.Jobset(),
			Events:     events,
		}, nil
	}

	return nil, nil
}

// requestRunStop marks the stop request on the latest run of the job and returns the JobRunStopRequested that
// records it. The job stays leased until the pod of the run stops.
func (s *Scheduler) requestRunStop(job *jobdb.Job, stopRequest *jobdb.StopRequest) (*jobdb.Job, *armadaevents.EventSequence_Event) {
	run := job.LatestRun()
	return job.WithUpdatedRun(run.WithStopRequest(stopRequest)), createEventForStopRequest(job.Id(), run.Id(), stopRequest, s.clock.Now())
}

// generateUpdateMessagesFromStoppingJob ends a job with a stop request when its run has a stop time or
// is terminal. The job ends with the cause of the stop request, also when the run succeeds or fails.
// A run on an executor without a database row never reports its stop, so its job ends at once.
// This covers a stop request that arrives after the executor lost its row.
func (s *Scheduler) generateUpdateMessagesFromStoppingJob(ctx *armadacontext.Context, job *jobdb.Job, queueRetryPolicies map[string]string, txn *jobdb.Txn) (*armadaevents.EventSequence, error) {
	run := job.LatestRun()
	_, executorHasRow := s.knownExecutors[run.Executor()]
	executorLost := s.knownExecutors != nil && !executorHasRow
	if run.TerminatedTime() == nil && !run.InTerminalState() && !executorLost {
		return nil, nil
	}
	endedJob, sequence, err := s.endStoppedJob(ctx, job, s.clock.Now(), queueRetryPolicies, !executorLost)
	if err != nil {
		return nil, err
	}
	if err := txn.Upsert([]*jobdb.Job{endedJob}); err != nil {
		return nil, err
	}
	return sequence, nil
}

// cancelJob cancels a job with a cancel request. When awaitPodTermination is true, a job with an active run gets a
// stop request and ends after its run stops. Any other job ends at once.
func (s *Scheduler) cancelJob(job *jobdb.Job) (*jobdb.Job, []*armadaevents.EventSequence_Event) {
	requestor := ptr.Deref(job.CancelUser(), "")
	cancelReason := ptr.Deref(job.CancelReason(), "")
	if s.awaitPodTermination && job.HasActiveRun() {
		job, stopRequested := s.requestRunStop(job, &jobdb.StopRequest{
			Cause:     armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
			Reason:    cancelReason,
			Requestor: requestor,
		})
		return job, []*armadaevents.EventSequence_Event{stopRequested}
	}

	var events []*armadaevents.EventSequence_Event
	if job.HasRuns() {
		lastRun := job.LatestRun()
		job = job.WithUpdatedRun(lastRun.WithoutTerminal().WithRunning(false).WithCancelled(true))
		events = append(events, &armadaevents.EventSequence_Event{
			Created: s.now(),
			Event: &armadaevents.EventSequence_Event_JobRunCancelled{
				JobRunCancelled: &armadaevents.JobRunCancelled{
					RunId:     lastRun.Id(),
					JobId:     job.Id(),
					Requestor: requestor,
					Reason:    cancelReason,
				},
			},
		})
	}
	job = job.WithQueued(false).WithoutTerminal().WithCancelled(true)
	events = append(events, &armadaevents.EventSequence_Event{
		Created: s.now(),
		Event: &armadaevents.EventSequence_Event_CancelledJob{
			CancelledJob: &armadaevents.CancelledJob{
				JobId:     job.Id(),
				Requestor: requestor,
			},
		},
	})
	return job, events
}

// endStoppedJob ends the stop of the latest run of a job with the cause of its stop request. For a preemption,
// the retry policy of the job decides, as for a failure or a lease expiry. A cancellation is never retried.
// The run-level events carry the stored end time of the run, and the job-level events carry now.
// A run without a stored end time, for example on a lost executor, ends at now.
//
// applyMutations is false when the executor of the run is stale or has no database row. Such a stop applies no
// retry mutations, as for a lease expiry, because a lost executor can hold many stopping jobs and each mutation
// costs a SubmitChecker call.
func (s *Scheduler) endStoppedJob(ctx *armadacontext.Context, job *jobdb.Job, now time.Time, queueRetryPolicies map[string]string, applyMutations bool) (*jobdb.Job, *armadaevents.EventSequence, error) {
	run := job.LatestRun()
	stopRequest := run.StopRequest()
	runEnd := now
	if terminatedTime := run.TerminatedTime(); terminatedTime != nil {
		runEnd = *terminatedTime
	}
	sequence := &armadaevents.EventSequence{
		Queue:      job.Queue(),
		JobSetName: job.Jobset(),
	}

	if stopRequest.Cause == armadaevents.StopCause_STOP_CAUSE_PREEMPTION {
		preemptionType := schedulercontext.PreemptionType(stopRequest.PreemptionType)
		if preemptionType == "" {
			preemptionType = schedulercontext.Unknown
		}
		// The JobRunErrors of the preemption marks the run attempted in the database. The retry gates read the
		// flag in this cycle, before that write reaches the job database.
		job = job.WithUpdatedRun(run.WithoutTerminal().WithRunning(false).WithFailed(true).WithAttempted(true).WithPreemptedTime(&runEnd))
		sequence.UserId = stopRequest.Requestor
		sequence.Events = createEventsForPreemptedJob(
			job.Id(),
			run.Id(),
			stopRequest.PreemptingJobId,
			stopRequest.Reason,
			stopRequest.Requestor,
			preemptionType,
			runEnd,
			now,
		)
		s.metrics.ReportJobPreemptedStateTransition(job, preemptionType)

		var runPreempted *armadaevents.JobRunPreempted
		var jobError *armadaevents.Error
		for _, event := range sequence.Events {
			if preempted := event.GetJobRunPreempted(); preempted != nil {
				runPreempted = preempted
			}
			if jobErrors := event.GetJobErrors(); jobErrors != nil {
				jobError = jobErrors.Errors[0]
			}
		}
		var retried bool
		var policyName, policyReason string
		// A job that a user cancelled while it stopped ends as preempted, because the user asked for it to end. A run
		// that succeeded before its stop did its work, so a retry would run the job twice.
		if !job.CancelRequested() && !job.CancelByJobsetRequested() && !run.Succeeded() {
			var err error
			job, retried, policyName, policyReason, err = s.retryPreemption(ctx, job, jobError, queueRetryPolicies, applyMutations)
			if err != nil {
				return nil, nil, err
			}
		}
		jobError.RetryPolicyName = policyName
		if !retried {
			// The error stays a JobRunPreemptedError, so the job ends as preempted, and its reason also shows why the
			// policy did not retry the job.
			if policyReason != "" {
				preemptedError := jobError.GetJobRunPreemptedError()
				preemptedError.Reason = fmt.Sprintf("%s\n\nRetry policy: %s", preemptedError.Reason, policyReason)
			}
			job = job.WithFailed(true)
			s.shortJobPenalty.ReportFinishedJob(job)
			return job, sequence, nil
		}
		jobError.Terminal = false
		runPreempted.Retryable = true
		// The scheduler does not reprioritise a job while it stops, so the job takes its requested priority here.
		if job.RequestedPriority() != job.Priority() {
			job = job.WithPriority(job.RequestedPriority())
			sequence.Events = append(sequence.Events, reprioritisedJobEvent(job, protoutil.ToTimestamp(now)))
		}
		job = job.WithQueued(true).WithQueuedVersion(job.QueuedVersion() + 1)
		sequence.Events = append(sequence.Events, jobRequeuedEvent(job, protoutil.ToTimestamp(now)))
		return job, sequence, nil
	}

	// A run can be returned while its pod stops. A cancelled run cannot also be returned, so the end clears the flag.
	job = job.WithCancelled(true).WithUpdatedRun(run.WithoutTerminal().WithReturned(false).WithRunning(false).WithCancelled(true))
	sequence.Events = []*armadaevents.EventSequence_Event{
		{
			Created: protoutil.ToTimestamp(runEnd),
			Event: &armadaevents.EventSequence_Event_JobRunCancelled{
				JobRunCancelled: &armadaevents.JobRunCancelled{
					RunId:     run.Id(),
					JobId:     job.Id(),
					Requestor: stopRequest.Requestor,
					Reason:    stopRequest.Reason,
				},
			},
		},
		{
			Created: protoutil.ToTimestamp(now),
			Event: &armadaevents.EventSequence_Event_CancelledJob{
				CancelledJob: &armadaevents.CancelledJob{
					JobId:     job.Id(),
					Requestor: stopRequest.Requestor,
				},
			},
		},
	}
	s.shortJobPenalty.ReportFinishedJob(job)
	return job, sequence, nil
}

// retryPreemption asks the retry policy of a job whether to retry a preemption. It returns the job to queue again when
// the policy retries it. It also returns the name of the policy that decided and the reason of its decision, which are
// empty when no policy decided. A preemption that no policy decides ends the job, as for a gang job, a fail-fast job,
// or a job without a policy.
func (s *Scheduler) retryPreemption(ctx *armadacontext.Context, job *jobdb.Job, preemptionError *armadaevents.Error, queueRetryPolicies map[string]string, applyMutations bool) (*jobdb.Job, bool, string, string, error) {
	if !s.retryPolicyConfig.Enabled {
		return job, false, "", "", nil
	}
	result, policyName, decided := s.evaluateRetryPolicy(ctx, job, preemptionError, queueRetryPolicies)
	if !decided {
		return job, false, "", "", nil
	}
	retried := result.ShouldRetry
	if retried && applyMutations {
		var err error
		job, retried, err = s.applyRetryMutations(ctx, job, job.LatestRun(), &result, true)
		if err != nil {
			return nil, false, "", "", err
		}
	}
	s.metrics.ReportRetryPolicyDecision(job, policyName, string(result.Decision))
	return job, retried, policyName, result.Reason, nil
}

// expireJobsIfNecessary ends the jobs that run on stale executors, and generates an EventSequence for each job.
// A job without a stop request fails with its run. A job with a stop request ends with the cause of the stop
// request, also when its executor has no database row. The check scans all leased jobs when an executor loses
// its row. It also scans them in the first check of a leader term, because a new leader does not know which
// executors left.
func (s *Scheduler) expireJobsIfNecessary(ctx *armadacontext.Context, txn *jobdb.Txn) ([]*armadaevents.EventSequence, error) {
	heartbeatTimes, err := s.executorRepository.GetLastUpdateTimes(ctx)
	if err != nil {
		return nil, err
	}
	firstCheck := s.knownExecutors == nil
	executorRemoved := false
	for executor := range s.knownExecutors {
		if _, ok := heartbeatTimes[executor]; !ok {
			ctx.Warnf("Executor %s has no database row. Will end the jobs with a stop request on this executor", executor)
			executorRemoved = true
		}
	}
	s.knownExecutors = maps.Clone(heartbeatTimes)
	staleExecutors := make(map[string]bool)
	cutOff := s.clock.Now().Add(-s.executorTimeout)

	jobsToUpdate := make([]*jobdb.Job, 0)

	// TODO: a job without a stop request on an executor without a database row does not expire.
	for executor, heartbeat := range heartbeatTimes {
		if heartbeat.Before(cutOff) {
			ctx.Warnf("Executor %s has not reported a heartbeat since %v. Will expire all jobs running on this executor", executor, heartbeat)
			staleExecutors[executor] = true
		}
	}

	// No executor is stale or lost its row, and an earlier check filled knownExecutors. No job needs to end.
	if len(staleExecutors) == 0 && !executorRemoved && !firstCheck {
		ctx.Infof("No stale executors found. No jobs need to be expired")
		return nil, nil
	}

	events := make([]*armadaevents.EventSequence, 0)

	// Resolved once per expiry sweep. It is nil when the feature flag is off,
	// in which case every expired job takes the terminal path below.
	queueRetryPolicies := s.buildQueueRetryPolicyMap(ctx)

	jobs := txn.GetAllLeasedJobs()

	for _, job := range jobs {

		if job.InTerminalState() {
			continue
		}

		run := job.LatestRun()
		if job.Stopping() {
			if _, ok := heartbeatTimes[run.Executor()]; !ok || staleExecutors[run.Executor()] {
				ctx.Warnf("Ending job %s with a stop request as it is running on lost executor %s", job.Id(), run.Executor())
				endedJob, sequence, err := s.endStoppedJob(ctx, job, s.clock.Now(), queueRetryPolicies, false)
				if err != nil {
					return nil, err
				}
				jobsToUpdate = append(jobsToUpdate, endedJob)
				events = append(events, sequence)
				continue
			}
		}
		if run != nil && !job.Queued() && staleExecutors[run.Executor()] {
			leaseExpiredError := &armadaevents.Error{
				Terminal:           true,
				FailureCategory:    errormatch.CategoryInternal,
				FailureSubcategory: errormatch.SubcategoryLeaseExpired,
				Reason: &armadaevents.Error_LeaseExpired{
					LeaseExpired: &armadaevents.LeaseExpired{},
				},
			}

			if s.retryPolicyConfig.Enabled {
				// Mark the run failed before consulting the engine so the
				// tallies include the run being evaluated. evaluateRetryPolicy
				// skips gang jobs internally, so gangs always take the
				// terminal path below.
				jobWithFailedRun := job.WithUpdatedRun(run.WithRunning(false).WithFailed(true))
				result, policyName, decided := s.evaluateRetryPolicy(ctx, jobWithFailedRun, leaseExpiredError, queueRetryPolicies)
				if decided {
					// The expiry path applies no mutations, so the verdict is
					// the outcome.
					s.metrics.ReportRetryPolicyDecision(jobWithFailedRun, policyName, string(result.Decision))
				}
				if decided && result.ShouldRetry {
					ctx.Debugf("Requeueing job %s from lost executor %s per retry policy", job.Id(), run.Executor())
					retriedJob := jobWithFailedRun.WithQueued(true).WithQueuedVersion(job.QueuedVersion() + 1)
					jobsToUpdate = append(jobsToUpdate, retriedJob)
					events = append(events, &armadaevents.EventSequence{
						Queue:      job.Queue(),
						JobSetName: job.Jobset(),
						Events:     createEventsForLeaseExpiredRetry(retriedJob, leaseExpiredError, policyName, s.clock.Now()),
					})
					continue
				}
				if decided {
					// The policy was consulted and declined to retry. Surface its
					// reason on the terminal event so operators can tell a policy
					// decision from a plain lease expiry. LeaseExpired carries no
					// message, so use MaxRunsExceeded as the failed-run path does.
					leaseExpiredError = &armadaevents.Error{
						Terminal:           true,
						FailureCategory:    errormatch.CategoryInternal,
						FailureSubcategory: errormatch.SubcategoryLeaseExpired,
						RetryPolicyName:    policyName,
						Reason: &armadaevents.Error_MaxRunsExceeded{
							MaxRunsExceeded: &armadaevents.MaxRunsExceeded{
								Message: fmt.Sprintf("Lease expired and not retried by policy: %s", result.Reason),
							},
						},
					}
				}
			}

			ctx.Warnf("Cancelling job %s as it is running on lost executor %s", job.Id(), run.Executor())
			expiredJob := job.WithQueued(false).WithFailed(true).WithUpdatedRun(run.WithRunning(false).WithFailed(true))
			s.shortJobPenalty.ReportFinishedJob(expiredJob)
			jobsToUpdate = append(jobsToUpdate, expiredJob)

			es := &armadaevents.EventSequence{
				Queue:      job.Queue(),
				JobSetName: job.Jobset(),
				Events:     createEventsForFailedJob(job.Id(), run.Id(), leaseExpiredError, s.clock.Now()),
			}
			events = append(events, es)
		}
	}
	if err := txn.Upsert(jobsToUpdate); err != nil {
		return nil, err
	}
	return events, nil
}

func (s *Scheduler) submitCheck(ctx *armadacontext.Context, txn *jobdb.Txn) ([]*armadaevents.EventSequence, error) {
	jobsToCheck := make([]*jobdb.Job, 0)

	queues, err := s.queueCache.GetAll(ctx)
	if err != nil {
		return nil, err
	}

	cordonedQueues := make(map[string]bool, len(queues))
	for _, q := range queues {
		if q.Cordoned {
			cordonedQueues[q.Name] = true
		}
	}

	it := txn.UnvalidatedJobs()

	for job, _ := it.Next(); job != nil; job, _ = it.Next() {
		// Don't check jobs that are terminal or in cordoned queues
		if job.InTerminalState() || cordonedQueues[job.Queue()] {
			continue
		}
		jobsToCheck = append(jobsToCheck, job)
	}

	results, queueDurations, err := s.submitChecker.Check(ctx, jobsToCheck)
	if err != nil {
		return nil, err
	}
	if s.metrics.LeaderMetricsEnabled() {
		s.metrics.ReportSubmitCheckDuration(queueDurations)
	}

	// Only process jobs that Check() returned results for.
	// Check() may return partial results when time limits are exceeded.
	checkedJobs := make([]*jobdb.Job, 0, len(results))
	for _, job := range jobsToCheck {
		if _, ok := results[job.Id()]; ok {
			checkedJobs = append(checkedJobs, job)
		}
	}

	for _, job := range checkedJobs {
		err := job.ValidateResourceRequests()
		if err != nil {
			results[job.Id()] = schedulingResult{isSchedulable: false, reason: "invalid resource request: " + err.Error()}
		}
	}

	invalidGangJobs, err := s.gangValidator.Validate(txn, checkedJobs)
	if err != nil {
		return nil, err
	}
	for _, invalidJob := range invalidGangJobs {
		results[invalidJob.jobId] = schedulingResult{isSchedulable: false, reason: invalidJob.reason}
	}

	events := make([]*armadaevents.EventSequence, 0)
	jobsToUpdate := make([]*jobdb.Job, 0)
	for _, job := range checkedJobs {
		result := results[job.Id()]

		es := &armadaevents.EventSequence{
			Queue:      job.Queue(),
			JobSetName: job.Jobset(),
			Events: []*armadaevents.EventSequence_Event{
				{
					Created: s.now(),
				},
			},
		}

		if result.isSchedulable {
			job = job.WithValidated(true).WithPools(result.pools)
			jobsToUpdate = append(jobsToUpdate, job)

			es.Events[0].Event = &armadaevents.EventSequence_Event_JobValidated{
				JobValidated: &armadaevents.JobValidated{
					JobId: job.Id(),
					Pools: result.pools,
				},
			}
		} else {
			job = job.WithFailed(true).WithQueued(false)
			s.shortJobPenalty.ReportFinishedJob(job)
			jobsToUpdate = append(jobsToUpdate, job)

			es.Events[0].Event = &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId: job.Id(),
					Errors: []*armadaevents.Error{
						{
							Terminal:           true,
							FailureCategory:    errormatch.CategoryInternal,
							FailureSubcategory: errormatch.SubcategoryJobRejected,
							Reason: &armadaevents.Error_JobRejected{
								JobRejected: &armadaevents.JobRejected{
									Message: result.reason,
								},
							},
						},
					},
				},
			}
		}
		events = append(events, es)
	}

	if err := txn.Upsert(jobsToUpdate); err != nil {
		return nil, err
	}
	return events, nil
}

// now is a convenience function for generating a proto timestamp representing the current time according to the clock
func (s *Scheduler) now() *types.Timestamp {
	return protoutil.ToTimestamp(s.clock.Now())
}

// initialise builds the initial job db based on the current database state
// right now this is quite dim and loads the entire database but in the future
// we should be  able to make it load active jobs/runs only
func (s *Scheduler) initialise(ctx *armadacontext.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
			if _, _, newJobsSerial, newRunsSerial, err := s.syncState(ctx, true); err != nil {
				ctx.Logger().
					WithStacktrace(err).
					Error("failed to initialise; trying again in 1 second")
				time.Sleep(1 * time.Second)
			} else {
				s.jobsSerial = newJobsSerial
				s.runsSerial = newRunsSerial
				ctx.Info("initialisation succeeded")
				return nil
			}
		}
	}
}

// ensureDbUpToDate blocks until that the database state contains all Pulsar messages sent *before* this
// function was called. This is achieved firstly by publishing messages to Pulsar and then polling the
// database until all messages have been written.
func (s *Scheduler) ensureDbUpToDate(ctx *armadacontext.Context, pollInterval time.Duration) error {
	groupId := uuid.New()
	var numSent uint32
	var err error

	// Send messages to Pulsar
	messagesSent := false
	for !messagesSent {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			numSent, err = s.publisher.PublishMarkers(ctx, groupId)
			if err != nil {
				ctx.Logger().
					WithStacktrace(err).
					Error("Error sending marker messages to pulsar")
				s.clock.Sleep(pollInterval)
			} else {
				messagesSent = true
			}
		}
	}

	// We're using a dummy publisher for testing
	if numSent == 0 {
		ctx.Infof("No pulsar partitions configured, skipping checking for database up to date")
		return nil
	}

	// Try to read these messages back from postgres.
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
			numReceived, err := s.jobRepository.CountReceivedPartitions(ctx, groupId)
			if err != nil {
				ctx.Logger().
					WithStacktrace(err).
					Error("Error querying the database or marker messages")
			}
			if numSent == numReceived {
				ctx.Infof("Successfully ensured that database state is up to date")
				return nil
			}
			ctx.Infof("Received %d partitions, still waiting on %d", numReceived, numSent-numReceived)
			s.clock.Sleep(pollInterval)
		}
	}
}

// getGangNodeUniformityAnnotations returns annotations for gang node uniformity environment variables
func getGangNodeUniformityAnnotations(jctx *schedulercontext.JobSchedulingContext) map[string]string {
	if jctx.GangNodeUniformityLabelName == "" || jctx.GangNodeUniformityLabelValue == "" {
		return nil
	}

	return map[string]string{
		constants.GangNodeUniformityLabelNameEnvVar:  jctx.GangNodeUniformityLabelName,
		constants.GangNodeUniformityLabelValueEnvVar: jctx.GangNodeUniformityLabelValue,
	}
}
