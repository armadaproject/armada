package scheduleringester

import (
	"fmt"
	"strings"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"golang.org/x/exp/maps"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/ingest"
	"github.com/armadaproject/armada/internal/common/ingest/metrics"
	"github.com/armadaproject/armada/internal/common/slices"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

const (
	InvalidLockKey      = -1
	JobSetEventsLockKey = 8741339439634283896
)

// SchedulerDb writes DbOperations into postgres.
type SchedulerDb struct {
	// Connection to the postgres database.
	db             *pgxpool.Pool
	metrics        *metrics.Metrics
	initialBackOff time.Duration
	maxBackOff     time.Duration
	lockTimeout    time.Duration
}

func NewSchedulerDb(
	db *pgxpool.Pool,
	metrics *metrics.Metrics,
	initialBackOff time.Duration,
	maxBackOff time.Duration,
	lockTimeout time.Duration,
) *SchedulerDb {
	return &SchedulerDb{
		db:             db,
		metrics:        metrics,
		initialBackOff: initialBackOff,
		maxBackOff:     maxBackOff,
		lockTimeout:    lockTimeout,
	}
}

// Store persists all operations in the database.
// This function retires until it either succeeds or encounters a terminal error.
// This function locks the postgres table to avoid write conflicts; see acquireLock() for details.
func (s *SchedulerDb) Store(ctx *armadacontext.Context, instructions *DbOperationsWithMessageIds) error {
	return ingest.WithRetry(func() (bool, error) {
		err := pgx.BeginTxFunc(ctx, s.db, pgx.TxOptions{
			IsoLevel:       pgx.ReadCommitted,
			AccessMode:     pgx.ReadWrite,
			DeferrableMode: pgx.Deferrable,
		}, func(tx pgx.Tx) error {
			lockCtx, cancel := armadacontext.WithTimeout(ctx, s.lockTimeout)
			defer cancel()
			if scope, err := getLockKey(instructions.Ops); err == nil {
				// The lock is released automatically on transaction rollback/commit.
				if err := s.acquireLock(lockCtx, tx, scope); err != nil {
					return err
				}
			}
			for _, dbOp := range instructions.Ops {
				if err := s.WriteDbOp(ctx, tx, dbOp); err != nil {
					return err
				}
			}
			return nil
		})
		return true, err
	}, s.initialBackOff, s.maxBackOff)
}

// acquireLock acquires a postgres advisory lock, thus preventing concurrent writes.
// This is necessary to ensure sequence numbers assigned to each inserted row are monotonically increasing.
// Such a sequence number is assigned to each inserted row by a postgres function.
//
// Hence, if rows are inserted across multiple transactions concurrently,
// sequence numbers may be interleaved between transactions and the slower transaction may insert
// rows with sequence numbers smaller than those already written.
//
// The scheduler relies on these sequence numbers to only fetch new or updated rows in each update cycle.
func (s *SchedulerDb) acquireLock(ctx *armadacontext.Context, tx pgx.Tx, scope int) error {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", scope); err != nil {
		return errors.Wrapf(err, "could not obtain lock")
	}
	return nil
}

func (s *SchedulerDb) WriteDbOp(ctx *armadacontext.Context, tx pgx.Tx, op DbOperation) error {
	queries := schedulerdb.New(tx)
	switch o := op.(type) {
	case InsertJobs:
		metadata := make([]any, 0, len(o))
		records := make([]any, 0, len(o))
		for _, v := range o {
			metadata = append(metadata, schedulerdb.JobMetadatum{
				JobID:         v.Job.JobID,
				SubmitMessage: v.Metadata.SubmitMessage,
				Groups:        v.Metadata.Groups,
			})
			records = append(records, *v.Job)
		}
		if err := database.Upsert(ctx, tx, "job_metadata", metadata); err != nil {
			return err
		}
		if err := database.Upsert(ctx, tx, "jobs", records, database.WithExcludeColumns("terminated")); err != nil {
			return err
		}
	case InsertRuns:
		records := make([]any, len(o))
		i := 0
		for _, v := range o {
			records[i] = *v.DbRun
			i++
		}
		// The insert of a run never holds a stop request. Without this exclusion, a
		// replayed insert erases the stored stop request.
		err := database.Upsert(ctx, tx, "runs", records, database.WithExcludeColumns("terminated", "stop_request"))
		if err != nil {
			return err
		}
	case UpdateJobSetPriorities:
		reprioritiseUser := nullableTrimmedString(o.Requestor)
		for jobSetInfo, priority := range o.jobSets {
			err := queries.UpdateJobPriorityByJobSet(
				ctx,
				schedulerdb.UpdateJobPriorityByJobSetParams{
					JobSet:           jobSetInfo.jobSet,
					Queue:            jobSetInfo.queue,
					Priority:         priority,
					ReprioritiseUser: reprioritiseUser,
				},
			)
			if err != nil {
				return errors.WithStack(err)
			}
		}
	case UpdateJobSchedulingInfo:
		updateJobInfoSqlStatement := "update jobs set scheduling_info = $1::bytea, scheduling_info_version = $2::int where job_id = $3 and $2::int > scheduling_info_version"

		batch := &pgx.Batch{}
		for key, value := range o {
			batch.Queue(updateJobInfoSqlStatement, value.JobSchedulingInfo, value.JobSchedulingInfoVersion, key)
		}

		err := execBatch(ctx, tx, batch)
		if err != nil {
			return errors.WithStack(err)
		}
	case UpdateJobQueuedState:
		updateQueuedStateSqlStatement := "update jobs set queued = $1::bool, queued_version = $2::int where job_id = $3 and $2::int > queued_version"

		batch := &pgx.Batch{}
		for key, value := range o {
			batch.Queue(updateQueuedStateSqlStatement, value.Queued, value.QueuedStateVersion, key)
		}

		err := execBatch(ctx, tx, batch)
		if err != nil {
			return errors.WithStack(err)
		}
	case MarkJobSetsCancelRequested:
		cancelUser := nullableTrimmedString(o.cancelUser)
		for jobSetInfo, cancelDetails := range o.jobSets {
			// If cancelling both queued and leased jobs, avoid ANY([true,false]) redundancy
			if cancelDetails.cancelQueued && cancelDetails.cancelLeased {
				// Cancel all jobs regardless of queued state - more efficient
				err := queries.MarkJobsCancelRequestedBySet(
					ctx,
					schedulerdb.MarkJobsCancelRequestedBySetParams{
						Queue:        jobSetInfo.queue,
						JobSet:       jobSetInfo.jobSet,
						CancelUser:   cancelUser,
						CancelReason: nilIfEmpty(o.cancelReason),
					},
				)
				if err != nil {
					return errors.WithStack(err)
				}
			} else {
				// Cancel specific queued states
				queuedStatesToCancel := make([]bool, 0, 2)
				if cancelDetails.cancelQueued {
					queuedStatesToCancel = append(queuedStatesToCancel, true)
				}
				if cancelDetails.cancelLeased {
					queuedStatesToCancel = append(queuedStatesToCancel, false)
				}
				err := queries.MarkJobsCancelRequestedBySetAndQueuedState(
					ctx,
					schedulerdb.MarkJobsCancelRequestedBySetAndQueuedStateParams{
						Queue:        jobSetInfo.queue,
						JobSet:       jobSetInfo.jobSet,
						QueuedStates: queuedStatesToCancel,
						CancelUser:   cancelUser,
						CancelReason: nilIfEmpty(o.cancelReason),
					},
				)
				if err != nil {
					return errors.WithStack(err)
				}
			}
		}
	case MarkJobsCancelRequested:
		cancelUser := nullableTrimmedString(o.cancelUser)
		for key, value := range o.jobIds {
			params := schedulerdb.MarkJobsCancelRequestedByIdParams{
				Queue:        key.queue,
				JobSet:       key.jobSet,
				JobIds:       value,
				CancelUser:   cancelUser,
				CancelReason: nilIfEmpty(o.cancelReason),
			}
			err := queries.MarkJobsCancelRequestedById(ctx, params)
			if err != nil {
				return errors.WithStack(err)
			}
		}
	case MarkJobsCancelled:
		jobIds := maps.Keys(o)
		if err := queries.MarkJobsCancelledById(ctx, jobIds); err != nil {
			return errors.WithStack(err)
		}
		cancelTimes := make([]interface{}, 0, len(jobIds))
		canceled := make([]bool, 0, len(jobIds))
		for _, jobId := range jobIds {
			cancelTimes = append(cancelTimes, o[jobId])
			canceled = append(canceled, true)
		}
		sqlStmt := multiColumnRunsTerminatedUpdateStmt("job_id", "cancelled")
		// order of arguments is important. See multiColumnRunsTerminatedUpdateStmt function for details
		if _, err := tx.Exec(ctx, sqlStmt, jobIds, canceled, cancelTimes); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsForJobPreemptRequested:
		const batchSize = 5000
		preemptUser := nullableTrimmedString(o.preemptUser)
		markRunsPreemptRequestedSqlStatement := "UPDATE runs SET preempt_requested = true, preempt_reason = $1, preempt_user = $2 WHERE queue = $3 and job_set = $4 and job_id = ANY($5::text[]) and terminated = false"

		for key, preemptReason := range o.jobSets {
			// group by reason
			reasonToJobIds := make(map[string][]string)
			for jobId, reason := range preemptReason {
				reasonToJobIds[reason] = append(reasonToJobIds[reason], jobId)
			}

			// batch updates for jobs with the same reason
			batch := &pgx.Batch{}
			for reason, jobIds := range reasonToJobIds {
				for i := 0; i < len(jobIds); i += batchSize {
					end := min(i+batchSize, len(jobIds))
					jobIdBatch := jobIds[i:end]
					// Preemption is run-scoped and must only update runs.
					batch.Queue(markRunsPreemptRequestedSqlStatement, reason, preemptUser, key.queue, key.jobSet, jobIdBatch)
				}
			}

			err := execBatch(ctx, tx, batch)
			if err != nil {
				return errors.WithStack(err)
			}
		}
	case MarkJobsSucceeded:
		jobIds := maps.Keys(o)
		err := queries.MarkJobsSucceededById(ctx, jobIds)
		if err != nil {
			return errors.WithStack(err)
		}
	case MarkJobsFailed:
		jobIds := maps.Keys(o)
		err := queries.MarkJobsFailedById(ctx, jobIds)
		if err != nil {
			return errors.WithStack(err)
		}
	case *UpdateJobPriorities:
		reprioritiseUser := nullableTrimmedString(o.Requestor)
		err := queries.UpdateJobPriorityById(ctx, schedulerdb.UpdateJobPriorityByIdParams{
			Queue:            o.key.queue,
			JobSet:           o.key.jobSet,
			Priority:         o.key.Priority,
			JobIds:           slices.Unique(o.jobIds),
			ReprioritiseUser: reprioritiseUser,
		})
		if err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsSucceeded:
		successTimes := make([]interface{}, 0, len(o))
		succeeded := make([]bool, 0, len(o))
		runIds := make([]string, 0, len(o))
		for runId, success := range o {
			successTimes = append(successTimes, success.Time)
			runIds = append(runIds, runId)
			succeeded = append(succeeded, true)
		}
		sqlStmt := multiColumnRunsTerminatedUpdateStmt("run_id", "succeeded")
		// order of arguments is important. See multiColumnRunsTerminatedUpdateStmt function for details
		if _, err := tx.Exec(ctx, sqlStmt, runIds, succeeded, successTimes); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsFailed:
		runIds := make([]string, 0, len(o))
		failTimes := make([]interface{}, 0, len(o))
		failed := make([]bool, 0, len(o))
		returned := make([]string, 0)
		runAttempted := make([]string, 0)
		for k, v := range o {
			runIds = append(runIds, k)
			failTimes = append(failTimes, v.FailureTime)
			failed = append(failed, true)
			if v.LeaseReturned {
				returned = append(returned, k)
			}
			if v.RunAttempted {
				runAttempted = append(runAttempted, k)
			}
		}
		sqlStmt := multiColumnRunsTerminatedUpdateStmt("run_id", "failed")
		// order of arguments is important. See multiColumnRunsTerminatedUpdateStmt function for details
		if _, err := tx.Exec(ctx, sqlStmt, runIds, failed, failTimes); err != nil {
			return errors.WithStack(err)
		}

		if err := queries.MarkJobRunsReturnedById(ctx, returned); err != nil {
			return errors.WithStack(err)
		}
		if err := queries.MarkJobRunsAttemptedById(ctx, runAttempted); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsRunning:
		runIds := make([]string, 0, len(o))
		runningTimes := make([]interface{}, 0, len(o))
		running := make([]bool, 0, len(o))
		for runId, runningTime := range o {
			runIds = append(runIds, runId)
			runningTimes = append(runningTimes, runningTime)
			running = append(running, true)
		}
		sqlStmt := multiColumnRunsUpdateStmt("run_id", "running", "running_timestamp")
		// order of arguments is important. See multiColumnRunsUpdateStmt function for details
		if _, err := tx.Exec(ctx, sqlStmt, runIds, running, runningTimes); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsPending:
		runIds := make([]string, 0, len(o))
		pendingTimes := make([]interface{}, 0, len(o))
		pending := make([]bool, 0, len(o))
		for runId, pendingTime := range o {
			runIds = append(runIds, runId)
			pendingTimes = append(pendingTimes, pendingTime)
			pending = append(pending, true)
		}
		sqlStmt := multiColumnRunsUpdateStmt("run_id", "pending", "pending_timestamp")
		if _, err := tx.Exec(ctx, sqlStmt, runIds, pending, pendingTimes); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsPreempted:
		runIds := make([]string, 0, len(o))
		preemptedTimes := make([]interface{}, 0, len(o))
		preempted := make([]bool, 0, len(o))
		for runId, preemptedTime := range o {
			runIds = append(runIds, runId)
			preemptedTimes = append(preemptedTimes, preemptedTime)
			preempted = append(preempted, true)
		}
		sqlStmt := multiColumnRunsUpdateStmt("run_id", "preempted", "preempted_timestamp")
		if _, err := tx.Exec(ctx, sqlStmt, runIds, preempted, preemptedTimes); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsStopRequested:
		runIds := make([]string, 0, len(o))
		stopRequests := make([][]byte, 0, len(o))
		for runId, stopRequest := range o {
			runIds = append(runIds, runId)
			stopRequests = append(stopRequests, stopRequest)
		}
		// The first stop request of a run wins, so a request that a new leader emits again changes nothing.
		sqlStmt := `update runs set stop_request = runs_temp.stop_request
	from (select * from unnest($1::text[], $2::bytea[])) as runs_temp(run_id, stop_request)
	where runs.run_id = runs_temp.run_id and runs.stop_request is null;`
		if _, err := tx.Exec(ctx, sqlStmt, runIds, stopRequests); err != nil {
			return errors.WithStack(err)
		}
	case MarkRunsStopped:
		runIds := make([]string, 0, len(o))
		stopTimes := make([]time.Time, 0, len(o))
		for runId, stop := range o {
			runIds = append(runIds, runId)
			stopTimes = append(stopTimes, stop.Time)
		}
		// A second detection of a stop, or a stop after the run ended, keeps the first end time.
		sqlStmt := `update runs set terminated_timestamp = runs_temp.terminated_timestamp
	from (select * from unnest($1::text[], $2::timestamptz[])) as runs_temp(run_id, terminated_timestamp)
	where runs.run_id = runs_temp.run_id and runs.terminated_timestamp is null;`
		if _, err := tx.Exec(ctx, sqlStmt, runIds, stopTimes); err != nil {
			return errors.WithStack(err)
		}
	case InsertJobRunErrors:
		records := make([]any, len(o))
		i := 0
		for _, v := range o {
			records[i] = *v
			i++
		}
		return database.Upsert(ctx, tx, "job_run_errors", records)
	case *InsertPartitionMarker:
		for _, marker := range o.markers {
			err := queries.InsertMarker(ctx, schedulerdb.InsertMarkerParams{
				GroupID:     marker.GroupID,
				PartitionID: marker.PartitionID,
				Created:     marker.Created,
			})
			if err != nil {
				return errors.Wrapf(err, "error inserting partition marker")
			}
		}
		return nil
	case MarkJobsValidated:
		markValidatedSqlStatement := `UPDATE jobs SET validated = true, pools = $1 WHERE job_id = $2`
		batch := &pgx.Batch{}
		for key, value := range o {
			batch.Queue(markValidatedSqlStatement, value, key)
		}
		err := execBatch(ctx, tx, batch)
		if err != nil {
			return errors.WithStack(err)
		}
	case UpsertExecutorSettings:
		for _, settingsUpsert := range o {
			err := queries.UpsertExecutorSettings(ctx, schedulerdb.UpsertExecutorSettingsParams{
				ExecutorID:   settingsUpsert.ExecutorID,
				Cordoned:     settingsUpsert.Cordoned,
				CordonReason: settingsUpsert.CordonReason,
				SetByUser:    settingsUpsert.SetByUser,
				SetAtTime:    settingsUpsert.SetAtTime,
			})
			if err != nil {
				return errors.Wrapf(err, "error upserting executor settings for %s", settingsUpsert.ExecutorID)
			}
		}
		return nil
	case DeleteExecutorSettings:
		for _, settingsUpsert := range o {
			err := queries.DeleteExecutorSettings(ctx, settingsUpsert.ExecutorID)
			if err != nil {
				return errors.Wrapf(err, "error deleting executor settings for %s", settingsUpsert.ExecutorID)
			}
		}
		return nil
	case DeleteExecutor:
		for _, executorDelete := range o {
			err := queries.DeleteExecutor(ctx, executorDelete.ExecutorID)
			if err != nil {
				return errors.Wrapf(err, "error deleting executor %s", executorDelete.ExecutorID)
			}
			ctx.Logger().WithFields(map[string]any{
				"requestor": executorDelete.Requestor,
				"executor":  executorDelete.ExecutorID,
			}).Info("ExecutorDelete applied executor delete; a live executor will re-register on its next lease request")
		}
		return nil
	case CancelExecutor:
		for executor, cancelRequest := range o {
			jobs, err := queries.SelectJobsByExecutorAndQueues(ctx, schedulerdb.SelectJobsByExecutorAndQueuesParams{
				Executor: executor,
				Queues:   cancelRequest.Queues,
				Pools:    cancelRequest.Pools,
			})
			if err != nil {
				return errors.Wrapf(err, "error cancelling jobs on executor %s by queue and priority class", executor)
			}

			if len(jobs) == 0 {
				continue
			}
			if len(cancelRequest.PriorityClasses) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, cancelRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs on executor %s by queue and priority class", executor)
				}
			}
			for _, requestCancelParams := range createMarkJobsCancelRequestedByIdParams(jobs, cancelRequest.Requestor, cancelReasonCancelOnExecutor) {
				err = queries.MarkJobsCancelRequestedById(ctx, *requestCancelParams)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs on executor %s by queue and priority class", executor)
				}
			}
		}
	case PreemptExecutor:
		for executor, preemptRequest := range o {
			jobs, err := queries.SelectJobsByExecutorAndQueues(ctx, schedulerdb.SelectJobsByExecutorAndQueuesParams{
				Executor: executor,
				Queues:   preemptRequest.Queues,
				Pools:    preemptRequest.Pools,
			})
			if err != nil {
				return errors.Wrapf(err, "error preempting jobs on executor %s by queue and priority class", executor)
			}
			if len(jobs) == 0 {
				continue
			}

			if len(preemptRequest.PriorityClasses) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, preemptRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs on executor %s by queue and priority class", executor)
				}
			}

			for _, requestPreemptParams := range createMarkJobRunsPreemptRequestedByJobIdParams(jobs, preemptRequest.Requestor) {
				err = queries.MarkJobRunsPreemptRequestedByJobId(ctx, *requestPreemptParams)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs on executor %s by queue and priority class", executor)
				}
			}
		}
	case PreemptNode:
		for nodeOnExecutor, preemptRequest := range o {
			jobs, err := queries.SelectJobsByNodeAndExecutorAndQueues(ctx, schedulerdb.SelectJobsByNodeAndExecutorAndQueuesParams{
				Node:     nodeOnExecutor.Node,
				Executor: nodeOnExecutor.Executor,
				Queues:   preemptRequest.Queues,
			})
			if err != nil {
				return errors.Wrapf(err, "error preempting jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
			}

			if len(preemptRequest.PriorityClasses) > 0 && len(jobs) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, preemptRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
				}
			}
			logCtx := ctx.Logger().WithFields(map[string]any{
				"requestor":       preemptRequest.Requestor,
				"node":            nodeOnExecutor.Node,
				"executor":        nodeOnExecutor.Executor,
				"queueCount":      loggedQueueCount(preemptRequest.Queues),
				"priorityClasses": preemptRequest.PriorityClasses,
			})
			if len(jobs) == 0 {
				logCtx.Warn("PreemptOnNode matched no active jobs; nothing to preempt")
				continue
			}

			for _, requestPreemptParams := range createMarkJobRunsPreemptRequestedByJobIdParams(jobs, preemptRequest.Requestor) {
				err = queries.MarkJobRunsPreemptRequestedByJobId(ctx, *requestPreemptParams)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
				}
			}

			logCtx.WithFields(map[string]any{
				"jobCount": len(jobs),
				"jobIds":   slices.Map(jobs, func(job schedulerdb.Job) string { return job.JobID }),
			}).Info("PreemptOnNode marked runs preempt-requested")
		}
	case CancelNode:
		for nodeOnExecutor, cancelRequest := range o {
			jobs, err := queries.SelectJobsByNodeAndExecutorAndQueues(ctx, schedulerdb.SelectJobsByNodeAndExecutorAndQueuesParams{
				Node:     nodeOnExecutor.Node,
				Executor: nodeOnExecutor.Executor,
				Queues:   cancelRequest.Queues,
			})
			if err != nil {
				return errors.Wrapf(err, "error cancelling jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
			}

			if len(cancelRequest.PriorityClasses) > 0 && len(jobs) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, cancelRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
				}
			}
			logCtx := ctx.Logger().WithFields(map[string]any{
				"requestor":       cancelRequest.Requestor,
				"node":            nodeOnExecutor.Node,
				"executor":        nodeOnExecutor.Executor,
				"queueCount":      loggedQueueCount(cancelRequest.Queues),
				"priorityClasses": cancelRequest.PriorityClasses,
			})
			if len(jobs) == 0 {
				logCtx.Warn("CancelOnNode matched no active jobs; nothing to cancel")
				continue
			}

			for _, requestCancelParams := range createMarkJobsCancelRequestedByIdParams(jobs, cancelRequest.Requestor, cancelReasonCancelOnNode) {
				err = queries.MarkJobsCancelRequestedById(ctx, *requestCancelParams)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs on node %s on executor %s by queue and priority class", nodeOnExecutor.Node, nodeOnExecutor.Executor)
				}
			}

			logCtx.WithFields(map[string]any{
				"jobCount": len(jobs),
				"jobIds":   slices.Map(jobs, func(job schedulerdb.Job) string { return job.JobID }),
			}).Info("CancelOnNode marked jobs cancel-requested")
		}

	case CancelQueue:
		for _, cancelRequest := range o {
			jobs, err := s.selectAllJobsByQueueAndJobState(ctx, queries, cancelRequest.Name, cancelRequest.JobStates, cancelRequest.Pools)
			if err != nil {
				return errors.Wrapf(err, "error cancelling jobs by queue, job state and priority class")
			}
			if len(cancelRequest.PriorityClasses) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, cancelRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs by queue, job state and priority class")
				}
			}
			for _, requestCancelParams := range createMarkJobsCancelRequestedByIdParams(jobs, cancelRequest.Requestor, cancelReasonCancelOnQueue) {
				err = queries.MarkJobsCancelRequestedById(ctx, *requestCancelParams)
				if err != nil {
					return errors.Wrapf(err, "error cancelling jobs by queue, job state and priority class")
				}
			}
		}
	case PreemptQueue:
		for _, preemptRequest := range o {
			// Only allocated jobs can be preempted
			jobStates := []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_LEASED, controlplaneevents.ActiveJobState_PENDING, controlplaneevents.ActiveJobState_RUNNING}
			jobs, err := s.selectAllJobsByQueueAndJobState(ctx, queries, preemptRequest.Name, jobStates, preemptRequest.Pools)
			if err != nil {
				return errors.Wrapf(err, "error preempting jobs by queue, job state and priority class")
			}
			if len(preemptRequest.PriorityClasses) > 0 {
				jobs, err = filterJobsByPriorityClasses(jobs, preemptRequest.PriorityClasses)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs by queue, job state and priority class")
				}
			}
			for _, requestPreemptParams := range createMarkJobRunsPreemptRequestedByJobIdParams(jobs, preemptRequest.Requestor) {
				err = queries.MarkJobRunsPreemptRequestedByJobId(ctx, *requestPreemptParams)
				if err != nil {
					return errors.Wrapf(err, "error preempting jobs by queue, job state and priority class")
				}
			}
		}
	default:
		return errors.Errorf("received unexpected op %+v", op)
	}
	return nil
}

func (s *SchedulerDb) selectAllJobsByQueueAndJobState(ctx *armadacontext.Context, queries *schedulerdb.Queries, queue string, jobStates []controlplaneevents.ActiveJobState, pools []string) ([]schedulerdb.Job, error) {
	items := []schedulerdb.Job{}
	for _, state := range jobStates {
		var jobs []schedulerdb.Job
		var err error
		switch state {
		case controlplaneevents.ActiveJobState_QUEUED:
			jobs, err = queries.SelectQueuedJobsByQueue(ctx, schedulerdb.SelectQueuedJobsByQueueParams{
				Queue: []string{queue},
				Pools: pools,
			})
		case controlplaneevents.ActiveJobState_LEASED:
			jobs, err = queries.SelectLeasedJobsByQueue(ctx, schedulerdb.SelectLeasedJobsByQueueParams{
				Queue: []string{queue},
				Pools: pools,
			})
		case controlplaneevents.ActiveJobState_PENDING:
			jobs, err = queries.SelectPendingJobsByQueue(ctx, schedulerdb.SelectPendingJobsByQueueParams{
				Queue: []string{queue},
				Pools: pools,
			})
		case controlplaneevents.ActiveJobState_RUNNING:
			jobs, err = queries.SelectRunningJobsByQueue(ctx, schedulerdb.SelectRunningJobsByQueueParams{
				Queue: []string{queue},
				Pools: pools,
			})
		default:
			return nil, fmt.Errorf("unknown active job state %+v", state)
		}

		if err != nil {
			return nil, fmt.Errorf("unable to select jobs by queue and job state: %s", err)
		}
		items = append(items, jobs...)
	}
	return items, nil
}

// createMarkJobCancelRequestedById returns []*schedulerdb.MarkJobsCancelRequestedByIdParams for the specified jobs such
// that no two MarkJobsCancelRequestedByIdParams are for the same queue and jobset.
// reason records which control-plane path initiated the cancellation (e.g. "cancelled by CancelOnQueue")
// so the persisted cancel_reason reflects the origin.
func createMarkJobsCancelRequestedByIdParams(jobs []schedulerdb.Job, cancelUser string, reason string) []*schedulerdb.MarkJobsCancelRequestedByIdParams {
	result := make([]*schedulerdb.MarkJobsCancelRequestedByIdParams, 0)
	mapping := map[string]map[string]*schedulerdb.MarkJobsCancelRequestedByIdParams{}
	normalizedCancelUser := nullableTrimmedString(cancelUser)
	cancelReason := nilIfEmpty(reason)
	for _, job := range jobs {
		if _, ok := mapping[job.Queue]; !ok {
			mapping[job.Queue] = map[string]*schedulerdb.MarkJobsCancelRequestedByIdParams{}
		}
		if _, ok := mapping[job.Queue][job.JobSet]; !ok {
			mapping[job.Queue][job.JobSet] = &schedulerdb.MarkJobsCancelRequestedByIdParams{
				Queue:        job.Queue,
				JobSet:       job.JobSet,
				JobIds:       make([]string, 0),
				CancelUser:   normalizedCancelUser,
				CancelReason: cancelReason,
			}
			result = append(result, mapping[job.Queue][job.JobSet])
		}

		mapping[job.Queue][job.JobSet].JobIds = append(mapping[job.Queue][job.JobSet].JobIds, job.JobID)
	}

	return result
}

// nilIfEmpty returns nil for an empty string so that an empty string is written as SQL null rather
// than a non-null empty string. This matters because MarkJobsCancelRequestedById preserves the
// first non-null cancel_user/cancel_reason.
func nilIfEmpty(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func nullableTrimmedString(value string) *string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

// createMarkJobRunsPreemptRequestedByJobIdParams returns []schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams for the specified jobs such
// that no two MarkJobRunsPreemptRequestedByJobIdParams are for the same queue and jobset.
func createMarkJobRunsPreemptRequestedByJobIdParams(jobs []schedulerdb.Job, preemptUser string) []*schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams {
	result := make([]*schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams, 0)
	mapping := map[string]map[string]*schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams{}
	for _, job := range jobs {
		if _, ok := mapping[job.Queue]; !ok {
			mapping[job.Queue] = map[string]*schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams{}
		}
		if _, ok := mapping[job.Queue][job.JobSet]; !ok {
			mapping[job.Queue][job.JobSet] = &schedulerdb.MarkJobRunsPreemptRequestedByJobIdParams{
				PreemptUser:   nullableTrimmedString(preemptUser),
				PreemptReason: nil,
				Queue:         job.Queue,
				JobSet:        job.JobSet,
				JobIds:        make([]string, 0),
			}
			result = append(result, mapping[job.Queue][job.JobSet])
		}

		mapping[job.Queue][job.JobSet].JobIds = append(mapping[job.Queue][job.JobSet].JobIds, job.JobID)
	}

	return result
}

func jobInPriorityClasses(priorityClasses []string) func(schedulerdb.Job) (bool, error) {
	priorityClassMap := map[string]bool{}
	for _, priorityClass := range priorityClasses {
		priorityClassMap[priorityClass] = true
	}
	return func(job schedulerdb.Job) (bool, error) {
		schedulingInfo := &schedulerobjects.JobSchedulingInfo{}
		if err := proto.Unmarshal(job.SchedulingInfo, schedulingInfo); err != nil {
			err = errors.Wrapf(err, "error unmarshalling scheduling info for job %s", job.JobID)
			return false, err
		}

		_, ok := priorityClassMap[schedulingInfo.PriorityClassName]
		return ok, nil
	}
}

// getLockKey is a local method to determine a lock key for the provided set of operations. An error will be returned
// if the operations don't have an associated lock key. Currently, only jobSet events require locking as they rely
// on row sequence numbers being monotonically increasing.
func getLockKey(operations []DbOperation) (int, error) {
	for _, op := range operations {
		if op.GetOperation() == JobDataImpactingOperation {
			return JobSetEventsLockKey, nil
		}
	}
	return InvalidLockKey, errors.Errorf("provided operations do not require locking")
}

func execBatch(ctx *armadacontext.Context, tx pgx.Tx, batch *pgx.Batch) error {
	result := tx.SendBatch(ctx, batch)
	for i := 0; i < batch.Len(); i++ {
		if _, err := result.Exec(); err != nil {
			return err
		}
	}
	return result.Close()
}

func multiColumnRunsUpdateStmt(id, phaseColumn, timeStampColumn string) string {
	return fmt.Sprintf(`update runs set
	%[2]v = runs_temp.%[2]v,
	%[3]v = runs_temp.%[3]v
	from (select * from unnest($1::%[4]v[], $2::boolean[] ,$3::timestamptz[]))
	as runs_temp(%[1]v, %[2]v, %[3]v)
	where runs.%[1]v = runs_temp.%[1]v;`,
		id, phaseColumn, timeStampColumn, "text")
}

// multiColumnRunsTerminatedUpdateStmt is multiColumnRunsUpdateStmt for a terminal phase. It keeps an
// existing terminated_timestamp, because the first end time of a run is the time that its pod stopped.
func multiColumnRunsTerminatedUpdateStmt(id, phaseColumn string) string {
	return fmt.Sprintf(`update runs set
	%[2]v = runs_temp.%[2]v,
	terminated_timestamp = coalesce(runs.terminated_timestamp, runs_temp.terminated_timestamp)
	from (select * from unnest($1::%[3]v[], $2::boolean[] ,$3::timestamptz[]))
	as runs_temp(%[1]v, %[2]v, terminated_timestamp)
	where runs.%[1]v = runs_temp.%[1]v;`,
		id, phaseColumn, "text")
}

func loggedQueueCount(queues []string) any {
	if len(queues) == 0 {
		return "all"
	}
	return len(queues)
}

func filterJobsByPriorityClasses(jobs []schedulerdb.Job, priorityClasses []string) ([]schedulerdb.Job, error) {
	if len(priorityClasses) == 0 {
		return jobs, nil
	}
	inPriorityClasses := jobInPriorityClasses(priorityClasses)
	filteredJobs := make([]schedulerdb.Job, 0)
	for _, job := range jobs {
		ok, err := inPriorityClasses(job)
		if err != nil {
			return nil, errors.Wrapf(err, "error filtering jobs by priority class")
		}
		if ok {
			filteredJobs = append(filteredJobs, job)
		}
	}
	return filteredJobs, nil
}
