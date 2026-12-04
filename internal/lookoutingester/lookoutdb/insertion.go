package lookoutdb

import (
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	commonmetrics "github.com/armadaproject/armada/internal/common/ingest/metrics"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/lookoutingester/metrics"
	"github.com/armadaproject/armada/internal/lookoutingester/model"
)

type LookoutDb struct {
	db          *pgxpool.Pool
	metrics     *metrics.Metrics
	maxBackoff  int
	maxRetries  int
	fatalErrors []*regexp.Regexp
}

func NewLookoutDb(db *pgxpool.Pool, fatalErrors []*regexp.Regexp, metrics *metrics.Metrics, maxBackoff int, maxRetries int) *LookoutDb {
	return &LookoutDb{
		db:          db,
		metrics:     metrics,
		maxBackoff:  maxBackoff,
		maxRetries:  maxRetries,
		fatalErrors: fatalErrors,
	}
}

// Store updates the lookout database according to the supplied InstructionSet.
// The updates are applied in the following order:
// * New Job Creations
// * Job Updates, New Job Creations, New User Annotations
// * Job Run Updates
// In each case we first try to batch insert the rows using the postgres copy protocol. If this
// fails then we try a slower, serial insert and discard any rows that cannot be inserted.
//
// If the context is cancelled (e.g. ingester shutdown) Store returns the cancellation error
// rather than silently dropping the remaining work. Callers must rely on this to decide
// whether to ack the underlying Pulsar messages: ack only on a nil return, otherwise the
// affected messages must be left for redelivery to avoid jobs becoming zombies in Lookout.
func (l *LookoutDb) Store(ctx *armadacontext.Context, instructions *model.InstructionSet) error {
	// We might have multiple updates for the same job or job run
	// These can be conflated to help performance
	jobsToUpdate := conflateJobUpdates(instructions.JobsToUpdate)
	jobRunsToUpdate := conflateJobRunUpdates(instructions.JobRunsToUpdate)
	jobRunInfosToCreate := conflateJobRunInfos(instructions.JobRunInfosToCreate)

	numRowsToChange := len(instructions.JobsToCreate) + len(jobsToUpdate) + len(instructions.JobRunsToCreate) +
		len(jobRunsToUpdate) + len(instructions.JobErrorsToCreate) + len(jobRunInfosToCreate)

	start := time.Now()
	// Jobs need to be ingested first as other updates may reference these
	jobIngestionGroup, jobIngestionCtx := armadacontext.ErrGroup(ctx)
	jobIngestionGroup.Go(func() error {
		return l.CreateJobs(jobIngestionCtx, instructions.JobsToCreate)
	})
	jobIngestionGroup.Go(func() error {
		return l.CreateJobSpecs(jobIngestionCtx, instructions.JobsToCreate)
	})
	if err := jobIngestionGroup.Wait(); err != nil {
		return err
	}

	// Now we can do job updates, annotations and new job runs
	jobUpdateGroup, jobUpdateCtx := armadacontext.ErrGroup(ctx)
	jobUpdateGroup.Go(func() error {
		return l.UpdateJobs(jobUpdateCtx, jobsToUpdate)
	})
	jobUpdateGroup.Go(func() error {
		return l.CreateJobRuns(jobUpdateCtx, instructions.JobRunsToCreate)
	})
	jobUpdateGroup.Go(func() error {
		return l.CreateJobErrors(jobUpdateCtx, instructions.JobErrorsToCreate)
	})
	jobUpdateGroup.Go(func() error {
		return l.CreateJobRunInfos(jobUpdateCtx, jobRunInfosToCreate)
	})
	if err := jobUpdateGroup.Wait(); err != nil {
		return err
	}

	// Finally, we can update the job runs
	if err := l.UpdateJobRuns(ctx, jobRunsToUpdate); err != nil {
		return err
	}

	taken := time.Since(start)
	if numRowsToChange != 0 && taken != 0 {
		l.metrics.RecordAvRowChangeTime(numRowsToChange, taken)
	}
	return nil
}

func (l *LookoutDb) CreateJobs(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.CreateJobsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Creating jobs via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.CreateJobsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job", commonmetrics.DBOperationInsert, len(instructions), taken)
	l.metrics.RecordRowsChange("job", commonmetrics.DBOperationInsert, len(instructions))
	log.Infof("Inserted %d jobs in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) CreateJobSpecs(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.CreateJobSpecsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Creating job specs via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.CreateJobSpecsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job_spec", commonmetrics.DBOperationInsert, len(instructions), taken)
	l.metrics.RecordRowsChange("job_spec", commonmetrics.DBOperationInsert, len(instructions))
	log.Infof("Inserted %d job specs in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) UpdateJobs(ctx *armadacontext.Context, instructions []*model.UpdateJobInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	instructions = l.filterEventsForTerminalJobs(ctx, l.db, instructions, l.metrics)
	err := l.UpdateJobsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Updating jobs via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.UpdateJobsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job", commonmetrics.DBOperationUpdate, len(instructions), taken)
	l.metrics.RecordRowsChange("job", commonmetrics.DBOperationUpdate, len(instructions))
	l.recordStateUpdates(instructions)
	log.Infof("Updated %d jobs in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) CreateJobRuns(ctx *armadacontext.Context, instructions []*model.CreateJobRunInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.CreateJobRunsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Creating job runs via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.CreateJobRunsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job_run", commonmetrics.DBOperationInsert, len(instructions), taken)
	l.metrics.RecordRowsChange("job_run", commonmetrics.DBOperationInsert, len(instructions))
	log.Infof("Inserted %d job runs in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) UpdateJobRuns(ctx *armadacontext.Context, instructions []*model.UpdateJobRunInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.UpdateJobRunsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Updating job runs via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.UpdateJobRunsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job_run", commonmetrics.DBOperationUpdate, len(instructions), taken)
	l.metrics.RecordRowsChange("job_run", commonmetrics.DBOperationUpdate, len(instructions))
	log.Infof("Updated %d job runs in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) recordStateUpdates(instructions []*model.UpdateJobInstruction) {
	counts := make(map[string]int)
	for _, instruction := range instructions {
		if instruction.State == nil {
			continue
		}
		switch *instruction.State {
		case lookout.JobQueuedOrdinal:
			counts["queued"]++
		case lookout.JobPendingOrdinal:
			counts["pending"]++
		case lookout.JobRunningOrdinal:
			counts["running"]++
		case lookout.JobLeasedOrdinal:
			counts["leased"]++
		case lookout.JobSucceededOrdinal:
			counts["succeeded"]++
		case lookout.JobFailedOrdinal:
			counts["failed"]++
		case lookout.JobCancelledOrdinal:
			counts["cancelled"]++
		case lookout.JobPreemptedOrdinal:
			counts["preempted"]++
		case lookout.JobRejectedOrdinal:
			counts["rejected"]++
		}
	}
	for state, count := range counts {
		l.metrics.RecordStateUpdates(state, count)
	}
}

func (l *LookoutDb) CreateJobErrors(ctx *armadacontext.Context, instructions []*model.CreateJobErrorInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.CreateJobErrorsBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Creating job errors via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.CreateJobErrorsScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job_error", commonmetrics.DBOperationInsert, len(instructions), taken)
	l.metrics.RecordRowsChange("job_error", commonmetrics.DBOperationInsert, len(instructions))
	log.Infof("Inserted %d job errors in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) CreateJobRunInfos(ctx *armadacontext.Context, instructions []*model.CreateJobRunInfoInstruction) error {
	if len(instructions) == 0 {
		return nil
	}
	start := time.Now()
	err := l.CreateJobRunInfosBatch(ctx, instructions)
	if err != nil {
		log.WithError(err).Warn("Creating job run infos via batch failed, will attempt to insert serially (this might be slow).")
		if scalarErr := l.CreateJobRunInfosScalar(ctx, instructions); scalarErr != nil {
			return scalarErr
		}
	}
	taken := time.Since(start)
	l.metrics.RecordAvRowChangeTimeByOperation("job_run_info", commonmetrics.DBOperationInsert, len(instructions), taken)
	l.metrics.RecordRowsChange("job_run_info", commonmetrics.DBOperationInsert, len(instructions))
	log.Infof("Inserted %d job run infos in %s", len(instructions), taken)
	return nil
}

func (l *LookoutDb) CreateJobsBatch(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	return l.withDatabaseRetryInsert(ctx, func() error {
		tmpTable := "job_create_tmp"

		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s
				(
					job_id 	                     varchar(32),
					queue                        varchar(512),
					owner                        varchar(512),
					namespace                    varchar(512),
					jobset                       varchar(1024),
					cpu                          bigint,
					memory                       bigint,
					ephemeral_storage            bigint,
					gpu                          bigint,
					priority                     bigint,
					submitted                    timestamp,
					state                        smallint,
					last_transition_time         timestamp,
					last_transition_time_seconds bigint,
					priority_class               varchar(63),
					annotations                  jsonb,
				    external_job_uri			 varchar(1024) NULL
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"job_id",
					"queue",
					"owner",
					"namespace",
					"jobset",
					"cpu",
					"memory",
					"ephemeral_storage",
					"gpu",
					"priority",
					"submitted",
					"state",
					"last_transition_time",
					"last_transition_time_seconds",
					"priority_class",
					"annotations",
					"external_job_uri",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return []interface{}{
						instructions[i].JobId,
						instructions[i].Queue,
						instructions[i].Owner,
						instructions[i].Namespace,
						instructions[i].JobSet,
						instructions[i].Cpu,
						instructions[i].Memory,
						instructions[i].EphemeralStorage,
						instructions[i].Gpu,
						instructions[i].Priority,
						instructions[i].Submitted,
						instructions[i].State,
						instructions[i].LastTransitionTime,
						instructions[i].LastTransitionTimeSeconds,
						instructions[i].PriorityClass,
						instructions[i].Annotations,
						instructions[i].ExternalJobUri,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`
					INSERT INTO job (
						job_id,
						queue,
						owner,
						namespace,
						jobset,
						cpu,
						memory,
						ephemeral_storage,
						gpu,
						priority,
						submitted,
						state,
						last_transition_time,
						last_transition_time_seconds,
						priority_class,
						annotations,
					    external_job_uri
					)
					SELECT
						tmp.job_id,
						tmp.queue,
						tmp.owner,
						tmp.namespace,
						tmp.jobset,
						tmp.cpu,
						tmp.memory,
						tmp.ephemeral_storage,
						tmp.gpu,
						tmp.priority,
						tmp.submitted,
						tmp.state,
						tmp.last_transition_time,
						tmp.last_transition_time_seconds,
						tmp.priority_class,
						tmp.annotations,
						tmp.external_job_uri
					FROM %s AS tmp
					WHERE NOT EXISTS (SELECT 1 FROM job j WHERE j.job_id = tmp.job_id)
					ON CONFLICT DO NOTHING`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		}

		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

// CreateJobsScalar will insert jobs one by one into the database.
//
// The Scalar* methods in this file all share the following error-handling policy:
//
//   - On context cancellation (e.g. ingester shutdown), bail out immediately and return
//     ctx.Err(). This propagates up through Store so the ingestion pipeline does not ack
//     the affected Pulsar messages, and they are re-processed on the next consumer start.
//     Without this, mid-batch shutdowns silently drop DB writes while the pipeline acks
//     the messages, leaving jobs as zombies in Lookout.
//
//   - On any other per-row error, log a warning and continue with the next row. This
//     prevents one poisoned row (e.g. malformed data the DB rejects as non-retryable)
//     from blocking the whole batch from being acked and stalling the ingester. Genuinely
//     fatal errors should be expressed via the fatalErrors regex list rather than handled
//     here.
func (l *LookoutDb) CreateJobsScalar(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	sqlStatement := `INSERT INTO job (
			job_id,
			queue,
			owner,
			namespace,
			jobset,
			cpu,
			memory,
			ephemeral_storage,
			gpu,
			priority,
			submitted,
			state,
			last_transition_time,
			last_transition_time_seconds,
			priority_class,
			annotations,
            external_job_uri
		)
		SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17
		WHERE NOT EXISTS (SELECT 1 FROM job j WHERE j.job_id = $1::varchar)
		ON CONFLICT DO NOTHING`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(
				ctx, sqlStatement,
				i.JobId,
				i.Queue,
				i.Owner,
				i.Namespace,
				i.JobSet,
				i.Cpu,
				i.Memory,
				i.EphemeralStorage,
				i.Gpu,
				i.Priority,
				i.Submitted,
				i.State,
				i.LastTransitionTime,
				i.LastTransitionTimeSeconds,
				i.PriorityClass,
				i.Annotations,
				i.ExternalJobUri,
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Create job for job %s, jobset %s failed", i.JobId, i.JobSet)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) UpdateJobsBatch(ctx *armadacontext.Context, instructions []*model.UpdateJobInstruction) error {
	return l.withDatabaseRetryInsert(ctx, func() error {
		tmpTable := "job_update_tmp"

		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					job_id                       varchar(32),
					priority                     bigint,
					state                        smallint,
					cancelled                    timestamp,
					last_transition_time         timestamp,
					last_transition_time_seconds bigint,
					duplicate                    bool,
					latest_run_id                varchar(36),
					cancel_reason                varchar(512),
					cancel_user                  varchar(512),
					preempt_user                 varchar(512),
					preempt_queue                varchar(512),
					preempt_jobset               varchar(1024),
					reprioritize_user            varchar(512)
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"job_id",
					"priority",
					"state",
					"cancelled",
					"last_transition_time",
					"last_transition_time_seconds",
					"duplicate",
					"latest_run_id",
					"cancel_reason",
					"cancel_user",
					"preempt_user",
					"preempt_queue",
					"preempt_jobset",
					"reprioritize_user",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					preemptQueue, preemptJobSet := preemptScopeArgs(instructions[i].PreemptScope)
					return []interface{}{
						instructions[i].JobId,
						instructions[i].Priority,
						instructions[i].State,
						instructions[i].Cancelled,
						instructions[i].LastTransitionTime,
						instructions[i].LastTransitionTimeSeconds,
						instructions[i].Duplicate,
						instructions[i].LatestRunId,
						instructions[i].CancelReason,
						instructions[i].CancelUser,
						instructions[i].PreemptUser,
						preemptQueue,
						preemptJobSet,
						instructions[i].ReprioritizeUser,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`UPDATE job
					SET
						priority                     = coalesce(tmp.priority, job.priority),
						state                        = coalesce(tmp.state, job.state),
						cancelled                    = coalesce(tmp.cancelled, job.cancelled),
						last_transition_time         = coalesce(tmp.last_transition_time, job.last_transition_time),
						last_transition_time_seconds = coalesce(tmp.last_transition_time_seconds, job.last_transition_time_seconds),
						duplicate                    = coalesce(tmp.duplicate, job.duplicate),
						latest_run_id                = coalesce(tmp.latest_run_id, job.latest_run_id),
						cancel_reason                = coalesce(job.cancel_reason, tmp.cancel_reason),
						cancel_user                  = coalesce(job.cancel_user, tmp.cancel_user),
						preempt_user                 = coalesce(job.preempt_user, CASE WHEN tmp.preempt_queue IS NULL OR (tmp.preempt_queue = job.queue AND tmp.preempt_jobset = job.jobset) THEN tmp.preempt_user END),
						reprioritize_user            = coalesce(tmp.reprioritize_user, job.reprioritize_user)
					FROM %s as tmp WHERE tmp.job_id = job.job_id`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationUpdate)
			}
			return err
		}

		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

// preemptScopeArgs returns the queue and job set that a preempt user is restricted to,
// or nils when it is not restricted.
func preemptScopeArgs(scope *model.JobScope) (*string, *string) {
	if scope == nil {
		return nil, nil
	}
	return &scope.Queue, &scope.JobSet
}

func (l *LookoutDb) UpdateJobsScalar(ctx *armadacontext.Context, instructions []*model.UpdateJobInstruction) error {
	sqlStatement := `UPDATE job
		SET
			priority                     = coalesce($2, priority),
			state                        = coalesce($3, state),
			cancelled                    = coalesce($4, cancelled),
			last_transition_time         = coalesce($5, job.last_transition_time),
			last_transition_time_seconds = coalesce($6, job.last_transition_time_seconds),
			duplicate                    = coalesce($7, duplicate),
			latest_run_id                = coalesce($8, job.latest_run_id),
			cancel_reason                = coalesce(job.cancel_reason, $9),
			cancel_user                  = coalesce(job.cancel_user, $10),
			preempt_user                 = coalesce(job.preempt_user, CASE WHEN $13::text IS NULL OR ($13 = job.queue AND $14 = job.jobset) THEN $11 END),
			reprioritize_user            = coalesce($12, job.reprioritize_user)
		WHERE job_id = $1`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			preemptQueue, preemptJobSet := preemptScopeArgs(i.PreemptScope)
			_, err := l.db.Exec(ctx, sqlStatement,
				i.JobId,
				i.Priority,
				i.State,
				i.Cancelled,
				i.LastTransitionTime,
				i.LastTransitionTimeSeconds,
				i.Duplicate,
				i.LatestRunId,
				i.CancelReason,
				i.CancelUser,
				i.PreemptUser,
				i.ReprioritizeUser,
				preemptQueue,
				preemptJobSet)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationUpdate)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Updating job %s failed", i.JobId)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) CreateJobSpecsBatch(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	return l.withDatabaseRetryInsert(ctx, func() error {
		tmpTable := "job_spec_create_tmp"

		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					job_id varchar(32),
					job_spec bytea
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"job_id",
					"job_spec",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return []interface{}{
						instructions[i].JobId,
						instructions[i].JobProto,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`
					INSERT INTO job_spec (
						job_id,
						job_spec
					) SELECT * from %s
					ON CONFLICT DO NOTHING`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		}

		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

func (l *LookoutDb) CreateJobSpecsScalar(ctx *armadacontext.Context, instructions []*model.CreateJobInstruction) error {
	sqlStatement := `INSERT INTO job_spec (
			job_id,
			job_spec
		)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(
				ctx, sqlStatement,
				i.JobId,
				i.JobProto,
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Create job spec for job %s, jobset %s failed", i.JobId, i.JobSet)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) CreateJobRunsBatch(ctx *armadacontext.Context, instructions []*model.CreateJobRunInstruction) error {
	return l.withDatabaseRetryInsert(ctx, func() error {
		tmpTable := "job_run_create_tmp"

		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					run_id            varchar(36),
					job_id            varchar(32),
					cluster           varchar(512),
					node              varchar(512),
					leased            timestamp,
					pending           timestamp,
					job_run_state     smallint,
					pool 		      text,
					ingress_addresses jsonb
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"run_id",
					"job_id",
					"cluster",
					"node",
					"leased",
					"pending",
					"job_run_state",
					"pool",
					"ingress_addresses",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return []interface{}{
						instructions[i].RunId,
						instructions[i].JobId,
						instructions[i].Cluster,
						instructions[i].Node,
						instructions[i].Leased,
						instructions[i].Pending,
						instructions[i].JobRunState,
						instructions[i].Pool,
						instructions[i].IngressAddresses,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`
					INSERT INTO job_run (
						run_id,
						job_id,
						cluster,
						node,
						leased,
						pending,
						job_run_state,
						pool,
						ingress_addresses
					) SELECT * from %s
					ON CONFLICT DO NOTHING`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		}
		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

func (l *LookoutDb) CreateJobRunsScalar(ctx *armadacontext.Context, instructions []*model.CreateJobRunInstruction) error {
	sqlStatement := `INSERT INTO job_run (
			run_id,
			job_id,
			cluster,
			node,
			leased,
			pending,
			job_run_state,
			pool,
			ingress_addresses)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT DO NOTHING`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(
				ctx, sqlStatement,
				i.RunId,
				i.JobId,
				i.Cluster,
				i.Node,
				i.Leased,
				i.Pending,
				i.JobRunState,
				i.Pool,
				i.IngressAddresses,
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Create job run for job %s, run %s failed", i.JobId, i.RunId)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) UpdateJobRunsBatch(ctx *armadacontext.Context, instructions []*model.UpdateJobRunInstruction) error {
	return l.withDatabaseRetryInsert(ctx, func() error {
		tmpTable := "job_run_update_tmp"

		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					run_id               varchar(36),
					node                 varchar(512),
					pod_name             varchar(253),
				    pending              timestamp,
					started              timestamp,
					finished             timestamp,
				    job_run_state        smallint,
					error                bytea,
					debug                bytea,
				    exit_code            int,
					ingress_addresses    jsonb,
					failure_category     varchar(63),
					failure_subcategory  varchar(63),
					scheduler_termination_reason jsonb
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"run_id",
					"node",
					"pod_name",
					"pending",
					"started",
					"finished",
					"job_run_state",
					"error",
					"debug",
					"exit_code",
					"ingress_addresses",
					"failure_category",
					"failure_subcategory",
					"scheduler_termination_reason",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return jobRunUpdateValues(instructions[i]), nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`UPDATE job_run
					SET
						node                 = coalesce(tmp.node, job_run.node),
						pod_name             = coalesce(tmp.pod_name, job_run.pod_name),
						pending              = coalesce(tmp.pending, job_run.pending),
						started              = coalesce(tmp.started, job_run.started),
						finished             = coalesce(tmp.finished, job_run.finished),
						job_run_state        = coalesce(tmp.job_run_state, job_run.job_run_state),
						error                = coalesce(tmp.error, job_run.error),
						debug                = coalesce(tmp.debug, job_run.debug),
						exit_code            = coalesce(tmp.exit_code, job_run.exit_code),
						ingress_addresses    = coalesce(tmp.ingress_addresses, job_run.ingress_addresses),
						failure_category     = coalesce(tmp.failure_category, job_run.failure_category),
						failure_subcategory  = coalesce(tmp.failure_subcategory, job_run.failure_subcategory),
						scheduler_termination_reason = coalesce(tmp.scheduler_termination_reason, job_run.scheduler_termination_reason)
					FROM %s as tmp where tmp.run_id = job_run.run_id`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationUpdate)
			}
			return err
		}

		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

// jobRunUpdateValues follows the COPY column and scalar parameter order.
func jobRunUpdateValues(i *model.UpdateJobRunInstruction) []interface{} {
	return []interface{}{
		i.RunId,
		i.Node,
		i.PodName,
		i.Pending,
		i.Started,
		i.Finished,
		i.JobRunState,
		i.Error,
		i.Debug,
		i.ExitCode,
		i.IngressAddresses,
		i.FailureCategory,
		i.FailureSubcategory,
		i.SchedulerTerminationReason,
	}
}

func (l *LookoutDb) UpdateJobRunsScalar(ctx *armadacontext.Context, instructions []*model.UpdateJobRunInstruction) error {
	sqlStatement := `UPDATE job_run
		SET
			node                 = coalesce($2, node),
			pod_name             = coalesce($3, pod_name),
			pending              = coalesce($4, pending),
			started              = coalesce($5, started),
			finished             = coalesce($6, finished),
			job_run_state        = coalesce($7, job_run_state),
			error                = coalesce($8, error),
			debug                = coalesce($9, debug),
			exit_code            = coalesce($10, exit_code),
			ingress_addresses    = coalesce($11, ingress_addresses),
			failure_category     = coalesce($12, failure_category),
			failure_subcategory  = coalesce($13, failure_subcategory),
			scheduler_termination_reason = coalesce($14, scheduler_termination_reason)
		WHERE run_id = $1`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(
				ctx, sqlStatement,
				jobRunUpdateValues(i)...,
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationUpdate)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Updating job run %s failed", i.RunId)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) CreateJobErrorsBatch(ctx *armadacontext.Context, instructions []*model.CreateJobErrorInstruction) error {
	tmpTable := "job_error_create_tmp"
	return l.withDatabaseRetryInsert(ctx, func() error {
		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					job_id varchar(32),
					error bytea
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"job_id",
					"error",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return []interface{}{
						instructions[i].JobId,
						instructions[i].Error,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`
					INSERT INTO job_error (
						job_id,
						error
					) SELECT * from %s
					ON CONFLICT DO NOTHING`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		}
		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

func (l *LookoutDb) CreateJobErrorsScalar(ctx *armadacontext.Context, instructions []*model.CreateJobErrorInstruction) error {
	sqlStatement := `INSERT INTO job_error (job_id, error)
		VALUES ($1, $2)
		ON CONFLICT DO NOTHING`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(ctx, sqlStatement,
				i.JobId,
				i.Error)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Create job error for job %s, failed", i.JobId)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func (l *LookoutDb) CreateJobRunInfosBatch(ctx *armadacontext.Context, instructions []*model.CreateJobRunInfoInstruction) error {
	tmpTable := "job_run_info_create_tmp"
	return l.withDatabaseRetryInsert(ctx, func() error {
		createTmp := func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, fmt.Sprintf(`
				CREATE TEMPORARY TABLE %s (
					run_id varchar(36),
					start_up_info jsonb
				) ON COMMIT DROP;`, tmpTable))
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationCreateTempTable)
			}
			return err
		}

		insertTmp := func(tx pgx.Tx) error {
			_, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{tmpTable},
				[]string{
					"run_id",
					"start_up_info",
				},
				pgx.CopyFromSlice(len(instructions), func(i int) ([]interface{}, error) {
					return []interface{}{
						instructions[i].RunId,
						instructions[i].StartUpInfo,
					}, nil
				}),
			)
			return err
		}

		copyToDest := func(tx pgx.Tx) error {
			_, err := tx.Exec(
				ctx,
				fmt.Sprintf(`
					INSERT INTO job_run_info (
						run_id,
						start_up_info
					) SELECT * from %s
					ON CONFLICT (run_id) DO UPDATE SET start_up_info = EXCLUDED.start_up_info`, tmpTable),
			)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		}
		return batchInsert(ctx, l.db, createTmp, insertTmp, copyToDest)
	})
}

func (l *LookoutDb) CreateJobRunInfosScalar(ctx *armadacontext.Context, instructions []*model.CreateJobRunInfoInstruction) error {
	sqlStatement := `INSERT INTO job_run_info (run_id, start_up_info)
		VALUES ($1, $2)
		ON CONFLICT (run_id) DO UPDATE SET start_up_info = EXCLUDED.start_up_info`
	for _, i := range instructions {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err := l.withDatabaseRetryInsert(ctx, func() error {
			_, err := l.db.Exec(ctx, sqlStatement,
				i.RunId,
				i.StartUpInfo)
			if err != nil {
				l.metrics.RecordDBError(commonmetrics.DBOperationInsert)
			}
			return err
		})
		if err != nil {
			log.WithError(err).Warnf("Create job run info for run %s, failed", i.RunId)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
	return nil
}

func batchInsert(ctx *armadacontext.Context, db *pgxpool.Pool, createTmp func(pgx.Tx) error,
	insertTmp func(pgx.Tx) error, copyToDest func(pgx.Tx) error,
) error {
	return pgx.BeginTxFunc(ctx, db, pgx.TxOptions{
		IsoLevel:       pgx.ReadCommitted,
		AccessMode:     pgx.ReadWrite,
		DeferrableMode: pgx.Deferrable,
	}, func(tx pgx.Tx) error {
		// Create a temporary table to hold the staging data
		err := createTmp(tx)
		if err != nil {
			return err
		}

		err = insertTmp(tx)
		if err != nil {
			return err
		}

		err = copyToDest(tx)
		if err != nil {
			return err
		}
		return nil
	})
}

func conflateJobUpdates(updates []*model.UpdateJobInstruction) []*model.UpdateJobInstruction {
	isTerminal := func(p *int32) bool {
		if p == nil {
			return false
		} else {
			return *p == lookout.JobFailedOrdinal ||
				*p == lookout.JobSucceededOrdinal ||
				*p == lookout.JobCancelledOrdinal ||
				*p == lookout.JobPreemptedOrdinal ||
				*p == lookout.JobRejectedOrdinal
		}
	}

	updatesById := make(map[string]*model.UpdateJobInstruction)
	for _, update := range updates {
		existing, ok := updatesById[update.JobId]
		if !ok {
			updatesById[update.JobId] = update
			continue
		}

		// Unfortunately once a job has reached a terminal state we still get state updates for it e.g. we can get an event to
		// say it's now "running".  We have to throw these away else we'll end up with a zombie job.
		//
		// Need to deal with preempted jobs separately
		// We could get a JobFailed event (or another terminal event) after a JobPreempted event,
		// but the job should still be marked as Preempted
		if !isTerminal(existing.State) || (update.State != nil && *update.State == lookout.JobPreemptedOrdinal) {
			if update.Priority != nil {
				existing.Priority = update.Priority
			}
			if update.State != nil {
				existing.State = update.State
			}
			if update.Cancelled != nil {
				existing.Cancelled = update.Cancelled
			}
			if update.LastTransitionTime != nil {
				existing.LastTransitionTime = update.LastTransitionTime
			}
			if update.LastTransitionTimeSeconds != nil {
				existing.LastTransitionTimeSeconds = update.LastTransitionTimeSeconds
			}
			if update.Duplicate != nil {
				existing.Duplicate = update.Duplicate
			}
			if update.LatestRunId != nil {
				existing.LatestRunId = update.LatestRunId
			}
		}
		if update.CancelReason != nil {
			existing.CancelReason = update.CancelReason
		}
		if update.CancelUser != nil {
			existing.CancelUser = update.CancelUser
		}
		if update.PreemptUser != nil {
			existing.PreemptUser = update.PreemptUser
			existing.PreemptScope = update.PreemptScope
		}
		if update.ReprioritizeUser != nil {
			existing.ReprioritizeUser = update.ReprioritizeUser
		}
	}

	conflated := make([]*model.UpdateJobInstruction, 0, len(updatesById))
	// TODO: it turns out that iteration over a map in go yields a different key order each time!
	// This means that that slice outputted by this function (and the one below) will have a random order
	// This isn't a problem as such for the database but does mean that reproducing errors etc will be hard
	for _, v := range updatesById {
		conflated = append(conflated, v)
	}
	return conflated
}

// conflateJobRunInfos keeps only the latest instruction for each run, as postgres rejects an
// ON CONFLICT DO UPDATE that affects the same row twice in one statement.
func conflateJobRunInfos(infos []*model.CreateJobRunInfoInstruction) []*model.CreateJobRunInfoInstruction {
	latestIndexByRunId := make(map[string]int, len(infos))
	for i, info := range infos {
		latestIndexByRunId[info.RunId] = i
	}
	conflated := make([]*model.CreateJobRunInfoInstruction, 0, len(latestIndexByRunId))
	for i, info := range infos {
		if latestIndexByRunId[info.RunId] == i {
			conflated = append(conflated, info)
		}
	}
	return conflated
}

func conflateJobRunUpdates(updates []*model.UpdateJobRunInstruction) []*model.UpdateJobRunInstruction {
	updatesById := make(map[string]*model.UpdateJobRunInstruction)
	for _, update := range updates {
		existing, ok := updatesById[update.RunId]
		if ok {
			if update.Node != nil {
				existing.Node = update.Node
			}
			if update.PodName != nil {
				existing.PodName = update.PodName
			}
			if update.Started != nil {
				existing.Started = update.Started
			}
			if update.Finished != nil {
				existing.Finished = update.Finished
			}
			if update.Error != nil {
				existing.Error = update.Error
			}
			if update.Debug != nil {
				existing.Debug = update.Debug
			}
			if update.JobRunState != nil {
				existing.JobRunState = update.JobRunState
			}
			if update.ExitCode != nil {
				existing.ExitCode = update.ExitCode
			}
			if update.IngressAddresses != nil {
				existing.IngressAddresses = update.IngressAddresses
			}
			if update.FailureCategory != nil {
				existing.FailureCategory = update.FailureCategory
			}
			if update.FailureSubcategory != nil {
				existing.FailureSubcategory = update.FailureSubcategory
			}
			if update.SchedulerTerminationReason != nil {
				existing.SchedulerTerminationReason = update.SchedulerTerminationReason
			}
		} else {
			updatesById[update.RunId] = update
		}
	}

	conflated := make([]*model.UpdateJobRunInstruction, 0, len(updatesById))
	for _, v := range updatesById {
		conflated = append(conflated, v)
	}
	return conflated
}

// updateInstructionsForJob is used in filterEventsForTerminalJobs, and records a list of job updates for a single job,
// along with whether it contains an instruction corresponding to a JobPreempted event.
type updateInstructionsForJob struct {
	instructions      []*model.UpdateJobInstruction
	containsPreempted bool
}

// filterEventsForTerminalJobs queries the database for any jobs that are in a terminal state and removes them from the list of
// instructions.  This is necessary because Armada will generate event statuses even for jobs that have reached a terminal state
// The proper solution here is to make it so once a job is terminal, no more events are generated for it, but until
// that day we have to manually filter them out here.
// NOTE: this function will retry querying the database for as long as possible in order to determine which jobs are
// in the terminal state.  If, however, the database returns a non-retryable error it will give up and simply not
// filter out any events as the job state is undetermined.
func (l *LookoutDb) filterEventsForTerminalJobs(
	ctx *armadacontext.Context,
	db *pgxpool.Pool,
	instructions []*model.UpdateJobInstruction,
	m *metrics.Metrics,
) []*model.UpdateJobInstruction {
	jobIds := make([]string, len(instructions))
	for i, instruction := range instructions {
		jobIds[i] = instruction.JobId
	}
	queryStart := time.Now()
	rowsRaw, err := l.withDatabaseRetryQuery(ctx, func() (interface{}, error) {
		terminalStates := []int{
			lookout.JobSucceededOrdinal,
			lookout.JobFailedOrdinal,
			lookout.JobCancelledOrdinal,
			lookout.JobPreemptedOrdinal,
			lookout.JobRejectedOrdinal,
		}
		return db.Query(ctx, "SELECT DISTINCT job_id, state FROM JOB where state = any($1) AND job_id = any($2)", terminalStates, jobIds)
	})
	if err != nil {
		m.RecordDBError(commonmetrics.DBOperationRead)
		log.WithError(err).Warnf("Cannot retrieve job state from the database- Cancelled jobs may not be filtered out")
		return instructions
	}
	rows := rowsRaw.(pgx.Rows)

	terminalJobs := make(map[string]int)
	for rows.Next() {
		jobId := ""
		var state int16
		err := rows.Scan(&jobId, &state)
		if err != nil {
			log.WithError(err).Warnf("Cannot retrieve jobId from row. Terminal jobs will not be filtered out")
		} else {
			terminalJobs[jobId] = int(state)
		}
	}
	log.Infof("Lookup of terminal states for %d jobs took %s and returned  %d results", len(instructions), time.Since(queryStart), len(terminalJobs))

	if len(terminalJobs) > 0 {
		jobInstructionMap := make(map[string]*updateInstructionsForJob)
		for _, instruction := range instructions {
			data, ok := jobInstructionMap[instruction.JobId]
			if !ok {
				data = &updateInstructionsForJob{
					instructions:      []*model.UpdateJobInstruction{},
					containsPreempted: false,
				}
				jobInstructionMap[instruction.JobId] = data
			}
			data.instructions = append(data.instructions, instruction)
			data.containsPreempted = data.containsPreempted || instruction.State != nil && *instruction.State == lookout.JobPreemptedOrdinal
		}

		var filtered []*model.UpdateJobInstruction
		for jobId, updateInstructions := range jobInstructionMap {
			state, ok := terminalJobs[jobId]
			// Need to record updates if either:
			// * Job is not in a terminal state
			// * Job is in succeeded, failed or cancelled, but job preempted event will be recorded
			if !ok || ((state == lookout.JobSucceededOrdinal ||
				state == lookout.JobFailedOrdinal ||
				state == lookout.JobCancelledOrdinal) && updateInstructions.containsPreempted) {
				filtered = append(filtered, updateInstructions.instructions...)
			} else if state == lookout.JobCancelledOrdinal {
				for _, instruction := range updateInstructions.instructions {
					if instruction.CancelUser != nil || instruction.CancelReason != nil {
						filtered = append(filtered, &model.UpdateJobInstruction{
							JobId:        instruction.JobId,
							CancelUser:   instruction.CancelUser,
							CancelReason: instruction.CancelReason,
						})
					}
				}
			} else if state == lookout.JobPreemptedOrdinal {
				for _, instruction := range updateInstructions.instructions {
					if instruction.PreemptUser != nil {
						filtered = append(filtered, &model.UpdateJobInstruction{
							JobId:        instruction.JobId,
							PreemptUser:  instruction.PreemptUser,
							PreemptScope: instruction.PreemptScope,
						})
					}
				}
			}
		}
		return filtered
	} else {
		return instructions
	}
}

func (l *LookoutDb) withDatabaseRetryInsert(ctx *armadacontext.Context, executeDb func() error) error {
	_, err := l.withDatabaseRetryQuery(ctx, func() (interface{}, error) {
		return nil, executeDb()
	})
	return err
}

// Executes a database function, retrying until it either succeeds, exceeds the
// retry limit, encounters a non-retryable error, or the context is cancelled.
func (l *LookoutDb) withDatabaseRetryQuery(ctx *armadacontext.Context, executeDb func() (interface{}, error)) (interface{}, error) {
	backOff := 1
	retries := 0
	for {
		res, err := executeDb()

		if err == nil {
			return res, nil
		}

		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		if armadaerrors.IsRetryablePostgresError(err, l.fatalErrors) {
			retries++
			if l.maxRetries > 0 && retries >= l.maxRetries {
				return nil, fmt.Errorf("exceeded max retries (%d): %w", l.maxRetries, err)
			}
			backOff = min(2*backOff, l.maxBackoff)
			log.WithError(err).Warnf("Retryable error encountered executing sql (attempt %d/%d), will wait for %d seconds before retrying.", retries, l.maxRetries, backOff)
			select {
			case <-time.After(time.Duration(backOff) * time.Second):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		} else {
			// Non retryable error
			return nil, err
		}
	}
}

func min(a int, b int) int {
	if a < b {
		return a
	}
	return b
}
