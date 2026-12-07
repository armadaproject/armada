package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/auth"
	"github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/common/podname"
	"github.com/armadaproject/armada/internal/lookout/model"
)

type GetJobsRepository interface {
	GetJobs(ctx *armadacontext.Context, filters []*model.Filter, order *model.Order, skip int, take int) (*GetJobsResult, error)
}

// Querier is the part of a connection pool that the repository reads jobs through. A *pgxpool.Pool is one, and so is
// anything that wraps a pool, such as the Query API's mirroring database.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type SqlGetJobsRepository struct {
	db            Querier
	lookoutTables *LookoutTables
	clock         clock.Clock
}

type GetJobsResult struct {
	Jobs []*model.Job
}

type jobRow struct {
	jobId              string
	queue              string
	owner              string
	namespace          sql.NullString
	jobSet             string
	cpu                int64
	memory             int64
	ephemeralStorage   int64
	gpu                int64
	priority           int64
	submitted          time.Time
	cancelled          sql.NullTime
	state              int
	lastTransitionTime time.Time
	duplicate          bool
	priorityClass      sql.NullString
	latestRunId        sql.NullString
	cancelReason       sql.NullString
	cancelUser         sql.NullString
	preemptUser        sql.NullString
	reprioritizeUser   sql.NullString
}

func NewSqlGetJobsRepository(db Querier) *SqlGetJobsRepository {
	return NewSqlGetJobsRepositoryWithTables(db, NewTables())
}

func NewSqlGetJobsRepositoryWithTables(db Querier, tables *LookoutTables) *SqlGetJobsRepository {
	return &SqlGetJobsRepository{
		db:            db,
		lookoutTables: tables,
		clock:         clock.RealClock{},
	}
}

func (r *SqlGetJobsRepository) GetJobs(ctx *armadacontext.Context, filters []*model.Filter, activeJobSets bool, order *model.Order, skip int, take int) (*GetJobsResult, error) {
	return r.getJobs(ctx, filters, activeJobSets, order, skip, take)
}

func (r *SqlGetJobsRepository) getJobs(ctx *armadacontext.Context, filters []*model.Filter, activeJobSets bool, order *model.Order, skip int, take int) (*GetJobsResult, error) {
	user := auth.GetPrincipal(ctx).GetName()
	query, err := NewQueryBuilder(r.lookoutTables).GetJobs(filters, activeJobSets, order, skip, take)
	if err != nil {
		return nil, err
	}
	logQueryDebug(user, query, "GetJobs")
	var jobs []*model.Job

	queryStart := time.Now()
	rows, err := r.db.Query(ctx, query.Sql, query.Args...)
	queryDuration := time.Since(queryStart)
	if err != nil {
		logQueryError(user, query, "GetJobs", queryDuration, err)
		return nil, err
	}
	logSlowQuery(ctx, user, query, "GetJobs", queryDuration)

	defer rows.Close()
	for rows.Next() {
		var row jobRow
		var annotations sql.NullString
		var runs sql.NullString
		if err := rows.Scan(
			&row.jobId,
			&row.queue,
			&row.owner,
			&row.namespace,
			&row.jobSet,
			&row.cpu,
			&row.memory,
			&row.ephemeralStorage,
			&row.gpu,
			&row.priority,
			&row.submitted,
			&row.cancelled,
			&row.state,
			&row.lastTransitionTime,
			&row.duplicate,
			&row.priorityClass,
			&row.latestRunId,
			&row.cancelReason,
			&row.cancelUser,
			&row.preemptUser,
			&row.reprioritizeUser,
			&annotations,
			&runs,
		); err != nil {
			return nil, err
		}

		job := jobRowToModel(&row)
		if annotations.Valid {
			if err := json.Unmarshal([]byte(annotations.String), &job.Annotations); err != nil {
				return nil, err
			}
		}
		if runs.Valid {
			if err := json.Unmarshal([]byte(runs.String), &job.Runs); err != nil {
				return nil, err
			}
		}
		for _, run := range job.Runs {
			if name := podname.Resolve(job.JobId, run.PodName, run.Pending != nil, run.Started != nil); name != "" {
				run.PodName = &name
			}
		}
		if len(job.Runs) > 0 {
			lastRun := job.Runs[len(job.Runs)-1] // Get the last run
			job.Node = lastRun.Node
			job.Cluster = lastRun.Cluster
			job.Pool = lastRun.Pool
			job.ExitCode = lastRun.ExitCode
			job.RuntimeSeconds = calculateJobRuntime(lastRun.Started, lastRun.Finished, r.clock)
		}
		jobs = append(jobs, job)
	}
	// A query can fail while its rows are read, not when it is made: a value that its column cannot hold, a query
	// that is stopped for taking too long, or a connection that is lost. Without this such a query ends in no rows, or
	// in fewer than there are, which cannot be told from a query that found them.
	if err := rows.Err(); err != nil {
		logQueryError(user, query, "GetJobs", time.Since(queryStart), err)
		return nil, err
	}
	return &GetJobsResult{Jobs: jobs}, nil
}

func calculateJobRuntime(started, finished *model.PostgreSQLTime, clock clock.Clock) int32 {
	if started == nil {
		return 0
	}

	if finished == nil {
		now := clock.Now()
		return formatDuration(started.Time, now)
	}

	return formatDuration(started.Time, finished.Time)
}

func formatDuration(start, end time.Time) int32 {
	duration := end.Sub(start).Round(time.Second)
	return int32(duration.Seconds())
}

func jobRowToModel(row *jobRow) *model.Job {
	return &model.Job{
		Annotations:        make(map[string]string),
		Cancelled:          database.ParseNullTime(row.cancelled),
		Cpu:                row.cpu,
		Duplicate:          row.duplicate,
		EphemeralStorage:   row.ephemeralStorage,
		Gpu:                row.gpu,
		JobId:              row.jobId,
		JobSet:             row.jobSet,
		LastActiveRunId:    database.ParseNullString(row.latestRunId),
		LastTransitionTime: row.lastTransitionTime,
		Memory:             row.memory,
		Owner:              row.owner,
		Namespace:          database.ParseNullString(row.namespace),
		Priority:           row.priority,
		PriorityClass:      database.ParseNullString(row.priorityClass),
		Queue:              row.queue,
		Runs:               make([]*model.Run, 0),
		State:              string(lookout.JobStateMap[row.state]),
		Submitted:          row.submitted,
		CancelReason:       database.ParseNullString(row.cancelReason),
		CancelUser:         database.ParseNullString(row.cancelUser),
		PreemptUser:        database.ParseNullString(row.preemptUser),
		ReprioritizeUser:   database.ParseNullString(row.reprioritizeUser),
	}
}
