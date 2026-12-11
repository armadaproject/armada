package queryapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/runtime"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

// zlibDecompressor reads what the ingester stored: the job specs of these tests are compressed as it compresses them.
func zlibDecompressor() compress.Decompressor { return compress.NewZlibDecompressor() }

func jobWithSpec(t *testing.T, id string, state int16, runId string) database.Job {
	t.Helper()
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	job := newJob(id, state, runId)
	job.JobSpec = protoutil.MustMarshallAndCompress(&api.Job{Id: id, JobSetId: "testJobset", Queue: "testQueue"}, compressor)
	return job
}

func TestGetJob_ReturnsTheJobWithEverythingKnownOfIt(t *testing.T) {
	job := jobWithSpec(t, "job-1", lookout.JobFailedOrdinal, "run-1")
	job.Owner, job.Cpu, job.Memory = "alice", 2500, 4096
	job.PriorityClass = pointer.String("armada-default")
	run := failedRun(t, "job-1", "run-1")

	withDiagnostics(t, []database.Job{job}, []database.JobRun{run}, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJob(ctx, &api.GetJobRequest{JobId: "job-1"})

		require.NoError(t, err)
		// As ListJobs lists it, which has what the details have not.
		assert.Equal(t, "job-1", resp.Job.JobId)
		assert.Equal(t, "alice", resp.Job.Owner)
		assert.EqualValues(t, 2500, resp.Job.Cpu)
		assert.Equal(t, "armada-default", resp.Job.PriorityClass)
		assert.Equal(t, api.JobState_FAILED, resp.Job.State)
		require.Len(t, resp.Job.Runs, 1)
		assert.Equal(t, int32(3), resp.Job.Runs[0].ExitCode.Value)
		// As GetJobDetails gives it, which has what the listing has not.
		require.NotNil(t, resp.Details.JobSpec)
		assert.Equal(t, "job-1", resp.Details.JobSpec.Id)
		require.Len(t, resp.Details.JobRuns, 1)
		assert.Equal(t, "Container boom failed with exit code 3 because Error: ", resp.Details.JobRuns[0].Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, resp.Details.JobRuns[0].DebugMessage)
		assert.Empty(t, resp.Details.RejectionReason)
	})
}

func TestGetJob_SaysWhyAJobWasRejected(t *testing.T) {
	jobs := []database.Job{jobWithSpec(t, "rejected", lookout.JobRejectedOrdinal, "")}
	rejections := map[string][]byte{"rejected": zlibCompressed(t, "requests more than any node has")}

	withDiagnostics(t, jobs, nil, rejections, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJob(ctx, &api.GetJobRequest{JobId: "rejected"})

		require.NoError(t, err)
		assert.Equal(t, api.JobState_REJECTED, resp.Job.State)
		assert.Equal(t, "requests more than any node has", resp.Details.RejectionReason)
		assert.Empty(t, resp.Details.JobRuns)
	})
}

func TestGetJob_AJobWithNoJobSpecIsReturnedWithoutIt(t *testing.T) {
	withDiagnostics(t, []database.Job{newJob("no-spec", lookout.JobRejectedOrdinal, "")}, nil, nil,
		func(ctx *armadacontext.Context, q *QueryApi) {
			resp, err := q.GetJob(ctx, &api.GetJobRequest{JobId: "no-spec"})

			require.NoError(t, err)
			assert.Equal(t, "no-spec", resp.Job.JobId)
			assert.Nil(t, resp.Details.JobSpec)
		})
}

func TestGetJob_ReportsAJobThatIsNotThereAsNotFound(t *testing.T) {
	withDiagnostics(t, []database.Job{newJob("other", lookout.JobQueuedOrdinal, "")}, nil, nil,
		func(ctx *armadacontext.Context, q *QueryApi) {
			resp, err := q.GetJob(ctx, &api.GetJobRequest{JobId: "nope"})

			assert.Nil(t, resp)
			assert.Equal(t, codes.NotFound, status.Code(err))
			assert.Contains(t, err.Error(), "job nope not found")
		})
}

func TestGetJob_NeedsAJobId(t *testing.T) {
	withDiagnostics(t, nil, nil, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJob(ctx, &api.GetJobRequest{})

		assert.Nil(t, resp)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.Contains(t, err.Error(), "job_id must be set")
	})
}

// txDB is a QueryDB that records the transactions that are begun through it, and that can change what they are.
type txDB struct {
	QueryDB
	mu       sync.Mutex
	begun    []pgx.TxOptions
	queried  int // queries that did not go through a transaction
	wrapTx   func(pgx.Tx) pgx.Tx
	beginErr error
	hang     bool
}

func (d *txDB) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	d.mu.Lock()
	d.begun = append(d.begun, opts)
	d.mu.Unlock()
	if d.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if d.beginErr != nil {
		return nil, d.beginErr
	}
	tx, err := d.QueryDB.BeginTx(ctx, opts)
	if err != nil || d.wrapTx == nil {
		return tx, err
	}
	return d.wrapTx(tx), nil
}

func (d *txDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	d.mu.Lock()
	d.queried++
	d.mu.Unlock()
	return d.QueryDB.Query(ctx, sql, args...)
}

// afterFirstQuery is a transaction that runs something once its first query is done, which is the moment that a change
// by someone else can fall between two reads of one request.
type afterFirstQuery struct {
	pgx.Tx
	once  sync.Once
	after func()
}

func (t *afterFirstQuery) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	rows, err := t.Tx.Query(ctx, sql, args...)
	t.once.Do(t.after)
	return rows, err
}

func withDb(t *testing.T, jobs []database.Job, runs []database.JobRun, f func(ctx *armadacontext.Context, db *pgxpool.Pool)) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		if len(runs) > 0 {
			require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, runs))
		}
		f(ctx, db)
		return nil
	}))
}

func TestGetJob_ReadsTheListingAndTheDetailsInOneTransactionThatSeesOneMoment(t *testing.T) {
	jobs := []database.Job{jobWithSpec(t, "job-1", lookout.JobQueuedOrdinal, "")}
	withDb(t, jobs, nil, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		recording := &txDB{QueryDB: db}

		resp, err := New(recording, defaultMaxQueryItems, zlibDecompressor).GetJob(ctx, &api.GetJobRequest{JobId: "job-1"})

		require.NoError(t, err)
		assert.Equal(t, api.JobState_QUEUED, resp.Job.State)
		require.Len(t, recording.begun, 1, "one transaction for both reads")
		assert.Equal(t, pgx.RepeatableRead, recording.begun[0].IsoLevel,
			"the default takes a new snapshot for each statement, so two reads could see two moments")
		assert.Equal(t, pgx.ReadOnly, recording.begun[0].AccessMode)
		assert.Zero(t, recording.queried, "nothing was read outside the transaction")
	})
}

// The reason for reading both in one transaction. A change that is committed after the listing was read must not be in
// the details, or the job would be listed as it was and detailed as it is.
func TestGetJob_ADetailsAndAListingAreOfTheSameMomentEvenWhenTheJobChangesBetween(t *testing.T) {
	jobs := []database.Job{jobWithSpec(t, "job-1", lookout.JobQueuedOrdinal, "")}
	withDb(t, jobs, nil, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		changed := false
		changes := &txDB{QueryDB: db, wrapTx: func(tx pgx.Tx) pgx.Tx {
			return &afterFirstQuery{Tx: tx, after: func() {
				// Committed on a connection of its own, as the ingester would.
				_, err := db.Exec(context.Background(), "UPDATE job SET state = $1 WHERE job_id = 'job-1'", lookout.JobRunningOrdinal)
				require.NoError(t, err)
				changed = true
			}}
		}}

		resp, err := New(changes, defaultMaxQueryItems, zlibDecompressor).GetJob(ctx, &api.GetJobRequest{JobId: "job-1"})

		require.NoError(t, err)
		require.True(t, changed, "the job was changed between the two reads, or this proves nothing")
		assert.Equal(t, api.JobState_QUEUED, resp.Job.State)
		assert.Equal(t, api.JobState_QUEUED, resp.Details.State, "the details are of the moment of the listing, not of now")

		// And it is a change that a request made now does see.
		later, err := New(db, defaultMaxQueryItems, zlibDecompressor).GetJob(ctx, &api.GetJobRequest{JobId: "job-1"})
		require.NoError(t, err)
		assert.Equal(t, api.JobState_RUNNING, later.Job.State)
		assert.Equal(t, api.JobState_RUNNING, later.Details.State)
	})
}

func TestGetJob_StopsWaitingWhenItRunsOutOfTime(t *testing.T) {
	hanging := &txDB{hang: true}
	q := New(hanging, defaultMaxQueryItems, testDecompressor, WithListJobsTimeout(50*time.Millisecond))

	started := time.Now()
	resp, err := q.GetJob(context.Background(), &api.GetJobRequest{JobId: "job-1"})

	assert.Nil(t, resp)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err))
	assert.Contains(t, err.Error(), "took longer than 50ms")
	assert.Less(t, time.Since(started), 5*time.Second)
}

func TestGetJob_DoesNotTellACallerWhatWentWrongInTheDatabase(t *testing.T) {
	failing := &txDB{beginErr: errors.New("relation \"job\" does not exist at 10.0.0.5")}

	_, err := New(failing, defaultMaxQueryItems, testDecompressor).GetJob(context.Background(), &api.GetJobRequest{JobId: "job-1"})

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.NotContains(t, strings.ToLower(err.Error()), "relation")
	assert.NotContains(t, err.Error(), "10.0.0.5")
}

// The route of GetJob, GET /v1/jobs/{job_id}, as a client of the REST gateway reaches it: the id is taken from the path,
// and a job that is not there is a 404, not an empty 200.
func TestGetJob_IsReachableWithAGetRequestOnThePathOfTheJob(t *testing.T) {
	jobs := []database.Job{jobWithSpec(t, "job-1", lookout.JobFailedOrdinal, "run-1")}
	runs := []database.JobRun{failedRun(t, "job-1", "run-1")}
	withDb(t, jobs, runs, func(ctx *armadacontext.Context, db *pgxpool.Pool) {
		mux := runtime.NewServeMux()
		require.NoError(t, api.RegisterJobsHandlerServer(ctx, mux, New(db, defaultMaxQueryItems, zlibDecompressor)))
		get := func(path string) *httptest.ResponseRecorder {
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil).WithContext(ctx))
			return rec
		}

		found := get("/v1/jobs/job-1")
		require.Equal(t, http.StatusOK, found.Code, found.Body.String())
		body := found.Body.String()
		assert.Contains(t, body, `"job-1"`, "the id came from the path")
		assert.Contains(t, body, "Container boom failed with exit code 3", "the diagnostics of its run are in it")
		assert.Contains(t, body, `"job_set_id"`, "and so is its job spec")

		missing := get("/v1/jobs/nope")
		assert.Equal(t, http.StatusNotFound, missing.Code, missing.Body.String())
		assert.Contains(t, missing.Body.String(), "job nope not found")

		// The routes that were there are still where they were.
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/jobs/list", strings.NewReader(`{"take": 5}`)).WithContext(ctx))
		assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	})
}
