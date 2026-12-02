package queryapi

import (
	"testing"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

// zlibCompressed is how the error and debug message of a run are stored.
func zlibCompressed(t *testing.T, s string) []byte {
	t.Helper()
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	b, err := compressor.Compress([]byte(s))
	require.NoError(t, err)
	return b
}

// withDiagnostics makes a Query API that decompresses the way the server does, over a database that has the jobs, runs
// and rejection errors, and calls action with it.
func withDiagnostics(
	t *testing.T,
	jobs []database.Job,
	runs []database.JobRun,
	rejections map[string][]byte,
	action func(ctx *armadacontext.Context, q *QueryApi),
) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, runs))
		for jobId, rejection := range rejections {
			_, err := db.Exec(ctx, "INSERT INTO job_error (job_id, error) VALUES ($1, $2)", jobId, rejection)
			require.NoError(t, err)
		}
		action(ctx, New(db, defaultMaxQueryItems, func() compress.Decompressor { return compress.NewZlibDecompressor() }))
		return nil
	}))
}

// failedRun is a run that has everything that is recorded of why a run did not succeed.
func failedRun(t *testing.T, jobId, runId string) database.JobRun {
	run := newJobRun(jobId, runId, lookout.JobRunFailedOrdinal, baseTime, "", nil)
	run.Error = zlibCompressed(t, "Container boom failed with exit code 3 because Error: ")
	run.Debug = zlibCompressed(t, `{"trigger":"podFailed"}`)
	run.SchedulerTerminationReason = []byte(`{"args": {"requestor": "admin"}, "reason": "cancelled by user"}`)
	run.ExitCode = pointer.Int32(3)
	run.Pool = pointer.String("pool-a")
	run.FailureCategory = pointer.String("application")
	run.FailureSubcategory = pointer.String("exit_code")
	return run
}

func TestGetJobRunDetails_DiagnosticsAreOnlyThereWhenAskedFor(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobFailedOrdinal, "run-1")}
	runs := []database.JobRun{failedRun(t, "job-1", "run-1")}

	withDiagnostics(t, jobs, runs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		without, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}})
		require.NoError(t, err)
		run := without.JobRunDetails["run-1"]
		// What is cheap is always there.
		assert.Equal(t, "pool-a", run.Pool)
		assert.Equal(t, &types.Int32Value{Value: 3}, run.ExitCode)
		assert.Equal(t, "application", run.FailureCategory)
		assert.Equal(t, "exit_code", run.FailureSubcategory)
		// What is large is not.
		assert.Empty(t, run.Error)
		assert.Empty(t, run.DebugMessage)
		assert.Empty(t, run.SchedulerTerminationReason)

		with, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})
		require.NoError(t, err)
		run = with.JobRunDetails["run-1"]
		assert.Equal(t, "Container boom failed with exit code 3 because Error: ", run.Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, run.DebugMessage)
		assert.JSONEq(t, `{"args": {"requestor": "admin"}, "reason": "cancelled by user"}`, run.SchedulerTerminationReason)
	})
}

func TestGetJobRunDetails_ARunWithNothingRecordedHasNoDiagnostics(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobSucceededOrdinal, "run-1")}
	runs := []database.JobRun{newJobRun("job-1", "run-1", lookout.JobRunSucceededOrdinal, baseTime, "", nil)}

	withDiagnostics(t, jobs, runs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})

		require.NoError(t, err)
		run := resp.JobRunDetails["run-1"]
		assert.Empty(t, run.Error)
		assert.Empty(t, run.DebugMessage)
		assert.Empty(t, run.SchedulerTerminationReason)
		assert.Nil(t, run.ExitCode, "no exit code is not an exit code of 0")
		assert.Empty(t, run.Pool)
	})
}

func TestGetJobRunDetails_ReportsDiagnosticsThatCannotBeDecompressed(t *testing.T) {
	jobs := []database.Job{newJob("job-1", lookout.JobFailedOrdinal, "run-1")}
	run := failedRun(t, "job-1", "run-1")
	run.Error = []byte("this is not zlib")

	withDiagnostics(t, jobs, []database.JobRun{run}, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}, ExpandDiagnostics: true})

		assert.Nil(t, resp)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to decompress the error of run run-1")

		// Asking for no diagnostics does not read them, so the run can still be had.
		resp, err = q.GetJobRunDetails(ctx, &api.JobRunDetailsRequest{RunIds: []string{"run-1"}})
		require.NoError(t, err)
		assert.Equal(t, "pool-a", resp.JobRunDetails["run-1"].Pool)
	})
}

func TestGetJobDetails_HasTheDiagnosticsOfItsRunsAndWhyItWasRejected(t *testing.T) {
	jobs := []database.Job{
		newJob("failed", lookout.JobFailedOrdinal, "run-1"),
		newJob("rejected", lookout.JobRejectedOrdinal, ""),
		newJob("running", lookout.JobRunningOrdinal, "run-2"),
	}
	running := newJobRun("running", "run-2", lookout.JobRunRunningOrdinal, baseTime, "", nil)
	runs := []database.JobRun{failedRun(t, "failed", "run-1"), running}
	rejections := map[string][]byte{"rejected": zlibCompressed(t, "requests more than any node has")}

	withDiagnostics(t, jobs, runs, rejections, func(ctx *armadacontext.Context, q *QueryApi) {
		ids := []string{"failed", "rejected", "running"}

		resp, err := q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandJobRun: true, ExpandDiagnostics: true})
		require.NoError(t, err)
		require.Len(t, resp.JobDetails["failed"].JobRuns, 1)
		failed := resp.JobDetails["failed"].JobRuns[0]
		assert.Equal(t, "Container boom failed with exit code 3 because Error: ", failed.Error)
		assert.Equal(t, `{"trigger":"podFailed"}`, failed.DebugMessage)
		assert.Empty(t, resp.JobDetails["failed"].RejectionReason, "a job that failed was not rejected: its runs say why")
		assert.Equal(t, "requests more than any node has", resp.JobDetails["rejected"].RejectionReason)
		assert.Empty(t, resp.JobDetails["running"].RejectionReason)
		assert.Empty(t, resp.JobDetails["running"].JobRuns[0].Error)

		resp, err = q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandJobRun: true})
		require.NoError(t, err)
		assert.Empty(t, resp.JobDetails["rejected"].RejectionReason, "not asked for")
		assert.Empty(t, resp.JobDetails["failed"].JobRuns[0].Error, "not asked for")
		assert.Equal(t, "pool-a", resp.JobDetails["failed"].JobRuns[0].Pool)

		// The reason a job was rejected does not need its runs.
		resp, err = q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: ids, ExpandDiagnostics: true})
		require.NoError(t, err)
		assert.Equal(t, "requests more than any node has", resp.JobDetails["rejected"].RejectionReason)
		assert.Empty(t, resp.JobDetails["failed"].JobRuns)
	})
}

// A rejection reason is only looked for for the jobs that were rejected, so a request for many jobs does not ask for
// the errors of all of them.
func TestGetJobDetails_DoesNotLookForARejectionReasonOfAJobThatWasNotRejected(t *testing.T) {
	jobs := []database.Job{newJob("queued", lookout.JobQueuedOrdinal, "")}
	// An error that is recorded for a job that is not rejected, which the ingester would not write.
	stray := map[string][]byte{"queued": zlibCompressed(t, "should not be shown")}

	withDiagnostics(t, jobs, nil, stray, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: []string{"queued"}, ExpandDiagnostics: true})

		require.NoError(t, err)
		assert.Empty(t, resp.JobDetails["queued"].RejectionReason)
	})
}

// A job that has no job spec stored, such as one whose spec was never kept, is still a job that can be had, without the
// spec. Asking for the specs of several jobs does not fail for the one that has none.
func TestGetJobDetails_AJobWithNoJobSpecIsReturnedWithoutIt(t *testing.T) {
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	spec := &api.Job{Id: "has-spec", JobSetId: "set-1", Queue: "q1"}
	withSpec := newJob("has-spec", lookout.JobQueuedOrdinal, "")
	withSpec.JobSpec = protoutil.MustMarshallAndCompress(spec, compressor)
	withoutSpec := newJob("no-spec", lookout.JobRejectedOrdinal, "") // JobSpec is empty

	withDiagnostics(t, []database.Job{withSpec, withoutSpec}, nil, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: []string{"has-spec", "no-spec"}, ExpandJobSpec: true})

		require.NoError(t, err)
		assert.Equal(t, "set-1", resp.JobDetails["has-spec"].JobSpec.JobSetId)
		require.Contains(t, resp.JobDetails, "no-spec")
		assert.Nil(t, resp.JobDetails["no-spec"].JobSpec)
	})
}
