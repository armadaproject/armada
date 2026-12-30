package queryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/internal/lookout/repository"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

// withJobs makes a Query API over a database that has the jobs and runs, and calls action with it.
func withJobs(t *testing.T, jobs []database.Job, runs []database.JobRun, action func(ctx *armadacontext.Context, q *QueryApi)) {
	t.Helper()
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		if len(runs) > 0 {
			require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job_run", []string{"run_id"}, runs))
		}
		action(ctx, New(db, defaultMaxQueryItems, testDecompressor))
		return nil
	}))
}

func listedJob(id string, change func(*database.Job)) database.Job {
	job := newJob(id, lookout.JobQueuedOrdinal, "")
	if change != nil {
		change(&job)
	}
	return job
}

func annotations(t *testing.T, a map[string]string) []byte {
	t.Helper()
	b, err := json.Marshal(a)
	require.NoError(t, err)
	return b
}

func jobIds(resp *api.ListJobsResponse) []string {
	ids := make([]string, len(resp.Jobs))
	for i, j := range resp.Jobs {
		ids[i] = j.JobId
	}
	return ids
}

func exact(field, value string) *api.JobFilter {
	return &api.JobFilter{
		Field: field, Match: api.JobMatch_JOB_MATCH_EXACT,
		Value: &api.JobFilter_StringValue{StringValue: value},
	}
}

func anyOf(field string, values ...string) *api.JobFilter {
	return &api.JobFilter{
		Field: field, Match: api.JobMatch_JOB_MATCH_ANY_OF,
		Value: &api.JobFilter_StringListValue{StringListValue: &api.StringList{Values: values}},
	}
}

func list(take int32, filters ...*api.JobFilter) *api.ListJobsRequest {
	return &api.ListJobsRequest{Filters: filters, Take: take}
}

func TestListJobs_ReturnsEachJobWithWhatIsKnownOfIt(t *testing.T) {
	job := listedJob("job-1", func(j *database.Job) {
		j.Queue, j.Jobset, j.Owner = "queue-a", "set-a", "alice"
		j.State = lookout.JobFailedOrdinal
		j.Cpu, j.Memory, j.EphemeralStorage, j.Gpu, j.Priority = 2500, 4096, 8192, 1, 7
		j.PriorityClass = pointer.String("armada-default")
		j.Annotations = annotations(t, map[string]string{"team": "data"})
		j.LatestRunID = pointer.String("run-1")
		j.Cancelled = j.Submitted
		j.CancelReason, j.CancelUser = pointer.String("not needed"), pointer.String("bob")
	})
	failedRun := newJobRun("job-1", "run-1", lookout.JobRunFailedOrdinal, baseTime, "", testIngressAddresses)
	failedRun.ExitCode = pointer.Int32(3)

	withJobs(t, []database.Job{job}, []database.JobRun{failedRun}, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.ListJobs(ctx, list(10))

		require.NoError(t, err)
		require.Len(t, resp.Jobs, 1)
		got := resp.Jobs[0]
		assert.Equal(t, "job-1", got.JobId)
		assert.Equal(t, "queue-a", got.Queue)
		assert.Equal(t, "set-a", got.Jobset)
		assert.Equal(t, "alice", got.Owner)
		assert.Equal(t, "testNamespace", got.Namespace)
		assert.Equal(t, api.JobState_FAILED, got.State)
		assert.EqualValues(t, 2500, got.Cpu)
		assert.EqualValues(t, 4096, got.Memory)
		assert.EqualValues(t, 8192, got.EphemeralStorage)
		assert.EqualValues(t, 1, got.Gpu)
		assert.EqualValues(t, 7, got.Priority)
		assert.Equal(t, "armada-default", got.PriorityClass)
		assert.Equal(t, map[string]string{"team": "data"}, got.Annotations)
		assert.Equal(t, "run-1", got.LatestRunId)
		assert.Equal(t, baseTimestamp, got.SubmittedTs)
		assert.Equal(t, baseTimestamp, got.CancelTs)
		assert.Equal(t, "not needed", got.CancelReason)
		assert.Equal(t, "bob", got.CancelUser)

		require.Len(t, got.Runs, 1)
		run := got.Runs[0]
		assert.Equal(t, "run-1", run.RunId)
		assert.Equal(t, api.JobRunState_RUN_STATE_FAILED, run.State)
		assert.Equal(t, "testCluster", run.Cluster)
		assert.Equal(t, "testNode", run.Node)
		assert.Equal(t, &types.Int32Value{Value: 3}, run.ExitCode, "an exit code of the run")
		assert.Equal(t, protoutil.ToTimestamp(baseTime), run.LeasedTs)
		assert.Equal(t, testIngressAddresses, run.IngressAddresses)
	})
}

func TestListJobs_ARunWithNoExitCodeHasNoneRatherThanZero(t *testing.T) {
	job := listedJob("job-1", func(j *database.Job) { j.LatestRunID = pointer.String("run-1") })
	run := newJobRun("job-1", "run-1", lookout.JobRunRunningOrdinal, baseTime, "", nil)

	withJobs(t, []database.Job{job}, []database.JobRun{run}, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.ListJobs(ctx, list(10))

		require.NoError(t, err)
		require.Len(t, resp.Jobs, 1)
		require.Len(t, resp.Jobs[0].Runs, 1)
		assert.Nil(t, resp.Jobs[0].Runs[0].ExitCode)
		assert.Nil(t, resp.Jobs[0].ExitCode)
		assert.Empty(t, resp.Jobs[0].CancelReason)
	})
}

func TestListJobs_ReturnsNoJobsAsAnEmptyList(t *testing.T) {
	withJobs(t, nil, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.ListJobs(ctx, list(10))

		require.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Empty(t, resp.Jobs)
	})
}

func TestListJobs_Filters(t *testing.T) {
	later := baseTime.Add(time.Hour)
	jobs := []database.Job{
		listedJob("job-1", func(j *database.Job) {
			j.Queue, j.Jobset, j.Cpu = "queue-a", "alpha-1", 500
			j.Annotations = annotations(t, map[string]string{"team": "data"})
		}),
		listedJob("job-2", func(j *database.Job) {
			j.Queue, j.Jobset, j.Cpu = "queue-b", "alpha-2", 2000
			j.State = lookout.JobRunningOrdinal
			j.Annotations = annotations(t, map[string]string{"team": "web", "tier": "gold"})
			j.Submitted.Time = later
		}),
		listedJob("job-3", func(j *database.Job) {
			j.Queue, j.Jobset, j.Cpu = "queue-b", "beta-1", 4000
			j.State = lookout.JobSucceededOrdinal
		}),
	}
	tests := map[string]struct {
		filters  []*api.JobFilter
		expected []string
	}{
		"no filters is every job":   {nil, []string{"job-3", "job-2", "job-1"}},
		"text, exactly":             {[]*api.JobFilter{exact("queue", "queue-b")}, []string{"job-3", "job-2"}},
		"text, by its start":        {[]*api.JobFilter{{Field: "jobSet", Match: api.JobMatch_JOB_MATCH_STARTS_WITH, Value: &api.JobFilter_StringValue{StringValue: "alpha"}}}, []string{"job-2", "job-1"}},
		"text, by what it has":      {[]*api.JobFilter{{Field: "jobSet", Match: api.JobMatch_JOB_MATCH_CONTAINS, Value: &api.JobFilter_StringValue{StringValue: "eta"}}}, []string{"job-3"}},
		"a state, by its name":      {[]*api.JobFilter{exact("state", "RUNNING")}, []string{"job-2"}},
		"any of several states":     {[]*api.JobFilter{anyOf("state", "QUEUED", "SUCCEEDED")}, []string{"job-3", "job-1"}},
		"every filter must be met":  {[]*api.JobFilter{exact("queue", "queue-b"), anyOf("state", "QUEUED", "SUCCEEDED")}, []string{"job-3"}},
		"nothing that is met":       {[]*api.JobFilter{exact("queue", "queue-a"), exact("state", "RUNNING")}, []string{}},
		"an annotation, exactly":    {[]*api.JobFilter{{Field: "team", IsAnnotation: true, Match: api.JobMatch_JOB_MATCH_EXACT, Value: &api.JobFilter_StringValue{StringValue: "web"}}}, []string{"job-2"}},
		"an annotation that is set": {[]*api.JobFilter{{Field: "tier", IsAnnotation: true, Match: api.JobMatch_JOB_MATCH_EXISTS}}, []string{"job-2"}},
		"a number, above":           {[]*api.JobFilter{{Field: "cpu", Match: api.JobMatch_JOB_MATCH_GREATER_THAN, Value: &api.JobFilter_NumberValue{NumberValue: 1000}}}, []string{"job-3", "job-2"}},
		"a number, up to":           {[]*api.JobFilter{{Field: "cpu", Match: api.JobMatch_JOB_MATCH_LESS_THAN_OR_EQUAL_TO, Value: &api.JobFilter_NumberValue{NumberValue: 2000}}}, []string{"job-2", "job-1"}},
		"a time, after":             {[]*api.JobFilter{{Field: "submitted", Match: api.JobMatch_JOB_MATCH_GREATER_THAN, Value: &api.JobFilter_StringValue{StringValue: baseTime.Add(30 * time.Minute).Format(time.RFC3339)}}}, []string{"job-2"}},
	}
	withJobs(t, jobs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				resp, err := q.ListJobs(ctx, list(10, tc.filters...))

				require.NoError(t, err)
				assert.Equal(t, tc.expected, jobIds(resp))
			})
		}
	})
}

func TestListJobs_OrdersByJobIdNewestFirstUnlessAskedOtherwise(t *testing.T) {
	jobs := []database.Job{
		listedJob("job-1", func(j *database.Job) { j.Queue = "queue-c" }),
		listedJob("job-2", func(j *database.Job) { j.Queue = "queue-a" }),
		listedJob("job-3", func(j *database.Job) { j.Queue = "queue-b" }),
	}
	withJobs(t, jobs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		resp, err := q.ListJobs(ctx, list(10))
		require.NoError(t, err)
		assert.Equal(t, []string{"job-3", "job-2", "job-1"}, jobIds(resp), "by default")

		for direction, expected := range map[api.JobOrderDirection][]string{
			api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC:  {"job-2", "job-3", "job-1"},
			api.JobOrderDirection_JOB_ORDER_DIRECTION_DESC: {"job-1", "job-3", "job-2"},
		} {
			req := list(10)
			req.Order = &api.JobOrder{Field: "queue", Direction: direction}
			resp, err := q.ListJobs(ctx, req)
			require.NoError(t, err)
			assert.Equal(t, expected, jobIds(resp), direction.String())
		}
	})
}

func TestListJobs_SkipsAndTakes(t *testing.T) {
	var jobs []database.Job
	for i := 1; i <= 5; i++ {
		jobs = append(jobs, listedJob(fmt.Sprintf("job-%d", i), nil))
	}
	withJobs(t, jobs, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		req := list(2)
		req.Skip = 1
		resp, err := q.ListJobs(ctx, req)

		require.NoError(t, err)
		assert.Equal(t, []string{"job-4", "job-3"}, jobIds(resp))
	})
}

func TestListJobs_RejectsARequestThatCannotBeAnswered(t *testing.T) {
	number := func(n int64) *api.JobFilter_NumberValue { return &api.JobFilter_NumberValue{NumberValue: n} }
	text := func(s string) *api.JobFilter_StringValue { return &api.JobFilter_StringValue{StringValue: s} }
	withOrder := func(field string, d api.JobOrderDirection) *api.ListJobsRequest {
		r := list(10)
		r.Order = &api.JobOrder{Field: field, Direction: d}
		return r
	}
	tests := map[string]struct {
		request *api.ListJobsRequest
		message string
	}{
		"take of none":         {list(0), "take must be from 1 to 100"},
		"take of too many":     {list(defaultMaxQueryItems + 1), "take must be from 1 to 100"},
		"negative skip":        {&api.ListJobsRequest{Take: 10, Skip: -1}, "skip must not be negative"},
		"no match":             {list(10, &api.JobFilter{Field: "queue", Value: text("q")}), "match JOB_MATCH_UNSPECIFIED is not valid"},
		"no field":             {list(10, &api.JobFilter{Match: api.JobMatch_JOB_MATCH_EXACT, Value: text("q")}), "has no field"},
		"no value":             {list(10, &api.JobFilter{Field: "queue", Match: api.JobMatch_JOB_MATCH_EXACT}), "needs a value"},
		"any of with one":      {list(10, &api.JobFilter{Field: "queue", Match: api.JobMatch_JOB_MATCH_ANY_OF, Value: text("q")}), "anyOf needs a list"},
		"any of with none":     {list(10, anyOf("queue")), "anyOf needs a list"},
		"a list for exact":     {list(10, &api.JobFilter{Field: "queue", Match: api.JobMatch_JOB_MATCH_EXACT, Value: &api.JobFilter_StringListValue{StringListValue: &api.StringList{Values: []string{"a"}}}}), "needs one value, not a list"},
		"a field there is not": {list(10, exact("colour", "red")), "colour"},
		"a match the field has not": {
			list(10, &api.JobFilter{Field: "jobId", Match: api.JobMatch_JOB_MATCH_CONTAINS, Value: text("1")}),
			"not supported",
		},
		"text for a number": {
			list(10, &api.JobFilter{Field: "cpu", Match: api.JobMatch_JOB_MATCH_GREATER_THAN, Value: text("lots")}),
			"does not suit the field",
		},
		"a number for a time": {
			list(10, &api.JobFilter{Field: "submitted", Match: api.JobMatch_JOB_MATCH_GREATER_THAN, Value: number(5)}),
			"compared with text, not with a number",
		},
		"a number for a text field": {
			list(10, &api.JobFilter{Field: "queue", Match: api.JobMatch_JOB_MATCH_EXACT, Value: number(1)}),
			"field queue is compared with text, not with a number",
		},
		"a number for a prefix": {
			list(10, &api.JobFilter{Field: "jobSet", Match: api.JobMatch_JOB_MATCH_STARTS_WITH, Value: number(1)}),
			"field jobSet is compared with text, not with a number",
		},
		"a number for an annotation": {
			list(10, &api.JobFilter{Field: "attempt", IsAnnotation: true, Match: api.JobMatch_JOB_MATCH_EXACT, Value: number(123)}),
			"field attempt is compared with text, not with a number",
		},
		"a number for an annotation that is named like a number": {
			list(10, &api.JobFilter{Field: "cpu", IsAnnotation: true, Match: api.JobMatch_JOB_MATCH_EXACT, Value: number(1)}),
			"field cpu is compared with text, not with a number",
		},
		"order of no field":     {withOrder("", api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC), "order has no field"},
		"order of no direction": {withOrder("queue", api.JobOrderDirection_JOB_ORDER_DIRECTION_UNSPECIFIED), "needs a direction"},
		"order by a field that cannot be": {
			withOrder("cpu", api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC),
			"cannot order by field cpu",
		},
	}
	withJobs(t, []database.Job{listedJob("job-1", nil)}, nil, func(ctx *armadacontext.Context, q *QueryApi) {
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				resp, err := q.ListJobs(ctx, tc.request)

				assert.Nil(t, resp)
				require.Error(t, err)
				assert.Equal(t, codes.InvalidArgument, status.Code(err), err.Error())
				assert.Contains(t, err.Error(), tc.message)
			})
		}
	})
}

// recordingDB is a QueryDB that records the queries made through it, and can make them take as long as they are given.
type recordingDB struct {
	QueryDB
	mu      sync.Mutex
	queries []string
	hang    bool
}

func (r *recordingDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	r.mu.Lock()
	r.queries = append(r.queries, sql)
	r.mu.Unlock()
	if r.hang {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return r.QueryDB.Query(ctx, sql, args...)
}

// The Query API reads through the database it is given, which may be one that mirrors the queries, so a listing has to
// as well, and not through a pool of its own.
func TestListJobs_ReadsThroughTheDatabaseItWasGiven(t *testing.T) {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		recording := &recordingDB{QueryDB: db}

		resp, err := New(recording, defaultMaxQueryItems, testDecompressor).ListJobs(ctx, list(10))

		require.NoError(t, err)
		assert.Empty(t, resp.Jobs)
		require.Len(t, recording.queries, 1)
		assert.Contains(t, recording.queries[0], "selected_jobs")
		return nil
	}))
}

func TestListJobs_StopsAQueryThatTakesLongerThanItIsGiven(t *testing.T) {
	hanging := &recordingDB{hang: true}
	q := New(hanging, defaultMaxQueryItems, testDecompressor, WithListJobsTimeout(50*time.Millisecond))

	started := time.Now()
	resp, err := q.ListJobs(context.Background(), list(10))

	assert.Nil(t, resp)
	assert.Equal(t, codes.DeadlineExceeded, status.Code(err), fmt.Sprint(err))
	assert.Contains(t, err.Error(), "took longer than 50ms")
	assert.Less(t, time.Since(started), 5*time.Second)
}

func TestListJobs_DoesNotTellACallerWhatWentWrongInTheDatabase(t *testing.T) {
	failing := &failingDB{err: fmt.Errorf("relation \"job\" does not exist at 10.0.0.5")}

	_, err := New(failing, defaultMaxQueryItems, testDecompressor).ListJobs(context.Background(), list(10))

	assert.Equal(t, codes.Internal, status.Code(err))
	assert.NotContains(t, strings.ToLower(err.Error()), "relation")
	assert.NotContains(t, err.Error(), "10.0.0.5")
}

type failingDB struct {
	QueryDB
	err error
}

func (f *failingDB) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, f.err }

// Only an error of the database that is about the value of a filter is the fault of the caller. One that is about the
// database itself, such as a table that is not there because its schema is out of date, is not, and a valid request must
// not be told to change its filters for it.
func TestListJobs_BlamesTheCallerOnlyForAValueThatDoesNotSuitItsField(t *testing.T) {
	tests := map[string]struct {
		code string
		want codes.Code
	}{
		"text for a number":          {"22P02", codes.InvalidArgument},
		"a number out of range":      {"22003", codes.InvalidArgument},
		"a datatype mismatch":        {"42804", codes.InvalidArgument},
		"no operator for the type":   {"42883", codes.InvalidArgument},
		"a table that is not there":  {"42P01", codes.Internal},
		"a column that is not there": {"42703", codes.Internal},
		"a syntax error":             {"42601", codes.Internal},
		"no permission":              {"42501", codes.Internal},
		"a connection that is lost":  {"08006", codes.Internal},
		"a query that ran too long":  {"57014", codes.DeadlineExceeded},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			failing := &failingDB{err: &pgconn.PgError{Code: tc.code, Message: "relation \"job\" does not exist"}}

			_, err := New(failing, defaultMaxQueryItems, testDecompressor).ListJobs(context.Background(), list(10))

			assert.Equal(t, tc.want, status.Code(err), err.Error())
			assert.NotContains(t, err.Error(), "relation", "what the database said is not passed on")
		})
	}
}

// The documentation of JobFilter and JobOrder (pkg/api/job.proto) lists the fields that can be filtered and ordered by.
// A list that names a field the server rejects makes a client that follows it fail, which is what this is for: it checks
// the lists against the server, and fails when either is changed without the other.
func TestListJobs_TheFieldsTheDocumentationNamesAreTheOnesTheServerAccepts(t *testing.T) {
	documentedFilterFields := []string{
		"jobId", "runId", "queue", "jobSet", "owner", "namespace", "state", "cpu", "memory", "ephemeralStorage", "gpu",
		"priority", "priorityClass", "submitted", "cluster", "node", "pool",
	}
	documentedOrderFields := []string{"jobId", "jobSet", "queue", "state", "submitted", "lastTransitionTime"}
	order := &model.Order{Field: "jobId", Direction: model.DirectionDesc}
	builder := func() *repository.QueryBuilder { return repository.NewQueryBuilder(repository.NewTables()) }

	for _, field := range documentedFilterFields {
		match := model.MatchExact
		if field == "submitted" {
			match = model.MatchGreaterThan // a time is only compared, not matched exactly
		}
		value := "x"
		if field == "state" {
			value = "RUNNING" // a state is checked when the query is made
		}
		_, err := builder().GetJobs([]*model.Filter{{Field: field, Match: match, Value: value}}, false, order, 0, 1)
		assert.NoError(t, err, "the documentation says that %s can be filtered on", field)
	}
	for _, field := range documentedOrderFields {
		_, err := builder().GetJobs(nil, false, &model.Order{Field: field, Direction: model.DirectionAsc}, 0, 1)
		assert.NoError(t, err, "the documentation says that %s can be ordered by", field)
	}

	// What the documentation says cannot be filtered on, which is the one field that can only be ordered by.
	_, err := builder().GetJobs([]*model.Filter{{Field: "lastTransitionTime", Match: model.MatchGreaterThan, Value: "x"}}, false, order, 0, 1)
	assert.Error(t, err, "lastTransitionTime is documented as a field that cannot be filtered on")
}

// ListJobs gets the state of a job from Lookout as its name, which it takes to be the name of the state in the API.
func TestJobStatesOfLookoutAreNamedAsTheyAreInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobStateMap {
		assert.Equal(t, JobStateMap[int16(ordinal)], jobStateFromLookout(string(name)), "job state %s", name)
	}
}

func TestARunInAnyStateLookoutRecordsIsListedInIt(t *testing.T) {
	for ordinal, name := range lookout.JobRunStateMap {
		listed := jobRunSummaryFromModel(&model.Run{JobRunState: ordinal})
		assert.Equal(t, JobRunStateMap[int16(ordinal)], listed.State, "run state %s", name)
		assert.NotEqual(t, api.JobRunState_RUN_STATE_UNKNOWN, listed.State, "run state %s", name)
	}
}
