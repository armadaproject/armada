package queryapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/internal/lookout/repository"
	"github.com/armadaproject/armada/pkg/api"
)

// defaultListJobsTimeout is how long a listing of jobs may take, unless WithListJobsTimeout says otherwise. The query
// is stopped in the database when it runs out of time.
const defaultListJobsTimeout = 30 * time.Second

// defaultJobOrder is the order of jobs when a request has none. Job ids are unique, so jobs are never in doubt about
// which comes first, and they start with the time the job was created, so the newest come first.
var defaultJobOrder = &model.Order{Field: "jobId", Direction: model.DirectionDesc}

const filterValueDoesNotSuit = "the value of a filter does not suit the field it is compared with"

var jobMatches = map[api.JobMatch]string{
	api.JobMatch_JOB_MATCH_EXACT:                    model.MatchExact,
	api.JobMatch_JOB_MATCH_ANY_OF:                   model.MatchAnyOf,
	api.JobMatch_JOB_MATCH_STARTS_WITH:              model.MatchStartsWith,
	api.JobMatch_JOB_MATCH_CONTAINS:                 model.MatchContains,
	api.JobMatch_JOB_MATCH_GREATER_THAN:             model.MatchGreaterThan,
	api.JobMatch_JOB_MATCH_LESS_THAN:                model.MatchLessThan,
	api.JobMatch_JOB_MATCH_GREATER_THAN_OR_EQUAL_TO: model.MatchGreaterThanOrEqualTo,
	api.JobMatch_JOB_MATCH_LESS_THAN_OR_EQUAL_TO:    model.MatchLessThanOrEqualTo,
	api.JobMatch_JOB_MATCH_EXISTS:                   model.MatchExists,
}

// ListJobs lists the jobs that meet the filters of the request, in the order it asks for, a page at a time.
func (q *QueryApi) ListJobs(grpcCtx context.Context, req *api.ListJobsRequest) (*api.ListJobsResponse, error) {
	if req.Skip < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "skip must not be negative, got %d", req.Skip)
	}
	if req.Take < 1 || int(req.Take) > q.maxQueryItems {
		return nil, status.Errorf(codes.InvalidArgument, "take must be from 1 to %d, got %d", q.maxQueryItems, req.Take)
	}
	filters, err := filtersFromApi(req.Filters)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	order, err := orderFromApi(req.Order)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	skip, take := int(req.Skip), int(req.Take)
	// Building the query checks the fields, matches and order the way the database would not, with a message that is
	// the caller's to act on. Whatever it accepts and the database does not is told apart below.
	if _, err := repository.NewQueryBuilder(q.tables).GetJobs(filters, req.ActiveJobSets, order, skip, take); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	ctx, cancel := armadacontext.WithTimeout(armadacontext.FromGrpcCtx(grpcCtx), q.listJobsTimeout)
	defer cancel()
	result, err := q.jobs.GetJobs(ctx, filters, req.ActiveJobSets, order, skip, take)
	if err != nil {
		return nil, q.listJobsError(ctx, err)
	}

	jobs := make([]*api.JobSummary, len(result.Jobs))
	for i, job := range result.Jobs {
		jobs[i] = jobSummaryFromModel(job)
	}
	return &api.ListJobsResponse{Jobs: jobs}, nil
}

// listJobsError is the error of a request whose query failed, for the caller. A value that the field it is compared with
// cannot hold is the caller's mistake. Anything else is ours, which is logged, and not described, as it may tell what
// the database looks like.
func (q *QueryApi) listJobsError(ctx *armadacontext.Context, err error) error {
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &pgErr) && pgErr.Code == "57014":
		return status.Errorf(codes.DeadlineExceeded,
			"listing jobs took longer than %s: narrow the filters or ask for fewer jobs", q.listJobsTimeout)
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "the request was cancelled")
	// A value that the field cannot hold, or be compared with, is the caller's mistake. That is data that the type cannot
	// hold, which is all of class 22 (such as text for a number), and the few errors of class 42 that are about types:
	// the rest of that class, such as a table or a column that does not exist, is a database that is not what the server
	// expects, which is not for the caller to fix by changing a filter.
	case errors.As(err, &pgErr) && isFilterValueError(pgErr.Code):
		return status.Error(codes.InvalidArgument, filterValueDoesNotSuit)
	// A value that the driver cannot encode for the type of the column, such as a number for a time, does not get as far
	// as the database, and the driver gives no type of error for it, only its message.
	case strings.HasPrefix(err.Error(), "failed to encode args["):
		return status.Error(codes.InvalidArgument, filterValueDoesNotSuit)
	}
	log.WithError(err).Error("failed to list jobs")
	return status.Error(codes.Internal, "failed to list jobs")
}

// isFilterValueError reports whether a code of an error of Postgres means that a value does not suit what it is compared
// with.
func isFilterValueError(code string) bool {
	if strings.HasPrefix(code, "22") { // data exception
		return true
	}
	switch code {
	case "42804", // datatype mismatch
		"42846", // cannot coerce
		"42883": // no operator or function for these types
		return true
	}
	return false
}

func filtersFromApi(filters []*api.JobFilter) ([]*model.Filter, error) {
	out := make([]*model.Filter, len(filters))
	for i, f := range filters {
		filter, err := filterFromApi(f)
		if err != nil {
			return nil, fmt.Errorf("filter %d: %s", i, err)
		}
		out[i] = filter
	}
	return out, nil
}

// numberFields are the fields of a job that are numbers, which are the ones that a filter may give a number_value for.
// The others are text, or a time that is written as text, and a number given for one of them would not be compared as
// what it is: the query would find nothing, or turn it into text.
var numberFields = map[string]bool{
	"cpu":              true,
	"memory":           true,
	"ephemeralStorage": true,
	"gpu":              true,
	"priority":         true,
}

// comparedWithNumber reports whether a filter is of a field that is a number. An annotation is always text, whatever
// it is called.
func comparedWithNumber(f *api.JobFilter) bool {
	return !f.IsAnnotation && numberFields[f.Field]
}

func filterFromApi(f *api.JobFilter) (*model.Filter, error) {
	if f == nil {
		return nil, errors.New("is empty")
	}
	if f.Field == "" {
		return nil, errors.New("has no field")
	}
	match, ok := jobMatches[f.Match]
	if !ok {
		return nil, fmt.Errorf("match %s is not valid", f.Match)
	}
	filter := &model.Filter{Field: f.Field, Match: match, IsAnnotation: f.IsAnnotation}

	switch v := f.Value.(type) {
	case *api.JobFilter_StringValue:
		filter.Value = v.StringValue
	case *api.JobFilter_NumberValue:
		filter.Value = v.NumberValue
	case *api.JobFilter_StringListValue:
		if v.StringListValue != nil {
			filter.Value = v.StringListValue.Values
		}
	}

	if _, isNumber := f.Value.(*api.JobFilter_NumberValue); isNumber && match != model.MatchExists && !comparedWithNumber(f) {
		return nil, fmt.Errorf("field %s is compared with text, not with a number: give the value in string_value", f.Field)
	}

	switch {
	case match == model.MatchExists:
		// Only the field is looked at.
	case filter.Value == nil:
		return nil, fmt.Errorf("match %s needs a value", match)
	case match == model.MatchAnyOf:
		values, ok := filter.Value.([]string)
		if !ok || len(values) == 0 {
			return nil, errors.New("match anyOf needs a list of at least one value, in string_list_value")
		}
	default:
		if _, isList := filter.Value.([]string); isList {
			return nil, fmt.Errorf("match %s needs one value, not a list", match)
		}
	}
	return filter, nil
}

func orderFromApi(order *api.JobOrder) (*model.Order, error) {
	if order == nil {
		return defaultJobOrder, nil
	}
	if order.Field == "" {
		return nil, errors.New("order has no field")
	}
	switch order.Direction {
	case api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC:
		return &model.Order{Field: order.Field, Direction: model.DirectionAsc}, nil
	case api.JobOrderDirection_JOB_ORDER_DIRECTION_DESC:
		return &model.Order{Field: order.Field, Direction: model.DirectionDesc}, nil
	default:
		return nil, errors.New("order needs a direction, ascending or descending")
	}
}

func jobSummaryFromModel(job *model.Job) *api.JobSummary {
	summary := &api.JobSummary{
		JobId:            job.JobId,
		Queue:            job.Queue,
		Jobset:           job.JobSet,
		Namespace:        NilStringToString(job.Namespace),
		Owner:            job.Owner,
		State:            jobStateFromLookout(job.State),
		SubmittedTs:      TimeToTimestamp(&job.Submitted),
		LastTransitionTs: TimeToTimestamp(&job.LastTransitionTime),
		CancelTs:         TimeToTimestamp(job.Cancelled),
		CancelReason:     NilStringToString(job.CancelReason),
		CancelUser:       NilStringToString(job.CancelUser),
		PreemptUser:      NilStringToString(job.PreemptUser),
		ReprioritizeUser: NilStringToString(job.ReprioritizeUser),
		Priority:         job.Priority,
		PriorityClass:    NilStringToString(job.PriorityClass),
		Cpu:              job.Cpu,
		Memory:           job.Memory,
		EphemeralStorage: job.EphemeralStorage,
		Gpu:              job.Gpu,
		Annotations:      job.Annotations,
		LatestRunId:      NilStringToString(job.LastActiveRunId),
		Cluster:          job.Cluster,
		Node:             NilStringToString(job.Node),
		Pool:             NilStringToString(job.Pool),
		ExitCode:         int32Value(job.ExitCode),
		RuntimeSeconds:   job.RuntimeSeconds,
		Duplicate:        job.Duplicate,
		Runs:             make([]*api.JobRunSummary, 0, len(job.Runs)),
	}
	for _, run := range job.Runs {
		if run != nil {
			summary.Runs = append(summary.Runs, jobRunSummaryFromModel(run))
		}
	}
	return summary
}

func jobRunSummaryFromModel(run *model.Run) *api.JobRunSummary {
	return &api.JobRunSummary{
		RunId:              run.RunId,
		State:              JobRunStateMap[int16(run.JobRunState)],
		Cluster:            run.Cluster,
		Node:               NilStringToString(run.Node),
		Pool:               NilStringToString(run.Pool),
		LeasedTs:           PostgreSQLTimeToTimestamp(run.Leased),
		PendingTs:          PostgreSQLTimeToTimestamp(run.Pending),
		StartedTs:          PostgreSQLTimeToTimestamp(run.Started),
		FinishedTs:         PostgreSQLTimeToTimestamp(run.Finished),
		ExitCode:           int32Value(run.ExitCode),
		PodName:            NilStringToString(run.PodName),
		IngressAddresses:   run.IngressAddresses,
		FailureCategory:    run.FailureCategory,
		FailureSubcategory: run.FailureSubcategory,
	}
}

// jobStateFromLookout is the state of the api for the name Lookout gives a state, which are the same names.
func jobStateFromLookout(state string) api.JobState {
	if s, ok := api.JobState_value[state]; ok {
		return api.JobState(s)
	}
	return api.JobState_UNKNOWN
}
