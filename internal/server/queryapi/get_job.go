package queryapi

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/internal/lookout/repository"
	"github.com/armadaproject/armada/pkg/api"
)

var errJobNotFound = errors.New("job not found")

// GetJob returns one job with everything that is known of it: what ListJobs lists of it, and what GetJobDetails gives
// of it, with its job spec and why it did not succeed.
//
// The two are read in one transaction, with a snapshot of the database taken once, so that they are of the same moment:
// a job that is listed has its details, and the runs of the one are those of the other. Asking for each in a request of
// its own cannot promise that.
//
// It takes as long as ListJobs may, which is queryapi.listJobsTimeout, and its query is stopped in the database when it
// runs out of it.
func (q *QueryApi) GetJob(grpcCtx context.Context, req *api.GetJobRequest) (*api.GetJobResponse, error) {
	if req.JobId == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id must be set")
	}

	ctx, cancel := armadacontext.WithTimeout(armadacontext.FromGrpcCtx(grpcCtx), q.listJobsTimeout)
	defer cancel()

	var response *api.GetJobResponse
	err := pgx.BeginTxFunc(ctx, q.db, pgx.TxOptions{
		// The default, ReadCommitted, takes a new snapshot for each statement, so two reads could see two moments.
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		listed, err := repository.NewSqlGetJobsRepositoryWithTables(tx, q.tables).GetJobs(
			ctx,
			[]*model.Filter{{Field: "jobId", Match: model.MatchExact, Value: req.JobId}},
			false,
			&model.Order{Field: "jobId", Direction: model.DirectionAsc},
			0,
			1,
		)
		if err != nil {
			return err
		}
		if len(listed.Jobs) == 0 {
			return errJobNotFound
		}

		details := make(map[string]*api.JobDetails, 1)
		err = q.fillJobDetails(ctx, tx, &api.JobDetailsRequest{
			JobIds:            []string{req.JobId},
			ExpandJobSpec:     true,
			ExpandJobRun:      true,
			ExpandDiagnostics: true,
		}, details)
		if err != nil {
			return err
		}
		job, ok := details[req.JobId]
		if !ok {
			// Both were read from one snapshot, so a job that is listed and has no details is not a job that was deleted
			// in between: it is a database that is not what the server expects.
			return fmt.Errorf("job %s was listed and has no details", req.JobId)
		}

		response = &api.GetJobResponse{Job: jobSummaryFromModel(listed.Jobs[0]), Details: job}
		return nil
	})
	if err != nil {
		return nil, q.getJobError(req.JobId, err)
	}
	return response, nil
}

// getJobError is the error of a request for a job that failed, for the caller. The caller chose nothing that the
// database could reject but the id, so whatever went wrong besides the job not being there is ours: it is logged, and
// not described, as it may tell what the database looks like.
func (q *QueryApi) getJobError(jobId string, err error) error {
	switch {
	case errors.Is(err, errJobNotFound):
		return status.Errorf(codes.NotFound, "job %s not found", jobId)
	case errors.Is(err, context.DeadlineExceeded):
		return status.Errorf(codes.DeadlineExceeded, "getting the job took longer than %s", q.listJobsTimeout)
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "the request was cancelled")
	}
	log.WithError(err).Errorf("failed to get job %s", jobId)
	return status.Error(codes.Internal, "failed to get the job")
}
