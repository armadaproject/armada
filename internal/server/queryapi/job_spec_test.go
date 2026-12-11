package queryapi

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	dbcommon "github.com/armadaproject/armada/internal/common/database"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/server/queryapi/database"
	"github.com/armadaproject/armada/pkg/api"
)

// A job that has no job spec stored, such as one whose spec was never kept, is still a job that can be had, without the
// spec. Asking for the specs of several jobs does not fail for the one that has none.
func TestGetJobDetails_AJobWithNoJobSpecIsReturnedWithoutIt(t *testing.T) {
	compressor, err := compress.NewZlibCompressor(0)
	require.NoError(t, err)
	withSpec := newJob("has-spec", lookout.JobQueuedOrdinal, "")
	withSpec.JobSpec = protoutil.MustMarshallAndCompress(&api.Job{Id: "has-spec", JobSetId: "set-1", Queue: "q1"}, compressor)
	withoutSpec := newJob("no-spec", lookout.JobRejectedOrdinal, "") // JobSpec is empty

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
	defer cancel()
	require.NoError(t, lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		jobs := []database.Job{withSpec, withoutSpec}
		require.NoError(t, dbcommon.UpsertPartitionedWithTransaction(ctx, db, "job", []string{"job_id"}, jobs))
		queryApi := New(db, defaultMaxQueryItems, func() compress.Decompressor { return compress.NewZlibDecompressor() })

		resp, err := queryApi.GetJobDetails(ctx, &api.JobDetailsRequest{JobIds: []string{"has-spec", "no-spec"}, ExpandJobSpec: true})

		require.NoError(t, err)
		assert.Equal(t, "set-1", resp.JobDetails["has-spec"].JobSpec.JobSetId)
		require.Contains(t, resp.JobDetails, "no-spec")
		assert.Nil(t, resp.JobDetails["no-spec"].JobSpec)
		return nil
	}))
}
