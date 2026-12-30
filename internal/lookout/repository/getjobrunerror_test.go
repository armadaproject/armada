package repository

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/lookout/testutil"
	"github.com/armadaproject/armada/internal/lookoutingester/instructions"
	"github.com/armadaproject/armada/internal/lookoutingester/lookoutdb"
	"github.com/armadaproject/armada/internal/lookoutingester/metrics"
)

func TestGetJobRunError(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		converter := instructions.NewInstructionConverter(metrics.Get().Metrics, userAnnotationPrefix, []string{}, &compress.NoOpCompressor{})
		store := lookoutdb.NewLookoutDb(db, nil, metrics.Get(), 10, 10)

		errorStrings := []string{
			"some bad error happened!",
			"",
		}
		for _, expected := range errorStrings {
			_ = testutil.NewJobSimulator(converter, store).
				Submit(queue, jobSet, owner, namespace, baseTime, basicJobOpts).
				Lease(runId, cluster, node, pool, baseTime).
				Pending(runId, cluster, baseTime).
				Running(runId, node, baseTime).
				RunFailed(runId, node, 137, expected, "", baseTime).
				Failed(node, 137, "", baseTime).
				Build().
				ApiJob()

			repo := NewSqlGetJobRunErrorRepository(db, &compress.NoOpDecompressor{})
			result, err := repo.GetJobRunError(armadacontext.TODO(), runId)
			assert.NoError(t, err)
			assert.Equal(t, expected, result)
		}
		return nil
	})
	assert.NoError(t, err)
}

func TestGetJobRunErrorForRetriedJob(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		converter := instructions.NewInstructionConverter(metrics.Get().Metrics, userAnnotationPrefix, []string{}, &compress.NoOpCompressor{})
		store := lookoutdb.NewLookoutDb(db, nil, metrics.Get(), 10, 10)

		const (
			retryRunId = "123e4567-e89b-12d3-a456-426614174002"
			firstError = "worker ran out of memory"
			retryError = "input file could not be read"
		)
		retryTime := baseTime.Add(time.Minute)
		testutil.NewJobSimulator(converter, store).
			Submit(queue, jobSet, owner, namespace, baseTime, basicJobOpts).
			Lease(runId, cluster, node, pool, baseTime).
			Pending(runId, cluster, baseTime).
			Running(runId, node, baseTime).
			RunFailed(runId, node, 137, firstError, "", baseTime).
			Lease(retryRunId, cluster, node, pool, retryTime).
			Pending(retryRunId, cluster, retryTime).
			Running(retryRunId, node, retryTime).
			RunFailed(retryRunId, node, 1, retryError, "", retryTime).
			Failed(node, 1, "", retryTime).
			Build()

		repo := NewSqlGetJobRunErrorRepository(db, &compress.NoOpDecompressor{})
		ctx := armadacontext.TODO()
		result, err := repo.GetJobRunError(ctx, runId)
		assert.NoError(t, err, "run %s", runId)
		assert.Equal(t, firstError, result, "run %s", runId)

		result, err = repo.GetJobRunError(ctx, retryRunId)
		assert.NoError(t, err, "run %s", retryRunId)
		assert.Equal(t, retryError, result, "run %s", retryRunId)
		return nil
	})
	assert.NoError(t, err)
}

func TestGetJobRunErrorNotFound(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		repo := NewSqlGetJobRunErrorRepository(db, &compress.NoOpDecompressor{})
		_, err := repo.GetJobRunError(armadacontext.TODO(), runId)
		assert.Error(t, err)
		assert.ErrorIs(t, err, ErrNotFound)
		return nil
	})
	assert.NoError(t, err)
}
