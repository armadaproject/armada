package repository

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/common/ingest/utils"
	"github.com/armadaproject/armada/internal/common/pointer"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/internal/lookoutingester/instructions"
	"github.com/armadaproject/armada/internal/lookoutingester/lookoutdb"
	"github.com/armadaproject/armada/internal/lookoutingester/metrics"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

func withGroupJobsSetup(f func(*instructions.InstructionConverter, *lookoutdb.LookoutDb, *SqlGroupJobsRepository) error) error {
	return lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		converter := instructions.NewInstructionConverter(metrics.Get().Metrics, userAnnotationPrefix, []string{}, &compress.NoOpCompressor{})
		store := lookoutdb.NewLookoutDb(db, nil, metrics.Get(), 10, 10)
		repo := NewSqlGroupJobsRepository(db)
		return f(converter, store, repo)
	})
}

func TestGroupByQueue(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-1",
			jobSet: jobSet,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:  "queue-3",
			jobSet: jobSet,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "queue",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "queue-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "queue-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "queue-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByPagingWithEqualCounts(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		nQueues := 120
		for i := 0; i < nQueues; i++ {
			NewJobSimulator(converter, store).
				Submit(fmt.Sprintf("queue-%d", i), jobSet, owner, namespace, baseTime, basicJobOpts).
				Build()
		}

		// Every group has a count of 1; every page must still be distinct, and
		// together the pages must contain every group.
		seen := map[string]bool{}
		for skip := 0; skip < nQueues; skip += 10 {
			result, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{Field: "count", Direction: "DESC"},
				&model.GroupedField{Field: "queue"},
				[]string{},
				skip,
				10,
			)
			require.NoError(t, err)
			for _, group := range result.Groups {
				assert.False(t, seen[group.Name], "group %s returned twice", group.Name)
				seen[group.Name] = true
			}
		}
		assert.Len(t, seen, nQueues)
		return nil
	})
	assert.NoError(t, err)
}

func TestGroupByJobSet(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 10, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-1",
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-3",
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "job-set-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "job-set-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "job-set-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByState(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 10, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobFailed,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "state",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 4)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       string(lookout.JobQueued),
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobPending),
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobRunning),
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobFailed),
				Count:      2,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByWithFilters(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		testAnnotations := map[string]string{
			"key-1": "val-1",
			"key-2": "val-2",
		}

		manyJobs(t, 10, &createJobsOpts{
			queue:       queue,
			jobSet:      jobSet,
			state:       lookout.JobQueued,
			annotations: testAnnotations,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:       queue,
			jobSet:      jobSet,
			state:       lookout.JobPending,
			annotations: testAnnotations,
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:       queue,
			jobSet:      jobSet,
			state:       lookout.JobRunning,
			annotations: testAnnotations,
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:       queue,
			jobSet:      jobSet,
			state:       lookout.JobFailed,
			annotations: testAnnotations,
		}, converter, store)

		manyJobs(t, 11, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 4, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobFailed,
		}, converter, store)

		manyJobs(t, 12, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 7, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 4, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobFailed,
		}, converter, store)

		manyJobs(t, 12, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 7, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 4, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobFailed,
		}, converter, store)

		manyJobs(t, 13, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 8, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobFailed,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{
				{
					Field: "queue",
					Match: model.MatchExact,
					Value: queue,
				},
				{
					Field: "jobSet",
					Match: model.MatchExact,
					Value: jobSet,
				},
				{
					Field:        "key-1",
					Match:        model.MatchExact,
					Value:        "val-1",
					IsAnnotation: true,
				},
				{
					Field:        "key-2",
					Match:        model.MatchStartsWith,
					Value:        "val-2",
					IsAnnotation: true,
				},
			},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "state",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 4)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       string(lookout.JobQueued),
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobPending),
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobRunning),
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       string(lookout.JobFailed),
				Count:      2,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsWithMaxSubmittedTime(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime.Add(-2 * time.Minute)),
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime.Add(-1 * time.Minute)),
		}, converter, store)
		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime),
		}, converter, store)

		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-6 * time.Minute)),
		}, converter, store)
		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-5 * time.Minute)),
		}, converter, store)
		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-4 * time.Minute)),
		}, converter, store)

		manyJobs(t, 2, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime.Add(-9 * time.Minute)),
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime.Add(-8 * time.Minute)),
		}, converter, store)
		manyJobs(t, 1, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime.Add(-7 * time.Minute)),
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "submitted",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{"submitted"},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, []*model.JobGroup{
			{
				Name:  "job-set-1",
				Count: 4,
				Aggregates: map[string]interface{}{
					"submitted": baseTime.Add(-2 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "job-set-2",
				Count: 3,
				Aggregates: map[string]interface{}{
					"submitted": baseTime.Add(-6 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "job-set-3",
				Count: 5,
				Aggregates: map[string]interface{}{
					"submitted": baseTime.Add(-9 * time.Minute).Format(time.RFC3339),
				},
			},
		}, result.Groups)
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsWithAvgLastTransitionTime(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 5, &createJobsOpts{
			queue:         "queue-1",
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime.Add(-2 * time.Minute)),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:         "queue-1",
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-1 * time.Minute)),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:         "queue-1",
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime),
		}, converter, store)

		manyJobs(t, 4, &createJobsOpts{
			queue:         "queue-2",
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime.Add(-6 * time.Minute)),
		}, converter, store)
		manyJobs(t, 4, &createJobsOpts{
			queue:         "queue-2",
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-5 * time.Minute)),
		}, converter, store)
		manyJobs(t, 4, &createJobsOpts{
			queue:         "queue-2",
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime.Add(-4 * time.Minute)),
		}, converter, store)

		manyJobs(t, 6, &createJobsOpts{
			queue:         "queue-3",
			jobSet:        "job-set-1",
			submittedTime: pointer.Time(baseTime.Add(-9 * time.Minute)),
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:         "queue-3",
			jobSet:        "job-set-2",
			submittedTime: pointer.Time(baseTime.Add(-8 * time.Minute)),
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:         "queue-3",
			jobSet:        "job-set-3",
			submittedTime: pointer.Time(baseTime.Add(-7 * time.Minute)),
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "lastTransitionTime",
				Direction: "ASC",
			},
			&model.GroupedField{
				Field: "queue",
			},
			[]string{"lastTransitionTime"},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, []*model.JobGroup{
			{
				Name:  "queue-3",
				Count: 18,
				Aggregates: map[string]interface{}{
					"lastTransitionTime": baseTime.Add(-8 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "queue-2",
				Count: 12,
				Aggregates: map[string]interface{}{
					"lastTransitionTime": baseTime.Add(-5 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "queue-1",
				Count: 15,
				Aggregates: map[string]interface{}{
					"lastTransitionTime": baseTime.Add(-1 * time.Minute).Format(time.RFC3339),
				},
			},
		}, result.Groups)
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsWithAllStateCounts(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 7, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobRunning,
		}, converter, store)

		manyJobs(t, 8, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobLeased,
		}, converter, store)
		manyJobs(t, 9, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobPreempted,
		}, converter, store)
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobCancelled,
		}, converter, store)

		manyJobs(t, 11, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobSucceeded,
		}, converter, store)
		manyJobs(t, 12, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobFailed,
		}, converter, store)
		manyJobs(t, 13, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobQueued,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "ASC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{"state"},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, []*model.JobGroup{
			{
				Name:  "job-set-1",
				Count: 18,
				Aggregates: map[string]interface{}{
					"state": map[string]int{
						string(lookout.JobQueued):    5,
						string(lookout.JobLeased):    0,
						string(lookout.JobPending):   6,
						string(lookout.JobRunning):   7,
						string(lookout.JobSucceeded): 0,
						string(lookout.JobFailed):    0,
						string(lookout.JobCancelled): 0,
						string(lookout.JobPreempted): 0,
						string(lookout.JobRejected):  0,
					},
				},
			},
			{
				Name:  "job-set-2",
				Count: 27,
				Aggregates: map[string]interface{}{
					"state": map[string]int{
						string(lookout.JobQueued):    0,
						string(lookout.JobLeased):    8,
						string(lookout.JobPending):   0,
						string(lookout.JobRunning):   0,
						string(lookout.JobSucceeded): 0,
						string(lookout.JobFailed):    0,
						string(lookout.JobCancelled): 10,
						string(lookout.JobPreempted): 9,
						string(lookout.JobRejected):  0,
					},
				},
			},
			{
				Name:  "job-set-3",
				Count: 36,
				Aggregates: map[string]interface{}{
					"state": map[string]int{
						string(lookout.JobQueued):    13,
						string(lookout.JobLeased):    0,
						string(lookout.JobPending):   0,
						string(lookout.JobRunning):   0,
						string(lookout.JobSucceeded): 11,
						string(lookout.JobFailed):    12,
						string(lookout.JobCancelled): 0,
						string(lookout.JobPreempted): 0,
						string(lookout.JobRejected):  0,
					},
				},
			},
		}, result.Groups)
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsWithFilteredStateCounts(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 6, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobPending,
		}, converter, store)
		manyJobs(t, 7, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobRunning,
		}, converter, store)

		manyJobs(t, 9, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobPreempted,
		}, converter, store)
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobCancelled,
		}, converter, store)

		manyJobs(t, 11, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobSucceeded,
		}, converter, store)
		manyJobs(t, 12, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobFailed,
		}, converter, store)
		manyJobs(t, 13, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-3",
			state:  lookout.JobQueued,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{
				{
					Field: stateField,
					Match: model.MatchAnyOf,
					Value: []string{
						string(lookout.JobQueued),
						string(lookout.JobPending),
						string(lookout.JobRunning),
					},
				},
			},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{"state"},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 2)
		assert.Equal(t, []*model.JobGroup{
			{
				Name:  "job-set-1",
				Count: 18,
				Aggregates: map[string]interface{}{
					"state": map[string]int{
						string(lookout.JobQueued):  5,
						string(lookout.JobPending): 6,
						string(lookout.JobRunning): 7,
					},
				},
			},
			{
				Name:  "job-set-3",
				Count: 13,
				Aggregates: map[string]interface{}{
					"state": map[string]int{
						string(lookout.JobQueued):  13,
						string(lookout.JobPending): 0,
						string(lookout.JobRunning): 0,
					},
				},
			},
		}, result.Groups)
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsComplex(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		testAnnotations := map[string]string{
			"key-1": "val-1",
			"key-2": "val-23",
		}

		manyJobs(t, 5, &createJobsOpts{
			queue:         queue,
			jobSet:        "job-set-1",
			state:         lookout.JobQueued,
			annotations:   testAnnotations,
			submittedTime: pointer.Time(baseTime),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:              queue,
			jobSet:             "job-set-1",
			state:              lookout.JobPending,
			annotations:        testAnnotations,
			submittedTime:      pointer.Time(baseTime.Add(1 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(10 * time.Minute)),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:              queue,
			jobSet:             "job-set-1",
			state:              lookout.JobRunning,
			annotations:        testAnnotations,
			submittedTime:      pointer.Time(baseTime.Add(3 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(5 * time.Minute)),
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:              queue,
			jobSet:             "job-set-2",
			state:              lookout.JobPending,
			annotations:        testAnnotations,
			submittedTime:      pointer.Time(baseTime.Add(20 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(50 * time.Minute)),
		}, converter, store)

		manyJobs(t, 11, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			state:  lookout.JobQueued,
		}, converter, store)

		manyJobs(t, 7, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobPending,
		}, converter, store)

		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-2",
			jobSet: jobSet,
			state:  lookout.JobRunning,
		}, converter, store)

		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobFailed,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{
				{
					Field: "queue",
					Match: model.MatchExact,
					Value: queue,
				},
				{
					Field: "state",
					Match: model.MatchAnyOf,
					Value: []string{
						string(lookout.JobQueued),
						string(lookout.JobPending),
						string(lookout.JobRunning),
					},
				},
				{
					Field:        "key-1",
					Match:        model.MatchExact,
					Value:        "val-1",
					IsAnnotation: true,
				},
				{
					Field:        "key-2",
					Match:        model.MatchStartsWith,
					Value:        "val-2",
					IsAnnotation: true,
				},
			},
			false,
			&model.Order{
				Field:     "lastTransitionTime",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{
				"submitted",
				"lastTransitionTime",
			},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 2)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:  "job-set-2",
				Count: 2,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Add(20 * time.Minute).Format(time.RFC3339),
					"lastTransitionTime": baseTime.Add(50 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "job-set-1",
				Count: 15,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Format(time.RFC3339),
					"lastTransitionTime": baseTime.Add(5 * time.Minute).Format(time.RFC3339),
				},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByAnnotation(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 10, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			annotations: map[string]string{
				"test-annotation-1": "test-value-1",
			},
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			annotations: map[string]string{
				"test-annotation-1": "test-value-2",
			},
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:  queue,
			jobSet: jobSet,
			annotations: map[string]string{
				"test-annotation-1": "test-value-3",
			},
		}, converter, store)
		manyJobs(t, 3, &createJobsOpts{
			queue:       queue,
			jobSet:      jobSet,
			annotations: map[string]string{
				// Note the absence of the key "test-annotation-1".
			},
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field:        "test-annotation-1",
				IsAnnotation: true,
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "test-value-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "test-value-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "test-value-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByNode(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		node1 := "node-1"
		node2 := "node-2"
		node3 := "node-3"

		// Create jobs for node-1
		for i := 0; i < 10; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node1, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node1, baseTime)
			js.Build()
		}

		// Create jobs for node-2
		for i := 0; i < 5; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node2, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node2, baseTime)
			js.Build()
		}

		// Create jobs for node-3
		for i := 0; i < 3; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node3, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node3, baseTime)
			js.Build()
		}

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "node",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "node-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "node-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "node-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByCluster(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		cluster1 := "cluster-1"
		cluster2 := "cluster-2"
		cluster3 := "cluster-3"

		// Create jobs for cluster-1
		for i := 0; i < 10; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster1, node, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster1, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for cluster-2
		for i := 0; i < 5; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster2, node, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster2, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for cluster-3
		for i := 0; i < 3; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster3, node, pool, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster3, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "cluster",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "cluster-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "cluster-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "cluster-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByPool(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		pool1 := "pool-1"
		pool2 := "pool-2"
		pool3 := "pool-3"
		cluster := "test-cluster"
		node := "test-node"

		// Create jobs for pool-1
		for i := 0; i < 10; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool1, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for pool-2
		for i := 0; i < 5; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool2, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for pool-3
		for i := 0; i < 3; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool3, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "pool",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 3)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "pool-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "pool-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "pool-3",
				Count:      3,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupByPoolWithFilter(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		pool1 := "pool-1"
		pool2 := "pool-2"
		pool3 := "pool-3"
		cluster := "test-cluster"
		node := "test-node"
		queue1 := "queue-1"
		queue2 := "queue-2"

		// Create jobs for pool-1 in queue-1
		for i := 0; i < 10; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue1, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool1, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for pool-2 in queue-1
		for i := 0; i < 5; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue1, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool2, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Create jobs for pool-3 in queue-2
		for i := 0; i < 3; i++ {
			runId := uuid.NewString()
			js := NewJobSimulator(converter, store)
			js.Submit(queue2, jobSet, owner, namespace, baseTime, &JobOptions{})
			js.Lease(runId, cluster, node, pool3, baseTime.Add(-2*time.Minute))
			js.Pending(runId, cluster, baseTime.Add(-1*time.Minute))
			js.Running(runId, node, baseTime)
			js.Build()
		}

		// Group by pool with filter on queue-1
		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{
				{
					Field: "queue",
					Match: model.MatchExact,
					Value: queue1,
				},
			},
			false,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "pool",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 2)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "pool-1",
				Count:      10,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "pool-2",
				Count:      5,
				Aggregates: map[string]interface{}{},
			},
		})

		return nil
	})
	require.NoError(t, err)
}

func TestGroupByAnnotationWithFiltersAndAggregates(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-1",
			state:  lookout.JobQueued,
			annotations: map[string]string{
				"a": "1",
				"b": "2",
			},
			submittedTime: pointer.Time(baseTime),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-2",
			state:  lookout.JobPending,
			annotations: map[string]string{
				"a": "2",
				"b": "2",
			},
			submittedTime:      pointer.Time(baseTime.Add(1 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(10 * time.Minute)),
		}, converter, store)
		manyJobs(t, 5, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-3",
			state:  lookout.JobRunning,
			annotations: map[string]string{
				"a": "3",
				"b": "2",
			},
			submittedTime:      pointer.Time(baseTime.Add(3 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(5 * time.Minute)),
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-4",
			state:  lookout.JobPending,
			annotations: map[string]string{
				"a": "4",
				"b": "2",
			},
			submittedTime:      pointer.Time(baseTime.Add(20 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(50 * time.Minute)),
		}, converter, store)

		// Should be excluded
		manyJobs(t, 5, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-3",
			state:  lookout.JobRunning,
			annotations: map[string]string{
				"a": "3",
				"b": "2",
			},
			submittedTime:      pointer.Time(baseTime.Add(3 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(5 * time.Minute)),
		}, converter, store)
		manyJobs(t, 2, &createJobsOpts{
			queue:  queue,
			jobSet: "job-set-4",
			state:  lookout.JobPending,
			annotations: map[string]string{
				"a": "4",
				"b": "3",
			},
			submittedTime:      pointer.Time(baseTime.Add(20 * time.Minute)),
			lastTransitionTime: pointer.Time(baseTime.Add(50 * time.Minute)),
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{
				{
					Field: "queue",
					Value: queue,
					Match: model.MatchExact,
				},
				{
					IsAnnotation: true,
					Field:        "b",
					Value:        "2",
					Match:        model.MatchExact,
				},
			},
			false,
			&model.Order{
				Field:     "lastTransitionTime",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field:        "a",
				IsAnnotation: true,
			},
			[]string{
				"submitted",
				"lastTransitionTime",
			},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 4)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:  "4",
				Count: 2,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Add(20 * time.Minute).Format(time.RFC3339),
					"lastTransitionTime": baseTime.Add(50 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "2",
				Count: 5,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Add(1 * time.Minute).Format(time.RFC3339),
					"lastTransitionTime": baseTime.Add(10 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "3",
				Count: 5,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Add(3 * time.Minute).Format(time.RFC3339),
					"lastTransitionTime": baseTime.Add(5 * time.Minute).Format(time.RFC3339),
				},
			},
			{
				Name:  "1",
				Count: 5,
				Aggregates: map[string]interface{}{
					"submitted":          baseTime.Format(time.RFC3339),
					"lastTransitionTime": baseTime.Format(time.RFC3339),
				},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsSkip(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		nGroups := 15
		for i := 0; i < nGroups; i++ {
			manyJobs(t, i+1, &createJobsOpts{
				queue:  fmt.Sprintf("queue-%d", i+1),
				jobSet: jobSet,
				state:  lookout.JobQueued,
			}, converter, store)
		}

		queueGroup := func(i int) *model.JobGroup {
			return &model.JobGroup{
				Name:       fmt.Sprintf("queue-%d", i),
				Count:      int64(i),
				Aggregates: map[string]interface{}{},
			}
		}

		t.Run("skip 3", func(t *testing.T) {
			skip := 3
			take := 5
			result, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field: "queue",
				},
				[]string{},
				skip,
				take,
			)
			require.NoError(t, err)
			require.Len(t, result.Groups, take)
			assert.Equal(t, []*model.JobGroup{
				queueGroup(4),
				queueGroup(5),
				queueGroup(6),
				queueGroup(7),
				queueGroup(8),
			}, result.Groups)
		})

		t.Run("skip 7", func(t *testing.T) {
			skip := 7
			take := 5
			result, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field: "queue",
				},
				[]string{},
				skip,
				take,
			)
			require.NoError(t, err)
			require.Len(t, result.Groups, take)
			assert.Equal(t, []*model.JobGroup{
				queueGroup(8),
				queueGroup(9),
				queueGroup(10),
				queueGroup(11),
				queueGroup(12),
			}, result.Groups)
		})

		t.Run("skip 13", func(t *testing.T) {
			skip := 13
			take := 5
			result, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field: "queue",
				},
				[]string{},
				skip,
				take,
			)
			require.NoError(t, err)
			require.Len(t, result.Groups, 2)
			assert.Equal(t, []*model.JobGroup{
				queueGroup(14),
				queueGroup(15),
			}, result.Groups)
		})

		return nil
	})
	require.NoError(t, err)
}

func TestGroupJobsValidation(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		t.Run("valid field", func(t *testing.T) {
			_, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field: "queue",
				},
				[]string{},
				0,
				100,
			)
			require.NoError(t, err)
		})

		t.Run("invalid field", func(t *testing.T) {
			_, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field: "owner",
				},
				[]string{},
				0,
				100,
			)
			assert.Error(t, err)
		})

		t.Run("valid annotation", func(t *testing.T) {
			_, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field:        "some-annotation",
					IsAnnotation: true,
				},
				[]string{},
				0,
				100,
			)
			require.NoError(t, err)
		})

		t.Run("valid annotation with same name as column", func(t *testing.T) {
			_, err := repo.GroupBy(
				armadacontext.TODO(),
				[]*model.Filter{},
				false,
				&model.Order{
					Field:     "count",
					Direction: "ASC",
				},
				&model.GroupedField{
					Field:        "owner",
					IsAnnotation: true,
				},
				[]string{},
				0,
				100,
			)
			require.NoError(t, err)
		})

		return nil
	})
	require.NoError(t, err)
}

func TestGroupByActiveJobSets(t *testing.T) {
	err := withGroupJobsSetup(func(converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb, repo *SqlGroupJobsRepository) error {
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobQueued,
		}, converter, store)
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-1",
			jobSet: "job-set-1",
			state:  lookout.JobSucceeded,
		}, converter, store)

		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobPreempted,
		}, converter, store)
		manyJobs(t, 10, &createJobsOpts{
			queue:  "queue-2",
			jobSet: "job-set-2",
			state:  lookout.JobCancelled,
		}, converter, store)

		manyJobs(t, 20, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-2",
			state:  lookout.JobRunning,
		}, converter, store)
		manyJobs(t, 20, &createJobsOpts{
			queue:  "queue-3",
			jobSet: "job-set-2",
			state:  lookout.JobCancelled,
		}, converter, store)

		result, err := repo.GroupBy(
			armadacontext.TODO(),
			[]*model.Filter{},
			true,
			&model.Order{
				Field:     "count",
				Direction: "DESC",
			},
			&model.GroupedField{
				Field: "jobSet",
			},
			[]string{},
			0,
			10,
		)
		require.NoError(t, err)
		require.Len(t, result.Groups, 2)
		assert.Equal(t, result.Groups, []*model.JobGroup{
			{
				Name:       "job-set-2",
				Count:      40,
				Aggregates: map[string]interface{}{},
			},
			{
				Name:       "job-set-1",
				Count:      20,
				Aggregates: map[string]interface{}{},
			},
		})
		return nil
	})
	require.NoError(t, err)
}

type createJobsOpts struct {
	queue              string
	jobSet             string
	state              lookout.JobState
	annotations        map[string]string
	submittedTime      *time.Time
	lastTransitionTime *time.Time
	cluster            *string
	node               *string
}

type createJobsFn func(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator

func manyJobs(t *testing.T, n int, opts *createJobsOpts, converter *instructions.InstructionConverter, store *lookoutdb.LookoutDb) {
	t.Helper()
	var sequences []*armadaevents.EventSequence
	build := getCreateJobsFn(opts.state)
	for i := 0; i < n; i++ {
		job := build(opts, NewJobSimulator(converter, store))
		sequences = append(sequences, job.eventSequences()...)
	}
	ctx := armadacontext.Background()
	require.NoError(t, store.Store(ctx, converter.Convert(ctx, &utils.EventsWithIds[*armadaevents.EventSequence]{Events: sequences})))
}

func getCreateJobsFn(state lookout.JobState) createJobsFn {
	switch state {
	case lookout.JobQueued:
		return makeQueued
	case lookout.JobLeased:
		return makeLeased
	case lookout.JobPending:
		return makePending
	case lookout.JobRunning:
		return makeRunning
	case lookout.JobSucceeded:
		return makeSucceeded
	case lookout.JobFailed:
		return makeFailed
	case lookout.JobCancelled:
		return makeCancelled
	case lookout.JobPreempted:
		return makePreempted
	default:
		return makeQueued
	}
}

func makeQueued(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	if opts.lastTransitionTime != nil {
		tSubmit = *opts.lastTransitionTime
	}
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		})
}

func makeLeased(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Lease(uuid.NewString(), cluster, node, pool, lastTransitionTime)
}

func makePending(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Pending(uuid.NewString(), cluster, lastTransitionTime)
}

func makeRunning(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	runId := uuid.NewString()
	clusterValue := cluster
	if opts.cluster != nil {
		clusterValue = *opts.cluster
	}
	nodeValue := node
	if opts.node != nil {
		nodeValue = *opts.node
	}
	return simulator.Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
		Annotations: opts.annotations,
	}).
		Pending(runId, clusterValue, lastTransitionTime.Add(-1*time.Minute)).
		Running(runId, nodeValue, lastTransitionTime)
}

func makeSucceeded(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	runId := uuid.NewString()
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Pending(runId, cluster, lastTransitionTime.Add(-2*time.Minute)).
		Running(runId, cluster, lastTransitionTime.Add(-1*time.Minute)).
		RunSucceeded(runId, lastTransitionTime).
		Succeeded(lastTransitionTime)
}

func makeFailed(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	runId := uuid.NewString()
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Pending(runId, cluster, lastTransitionTime.Add(-2*time.Minute)).
		Running(runId, cluster, lastTransitionTime.Add(-1*time.Minute)).
		RunFailed(runId, node, 1, "error", "debug", lastTransitionTime).
		Failed(node, 1, "error", lastTransitionTime)
}

func makeCancelled(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Cancelled(lastTransitionTime, cancelUser)
}

func makePreempted(opts *createJobsOpts, simulator *JobSimulator) *JobSimulator {
	tSubmit := baseTime
	if opts.submittedTime != nil {
		tSubmit = *opts.submittedTime
	}
	lastTransitionTime := baseTime
	if opts.lastTransitionTime != nil {
		lastTransitionTime = *opts.lastTransitionTime
	}
	runId := uuid.NewString()
	return simulator.
		Submit(opts.queue, opts.jobSet, owner, namespace, tSubmit, &JobOptions{
			Annotations: opts.annotations,
		}).
		Pending(runId, cluster, lastTransitionTime.Add(-2*time.Minute)).
		Running(runId, cluster, lastTransitionTime.Add(-1*time.Minute)).
		Preempted(lastTransitionTime)
}
