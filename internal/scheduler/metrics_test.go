package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	clock "k8s.io/utils/clock/testing"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	commonmetrics "github.com/armadaproject/armada/internal/common/metrics"
	"github.com/armadaproject/armada/internal/common/pointer"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/metrics"
	schedulermocks "github.com/armadaproject/armada/internal/scheduler/mocks"
	"github.com/armadaproject/armada/internal/scheduler/pricing"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

func TestMetricsCollector_TestCollect_QueueMetrics(t *testing.T) {
	gb := float64(1024 * 1024 * 1024)
	queuedJobs := make([]*jobdb.Job, 3)
	runningJobs := make([]*jobdb.Job, 3)
	for i := 0; i < len(queuedJobs); i++ {
		startTime := testfixtures.BaseTime.Add(-time.Duration(100*i) * time.Second).UnixNano()
		bids := map[string]pricing.Bid{
			testfixtures.TestPool: {QueuedBid: float64(i), RunningBid: float64(i) + 100},
		}
		queuedJobs[i] = testfixtures.TestQueuedJobDbJob().WithCreated(startTime).WithBidPrices(bids)
		runningJobs[i] = testfixtures.TestRunningJobDbJob(startTime).WithBidPrices(bids)
	}

	// Run that has been returned
	runStartTime := testfixtures.BaseTime.Add(-time.Duration(400) * time.Second).UnixNano()
	runTerminatedTime := testfixtures.BaseTime.Add(-time.Duration(200) * time.Second)
	run := jobdb.MinimalRun(uuid.New().String(), runStartTime)
	run = run.WithFailed(true)
	run = run.WithReturned(true)
	run = run.WithTerminatedTime(&runTerminatedTime)

	jobCreationTime := testfixtures.BaseTime.Add(-time.Duration(500) * time.Second).UnixNano()
	jobWithTerminatedRun := testfixtures.TestQueuedJobDbJob().WithCreated(jobCreationTime).WithUpdatedRun(run)

	bids := map[string]pricing.Bid{
		testfixtures.TestPool:  {QueuedBid: 1, RunningBid: 2},
		testfixtures.TestPool2: {QueuedBid: 2, RunningBid: 4},
	}
	queuedJobMultiplePools := testfixtures.TestQueuedJobDbJob().WithCreated(jobCreationTime).WithPools([]string{testfixtures.TestPool, testfixtures.TestPool2}).WithBidPrices(bids)

	queue := testfixtures.MakeTestQueue()
	queue.Labels = map[string]string{"foo": "bar"}

	tests := map[string]struct {
		initialJobs []*jobdb.Job
		queues      []*api.Queue
		expected    []prometheus.Metric
	}{
		"queued metrics": {
			initialJobs: queuedJobs,
			queues:      []*api.Queue{queue},
			expected: []prometheus.Metric{
				commonmetrics.NewQueueSizeMetric(3.0, testfixtures.TestQueue, commonmetrics.QueueStateValidated),
				commonmetrics.NewQueueSizeMetric(0.0, testfixtures.TestQueue, commonmetrics.QueueStateUnvalidated),
				commonmetrics.NewQueueDistinctSchedulingKeyMetric(1.0, testfixtures.TestQueue),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "None"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "None"),
				commonmetrics.NewQueueDuration(3, 300,
					map[float64]uint64{60: 1, 600: 3, 1800: 3, 3600: 3, 10800: 3, 43200: 3, 86400: 3, 172800: 3, 604800: 3},
					testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueDuration(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueDuration(200, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueDuration(100, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueuePriceQueuedMetric(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueuePriceQueuedMetric(2, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueuePriceQueuedMetric(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(3, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(3, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(3*gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(3, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueuePriorityMetric(100, testfixtures.TestQueue),
				commonmetrics.NewQueueLabelsMetric(testfixtures.TestQueue, map[string]string{"foo": "bar"}),
			},
		},
		"queued metrics for requeued job": {
			// This job was requeued and has a terminated run
			// The queue duration stats should count from the time the last run finished instead of job creation time
			initialJobs: []*jobdb.Job{jobWithTerminatedRun},
			queues:      []*api.Queue{queue},
			expected: []prometheus.Metric{
				commonmetrics.NewQueueSizeMetric(1.0, testfixtures.TestQueue, commonmetrics.QueueStateValidated),
				commonmetrics.NewQueueSizeMetric(0.0, testfixtures.TestQueue, commonmetrics.QueueStateUnvalidated),
				commonmetrics.NewQueueDistinctSchedulingKeyMetric(1.0, testfixtures.TestQueue),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "None"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "None"),
				commonmetrics.NewQueueDuration(1, 200,
					map[float64]uint64{60: 0, 600: 1, 1800: 1, 3600: 1, 10800: 1, 43200: 1, 86400: 1, 172800: 1, 604800: 1},
					testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueDuration(200, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueDuration(200, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueDuration(200, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueuePriceQueuedMetric(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueuePriceQueuedMetric(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueuePriceQueuedMetric(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
			},
		},
		"queued metrics for queued job - multi pool": {
			// This job was requeued and has a terminated run
			// The queue duration stats should count from the time the last run finished instead of job creation time
			initialJobs: []*jobdb.Job{queuedJobMultiplePools},
			queues:      []*api.Queue{queue},
			expected: []prometheus.Metric{
				commonmetrics.NewQueueSizeMetric(1.0, testfixtures.TestQueue, commonmetrics.QueueStateValidated),
				commonmetrics.NewQueueSizeMetric(0.0, testfixtures.TestQueue, commonmetrics.QueueStateUnvalidated),
				commonmetrics.NewQueueDistinctSchedulingKeyMetric(1.0, testfixtures.TestQueue),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "None"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "None"),
				commonmetrics.NewQueueDuration(1, 500,
					map[float64]uint64{60: 0, 600: 1, 1800: 1, 3600: 1, 10800: 1, 43200: 1, 86400: 1, 172800: 1, 604800: 1},
					testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueDuration(1, 500,
					map[float64]uint64{60: 0, 600: 1, 1800: 1, 3600: 1, 10800: 1, 43200: 1, 86400: 1, 172800: 1, 604800: 1},
					testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMinQueueDuration(500, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueDuration(500, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueDuration(500, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueuePriceQueuedMetric(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueuePriceQueuedMetric(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueuePriceQueuedMetric(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMaxQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMedianQueueResources(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRolePrimary),
				commonmetrics.NewMinQueueDuration(500, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMaxQueueDuration(500, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMedianQueueDuration(500, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMinQueuePriceQueuedMetric(2, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMaxQueuePriceQueuedMetric(2, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMedianQueuePriceQueuedMetric(2, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMinQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMaxQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMedianQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewQueueResources(gb, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMinQueueResources(gb, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMaxQueueResources(gb, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewMedianQueueResources(gb, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRoleSecondary),
				commonmetrics.NewCountQueueResources(1, testfixtures.TestPool2, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory", commonmetrics.AccountingRoleSecondary),
			},
		},
		"queued metrics for validated and unvalidated jobs": {
			initialJobs: []*jobdb.Job{
				testfixtures.TestQueuedJobDbJob().WithValidated(true),
				testfixtures.TestQueuedJobDbJob().WithValidated(false),
			},
			queues: []*api.Queue{queue},
			expected: []prometheus.Metric{
				commonmetrics.NewQueueSizeMetric(1.0, testfixtures.TestQueue, commonmetrics.QueueStateValidated),
				commonmetrics.NewQueueSizeMetric(1.0, testfixtures.TestQueue, commonmetrics.QueueStateUnvalidated),
			},
		},
		"running metrics": {
			initialJobs: runningJobs,
			queues:      []*api.Queue{queue},
			expected: []prometheus.Metric{
				commonmetrics.NewQueueSizeMetric(0.0, testfixtures.TestQueue, commonmetrics.QueueStateValidated),
				commonmetrics.NewQueueSizeMetric(0.0, testfixtures.TestQueue, commonmetrics.QueueStateUnvalidated),
				commonmetrics.NewQueueDistinctSchedulingKeyMetric(0.0, testfixtures.TestQueue),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "A"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "B"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "C"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "D"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "E"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "F"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "G"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "H"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.QueuedPhase, "None"),
				commonmetrics.NewQueuePriceBandBidMetric(0, testfixtures.TestPool, testfixtures.TestQueue, commonmetrics.RunningPhase, "None"),
				commonmetrics.NewJobRunRunDuration(3, 300,
					map[float64]uint64{60: 1, 600: 3, 1800: 3, 3600: 3, 10800: 3, 43200: 3, 86400: 3, 172800: 3, 604800: 3},
					testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMinJobRunDuration(0, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMaxJobRunDuration(200, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMedianJobRunDuration(100, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMinQueuePriceRunningMetric(pricing.NonPreemptibleRunningPrice, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMaxQueuePriceRunningMetric(pricing.NonPreemptibleRunningPrice, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMedianQueuePriceRunningMetric(pricing.NonPreemptibleRunningPrice, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue),
				commonmetrics.NewMinQueueAllocated(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu"),
				commonmetrics.NewMaxQueueAllocated(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu"),
				commonmetrics.NewMedianQueueAllocated(1, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "cpu"),
				commonmetrics.NewMinQueueAllocated(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory"),
				commonmetrics.NewMaxQueueAllocated(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory"),
				commonmetrics.NewMedianQueueAllocated(gb, testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, testfixtures.TestQueue, "None", "memory"),
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			testClock := clock.NewFakeClock(testfixtures.BaseTime)
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// set up job db with initial jobs
			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			txn := jobDb.WriteTxn()
			err := txn.Upsert(tc.initialJobs)
			require.NoError(t, err)
			txn.Commit()

			queueCache := schedulermocks.NewMockQueueCache(ctrl)
			queueCache.EXPECT().GetAll(ctx).Return(tc.queues, nil).Times(1)

			executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			executorRepository.EXPECT().GetExecutors(ctx).Return([]*schedulerobjects.Executor{}, nil)
			executorRepository.EXPECT().GetExecutorSettings(ctx).Return([]*schedulerobjects.ExecutorSettings{}, nil)

			collector := NewMetricsCollector(
				jobDb,
				queueCache,
				pricing.NoopBidPriceProvider{},
				executorRepository,
				testfixtures.TestSchedulingConfig().Pools,
				[]string{testfixtures.TestPool},
				2*time.Second,
				testfixtures.TestEmptyFloatingResources,
				"",
			)
			collector.clock = testClock
			err = collector.refresh(ctx)
			require.NoError(t, err)
			metricChan := make(chan prometheus.Metric, 1000) // large buffer so we don't block
			collector.Collect(metricChan)
			close(metricChan)
			actual := make([]prometheus.Metric, 0)
			for m := range metricChan {
				actual = append(actual, m)
			}
			require.NoError(t, err)
			for i := 0; i < len(tc.expected); i++ {
				a1 := tc.expected[i]
				valid := assert.Contains(t, actual, a1)
				if !valid {

					fmt.Println(fmt.Sprintf("%s", a1.Desc().String()))
					fmt.Println(fmt.Sprintf("%v", a1))
				}
			}
		})
	}
}

func TestMetricsCollector_TestCollect_ClusterMetrics(t *testing.T) {
	executor := createExecutor("cluster-1", createNode("type-1", "none"), createNode("type-1", "none"))
	executorWithMultipleNodeTypes := createExecutor("cluster-1", createNode("type-1", "reservation-1"), createNode("type-2", "reservation-2"))

	unschedulableNode := createNode("type-1", "none")
	unschedulableNode.Unschedulable = true

	executorWithUnschedulableNodes := createExecutor("cluster-1", createNode("type-1", "none"), unschedulableNode)

	job1 := testfixtures.TestRunningJobDbJob(0)
	job2 := testfixtures.TestRunningJobDbJob(0)
	nodeWithJobs := createNode("type-1", "none")
	nodeWithJobs.StateByJobRunId[job1.LatestRun().Id()] = schedulerobjects.JobRunState_PENDING
	nodeWithJobs.StateByJobRunId[job2.LatestRun().Id()] = schedulerobjects.JobRunState_RUNNING
	nodeWithJobs.ResourceUsageByQueueAndPool = []*schedulerobjects.PoolQueueResource{
		{
			Pool:  testfixtures.TestPool,
			Queue: testfixtures.TestQueue,
			Resources: &schedulerobjects.ResourceList{
				Resources: map[string]*resource.Quantity{
					"cpu":    pointer.MustParseResource("1"),
					"memory": pointer.MustParseResource("1Gi"),
				},
			},
		},
	}

	executorWithJobs := createExecutor("cluster-1", nodeWithJobs)

	userTaintedNode := createNode("type-1", "none")
	userTaintedNode.NodeTaints = []*schedulerobjects.NodeTaint{{Taint: &v1.Taint{Key: "example.com/user"}, Category: "user", UserFacing: true}}
	platformTaintedNode := createNode("type-1", "none")
	platformTaintedNode.NodeTaints = []*schedulerobjects.NodeTaint{
		{Taint: &v1.Taint{Key: "example.com/z"}, Category: "platform"},
		{Taint: &v1.Taint{Key: "example.com/a"}, Category: "platform"},
	}
	executorWithTaintedNodes := createExecutor("cluster-1", createNode("type-1", "none"), userTaintedNode, platformTaintedNode)

	tests := map[string]struct {
		jobDbJobs                []*jobdb.Job
		floatingResourceTypes    *floatingresources.FloatingResourceTypes
		executors                []*schedulerobjects.Executor
		expected                 []prometheus.Metric
		expectedExecutorSettings []*schedulerobjects.ExecutorSettings
	}{
		"empty cluster single node type": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executor},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(2, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(2, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"empty cluster multi node type": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executorWithMultipleNodeTypes},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-2", "reservation-2", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"empty cluster with unschedulable node": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executorWithUnschedulableNodes},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(2, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"cluster with jobs": {
			jobDbJobs: []*jobdb.Job{job1, job2},
			executors: []*schedulerobjects.Executor{executorWithJobs},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewQueueLeasedPodCount(1, "cluster-1", testfixtures.TestPool, testfixtures.TestQueue, "Pending", "type-1", "none"),
				commonmetrics.NewQueueLeasedPodCount(1, "cluster-1", testfixtures.TestPool, testfixtures.TestQueue, "Running", "type-1", "none"),
				commonmetrics.NewNodeJobPhaseCountMetric(1, nodeWithJobs.Name, "cluster-1", "Pending"),
				commonmetrics.NewNodeJobPhaseCountMetric(1, nodeWithJobs.Name, "cluster-1", "Running"),
				commonmetrics.NewQueueAllocated(2, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, "None", "cpu", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewQueueAllocated(2*1024*1024*1024, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, testfixtures.TestDefaultPriorityClass, "None", "memory", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewQueueUsed(1, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewQueueUsed(1*1024*1024*1024, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"jobs missing from jobDb": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executorWithJobs},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewQueueUsed(1, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewQueueUsed(1*1024*1024*1024, testfixtures.TestQueue, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, ""),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"cluster with categorised taints": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executorWithTaintedNodes},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterAvailableCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterAvailableCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterTotalCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterTotalCapacity(1, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "user"),
				commonmetrics.NewClusterFarmCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterFarmCapacity(256*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "platform"),
				commonmetrics.NewClusterCordonedStatus(0.0, "cluster-1", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"floating resources": {
			jobDbJobs:             []*jobdb.Job{},
			floatingResourceTypes: testfixtures.TestFloatingResources,
			executors:             []*schedulerobjects.Executor{},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(10, "floating", "pool", "test-floating-resource", "", "", "", "", "", ""),
				commonmetrics.NewClusterTotalCapacity(10, "floating", "pool", "test-floating-resource", "", "", "", "", "", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{},
		},
		"cordoned cluster single node type": {
			jobDbJobs: []*jobdb.Job{},
			executors: []*schedulerobjects.Executor{executor},
			expected: []prometheus.Metric{
				commonmetrics.NewPoolInfoMetric(testfixtures.TestPool),
				commonmetrics.NewClusterAvailableCapacity(0.0, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(0.0, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(0.0, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(2, "cluster-1", testfixtures.TestPool, "nodes", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(64, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterFarmCapacity(512*1024*1024*1024, "cluster-1", testfixtures.TestPool, "memory", "type-1", "none", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterCordonedStatus(1.0, "cluster-1", "bad executor", ""),
				commonmetrics.NewJobDBCumulativeInternedStrings(0.0),
			},
			expectedExecutorSettings: []*schedulerobjects.ExecutorSettings{
				{
					ExecutorId:   "cluster-1",
					Cordoned:     true,
					CordonReason: "bad executor",
				},
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			testClock := clock.NewFakeClock(testfixtures.BaseTime)
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// set up job db with initial jobs
			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			txn := jobDb.WriteTxn()
			err := txn.Upsert(tc.jobDbJobs)
			require.NoError(t, err)
			txn.Commit()

			queueCache := schedulermocks.NewMockQueueCache(ctrl)
			queueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{}, nil).Times(1)

			executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			executorRepository.EXPECT().GetExecutors(ctx).Return(tc.executors, nil)
			executorRepository.EXPECT().GetExecutorSettings(ctx).Return(tc.expectedExecutorSettings, nil)

			if tc.floatingResourceTypes == nil {
				tc.floatingResourceTypes = testfixtures.TestEmptyFloatingResources
			}

			collector := NewMetricsCollector(
				jobDb,
				queueCache,
				pricing.NoopBidPriceProvider{},
				executorRepository,
				testfixtures.TestSchedulingConfig().Pools,
				[]string{testfixtures.TestPool},
				2*time.Second,
				tc.floatingResourceTypes,
				"",
			)
			collector.clock = testClock
			err = collector.refresh(ctx)
			require.NoError(t, err)
			metricChan := make(chan prometheus.Metric, 1000) // large buffer so we don't block
			collector.Collect(metricChan)
			close(metricChan)
			actual := make([]prometheus.Metric, 0)
			for m := range metricChan {
				println(m.Desc().String())
				actual = append(actual, m)
			}
			require.NoError(t, err)
			require.Equal(t, len(tc.expected), len(actual))
			for i := 0; i < len(tc.expected); i++ {
				a1 := actual[i]
				// As resources are a map, the ordering isn't deterministic, so we have to use compare
				// Alternatively if we can work out how to sort prometheus.Metric we could do that instead
				assert.Contains(t, tc.expected, a1)
			}
		})
	}
}

func TestMetricsCollector_TestCollect_ClusterMetricsAvailableCapacity(t *testing.T) {
	node := createNode("type-1", "reservation-1")
	cordonedNode := createNode("type-1", "reservation-1")
	cordonedNode.Unschedulable = true
	job := testfixtures.TestRunningJobDbJob(0)
	node.StateByJobRunId[job.LatestRun().Id()] = schedulerobjects.JobRunState_RUNNING
	cordonedNode.StateByJobRunId[job.LatestRun().Id()] = schedulerobjects.JobRunState_RUNNING

	tests := map[string]struct {
		poolConfig       []configuration.PoolConfig
		runningJobs      []*jobdb.Job
		nodes            []*schedulerobjects.Node
		executorSettings []*schedulerobjects.ExecutorSettings
		expected         []prometheus.Metric
	}{
		"No away pools": {
			poolConfig: []configuration.PoolConfig{
				{Name: testfixtures.TestPool},
			},
			runningJobs:      []*jobdb.Job{job},
			nodes:            []*schedulerobjects.Node{node},
			executorSettings: []*schedulerobjects.ExecutorSettings{},
			expected: []prometheus.Metric{
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
			},
		},
		"Away pools": {
			poolConfig: []configuration.PoolConfig{
				{
					Name: testfixtures.TestPool,
				},
				{
					Name:      testfixtures.TestPool2,
					AwayPools: []configuration.AwayPoolConfig{{Name: testfixtures.TestPool}},
				},
			},
			runningJobs:      []*jobdb.Job{job},
			nodes:            []*schedulerobjects.Node{node},
			executorSettings: []*schedulerobjects.ExecutorSettings{},
			expected: []prometheus.Metric{
				commonmetrics.NewClusterAvailableCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(31, "cluster-1", testfixtures.TestPool2, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassShared, "", "none"),
				commonmetrics.NewClusterTotalCapacity(31, "cluster-1", testfixtures.TestPool2, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassShared, "", "none"),
			},
		},
		"Away pools - cordoned node": {
			poolConfig: []configuration.PoolConfig{
				{
					Name: testfixtures.TestPool,
				},
				{
					Name:      testfixtures.TestPool2,
					AwayPools: []configuration.AwayPoolConfig{{Name: testfixtures.TestPool}},
				},
			},
			runningJobs:      []*jobdb.Job{job},
			nodes:            []*schedulerobjects.Node{cordonedNode},
			executorSettings: []*schedulerobjects.ExecutorSettings{},
			expected: []prometheus.Metric{
				commonmetrics.NewClusterAvailableCapacity(0, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterAvailableCapacity(0, "cluster-1", testfixtures.TestPool2, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassShared, "", "none"),
				commonmetrics.NewClusterTotalCapacity(31, "cluster-1", testfixtures.TestPool2, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassShared, "", "none"),
			},
		},
		"Cordoned cluster": {
			poolConfig: []configuration.PoolConfig{
				{Name: testfixtures.TestPool},
			},
			runningJobs: []*jobdb.Job{job},
			nodes:       []*schedulerobjects.Node{node},
			executorSettings: []*schedulerobjects.ExecutorSettings{
				{
					ExecutorId:   "cluster-1",
					Cordoned:     true,
					CordonReason: "bad executor",
				},
			},
			expected: []prometheus.Metric{
				commonmetrics.NewClusterAvailableCapacity(0, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
				commonmetrics.NewClusterTotalCapacity(32, "cluster-1", testfixtures.TestPool, "cpu", "type-1", "reservation-1", testfixtures.TestPool, metrics.CapacityClassDedicated, "", "none"),
			},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			testClock := clock.NewFakeClock(testfixtures.BaseTime)
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// set up job db with initial jobs
			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			txn := jobDb.WriteTxn()
			err := txn.Upsert(tc.runningJobs)
			require.NoError(t, err)
			txn.Commit()

			queueCache := schedulermocks.NewMockQueueCache(ctrl)
			queueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{}, nil).Times(1)

			executors := []*schedulerobjects.Executor{
				createExecutor("cluster-1", tc.nodes...),
			}

			executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			executorRepository.EXPECT().GetExecutors(ctx).Return(executors, nil)
			executorRepository.EXPECT().GetExecutorSettings(ctx).Return(tc.executorSettings, nil)

			collector := NewMetricsCollector(
				jobDb,
				queueCache,
				pricing.NoopBidPriceProvider{},
				executorRepository,
				tc.poolConfig,
				[]string{testfixtures.TestPool},
				2*time.Second,
				testfixtures.TestEmptyFloatingResources,
				"",
			)
			collector.clock = testClock
			err = collector.refresh(ctx)
			require.NoError(t, err)
			metricChan := make(chan prometheus.Metric, 1000) // large buffer so we don't block
			collector.Collect(metricChan)
			close(metricChan)
			actual := make([]prometheus.Metric, 0)
			for m := range metricChan {
				actual = append(actual, m)
			}
			require.NoError(t, err)
			for i := 0; i < len(tc.expected); i++ {
				// As resources are a map, the ordering isn't deterministic, so we have to use compare
				// Alternatively if we can work out how to sort prometheus.Metric we could do that instead
				assert.Contains(t, actual, tc.expected[i])
			}
		})
	}
}

func TestMetricsCollector_ScalableUnitLabel(t *testing.T) {
	queue := testfixtures.MakeTestQueue()

	tests := map[string]struct {
		scalableUnitLabel    string
		nodeLabels           map[string]string
		expectedScalableUnit string
	}{
		"no scalable unit label configured": {
			scalableUnitLabel:    "",
			nodeLabels:           map[string]string{"metadata.gresearch.co.uk/scalable-unit": "su-123"},
			expectedScalableUnit: "",
		},
		"scalable unit label configured and node has label": {
			scalableUnitLabel:    "metadata.gresearch.co.uk/scalable-unit",
			nodeLabels:           map[string]string{"metadata.gresearch.co.uk/scalable-unit": "su-123"},
			expectedScalableUnit: "su-123",
		},
		"scalable unit label configured but node missing label": {
			scalableUnitLabel:    "metadata.gresearch.co.uk/scalable-unit",
			nodeLabels:           map[string]string{},
			expectedScalableUnit: "",
		},
		"scalable unit label configured with different key": {
			scalableUnitLabel:    "other-label-key",
			nodeLabels:           map[string]string{"metadata.gresearch.co.uk/scalable-unit": "su-123"},
			expectedScalableUnit: "",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			testClock := clock.NewFakeClock(testfixtures.BaseTime)
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// Create a fresh job for each test case
			job := testfixtures.TestRunningJobDbJob(0)

			// Create node with the test case's labels
			node := createNodeWithLabels("type-1", "none", tc.nodeLabels)
			node.StateByJobRunId[job.LatestRun().Id()] = schedulerobjects.JobRunState_RUNNING

			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			txn := jobDb.WriteTxn()
			err := txn.Upsert([]*jobdb.Job{job})
			require.NoError(t, err)
			txn.Commit()

			queueCache := schedulermocks.NewMockQueueCache(ctrl)
			queueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{queue}, nil).Times(1)

			executor := createExecutor("cluster-1", node)

			executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
			executorRepository.EXPECT().GetExecutors(ctx).Return([]*schedulerobjects.Executor{executor}, nil)
			executorRepository.EXPECT().GetExecutorSettings(ctx).Return([]*schedulerobjects.ExecutorSettings{}, nil)

			collector := NewMetricsCollector(
				jobDb,
				queueCache,
				pricing.NoopBidPriceProvider{},
				executorRepository,
				testfixtures.TestSchedulingConfig().Pools,
				[]string{testfixtures.TestPool},
				2*time.Second,
				testfixtures.TestEmptyFloatingResources,
				tc.scalableUnitLabel,
			)
			collector.clock = testClock
			err = collector.refresh(ctx)
			require.NoError(t, err)

			metricChan := make(chan prometheus.Metric, 1000)
			collector.Collect(metricChan)
			close(metricChan)

			// Collect all metrics and find QueueAllocated metrics
			actual := make([]prometheus.Metric, 0)
			for m := range metricChan {
				actual = append(actual, m)
			}

			// Check that the expected QueueAllocated metric with correct scalableUnit is present
			expectedCpuMetric := commonmetrics.NewQueueAllocated(
				1, // cpu value
				testfixtures.TestQueue,
				"cluster-1",
				testfixtures.TestPool,
				testfixtures.TestDefaultPriorityClass,
				"None",
				"cpu",
				"type-1",
				"none",
				testfixtures.TestPool,
				tc.expectedScalableUnit,
			)
			assert.Contains(t, actual, expectedCpuMetric, "Expected QueueAllocated metric with scalableUnit=%q", tc.expectedScalableUnit)
		})
	}
}

func createExecutor(clusterName string, nodes ...*schedulerobjects.Node) *schedulerobjects.Executor {
	return &schedulerobjects.Executor{
		Id:    clusterName,
		Pool:  testfixtures.TestPool,
		Nodes: nodes,
	}
}

func createNodeWithLabels(nodeType string, reservation string, labels map[string]string) *schedulerobjects.Node {
	node := createNode(nodeType, reservation)
	for k, v := range labels {
		node.Labels[k] = v
	}
	return node
}

type stubBidPriceProvider struct {
	snapshot pricing.BidPriceSnapshot
}

func (s stubBidPriceProvider) GetBidPrices(_ *armadacontext.Context) (pricing.BidPriceSnapshot, error) {
	return s.snapshot, nil
}

func TestMetricsCollector_BidPriceCacheLastRefresh(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()

	queueCache := schedulermocks.NewMockQueueCache(ctrl)
	queueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{}, nil).Times(1)

	executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
	executorRepository.EXPECT().GetExecutors(ctx).Return([]*schedulerobjects.Executor{}, nil)
	executorRepository.EXPECT().GetExecutorSettings(ctx).Return([]*schedulerobjects.ExecutorSettings{}, nil)

	snapshotTime := testfixtures.BaseTime
	collector := NewMetricsCollector(
		testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		queueCache,
		stubBidPriceProvider{snapshot: pricing.BidPriceSnapshot{Timestamp: snapshotTime}},
		executorRepository,
		testfixtures.TestSchedulingConfig().Pools,
		[]string{testfixtures.TestPool},
		2*time.Second,
		testfixtures.TestEmptyFloatingResources,
		"",
	)
	require.NoError(t, collector.refresh(ctx))

	metricChan := make(chan prometheus.Metric, 1000)
	collector.Collect(metricChan)
	close(metricChan)
	var actual []prometheus.Metric
	for m := range metricChan {
		actual = append(actual, m)
	}

	assert.Contains(t, actual, commonmetrics.NewBidPriceCacheLastRefreshMetric(snapshotTime))
}

func createNode(nodeType string, reservation string) *schedulerobjects.Node {
	node := testfixtures.TestSchedulerObjectsNode(
		[]int32{},
		map[string]*resource.Quantity{
			"cpu":    pointer.MustParseResource("32"),
			"memory": pointer.MustParseResource("256Gi"),
		},
	)
	node.ReportingNodeType = nodeType
	node.Reservation = reservation
	node.StateByJobRunId = map[string]schedulerobjects.JobRunState{}
	node.ResourceUsageByQueueAndPool = []*schedulerobjects.PoolQueueResource{}
	return node
}

func TestMetricsCollector_StoppingJobs(t *testing.T) {
	stoppingJob := func(pool string, cause armadaevents.StopCause) *jobdb.Job {
		job := testfixtures.TestRunningJobDbJob(testfixtures.BaseTime.UnixNano())
		return job.WithUpdatedRun(job.LatestRun().WithPool(pool).WithStopRequest(&jobdb.StopRequest{Cause: cause}))
	}
	initialJobs := []*jobdb.Job{
		stoppingJob(testfixtures.TestPool, armadaevents.StopCause_STOP_CAUSE_PREEMPTION),
		stoppingJob(testfixtures.TestPool, armadaevents.StopCause_STOP_CAUSE_PREEMPTION),
		stoppingJob(testfixtures.TestPool, armadaevents.StopCause_STOP_CAUSE_CANCELLATION),
		stoppingJob(testfixtures.TestPool2, armadaevents.StopCause_STOP_CAUSE_PREEMPTION),
		testfixtures.TestRunningJobDbJob(testfixtures.BaseTime.UnixNano()),
	}
	expected := []prometheus.Metric{
		commonmetrics.NewStoppingJobsMetric(2, testfixtures.TestPool, "preemption"),
		commonmetrics.NewStoppingJobsMetric(1, testfixtures.TestPool, "cancellation"),
		commonmetrics.NewStoppingJobsMetric(1, testfixtures.TestPool2, "preemption"),
	}

	ctrl := gomock.NewController(t)
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	t.Cleanup(cancel)

	jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert(initialJobs))
	txn.Commit()

	queueCache := schedulermocks.NewMockQueueCache(ctrl)
	queueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{testfixtures.MakeTestQueue()}, nil).Times(1)
	executorRepository := schedulermocks.NewMockExecutorRepository(ctrl)
	executorRepository.EXPECT().GetExecutors(ctx).Return([]*schedulerobjects.Executor{}, nil)
	executorRepository.EXPECT().GetExecutorSettings(ctx).Return([]*schedulerobjects.ExecutorSettings{}, nil)

	collector := NewMetricsCollector(
		jobDb,
		queueCache,
		pricing.NoopBidPriceProvider{},
		executorRepository,
		testfixtures.TestSchedulingConfig().Pools,
		[]string{testfixtures.TestPool},
		2*time.Second,
		testfixtures.TestEmptyFloatingResources,
		"",
	)
	collector.clock = clock.NewFakeClock(testfixtures.BaseTime)
	require.NoError(t, collector.refresh(ctx))

	metricChan := make(chan prometheus.Metric, 1000)
	collector.Collect(metricChan)
	close(metricChan)
	var actual []prometheus.Metric
	for m := range metricChan {
		if m.Desc() == commonmetrics.StoppingJobsDesc {
			actual = append(actual, m)
		}
	}
	assert.ElementsMatch(t, expected, actual)
}
