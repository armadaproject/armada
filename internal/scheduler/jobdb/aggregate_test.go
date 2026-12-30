package jobdb

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	k8sResource "k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

const aggregateTestPriorityClass = "foo"

func newAggregateTestJob(t testing.TB, jobDb *JobDb, id, queue string, queued bool, pools []string, cpu int64) *Job {
	t.Helper()
	return newAggregateTestJobWithPC(t, jobDb, id, queue, aggregateTestPriorityClass, queued, pools, v1.ResourceList{
		"cpu": *k8sResource.NewQuantity(cpu, k8sResource.DecimalSI),
	})
}

func newAggregateTestJobWithPC(t testing.TB, jobDb *JobDb, id, queue, priorityClass string, queued bool, pools []string, requests v1.ResourceList) *Job {
	t.Helper()
	info := &internaltypes.JobSchedulingInfo{
		PriorityClass: priorityClass,
		PodRequirements: &internaltypes.PodRequirements{
			ResourceRequirements: v1.ResourceRequirements{
				Requests: requests,
			},
		},
	}
	job, err := jobDb.NewJob(id, "jobset", queue, 0, info, queued, 0, false, false, false, 0, true, pools, 0)
	require.NoError(t, err)
	return job
}

func cpuAndMemory(cpu int64, memoryGi int64) v1.ResourceList {
	return v1.ResourceList{
		"cpu":    *k8sResource.NewQuantity(cpu, k8sResource.DecimalSI),
		"memory": *k8sResource.NewQuantity(memoryGi, k8sResource.BinarySI),
	}
}

func cpuOf(rl internaltypes.ResourceList) int64 {
	q := rl.GetByNameZeroIfMissing("cpu")
	return q.Value()
}

// demandForPool queries the demand for each queue in a pool.
func demandForPool(txn *Txn, pool string, queues ...string) map[string]map[string]internaltypes.ResourceList {
	demand := make(map[string]map[string]internaltypes.ResourceList, len(queues))
	for _, queue := range queues {
		byPriorityClass := txn.GetQueueDemand(pool, queue)
		if len(byPriorityClass) == 0 {
			continue
		}
		demand[queue] = byPriorityClass
	}
	return demand
}

func TestJobAggregate_JobAggregate(t *testing.T) {
	jobDb := NewTestJobDb()

	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1", "pool-2"}, 1)
	jobB := newAggregateTestJob(t, jobDb, "jobB", "queue-1", true, []string{"pool-1"}, 2)
	// Leased jobs never contribute to the queued-demand aggregate.
	jobC := newAggregateTestJob(t, jobDb, "jobC", "queue-2", false, []string{"pool-1"}, 3).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 5)
	jobD := newAggregateTestJob(t, jobDb, "jobD", "queue-3", false, []string{"pool-2"}, 4).
		WithNewRun("executor-2", "node-2", "node-2", "pool-2", 5)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA, jobB, jobC, jobD}))
	txn.Commit()

	readTxn := jobDb.ReadTxn()

	// Queued demand on pool-1 is the sum of queued jobs eligible for it.
	demand := demandForPool(readTxn, "pool-1", "queue-1", "queue-2", "queue-3")
	assert.Equal(t, int64(3), cpuOf(demand["queue-1"][aggregateTestPriorityClass]))
	// Leased jobs contribute nothing.
	assert.Nil(t, demand["queue-2"])
	assert.Nil(t, demand["queue-3"])

	// jobA is eligible for pool-2 as well.
	demandPool2 := demandForPool(readTxn, "pool-2", "queue-1", "queue-2", "queue-3")
	assert.Equal(t, int64(1), cpuOf(demandPool2["queue-1"][aggregateTestPriorityClass]))

	// Querying an unknown queue yields no demand.
	assert.Empty(t, readTxn.GetQueueDemand("pool-1", "does-not-exist"))
}

// TestJobAggregate_DisabledSkipsMaintenance checks disabled maintenance does nothing.
func TestJobAggregate_DisabledSkipsMaintenance(t *testing.T) {
	jobDb := NewTestJobDb()
	jobDb.SetQueuedAggregateEnabled(false)
	jobDb.SetRunningAggregateEnabled(false)

	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA}))
	txn.Commit()

	assert.Empty(t, observedAggregate(jobDb.aggregate))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{jobA.Id()}))
	txn.Commit()

	assert.Empty(t, observedAggregate(jobDb.aggregate))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
}

// storedQueuedCPU reads the stored queued aggregate directly, bypassing the read gate.
func storedQueuedCPU(jobDb *JobDb, pool, queue string) int64 {
	return cpuOf(observedAggregate(jobDb.aggregate)[aggregateTestKey{pool: pool, queue: queue, pc: aggregateTestPriorityClass}])
}

// TestJobAggregate_QueuedGateOnly checks queued maintenance ignores the running gate.
func TestJobAggregate_QueuedGateOnly(t *testing.T) {
	const (
		pool  = "pool-1"
		queue = "queue-1"
	)

	jobDb := NewTestJobDb()
	jobDb.SetQueuedAggregateEnabled(true)
	jobDb.SetRunningAggregateEnabled(false)

	// Insert.
	job := newAggregateTestJob(t, jobDb, "job", queue, true, []string{pool}, 1)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()
	assert.Equal(t, int64(1), storedQueuedCPU(jobDb, pool, queue))
	assert.Equal(t, int64(1), cpuOf(jobDb.ReadTxn().GetQueueDemand(pool, queue)[aggregateTestPriorityClass]))

	// Replacement.
	updated := newAggregateTestJob(t, jobDb, "job", queue, true, []string{pool}, 3)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{updated}))
	txn.Commit()
	assert.Equal(t, int64(3), storedQueuedCPU(jobDb, pool, queue))

	// Deletion.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{"job"}))
	txn.Commit()
	assert.Empty(t, observedAggregate(jobDb.aggregate))
}

// TestJobAggregate_RunningGateOnly checks the running gate does not enable queued maintenance.
func TestJobAggregate_RunningGateOnly(t *testing.T) {
	const (
		pool  = "pool-1"
		queue = "queue-1"
	)

	jobDb := NewTestJobDb()
	jobDb.SetQueuedAggregateEnabled(false)
	jobDb.SetRunningAggregateEnabled(true)

	job := newAggregateTestJob(t, jobDb, "job", queue, true, []string{pool}, 1)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()
	assert.Empty(t, observedAggregate(jobDb.aggregate))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand(pool, queue))

	updated := newAggregateTestJob(t, jobDb, "job", queue, true, []string{pool}, 3)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{updated}))
	txn.Commit()
	assert.Empty(t, observedAggregate(jobDb.aggregate))

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{"job"}))
	txn.Commit()
	assert.Empty(t, observedAggregate(jobDb.aggregate))
}

// TestJobAggregate_ClonePreservesGates checks gates survive cloning.
func TestJobAggregate_ClonePreservesGates(t *testing.T) {
	jobDb := NewTestJobDb()
	jobDb.SetQueuedAggregateEnabled(true)
	jobDb.SetRunningAggregateEnabled(false)

	clone := jobDb.Clone()
	assert.True(t, clone.aggregate.queuedEnabled)
	assert.False(t, clone.aggregate.runningEnabled)
}

func TestJobAggregate_QueuedToLeasedTransition(t *testing.T) {
	jobDb := NewTestJobDb()

	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA}))
	txn.Commit()

	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(1), cpuOf(demand[aggregateTestPriorityClass]))

	// Queued jobA becomes leased: removal of the old queued state must drop it
	// from the aggregate, and the leased state must not re-add it.
	jobAUpdated := jobA.WithQueued(false).WithNewRun("executor-2", "node-2", "node-2", "pool-2", 5)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobAUpdated}))
	txn.Commit()

	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-2", "queue-1"))

	// Deleting a queued job removes it from the aggregate.
	jobB := newAggregateTestJob(t, jobDb, "jobB", "queue-1", true, []string{"pool-1"}, 2)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobB}))
	txn.Commit()
	demand = jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(2), cpuOf(demand[aggregateTestPriorityClass]))

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{jobB.Id()}))
	txn.Commit()
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
}

func TestJobAggregate_UpsertDeduplicatesJobIds(t *testing.T) {
	jobDb := NewTestJobDb()

	// Two distinct job instances sharing an ID. jobsById keeps only the last one,
	// so the aggregate must also count the ID once rather than once per entry.
	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)
	jobADuplicate := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA, jobADuplicate}))
	txn.Commit()

	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(1), cpuOf(demand[aggregateTestPriorityClass]))

	// Deleting the job must clear the single counted entry.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{jobA.Id()}))
	txn.Commit()
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
}

func TestJobAggregate_TransactionIsolation(t *testing.T) {
	jobDb := NewTestJobDb()

	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA}))
	txn.Commit()

	committedDemand := func() int64 {
		return cpuOf(jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass])
	}
	txnDemand := func(t *Txn) int64 {
		return cpuOf(t.GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass])
	}
	require.Equal(t, int64(1), committedDemand())

	// A write transaction must not affect the committed aggregate until it commits.
	writeTxn := jobDb.WriteTxn()
	jobB := newAggregateTestJob(t, jobDb, "jobB", "queue-1", true, []string{"pool-1"}, 2)
	require.NoError(t, writeTxn.Upsert([]*Job{jobB}))
	assert.Equal(t, int64(1), committedDemand())
	assert.Equal(t, int64(3), txnDemand(writeTxn))

	// Aborting discards the changes.
	writeTxn.Abort()
	assert.Equal(t, int64(1), committedDemand())

	// Committing applies them.
	writeTxn = jobDb.WriteTxn()
	require.NoError(t, writeTxn.Upsert([]*Job{jobB}))
	writeTxn.Commit()
	assert.Equal(t, int64(3), committedDemand())
}

func TestJobAggregate_DryRunTxnDoesNotAffectDb(t *testing.T) {
	jobDb := NewTestJobDb()

	txn := jobDb.DryRunTxn()
	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)
	require.NoError(t, txn.Upsert([]*Job{jobA}))
	assert.Equal(t, int64(1), cpuOf(txn.GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass]))
	txn.Commit()

	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
}

func TestJobAggregate_DuplicatePoolsCountedOnce(t *testing.T) {
	jobDb := NewTestJobDb()

	job := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1", "pool-1"}, 2)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()

	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(2), cpuOf(demand[aggregateTestPriorityClass]))
}

func TestJobAggregate_Transitions(t *testing.T) {
	const pool = "pool-1"

	queued := func(t *testing.T, jobDb *JobDb) *Job {
		return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{pool}, 1)
	}
	leased := func(t *testing.T, jobDb *JobDb) *Job {
		return newAggregateTestJob(t, jobDb, "job", "queue-1", false, []string{pool}, 1).
			WithNewRun("executor-1", "node-1", "node-1", pool, 0)
	}

	tests := map[string]struct {
		initial func(t *testing.T, jobDb *JobDb) *Job
		updated func(*Job) *Job
		wantCPU int64
	}{
		"queued to leased":    {queued, func(j *Job) *Job { return j.WithQueued(false).WithNewRun("executor-1", "node-1", "node-1", pool, 0) }, 0},
		"queued to cancelled": {queued, func(j *Job) *Job { return j.WithCancelled(true) }, 0},
		"queued to failed":    {queued, func(j *Job) *Job { return j.WithFailed(true) }, 0},
		"queued to succeeded": {queued, func(j *Job) *Job { return j.WithSucceeded(true) }, 0},
		"leased to cancelled": {leased, func(j *Job) *Job { return j.WithCancelled(true) }, 0},
		"leased to failed":    {leased, func(j *Job) *Job { return j.WithFailed(true) }, 0},
		"leased to succeeded": {leased, func(j *Job) *Job { return j.WithSucceeded(true) }, 0},
		"queued unchanged":    {queued, func(j *Job) *Job { return j }, 1},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jobDb := NewTestJobDb()
			initial := tc.initial(t, jobDb)
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{initial}))
			txn.Commit()

			updated := tc.updated(initial)
			txn = jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{updated}))
			txn.Commit()

			demand := jobDb.ReadTxn().GetQueueDemand(pool, "queue-1")
			if tc.wantCPU == 0 {
				assert.Empty(t, demand)
			} else {
				assert.Equal(t, tc.wantCPU, cpuOf(demand[aggregateTestPriorityClass]))
			}
		})
	}
}

func TestJobAggregate_MultiplePriorityClassesAndResources(t *testing.T) {
	jobDb := NewTestJobDb()

	foo := newAggregateTestJobWithPC(t, jobDb, "foo", "queue-1", "foo", true, []string{"pool-1"}, cpuAndMemory(1, 1))
	bar := newAggregateTestJobWithPC(t, jobDb, "bar", "queue-1", "bar", true, []string{"pool-1"}, cpuAndMemory(2, 4))

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{foo, bar}))
	txn.Commit()

	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")

	require.Truef(t, demand["foo"].Equal(foo.AllResourceRequirements()), "foo: got %s", demand["foo"])
	require.Truef(t, demand["bar"].Equal(bar.AllResourceRequirements()), "bar: got %s", demand["bar"])
}

func TestJobAggregate_BatchUpsertAndDelete(t *testing.T) {
	jobDb := NewTestJobDb()

	a := newAggregateTestJob(t, jobDb, "a", "queue-1", true, []string{"pool-1"}, 1)
	b := newAggregateTestJob(t, jobDb, "b", "queue-1", true, []string{"pool-1"}, 2)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{a, b}))
	txn.Commit()

	// One batch mixing an unchanged job, a queued->leased transition, a new job,
	// duplicate IDs, and a terminal job.
	bLeased := b.WithQueued(false).WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	c := newAggregateTestJob(t, jobDb, "c", "queue-1", true, []string{"pool-1"}, 4)
	dFirst := newAggregateTestJob(t, jobDb, "d", "queue-1", true, []string{"pool-1"}, 5)
	dLast := newAggregateTestJob(t, jobDb, "d", "queue-1", true, []string{"pool-1"}, 6)
	e := newAggregateTestJob(t, jobDb, "e", "queue-1", true, []string{"pool-1"}, 7).WithFailed(true)

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{a, bLeased, c, dFirst, dLast, e}))
	txn.Commit()

	// a=1, b leased excluded, c=4, d=6 (last wins), e terminal excluded -> 11.
	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(11), cpuOf(demand[aggregateTestPriorityClass]))
	require.Equal(t, dLast, jobDb.ReadTxn().GetById("d"))

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{"a", "does-not-exist", "d"}))
	txn.Commit()

	// c=4 remains.
	demand = jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	assert.Equal(t, int64(4), cpuOf(demand[aggregateTestPriorityClass]))
}

func TestJobAggregate_BatchDeleteDuplicateIds(t *testing.T) {
	jobDb := NewTestJobDb()
	job := newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 2)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()

	before := testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues("remove_missing_pool"))
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{"job", "job"}))
	txn.Commit()
	assert.Equal(t, before, testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues("remove_missing_pool")))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
}

func TestJobAggregate_EmptyForUnknownQueue(t *testing.T) {
	jobDb := NewTestJobDb()
	job := newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 2)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()

	// Callers decide which queues to query; unknown queues simply yield no demand.
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "does-not-exist"))
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("does-not-exist", "queue-1"))
}

func TestJobAggregate_CloneIsolation(t *testing.T) {
	jobDb := NewTestJobDb()

	a := newAggregateTestJob(t, jobDb, "a", "queue-1", true, []string{"pool-1"}, 1)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{a}))
	txn.Commit()

	clone := jobDb.Clone()

	// Mutating the original must not affect the clone.
	b := newAggregateTestJob(t, jobDb, "b", "queue-1", true, []string{"pool-1"}, 2)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{b}))
	txn.Commit()
	assert.Equal(t, int64(3), cpuOf(jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass]))
	assert.Equal(t, int64(1), cpuOf(clone.ReadTxn().GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass]))

	// Mutating the clone must not affect the original.
	c := newAggregateTestJob(t, clone, "c", "queue-1", true, []string{"pool-1"}, 4)
	txn = clone.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{c}))
	txn.Commit()
	assert.Equal(t, int64(3), cpuOf(jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass]))
	assert.Equal(t, int64(5), cpuOf(clone.ReadTxn().GetQueueDemand("pool-1", "queue-1")[aggregateTestPriorityClass]))
}

func TestJobAggregate_RemoveInvariantViolations(t *testing.T) {
	tests := map[string]struct {
		add    func(t *testing.T, jobDb *JobDb) *Job
		remove func(t *testing.T, jobDb *JobDb) *Job
		want   string
	}{
		"missing pool": {
			add: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 1)
			},
			remove: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-2"}, 1)
			},
			want: "remove_missing_pool",
		},
		"missing queue": {
			add: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 1)
			},
			remove: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-2", true, []string{"pool-1"}, 1)
			},
			want: "remove_missing_queue",
		},
		"missing priority class": {
			add: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJobWithPC(t, jobDb, "job", "queue-1", "foo", true, []string{"pool-1"}, cpuAndMemory(1, 1))
			},
			remove: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJobWithPC(t, jobDb, "job", "queue-1", "bar", true, []string{"pool-1"}, cpuAndMemory(1, 1))
			},
			want: "remove_missing_priority_class",
		},
		"negative remaining": {
			add: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 1)
			},
			remove: func(t *testing.T, jobDb *JobDb) *Job {
				return newAggregateTestJob(t, jobDb, "job", "queue-1", true, []string{"pool-1"}, 2)
			},
			want: "remove_negative_remaining",
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			jobDb := NewTestJobDb()
			added := tc.add(t, jobDb)
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{added}))
			txn.Commit()

			before := testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues(tc.want))

			writeTxn := jobDb.WriteTxn()
			writeTxn.aggregate.remove(tc.remove(t, jobDb))
			writeTxn.Abort()

			after := testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues(tc.want))
			assert.Equal(t, before+1, after)
		})
	}
}

func TestJobAggregate_NilReceiver(t *testing.T) {
	var a *JobAggregate
	require.NotNil(t, a.Clone())
	require.Empty(t, a.getQueueDemand("pool-1", "queue-1"))
}

// runningInfo returns scheduling info with no active executors.
func runningInfo(txn *Txn, pool string, queues ...string) *SchedulingInfo {
	known := make(map[string]bool, len(queues))
	for _, queue := range queues {
		known[queue] = true
	}
	return txn.CalculateSchedulingInfo(map[string]bool{}, pool, nil, []string{pool}, known)
}

func TestJobAggregate_RunningDemand(t *testing.T) {
	jobDb := NewTestJobDb()

	// Leased jobs contribute running demand for the pool/executor of their run.
	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", false, []string{"pool-1"}, 3).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 5)
	jobB := newAggregateTestJob(t, jobDb, "jobB", "queue-1", false, []string{"pool-1"}, 2).
		WithNewRun("executor-2", "node-2", "node-2", "pool-1", 5)
	// A queued job contributes no running demand.
	jobC := newAggregateTestJob(t, jobDb, "jobC", "queue-1", true, []string{"pool-1"}, 4)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA, jobB, jobC}))
	txn.Commit()

	demand := runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1").DemandByQueueAndPriorityClass
	assert.Equal(t, int64(5), cpuOf(demand["queue-1"][aggregateTestPriorityClass]))

	// Deleting a leased job removes it.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{jobA.Id()}))
	txn.Commit()
	demand = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1").DemandByQueueAndPriorityClass
	assert.Equal(t, int64(2), cpuOf(demand["queue-1"][aggregateTestPriorityClass]))
}

// TestJobAggregate_DisabledSkipsRunningMaintenance checks disabled running maintenance does nothing.
func TestJobAggregate_DisabledSkipsRunningMaintenance(t *testing.T) {
	for _, queuedEnabled := range []bool{false, true} {
		name := fmt.Sprintf("queued=%t", queuedEnabled)
		t.Run(name, func(t *testing.T) {
			jobDb := NewTestJobDb()
			jobDb.SetQueuedAggregateEnabled(queuedEnabled)
			jobDb.SetRunningAggregateEnabled(false)

			job := newAggregateTestJob(t, jobDb, "job", "queue-1", false, []string{"pool-1"}, 1).
				WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)

			// Insert.
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{job}))
			txn.Commit()
			assert.Empty(t, observedRunningAggregate(jobDb.aggregate))
			assert.Empty(t, runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1").DemandByQueueAndPriorityClass)

			// Replacement with a different run must not populate anything either.
			updated := job.WithNewRun("executor-2", "node-2", "node-2", "pool-1", 5)
			txn = jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{updated}))
			txn.Commit()
			assert.Empty(t, observedRunningAggregate(jobDb.aggregate))

			// Deletion.
			txn = jobDb.WriteTxn()
			require.NoError(t, txn.BatchDelete([]string{job.Id()}))
			txn.Commit()
			assert.Empty(t, observedRunningAggregate(jobDb.aggregate))
		})
	}
}

// TestJobAggregate_ZeroResourceLeasedJobKeepsBucket checks a zero-resource
// leased job keeps its bucket alive while another job in it is deleted.
func TestJobAggregate_ZeroResourceLeasedJobKeepsBucket(t *testing.T) {
	jobDb := NewTestJobDb()

	zero := newAggregateTestJob(t, jobDb, "zero", "queue-1", false, []string{"pool-1"}, 0).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	other := newAggregateTestJob(t, jobDb, "other", "queue-1", false, []string{"pool-1"}, 2).
		WithNewRun("executor-1", "node-2", "node-2", "pool-1", 0)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{zero, other}))
	txn.Commit()

	// Delete the non-zero job it shared the (executor-1, queue-1, foo) bucket with.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{other.Id()}))
	txn.Commit()

	// The bucket stays with all-zero resources, so the still-leased zero-resource
	// job keeps its priority class and demand entry instead of disappearing.
	info := runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1")
	demand := info.DemandByQueueAndPriorityClass
	require.Contains(t, demand, "queue-1")
	require.Contains(t, demand["queue-1"], aggregateTestPriorityClass)
	assert.Equal(t, int64(0), cpuOf(demand["queue-1"][aggregateTestPriorityClass]))
	assert.True(t, info.InUsePriorityClasses[aggregateTestPriorityClass])
	assert.Equal(
		t,
		map[aggregateRunningTestKey]internaltypes.ResourceList{
			{pool: "pool-1", executor: "executor-1", queue: "queue-1", pc: aggregateTestPriorityClass}: zero.AllResourceRequirements(),
		},
		observedRunningAggregate(jobDb.aggregate),
	)

	// Removing the zero-resource job prunes the bucket for good.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{zero.Id()}))
	txn.Commit()
	assert.Empty(t, observedRunningAggregate(jobDb.aggregate))
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1")
	assert.Empty(t, info.DemandByQueueAndPriorityClass)
	assert.False(t, info.InUsePriorityClasses[aggregateTestPriorityClass])
}

// TestJobAggregate_ZeroResourceQueuedJobKeepsDemand is the queued equivalent.
func TestJobAggregate_ZeroResourceQueuedJobKeepsDemand(t *testing.T) {
	jobDb := NewTestJobDb()

	zero := newAggregateTestJob(t, jobDb, "zero", "queue-1", true, []string{"pool-1"}, 0)
	other := newAggregateTestJob(t, jobDb, "other", "queue-1", true, []string{"pool-1"}, 2)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{zero, other}))
	txn.Commit()

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{other.Id()}))
	txn.Commit()

	// The still-queued zero-resource job keeps its demand entry, all-zero.
	demand := jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1")
	require.Contains(t, demand, aggregateTestPriorityClass)
	assert.Equal(t, int64(0), cpuOf(demand[aggregateTestPriorityClass]))

	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{zero.Id()}))
	txn.Commit()
	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
	assert.Empty(t, observedAggregate(jobDb.aggregate))
}

func TestJobAggregate_QueuedToLeasedTransitionAddsRunningDemand(t *testing.T) {
	jobDb := NewTestJobDb()

	jobA := newAggregateTestJob(t, jobDb, "jobA", "queue-1", true, []string{"pool-1"}, 1)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobA}))
	txn.Commit()
	assert.Empty(t, runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1").DemandByQueueAndPriorityClass)

	jobAUpdated := jobA.WithQueued(false).WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{jobAUpdated}))
	txn.Commit()

	assert.Empty(t, jobDb.ReadTxn().GetQueueDemand("pool-1", "queue-1"))
	demand := runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1").DemandByQueueAndPriorityClass
	assert.Equal(t, int64(1), cpuOf(demand["queue-1"][aggregateTestPriorityClass]))
}

func TestJobAggregate_CalculateSchedulingInfo(t *testing.T) {
	jobDb := NewTestJobDb()

	home := newAggregateTestJob(t, jobDb, "home", "queue-1", false, []string{"pool-1"}, 2).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	away := newAggregateTestJob(t, jobDb, "away", "queue-1", false, []string{"pool-2"}, 4).
		WithNewRun("executor-2", "node-2", "node-2", "pool-2", 0)
	inactive := newAggregateTestJob(t, jobDb, "inactive", "queue-1", false, []string{"pool-1"}, 8).
		WithNewRun("executor-3", "node-3", "node-3", "pool-1", 0)
	unknown := newAggregateTestJob(t, jobDb, "unknown", "queue-2", false, []string{"pool-1"}, 5).
		WithNewRun("executor-4", "node-4", "node-4", "pool-1", 0)

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{home, away, inactive, unknown}))
	txn.Commit()

	info := jobDb.ReadTxn().CalculateSchedulingInfo(
		map[string]bool{"executor-1": true, "executor-2": true, "executor-4": true},
		"pool-1",
		[]string{"pool-2"},
		[]string{"pool-1", "pool-2"},
		map[string]bool{"queue-1": true},
	)

	assert.Equal(t, int64(10), cpuOf(info.DemandByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.NotContains(t, info.DemandByQueueAndPriorityClass, "queue-2")
	assert.Equal(t, int64(2), cpuOf(info.AllocatedByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.Equal(t, int64(4), cpuOf(info.AwayAllocatedByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.True(t, info.InUsePriorityClasses[aggregateTestPriorityClass])

	assert.ElementsMatch(t, []*Job{home, inactive}, info.JobsByPool["pool-1"])
	assert.ElementsMatch(t, []*Job{away}, info.JobsByPool["pool-2"])
	assert.ElementsMatch(t, []*Job{home}, info.JobsByExecutorId["executor-1"])
	assert.ElementsMatch(t, []*Job{away}, info.JobsByExecutorId["executor-2"])
	assert.ElementsMatch(t, []*Job{inactive}, info.JobsByExecutorId["executor-3"])
	assert.NotContains(t, info.JobsByExecutorId["executor-4"], unknown)
	assert.ElementsMatch(t, []*Job{home}, info.JobsByNodeId["node-1"])
	assert.ElementsMatch(t, []*Job{away}, info.JobsByNodeId["node-2"])
	assert.ElementsMatch(t, []*Job{inactive}, info.JobsByNodeId["node-3"])
	assert.NotContains(t, info.JobsByNodeId, "node-4")
}

func TestJobAggregate_StoppingForPreemptionReleasesResources(t *testing.T) {
	jobDb := NewTestJobDb()

	normal := newAggregateTestJob(t, jobDb, "normal", "queue-1", false, []string{"pool-1"}, 2).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	sharedStopping := newAggregateTestJob(t, jobDb, "shared-stopping", "queue-1", false, []string{"pool-1"}, 1).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	sharedStopping = sharedStopping.WithUpdatedRun(sharedStopping.LatestRun().WithStopRequest(&StopRequest{
		Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
	}))
	soloStopping := newAggregateTestJobWithPC(t, jobDb, "solo-stopping", "queue-2", "bar", false, []string{"pool-2"}, cpuAndMemory(5, 1)).
		WithNewRun("executor-2", "node-2", "node-2", "pool-2", 0)
	soloStopping = soloStopping.WithUpdatedRun(soloStopping.LatestRun().WithStopRequest(&StopRequest{
		Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
	}))
	cancelling := newAggregateTestJobWithPC(t, jobDb, "cancelling", "queue-3", "bar", false, []string{"pool-1"}, cpuAndMemory(3, 1)).
		WithNewRun("executor-3", "node-3", "node-3", "pool-1", 0)
	cancelling = cancelling.WithUpdatedRun(cancelling.LatestRun().WithStopRequest(&StopRequest{
		Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
	}))

	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{normal, sharedStopping, soloStopping, cancelling}))
	txn.Commit()

	assert.Equal(t, map[aggregateRunningTestKey]internaltypes.ResourceList{
		{pool: "pool-1", executor: "executor-1", queue: "queue-1", pc: aggregateTestPriorityClass}: normal.AllResourceRequirements(),
		{pool: "pool-1", executor: "executor-3", queue: "queue-3", pc: "bar"}:                      cancelling.AllResourceRequirements(),
	}, observedRunningAggregate(jobDb.aggregate))

	info := jobDb.ReadTxn().CalculateSchedulingInfo(
		map[string]bool{"executor-1": true, "executor-2": true, "executor-3": true},
		"pool-1",
		nil,
		[]string{"pool-1", "pool-2"},
		map[string]bool{"queue-1": true, "queue-2": true, "queue-3": true},
	)
	assert.Equal(t, int64(2), cpuOf(info.DemandByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.NotContains(t, info.DemandByQueueAndPriorityClass, "queue-2")
	assert.Equal(t, int64(3), cpuOf(info.DemandByQueueAndPriorityClass["queue-3"]["bar"]))
	assert.Equal(t, int64(2), cpuOf(info.AllocatedByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.NotContains(t, info.AllocatedByQueueAndPriorityClass, "queue-2")
	assert.Equal(t, int64(3), cpuOf(info.AllocatedByQueueAndPriorityClass["queue-3"]["bar"]))
	assert.True(t, info.InUsePriorityClasses[aggregateTestPriorityClass])
	assert.True(t, info.InUsePriorityClasses["bar"])
	assert.ElementsMatch(t, []*Job{normal, sharedStopping}, info.JobsByNodeId["node-1"])
	assert.ElementsMatch(t, []*Job{soloStopping}, info.JobsByNodeId["node-2"])
	assert.ElementsMatch(t, []*Job{cancelling}, info.JobsByNodeId["node-3"])
	assert.ElementsMatch(t, []*Job{normal, sharedStopping}, info.JobsByExecutorId["executor-1"])
	assert.ElementsMatch(t, []*Job{soloStopping}, info.JobsByExecutorId["executor-2"])
	assert.ElementsMatch(t, []*Job{cancelling}, info.JobsByExecutorId["executor-3"])
	assert.ElementsMatch(t, []*Job{normal, sharedStopping, cancelling}, info.JobsByPool["pool-1"])
	assert.ElementsMatch(t, []*Job{soloStopping}, info.JobsByPool["pool-2"])

	// Removing a stopping-for-preemption job must not subtract from the bucket it shares with a normal job.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{sharedStopping.Id()}))
	txn.Commit()
	assert.Equal(t, map[aggregateRunningTestKey]internaltypes.ResourceList{
		{pool: "pool-1", executor: "executor-1", queue: "queue-1", pc: aggregateTestPriorityClass}: normal.AllResourceRequirements(),
		{pool: "pool-1", executor: "executor-3", queue: "queue-3", pc: "bar"}:                      cancelling.AllResourceRequirements(),
	}, observedRunningAggregate(jobDb.aggregate))

	// Transitioning a running job to stopping for preemption removes its resources but keeps the job by node.
	normalStopping := normal.WithUpdatedRun(normal.LatestRun().WithStopRequest(&StopRequest{
		Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
	}))
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{normalStopping}))
	txn.Commit()
	assert.Equal(t, map[aggregateRunningTestKey]internaltypes.ResourceList{
		{pool: "pool-1", executor: "executor-3", queue: "queue-3", pc: "bar"}: cancelling.AllResourceRequirements(),
	}, observedRunningAggregate(jobDb.aggregate))
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1", "queue-2", "queue-3")
	assert.NotContains(t, info.DemandByQueueAndPriorityClass, "queue-1")
	assert.ElementsMatch(t, []*Job{normalStopping}, info.JobsByNodeId["node-1"])

	// Removing a standalone stopping-for-preemption job must not record an invariant violation.
	beforeMissingPool := testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues("remove_missing_pool"))
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{soloStopping.Id()}))
	txn.Commit()
	assert.Equal(t, beforeMissingPool, testutil.ToFloat64(jobAggregateInvariantViolations.WithLabelValues("remove_missing_pool")))
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1", "queue-2", "queue-3")
	assert.NotContains(t, info.JobsByNodeId, "node-2")

	// A new run without a preemption stop request contributes resources again.
	normalResumed := normalStopping.WithNewRun("executor-1", "node-4", "node-4", "pool-1", 0)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{normalResumed}))
	txn.Commit()
	assert.Equal(t, map[aggregateRunningTestKey]internaltypes.ResourceList{
		{pool: "pool-1", executor: "executor-1", queue: "queue-1", pc: aggregateTestPriorityClass}: normalResumed.AllResourceRequirements(),
		{pool: "pool-1", executor: "executor-3", queue: "queue-3", pc: "bar"}:                      cancelling.AllResourceRequirements(),
	}, observedRunningAggregate(jobDb.aggregate))
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1", "queue-2", "queue-3")
	assert.Equal(t, int64(2), cpuOf(info.DemandByQueueAndPriorityClass["queue-1"][aggregateTestPriorityClass]))
	assert.ElementsMatch(t, []*Job{normalResumed}, info.JobsByNodeId["node-4"])
}

func TestJobAggregate_RunningJobsByNodeTransitions(t *testing.T) {
	jobDb := NewTestJobDb()

	job := newAggregateTestJob(t, jobDb, "job", "queue-1", false, []string{"pool-1"}, 1).
		WithNewRun("executor-1", "node-1", "node-1", "pool-1", 0)
	txn := jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{job}))
	txn.Commit()

	info := runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1")
	assert.ElementsMatch(t, []*Job{job}, info.JobsByNodeId["node-1"])

	// Moving the run moves the job to the new node.
	moved := job.WithNewRun("executor-1", "node-2", "node-2", "pool-1", 0)
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*Job{moved}))
	txn.Commit()
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1")
	assert.NotContains(t, info.JobsByNodeId, "node-1")
	assert.ElementsMatch(t, []*Job{moved}, info.JobsByNodeId["node-2"])

	// Deleting the job removes the node entry.
	txn = jobDb.WriteTxn()
	require.NoError(t, txn.BatchDelete([]string{job.Id()}))
	txn.Commit()
	info = runningInfo(jobDb.ReadTxn(), "pool-1", "queue-1")
	assert.Empty(t, info.JobsByNodeId)
}

type aggregateTestKey struct {
	pool  string
	queue string
	pc    string
}

func TestJobAggregate_ChurnMatchesReference(t *testing.T) {
	jobDb := NewTestJobDb()
	rng := rand.New(rand.NewSource(42))
	pools := []string{"pool-1", "pool-2", "pool-3"}
	queues := []string{"q1", "q2"}
	priorityClasses := []string{"foo", "bar"}
	ids := []string{"a", "b", "c", "d", "e", "f"}

	for i := 0; i < 400; i++ {
		if rng.Intn(6) == 0 {
			id := ids[rng.Intn(len(ids))]
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.BatchDelete([]string{id}))
			txn.Commit()
		} else {
			id := ids[rng.Intn(len(ids))]
			queued := rng.Intn(3) != 0
			selectedPools := randomPoolSubset(rng, pools)
			job := newAggregateTestJobWithPC(
				t, jobDb, id, queues[rng.Intn(len(queues))], priorityClasses[rng.Intn(len(priorityClasses))],
				queued, selectedPools,
				// Zero resources exercise zero-resource bucket survival.
				cpuAndMemory(int64(rng.Intn(5)), int64(rng.Intn(8))),
			)
			if !queued && rng.Intn(2) == 0 {
				job = job.WithNewRun("executor", "node", id, selectedPools[0], 0)
			}
			if rng.Intn(7) == 0 {
				job = job.WithFailed(true)
			}
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{job}))
			txn.Commit()
		}

		reference := referenceAggregate(jobDb.ReadTxn().GetAll())
		requireAggregatesEqual(t, reference, observedAggregate(jobDb.aggregate), fmt.Sprintf("op %d raw", i))

		// Periodically cross-check the per-queue read.
		if i%20 == 0 {
			for _, pool := range pools {
				requireDemandEqual(
					t,
					referenceDemandForPool(reference, pool, queues),
					demandForPool(jobDb.ReadTxn(), pool, queues...),
					fmt.Sprintf("op %d pool %s", i, pool),
				)
			}
		}
	}
}

func TestJobAggregate_RunningChurnMatchesReference(t *testing.T) {
	jobDb := NewTestJobDb()
	rng := rand.New(rand.NewSource(84))
	pools := []string{"pool-1", "pool-2", "pool-3"}
	queues := []string{"q1", "q2"}
	priorityClasses := []string{"foo", "bar"}
	ids := []string{"a", "b", "c", "d", "e", "f"}

	for i := 0; i < 300; i++ {
		if rng.Intn(6) == 0 {
			id := ids[rng.Intn(len(ids))]
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.BatchDelete([]string{id}))
			txn.Commit()
		} else {
			id := ids[rng.Intn(len(ids))]
			queued := rng.Intn(3) == 0
			selectedPools := randomPoolSubset(rng, pools)
			job := newAggregateTestJobWithPC(
				t, jobDb, id, queues[rng.Intn(len(queues))], priorityClasses[rng.Intn(len(priorityClasses))],
				queued, selectedPools,
				cpuAndMemory(int64(rng.Intn(5)), int64(rng.Intn(8))),
			)
			if !queued && rng.Intn(4) != 0 {
				executor := fmt.Sprintf("executor-%d", rng.Intn(3))
				node := fmt.Sprintf("node-%d", rng.Intn(4))
				job = job.WithNewRun(executor, node, node, selectedPools[0], 0)
			}
			if job.LatestRun() != nil {
				switch rng.Intn(8) {
				case 0:
					job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&StopRequest{
						Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
					}))
				case 1:
					job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&StopRequest{
						Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
					}))
				}
			}
			if rng.Intn(7) == 0 {
				job = job.WithFailed(true)
			}
			txn := jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*Job{job}))
			txn.Commit()
		}

		allJobs := jobDb.ReadTxn().GetAll()
		reference := referenceRunningAggregate(allJobs)
		requireRunningAggregatesEqual(t, reference, observedRunningAggregate(jobDb.aggregate), fmt.Sprintf("op %d raw", i))

		if i%20 == 0 {
			info := runningInfo(jobDb.ReadTxn(), "pool-1", queues...)
			requireRunningJobsByNodeEqual(t, referenceRunningJobsByNode(allJobs), info.JobsByNodeId, fmt.Sprintf("op %d jobs by node", i))
			requireDemandEqual(t, referenceRunningDemandForPool(reference, "pool-1", queues), info.DemandByQueueAndPriorityClass, fmt.Sprintf("op %d demand", i))
		}
	}
}

func referenceRunningAggregate(jobs []*Job) map[aggregateRunningTestKey]internaltypes.ResourceList {
	result := map[aggregateRunningTestKey]internaltypes.ResourceList{}
	for _, job := range jobs {
		if job.InTerminalState() || job.Queued() || job.StoppingForPreemption() {
			continue
		}
		run := job.LatestRun()
		if run == nil {
			continue
		}
		key := aggregateRunningTestKey{
			pool:     run.Pool(),
			executor: run.Executor(),
			queue:    job.Queue(),
			pc:       job.PriorityClassName(),
		}
		result[key] = result[key].Add(job.AllResourceRequirements())
	}
	return result
}

func requireRunningAggregatesEqual(t *testing.T, want, got map[aggregateRunningTestKey]internaltypes.ResourceList, context string) {
	t.Helper()
	for key, wantRL := range want {
		gotRL, ok := got[key]
		require.Truef(t, ok, "%s: missing key %v", context, key)
		require.Truef(t, wantRL.Equal(gotRL), "%s: key %v want %s got %s", context, key, wantRL, gotRL)
	}
	require.Equalf(t, len(want), len(got), "%s: key count", context)
}

func referenceRunningDemandForPool(ref map[aggregateRunningTestKey]internaltypes.ResourceList, pool string, queues []string) map[string]map[string]internaltypes.ResourceList {
	known := make(map[string]bool, len(queues))
	for _, queue := range queues {
		known[queue] = true
	}
	demand := map[string]map[string]internaltypes.ResourceList{}
	for key, rl := range ref {
		if key.pool != pool || !known[key.queue] {
			continue
		}
		byPriorityClass, ok := demand[key.queue]
		if !ok {
			byPriorityClass = map[string]internaltypes.ResourceList{}
			demand[key.queue] = byPriorityClass
		}
		byPriorityClass[key.pc] = byPriorityClass[key.pc].Add(rl)
	}
	return demand
}

func referenceRunningJobsByNode(jobs []*Job) map[string][]*Job {
	result := map[string][]*Job{}
	for _, job := range jobs {
		if job.InTerminalState() || job.Queued() {
			continue
		}
		run := job.LatestRun()
		if run == nil {
			continue
		}
		result[run.NodeId()] = append(result[run.NodeId()], job)
	}
	return result
}

func requireRunningJobsByNodeEqual(t *testing.T, want, got map[string][]*Job, context string) {
	t.Helper()
	for nodeId, wantJobs := range want {
		require.ElementsMatchf(t, wantJobs, got[nodeId], "%s: node %s", context, nodeId)
	}
	require.Equalf(t, len(want), len(got), "%s: node count", context)
}

func randomPoolSubset(rng *rand.Rand, pools []string) []string {
	n := 1 + rng.Intn(len(pools))
	perm := rng.Perm(len(pools))[:n]
	result := make([]string, 0, n+1)
	for _, idx := range perm {
		result = append(result, pools[idx])
	}
	// Occasionally duplicate a pool to exercise deduplication.
	if rng.Intn(5) == 0 {
		result = append(result, result[0])
	}
	return result
}

// referenceAggregate computes the expected queued aggregate from jobs.
func referenceAggregate(jobs []*Job) map[aggregateTestKey]internaltypes.ResourceList {
	result := map[aggregateTestKey]internaltypes.ResourceList{}
	for _, job := range jobs {
		if job.InTerminalState() || !job.Queued() {
			continue
		}
		req := job.AllResourceRequirements()
		seen := make(map[string]bool, len(job.Pools()))
		for _, pool := range job.Pools() {
			if seen[pool] {
				continue
			}
			seen[pool] = true
			key := aggregateTestKey{pool: pool, queue: job.Queue(), pc: job.PriorityClassName()}
			result[key] = result[key].Add(req)
		}
	}
	return result
}

func observedAggregate(a *JobAggregate) map[aggregateTestKey]internaltypes.ResourceList {
	result := map[aggregateTestKey]internaltypes.ResourceList{}
	if a == nil || a.queuedDemand == nil {
		return result
	}
	poolIt := a.queuedDemand.Iterator()
	for !poolIt.Done() {
		pool, queueMap, _ := poolIt.Next()
		if queueMap == nil {
			continue
		}
		queueIt := queueMap.Iterator()
		for !queueIt.Done() {
			queue, pcMap, _ := queueIt.Next()
			if pcMap == nil {
				continue
			}
			pcIt := pcMap.Iterator()
			for !pcIt.Done() {
				pc, bucket, _ := pcIt.Next()
				result[aggregateTestKey{pool: pool, queue: queue, pc: pc}] = bucket.resources
			}
		}
	}
	return result
}

// observedRunningAggregate reads the stored running aggregate directly, bypassing the read gate.
func observedRunningAggregate(a *JobAggregate) map[aggregateRunningTestKey]internaltypes.ResourceList {
	result := map[aggregateRunningTestKey]internaltypes.ResourceList{}
	if a == nil || a.allocatedByExecutor == nil {
		return result
	}
	poolIt := a.allocatedByExecutor.Iterator()
	for !poolIt.Done() {
		pool, executorMap, _ := poolIt.Next()
		if executorMap == nil {
			continue
		}
		executorIt := executorMap.Iterator()
		for !executorIt.Done() {
			executor, queueMap, _ := executorIt.Next()
			if queueMap == nil {
				continue
			}
			queueIt := queueMap.Iterator()
			for !queueIt.Done() {
				queue, pcMap, _ := queueIt.Next()
				if pcMap == nil {
					continue
				}
				pcIt := pcMap.Iterator()
				for !pcIt.Done() {
					pc, bucket, _ := pcIt.Next()
					result[aggregateRunningTestKey{pool: pool, executor: executor, queue: queue, pc: pc}] = bucket.resources
				}
			}
		}
	}
	return result
}

type aggregateRunningTestKey struct {
	pool     string
	executor string
	queue    string
	pc       string
}

func requireAggregatesEqual(t *testing.T, want, got map[aggregateTestKey]internaltypes.ResourceList, context string) {
	t.Helper()
	for key, wantRL := range want {
		gotRL, ok := got[key]
		require.Truef(t, ok, "%s: missing key %v", context, key)
		require.Truef(t, wantRL.Equal(gotRL), "%s: key %v want %s got %s", context, key, wantRL, gotRL)
	}
	require.Equalf(t, len(want), len(got), "%s: key count", context)
}

func referenceDemandForPool(ref map[aggregateTestKey]internaltypes.ResourceList, pool string, queues []string) map[string]map[string]internaltypes.ResourceList {
	known := make(map[string]bool, len(queues))
	for _, queue := range queues {
		known[queue] = true
	}
	demand := map[string]map[string]internaltypes.ResourceList{}
	for key, rl := range ref {
		if key.pool != pool || !known[key.queue] {
			continue
		}
		byPriorityClass, ok := demand[key.queue]
		if !ok {
			byPriorityClass = map[string]internaltypes.ResourceList{}
			demand[key.queue] = byPriorityClass
		}
		byPriorityClass[key.pc] = byPriorityClass[key.pc].Add(rl)
	}
	return demand
}

func requireDemandEqual(t *testing.T, want, got map[string]map[string]internaltypes.ResourceList, context string) {
	t.Helper()
	require.Equalf(t, len(want), len(got), "%s: queue count", context)
	for queue, wantByPC := range want {
		gotByPC, ok := got[queue]
		require.Truef(t, ok, "%s: missing queue %s", context, queue)
		require.Equalf(t, len(wantByPC), len(gotByPC), "%s: queue %s priority class count", context, queue)
		for pc, wantRL := range wantByPC {
			gotRL, ok := gotByPC[pc]
			require.Truef(t, ok, "%s: queue %s missing priority class %s", context, queue, pc)
			require.Truef(t, wantRL.Equal(gotRL), "%s: queue %s pc %s want %s got %s", context, queue, pc, wantRL, gotRL)
		}
	}
}

// aggregateSnapshot renders all buckets as comparable strings.
func aggregateSnapshot(a *JobAggregate) map[string]string {
	out := map[string]string{}
	if a == nil {
		return out
	}
	if a.queuedDemand != nil {
		poolIt := a.queuedDemand.Iterator()
		for !poolIt.Done() {
			pool, queueMap, _ := poolIt.Next()
			if queueMap == nil {
				continue
			}
			queueIt := queueMap.Iterator()
			for !queueIt.Done() {
				queue, pcMap, _ := queueIt.Next()
				if pcMap == nil {
					continue
				}
				pcIt := pcMap.Iterator()
				for !pcIt.Done() {
					pc, bucket, _ := pcIt.Next()
					out[fmt.Sprintf("queued/%s/%s/%s", pool, queue, pc)] = fmt.Sprintf("%s jobs=%d", bucket.resources.String(), bucket.jobs)
				}
			}
		}
	}
	if a.allocatedByExecutor != nil {
		poolIt := a.allocatedByExecutor.Iterator()
		for !poolIt.Done() {
			pool, executorMap, _ := poolIt.Next()
			if executorMap == nil {
				continue
			}
			executorIt := executorMap.Iterator()
			for !executorIt.Done() {
				executor, queueMap, _ := executorIt.Next()
				if queueMap == nil {
					continue
				}
				queueIt := queueMap.Iterator()
				for !queueIt.Done() {
					queue, pcMap, _ := queueIt.Next()
					if pcMap == nil {
						continue
					}
					pcIt := pcMap.Iterator()
					for !pcIt.Done() {
						pc, bucket, _ := pcIt.Next()
						out[fmt.Sprintf("running/%s/%s/%s/%s", pool, executor, queue, pc)] = fmt.Sprintf("%s jobs=%d", bucket.resources.String(), bucket.jobs)
					}
				}
			}
		}
	}
	if a.runningJobsByNode != nil {
		nodeIt := a.runningJobsByNode.Iterator()
		for !nodeIt.Done() {
			nodeId, nodeJobs, _ := nodeIt.Next()
			if nodeJobs == nil {
				out[fmt.Sprintf("node/%q", nodeId)] = "(nil)"
				continue
			}
			out[fmt.Sprintf("node/%q", nodeId)] = fmt.Sprintf("jobs=%d", nodeJobs.Len())
			jobIt := nodeJobs.Iterator()
			for !jobIt.Done() {
				jobId, job, _ := jobIt.Next()
				out[fmt.Sprintf("node/%q/%q", nodeId, jobId)] = fmt.Sprintf("%p", job)
			}
		}
	}
	return out
}

// batchEquivalenceJobs builds a job mix exercising every add branch.
func batchEquivalenceJobs(t testing.TB, jobDb *JobDb) []*Job {
	t.Helper()
	jobs := make([]*Job, 0)
	for i := 0; i < 50; i++ {
		queued := i%3 != 0
		pools := []string{"pool-1"}
		switch i % 4 {
		case 0:
			pools = []string{"pool-1", "pool-2"}
		case 1:
			pools = []string{"pool-2"}
		case 2:
			pools = []string{"pool-2", "pool-2", "pool-1"}
		}
		queue := fmt.Sprintf("queue-%d", i%4)
		pc := []string{"foo", "bar"}[i%2]
		job := newAggregateTestJobWithPC(t, jobDb, fmt.Sprintf("job-%d", i), queue, pc, queued, pools, cpuAndMemory(int64(i%5+1), int64(i%3)))
		if !queued {
			executor := fmt.Sprintf("executor-%d", i%3)
			runPool := pools[i%len(pools)]
			job = job.WithNewRun(executor, fmt.Sprintf("node-%d", i), fmt.Sprintf("node-%d", i), runPool, 0)
			switch (i / 3) % 3 {
			case 0:
				job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&StopRequest{
					Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
				}))
			case 1:
				job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&StopRequest{
					Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
				}))
			}
		}
		switch i % 7 {
		case 0:
			job = job.WithFailed(true)
		case 1:
			job = job.WithSucceeded(true)
		case 2:
			job = job.WithCancelled(true)
		}
		jobs = append(jobs, job)
	}
	// A non-queued job without a run contributes to neither aggregate.
	jobs = append(jobs, newAggregateTestJob(t, jobDb, "no-run", "queue-1", false, []string{"pool-1"}, 9))
	return jobs
}

// TestJobAggregate_AddAllMatchesAdd checks batched adds match per-job adds.
func TestJobAggregate_AddAllMatchesAdd(t *testing.T) {
	jobDb := NewTestJobDb()
	jobs := batchEquivalenceJobs(t, jobDb)

	// Cross the chunk boundary so the batched path is exercised more than once.
	for i := 0; len(jobs) < aggregateAddBatchSize+250; i++ {
		queued := i%2 == 0
		job := newAggregateTestJob(t, jobDb, fmt.Sprintf("bulk-%d", i), fmt.Sprintf("queue-%d", i%4), queued, []string{"pool-1"}, int64(i%3+1))
		if !queued {
			job = job.WithNewRun(fmt.Sprintf("executor-%d", i%5), fmt.Sprintf("node-%d", i), fmt.Sprintf("node-%d", i), "pool-1", 0)
		}
		jobs = append(jobs, job)
	}
	require.Greater(t, len(jobs), aggregateAddBatchSize)

	for _, gates := range []struct {
		name    string
		queued  bool
		running bool
	}{
		{"both", true, true},
		{"queuedOnly", true, false},
		{"runningOnly", false, true},
		{"none", false, false},
	} {
		t.Run(gates.name, func(t *testing.T) {
			sequential := NewJobAggregate()
			sequential.SetEnabled(gates.queued, gates.running)
			for _, job := range jobs {
				sequential.add(job)
			}

			batched := NewJobAggregate()
			batched.SetEnabled(gates.queued, gates.running)
			batched.addAll(jobs)

			assert.Equal(t, aggregateSnapshot(sequential), aggregateSnapshot(batched))
		})
	}
}

// TestJobAggregate_RemoveAllMatchesRemove checks batched removals match per-job removals.
func TestJobAggregate_RemoveAllMatchesRemove(t *testing.T) {
	jobDb := NewTestJobDb()
	jobs := batchEquivalenceJobs(t, jobDb)
	for i := 0; len(jobs) < 2*(aggregateAddBatchSize+250); i++ {
		queued := i%2 == 0
		job := newAggregateTestJob(t, jobDb, fmt.Sprintf("remove-bulk-%d", i), fmt.Sprintf("queue-%d", i%4), queued, []string{"pool-1"}, int64(i%3+1))
		if !queued {
			job = job.WithNewRun(fmt.Sprintf("executor-%d", i%5), fmt.Sprintf("remove-node-%d", i), fmt.Sprintf("remove-node-%d", i), "pool-1", 0)
		}
		jobs = append(jobs, job)
	}
	toRemove := jobs[:len(jobs)/2]
	require.Greater(t, len(toRemove), aggregateAddBatchSize)

	for _, gates := range []struct {
		name    string
		queued  bool
		running bool
	}{
		{"both", true, true},
		{"queuedOnly", true, false},
		{"runningOnly", false, true},
		{"none", false, false},
	} {
		t.Run(gates.name, func(t *testing.T) {
			sequential := NewJobAggregate()
			sequential.SetEnabled(gates.queued, gates.running)
			batched := NewJobAggregate()
			batched.SetEnabled(gates.queued, gates.running)
			for _, job := range jobs {
				sequential.add(job)
				batched.add(job)
			}
			for _, job := range toRemove {
				sequential.remove(job)
			}
			batched.removeAll(toRemove)

			assert.Equal(t, aggregateSnapshot(sequential), aggregateSnapshot(batched))
		})
	}
}
