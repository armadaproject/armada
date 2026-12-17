package jobdb

import (
	"github.com/benbjohnson/immutable"
	"golang.org/x/exp/slices"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
)

// SchedulingInfo is running scheduling information derived from the aggregate.
type SchedulingInfo struct {
	JobsByExecutorId                     map[string][]*Job
	JobsByPool                           map[string][]*Job
	DemandByQueueAndPriorityClass        map[string]map[string]internaltypes.ResourceList
	AllocatedByQueueAndPriorityClass     map[string]map[string]internaltypes.ResourceList
	AwayAllocatedByQueueAndPriorityClass map[string]map[string]internaltypes.ResourceList
	InUsePriorityClasses                 map[string]bool
}

// JobAggregate incrementally tracks queued and running demand for the JobDb.
type JobAggregate struct {
	// queuedEnabled and runningEnabled gate maintenance of each aggregate.
	queuedEnabled  bool
	runningEnabled bool
	// Queued demand by pool, then queue, then priority class.
	queuedDemand *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]]
	// Running demand by pool, then executor, then queue, then priority class.
	allocatedByExecutor *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]]]
}

// aggregateBucket sums resources and the contributing job count for one bucket.
// The count keeps a bucket alive while a zero-resource job still contributes.
type aggregateBucket struct {
	resources internaltypes.ResourceList
	jobs      int
}

func NewJobAggregate() *JobAggregate {
	return &JobAggregate{
		queuedDemand:        immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]](nil),
		allocatedByExecutor: immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]]](nil),
	}
}

// add returns a copy of b with rl added and one more job.
func (b *aggregateBucket) add(rl internaltypes.ResourceList) *aggregateBucket {
	if b == nil {
		return &aggregateBucket{resources: rl, jobs: 1}
	}
	return &aggregateBucket{resources: b.resources.Add(rl), jobs: b.jobs + 1}
}

func (b *aggregateBucket) merge(other *aggregateBucket) *aggregateBucket {
	if b == nil {
		return other
	}
	if other == nil {
		return b
	}
	return &aggregateBucket{resources: b.resources.Add(other.resources), jobs: b.jobs + other.jobs}
}

// subtract returns a copy of b with rl and one job removed, or false on an
// invariant violation.
func (b *aggregateBucket) subtract(rl internaltypes.ResourceList) (*aggregateBucket, bool) {
	if b == nil {
		return nil, false
	}
	remaining := &aggregateBucket{resources: b.resources.Subtract(rl), jobs: b.jobs - 1}
	if remaining.resources.HasNegativeValues() {
		recordAggregateInvariantViolation("remove_negative_remaining")
		return nil, false
	}
	if remaining.jobs < 0 {
		recordAggregateInvariantViolation("remove_negative_job_count")
		return nil, false
	}
	return remaining, true
}

// SetEnabled toggles queued and running aggregate maintenance independently.
func (a *JobAggregate) SetEnabled(queued, running bool) {
	a.queuedEnabled = queued
	a.runningEnabled = running
}

// enabled reports whether any aggregate maintenance is enabled.
func (a *JobAggregate) enabled() bool {
	return a.queuedEnabled || a.runningEnabled
}

// Clone returns a copy of the aggregate for use by a write transaction.
func (a *JobAggregate) Clone() *JobAggregate {
	if a == nil {
		return NewJobAggregate()
	}
	return &JobAggregate{
		queuedEnabled:       a.queuedEnabled,
		runningEnabled:      a.runningEnabled,
		queuedDemand:        a.queuedDemand,
		allocatedByExecutor: a.allocatedByExecutor,
	}
}

// add incorporates job into the enabled queued or running aggregate.
func (a *JobAggregate) add(job *Job) {
	if a == nil || job == nil || job.InTerminalState() {
		return
	}
	if job.Queued() {
		if a.queuedEnabled {
			a.addQueued(job)
		}
		return
	}
	if run := job.LatestRun(); run != nil && a.runningEnabled {
		a.addLeased(job, run)
	}
}

// aggregateAddBatchSize bounds the temporary maps used by addAll.
const aggregateAddBatchSize = 4096

type queuedAggregateKey struct {
	pool          string
	queue         string
	priorityClass string
}

type runningAggregateKey struct {
	pool          string
	executor      string
	queue         string
	priorityClass string
}

// addAll batches adds per bucket so each immutable map is updated once per
// bucket instead of once per job. Results match calling add for each job.
func (a *JobAggregate) addAll(jobs []*Job) {
	if a == nil || len(jobs) == 0 || (!a.queuedEnabled && !a.runningEnabled) {
		return
	}
	if len(jobs) == 1 {
		a.add(jobs[0])
		return
	}
	for start := 0; start < len(jobs); start += aggregateAddBatchSize {
		end := start + aggregateAddBatchSize
		if end > len(jobs) {
			end = len(jobs)
		}
		a.addBatch(jobs[start:end])
	}
}

func (a *JobAggregate) addBatch(jobs []*Job) {
	var queued map[queuedAggregateKey]*aggregateBucket
	var running map[runningAggregateKey]*aggregateBucket

	for _, job := range jobs {
		if job == nil || job.InTerminalState() {
			continue
		}
		if job.Queued() {
			if !a.queuedEnabled {
				continue
			}
			req := job.AllResourceRequirements()
			queue := job.Queue()
			pc := job.PriorityClassName()
			pools := job.pools
			for i, pool := range pools {
				if slices.Contains(pools[:i], pool) {
					continue
				}
				if queued == nil {
					queued = make(map[queuedAggregateKey]*aggregateBucket)
				}
				key := queuedAggregateKey{pool: pool, queue: queue, priorityClass: pc}
				queued[key] = queued[key].add(req)
			}
			continue
		}
		if !a.runningEnabled {
			continue
		}
		run := job.LatestRun()
		if run == nil {
			continue
		}
		if running == nil {
			running = make(map[runningAggregateKey]*aggregateBucket)
		}
		key := runningAggregateKey{
			pool:          run.Pool(),
			executor:      run.Executor(),
			queue:         job.Queue(),
			priorityClass: job.PriorityClassName(),
		}
		running[key] = running[key].add(job.AllResourceRequirements())
	}

	a.applyQueuedBatch(queued)
	a.applyRunningBatch(running)
}

func (a *JobAggregate) applyQueuedBatch(batch map[queuedAggregateKey]*aggregateBucket) {
	for key, bucket := range batch {
		poolMap, _ := a.queuedDemand.Get(key.pool)
		if poolMap == nil {
			poolMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
		}
		queueMap, _ := poolMap.Get(key.queue)
		if queueMap == nil {
			queueMap = immutable.NewMap[string, *aggregateBucket](nil)
		}
		current, _ := queueMap.Get(key.priorityClass)
		a.queuedDemand = a.queuedDemand.Set(key.pool, poolMap.Set(key.queue, queueMap.Set(key.priorityClass, current.merge(bucket))))
	}
}

func (a *JobAggregate) applyRunningBatch(batch map[runningAggregateKey]*aggregateBucket) {
	for key, bucket := range batch {
		poolMap, _ := a.allocatedByExecutor.Get(key.pool)
		if poolMap == nil {
			poolMap = immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]](nil)
		}
		executorMap, _ := poolMap.Get(key.executor)
		if executorMap == nil {
			executorMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
		}
		queueMap, _ := executorMap.Get(key.queue)
		if queueMap == nil {
			queueMap = immutable.NewMap[string, *aggregateBucket](nil)
		}
		current, _ := queueMap.Get(key.priorityClass)
		merged := current.merge(bucket)
		a.allocatedByExecutor = a.allocatedByExecutor.Set(key.pool, poolMap.Set(key.executor, executorMap.Set(key.queue, queueMap.Set(key.priorityClass, merged))))
	}
}

// remove removes job from the aggregate.
func (a *JobAggregate) remove(job *Job) {
	if a == nil || job == nil || job.InTerminalState() {
		return
	}
	if job.Queued() {
		if a.queuedEnabled {
			a.removeQueued(job)
		}
		return
	}
	if run := job.LatestRun(); run != nil && a.runningEnabled {
		a.removeLeased(job, run)
	}
}

func (a *JobAggregate) addQueued(job *Job) {
	req := job.AllResourceRequirements()
	queue := job.Queue()
	pc := job.PriorityClassName()
	pools := job.pools
	for i, pool := range pools {
		if slices.Contains(pools[:i], pool) {
			continue
		}
		poolMap, _ := a.queuedDemand.Get(pool)
		if poolMap == nil {
			poolMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
		}
		queueMap, _ := poolMap.Get(queue)
		if queueMap == nil {
			queueMap = immutable.NewMap[string, *aggregateBucket](nil)
		}
		current, _ := queueMap.Get(pc)
		a.queuedDemand = a.queuedDemand.Set(pool, poolMap.Set(queue, queueMap.Set(pc, current.add(req))))
	}
}

func (a *JobAggregate) removeQueued(job *Job) {
	req := job.AllResourceRequirements()
	queue := job.Queue()
	pc := job.PriorityClassName()
	pools := job.pools
	for i, pool := range pools {
		if slices.Contains(pools[:i], pool) {
			continue
		}
		poolMap, ok := a.queuedDemand.Get(pool)
		if !ok || poolMap == nil {
			recordAggregateInvariantViolation("remove_missing_pool")
			continue
		}
		queueMap, ok := poolMap.Get(queue)
		if !ok || queueMap == nil {
			recordAggregateInvariantViolation("remove_missing_queue")
			continue
		}
		current, ok := queueMap.Get(pc)
		if !ok {
			recordAggregateInvariantViolation("remove_missing_priority_class")
			continue
		}
		remaining, ok := current.subtract(req)
		if !ok {
			continue
		}
		if remaining.jobs == 0 {
			queueMap = queueMap.Delete(pc)
		} else {
			queueMap = queueMap.Set(pc, remaining)
		}
		if queueMap.Len() == 0 {
			poolMap = poolMap.Delete(queue)
		} else {
			poolMap = poolMap.Set(queue, queueMap)
		}
		if poolMap.Len() == 0 {
			a.queuedDemand = a.queuedDemand.Delete(pool)
		} else {
			a.queuedDemand = a.queuedDemand.Set(pool, poolMap)
		}
	}
}

func (a *JobAggregate) addLeased(job *Job, run *JobRun) {
	req := job.AllResourceRequirements()
	queue := job.Queue()
	pc := job.PriorityClassName()
	pool := run.Pool()
	executor := run.Executor()

	poolMap, _ := a.allocatedByExecutor.Get(pool)
	if poolMap == nil {
		poolMap = immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]](nil)
	}
	executorMap, _ := poolMap.Get(executor)
	if executorMap == nil {
		executorMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
	}
	queueMap, _ := executorMap.Get(queue)
	if queueMap == nil {
		queueMap = immutable.NewMap[string, *aggregateBucket](nil)
	}
	current, _ := queueMap.Get(pc)
	executorMap = executorMap.Set(queue, queueMap.Set(pc, current.add(req)))
	a.allocatedByExecutor = a.allocatedByExecutor.Set(pool, poolMap.Set(executor, executorMap))
}

func (a *JobAggregate) removeLeased(job *Job, run *JobRun) {
	req := job.AllResourceRequirements()
	queue := job.Queue()
	pc := job.PriorityClassName()
	pool := run.Pool()
	executor := run.Executor()

	poolMap, ok := a.allocatedByExecutor.Get(pool)
	if !ok || poolMap == nil {
		recordAggregateInvariantViolation("remove_missing_pool")
		return
	}
	executorMap, ok := poolMap.Get(executor)
	if !ok || executorMap == nil {
		recordAggregateInvariantViolation("remove_missing_executor")
		return
	}
	executorMap, ok = subQueuePriority(executorMap, queue, pc, req)
	if !ok {
		return
	}
	if executorMap.Len() == 0 {
		poolMap = poolMap.Delete(executor)
	} else {
		poolMap = poolMap.Set(executor, executorMap)
	}
	if poolMap.Len() == 0 {
		a.allocatedByExecutor = a.allocatedByExecutor.Delete(pool)
	} else {
		a.allocatedByExecutor = a.allocatedByExecutor.Set(pool, poolMap)
	}
}

// getQueueDemand returns queued demand for the given pool and queue by priority
// class.
func (a *JobAggregate) getQueueDemand(pool string, queue string) map[string]internaltypes.ResourceList {
	if a == nil || a.queuedDemand == nil {
		return map[string]internaltypes.ResourceList{}
	}
	poolMap, ok := a.queuedDemand.Get(pool)
	if !ok || poolMap == nil {
		return map[string]internaltypes.ResourceList{}
	}
	queueMap, ok := poolMap.Get(queue)
	if !ok || queueMap == nil {
		return map[string]internaltypes.ResourceList{}
	}
	demand := make(map[string]internaltypes.ResourceList, queueMap.Len())
	queueIt := queueMap.Iterator()
	for !queueIt.Done() {
		pc, bucket, _ := queueIt.Next()
		demand[pc] = bucket.resources
	}
	return demand
}

func subQueuePriority(
	m *immutable.Map[string, *immutable.Map[string, *aggregateBucket]],
	queue string,
	pc string,
	req internaltypes.ResourceList,
) (*immutable.Map[string, *immutable.Map[string, *aggregateBucket]], bool) {
	queueMap, ok := m.Get(queue)
	if !ok || queueMap == nil {
		recordAggregateInvariantViolation("remove_missing_queue")
		return m, false
	}
	current, ok := queueMap.Get(pc)
	if !ok {
		recordAggregateInvariantViolation("remove_missing_priority_class")
		return m, false
	}
	remaining, ok := current.subtract(req)
	if !ok {
		return m, false
	}
	if remaining.jobs == 0 {
		queueMap = queueMap.Delete(pc)
	} else {
		queueMap = queueMap.Set(pc, remaining)
	}
	if queueMap.Len() == 0 {
		return m.Delete(queue), true
	}
	return m.Set(queue, queueMap), true
}

func addResource(dst map[string]map[string]internaltypes.ResourceList, queue string, pc string, rl internaltypes.ResourceList) {
	byPriorityClass, ok := dst[queue]
	if !ok {
		byPriorityClass = map[string]internaltypes.ResourceList{}
		dst[queue] = byPriorityClass
	}
	byPriorityClass[pc] = byPriorityClass[pc].Add(rl)
}
