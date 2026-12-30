package jobdb

import (
	"sort"

	"github.com/benbjohnson/immutable"
	"golang.org/x/exp/slices"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
)

// SchedulingInfo is running scheduling information derived from the aggregate.
type SchedulingInfo struct {
	JobsByExecutorId                     map[string][]*Job
	JobsByPool                           map[string][]*Job
	JobsByNodeId                         map[string][]*Job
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
	// Running jobs by node id, then job id.
	runningJobsByNode *immutable.Map[string, *immutable.Map[string, *Job]]
}

// aggregateBucket sums resources and the contributing job count for one bucket.
// The count keeps a bucket alive while a zero-resource job still contributes.
type aggregateBucket struct {
	resources internaltypes.ResourceList
	jobs      int
}

// aggregateBucketBuilder accumulates batch updates without allocating a new
// ResourceList per job.
type aggregateBucketBuilder struct {
	resources *internaltypes.ResourceListAccumulator
	jobs      int
}

func addBucket(batch map[queuedAggregateKey]*aggregateBucketBuilder, key queuedAggregateKey, rl internaltypes.ResourceList) {
	builder := batch[key]
	if builder == nil {
		builder = &aggregateBucketBuilder{resources: rl.Accumulator()}
		batch[key] = builder
	} else {
		builder.resources.Add(rl)
	}
	builder.jobs++
}

func addRunningBucket(batch map[runningAggregateKey]*aggregateBucketBuilder, key runningAggregateKey, rl internaltypes.ResourceList) {
	builder := batch[key]
	if builder == nil {
		builder = &aggregateBucketBuilder{resources: rl.Accumulator()}
		batch[key] = builder
	} else {
		builder.resources.Add(rl)
	}
	builder.jobs++
}

func (b *aggregateBucketBuilder) toBucket() *aggregateBucket {
	return &aggregateBucket{resources: b.resources.ToResourceList(), jobs: b.jobs}
}

func NewJobAggregate() *JobAggregate {
	return &JobAggregate{
		queuedDemand:        immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]](nil),
		allocatedByExecutor: immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]]](nil),
		runningJobsByNode:   immutable.NewMap[string, *immutable.Map[string, *Job]](nil),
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
	return b.subtractBucket(&aggregateBucket{resources: rl, jobs: 1})
}

func (b *aggregateBucket) subtractBucket(other *aggregateBucket) (*aggregateBucket, bool) {
	if b == nil {
		return nil, false
	}
	if other == nil {
		return b, true
	}
	remaining := &aggregateBucket{resources: b.resources.Subtract(other.resources), jobs: b.jobs - other.jobs}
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
		runningJobsByNode:   a.runningJobsByNode,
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
	var queued map[queuedAggregateKey]*aggregateBucketBuilder
	var running map[runningAggregateKey]*aggregateBucketBuilder
	var runningByNode map[string][]*Job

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
					queued = make(map[queuedAggregateKey]*aggregateBucketBuilder)
				}
				addBucket(queued, queuedAggregateKey{pool: pool, queue: queue, priorityClass: pc}, req)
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
		// A job stopping for preemption releases its resources, but stays in runningJobsByNode.
		if !job.StoppingForPreemption() {
			if running == nil {
				running = make(map[runningAggregateKey]*aggregateBucketBuilder)
			}
			key := runningAggregateKey{
				pool:          run.Pool(),
				executor:      run.Executor(),
				queue:         job.Queue(),
				priorityClass: job.PriorityClassName(),
			}
			addRunningBucket(running, key, job.AllResourceRequirements())
		}
		if runningByNode == nil {
			runningByNode = make(map[string][]*Job)
		}
		runningByNode[run.NodeId()] = append(runningByNode[run.NodeId()], job)
	}

	a.applyQueuedBatch(queued)
	a.applyRunningBatch(running)
	a.applyRunningJobsByNodeBatch(runningByNode)
}

func sortedQueuedKeys[V any](batch map[queuedAggregateKey]V) []queuedAggregateKey {
	keys := make([]queuedAggregateKey, 0, len(batch))
	for key := range batch {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.pool != b.pool {
			return a.pool < b.pool
		}
		if a.queue != b.queue {
			return a.queue < b.queue
		}
		return a.priorityClass < b.priorityClass
	})
	return keys
}

func sortedRunningKeys[V any](batch map[runningAggregateKey]V) []runningAggregateKey {
	keys := make([]runningAggregateKey, 0, len(batch))
	for key := range batch {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.pool != b.pool {
			return a.pool < b.pool
		}
		if a.executor != b.executor {
			return a.executor < b.executor
		}
		if a.queue != b.queue {
			return a.queue < b.queue
		}
		return a.priorityClass < b.priorityClass
	})
	return keys
}

func (a *JobAggregate) applyQueuedBatch(batch map[queuedAggregateKey]*aggregateBucketBuilder) {
	keys := sortedQueuedKeys(batch)
	for i := 0; i < len(keys); {
		pool := keys[i].pool
		poolMap, _ := a.queuedDemand.Get(pool)
		if poolMap == nil {
			poolMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
		}
		for i < len(keys) && keys[i].pool == pool {
			queue := keys[i].queue
			queueMap, _ := poolMap.Get(queue)
			if queueMap == nil {
				queueMap = immutable.NewMap[string, *aggregateBucket](nil)
			}
			for i < len(keys) && keys[i].pool == pool && keys[i].queue == queue {
				key := keys[i]
				current, _ := queueMap.Get(key.priorityClass)
				queueMap = queueMap.Set(key.priorityClass, current.merge(batch[key].toBucket()))
				i++
			}
			poolMap = poolMap.Set(queue, queueMap)
		}
		a.queuedDemand = a.queuedDemand.Set(pool, poolMap)
	}
}

func (a *JobAggregate) applyRunningBatch(batch map[runningAggregateKey]*aggregateBucketBuilder) {
	keys := sortedRunningKeys(batch)
	for i := 0; i < len(keys); {
		pool := keys[i].pool
		poolMap, _ := a.allocatedByExecutor.Get(pool)
		if poolMap == nil {
			poolMap = immutable.NewMap[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]](nil)
		}
		for i < len(keys) && keys[i].pool == pool {
			executor := keys[i].executor
			executorMap, _ := poolMap.Get(executor)
			if executorMap == nil {
				executorMap = immutable.NewMap[string, *immutable.Map[string, *aggregateBucket]](nil)
			}
			for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor {
				queue := keys[i].queue
				queueMap, _ := executorMap.Get(queue)
				if queueMap == nil {
					queueMap = immutable.NewMap[string, *aggregateBucket](nil)
				}
				for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor && keys[i].queue == queue {
					key := keys[i]
					current, _ := queueMap.Get(key.priorityClass)
					queueMap = queueMap.Set(key.priorityClass, current.merge(batch[key].toBucket()))
					i++
				}
				executorMap = executorMap.Set(queue, queueMap)
			}
			poolMap = poolMap.Set(executor, executorMap)
		}
		a.allocatedByExecutor = a.allocatedByExecutor.Set(pool, poolMap)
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

// removeAll batches removes per bucket so each immutable map is updated once
// per bucket instead of once per job. Results match calling remove for each job.
func (a *JobAggregate) removeAll(jobs []*Job) {
	if a == nil || len(jobs) == 0 || (!a.queuedEnabled && !a.runningEnabled) {
		return
	}
	if len(jobs) == 1 {
		a.remove(jobs[0])
		return
	}
	for start := 0; start < len(jobs); start += aggregateAddBatchSize {
		end := start + aggregateAddBatchSize
		if end > len(jobs) {
			end = len(jobs)
		}
		a.removeBatch(jobs[start:end])
	}
}

func (a *JobAggregate) removeBatch(jobs []*Job) {
	var queued map[queuedAggregateKey]*aggregateBucketBuilder
	var running map[runningAggregateKey]*aggregateBucketBuilder
	var runningByNode map[string][]string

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
					queued = make(map[queuedAggregateKey]*aggregateBucketBuilder)
				}
				addBucket(queued, queuedAggregateKey{pool: pool, queue: queue, priorityClass: pc}, req)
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
		if !job.StoppingForPreemption() {
			if running == nil {
				running = make(map[runningAggregateKey]*aggregateBucketBuilder)
			}
			key := runningAggregateKey{
				pool:          run.Pool(),
				executor:      run.Executor(),
				queue:         job.Queue(),
				priorityClass: job.PriorityClassName(),
			}
			addRunningBucket(running, key, job.AllResourceRequirements())
		}
		if runningByNode == nil {
			runningByNode = make(map[string][]string)
		}
		nodeId := run.NodeId()
		runningByNode[nodeId] = append(runningByNode[nodeId], job.Id())
	}

	a.applyQueuedRemovalBatch(queued)
	a.applyRunningRemovalBatch(running)
	a.removeRunningJobsByNodeBatch(runningByNode)
}

func (a *JobAggregate) applyQueuedRemovalBatch(batch map[queuedAggregateKey]*aggregateBucketBuilder) {
	keys := sortedQueuedKeys(batch)
	for i := 0; i < len(keys); {
		pool := keys[i].pool
		poolMap, ok := a.queuedDemand.Get(pool)
		if !ok || poolMap == nil {
			recordAggregateInvariantViolation("remove_missing_pool")
			for i < len(keys) && keys[i].pool == pool {
				i++
			}
			continue
		}
		poolChanged := false
		for i < len(keys) && keys[i].pool == pool {
			queue := keys[i].queue
			queueMap, ok := poolMap.Get(queue)
			if !ok || queueMap == nil {
				recordAggregateInvariantViolation("remove_missing_queue")
				for i < len(keys) && keys[i].pool == pool && keys[i].queue == queue {
					i++
				}
				continue
			}
			queueChanged := false
			for i < len(keys) && keys[i].pool == pool && keys[i].queue == queue {
				key := keys[i]
				current, ok := queueMap.Get(key.priorityClass)
				if !ok {
					recordAggregateInvariantViolation("remove_missing_priority_class")
					i++
					continue
				}
				remaining, ok := current.subtractBucket(batch[key].toBucket())
				if !ok {
					i++
					continue
				}
				if remaining.jobs == 0 {
					queueMap = queueMap.Delete(key.priorityClass)
				} else {
					queueMap = queueMap.Set(key.priorityClass, remaining)
				}
				queueChanged = true
				i++
			}
			if queueChanged {
				poolChanged = true
				if queueMap.Len() == 0 {
					poolMap = poolMap.Delete(queue)
				} else {
					poolMap = poolMap.Set(queue, queueMap)
				}
			}
		}
		if poolChanged {
			if poolMap.Len() == 0 {
				a.queuedDemand = a.queuedDemand.Delete(pool)
			} else {
				a.queuedDemand = a.queuedDemand.Set(pool, poolMap)
			}
		}
	}
}

func (a *JobAggregate) applyRunningRemovalBatch(batch map[runningAggregateKey]*aggregateBucketBuilder) {
	keys := sortedRunningKeys(batch)
	for i := 0; i < len(keys); {
		pool := keys[i].pool
		poolMap, ok := a.allocatedByExecutor.Get(pool)
		if !ok || poolMap == nil {
			recordAggregateInvariantViolation("remove_missing_pool")
			for i < len(keys) && keys[i].pool == pool {
				i++
			}
			continue
		}
		poolChanged := false
		for i < len(keys) && keys[i].pool == pool {
			executor := keys[i].executor
			executorMap, ok := poolMap.Get(executor)
			if !ok || executorMap == nil {
				recordAggregateInvariantViolation("remove_missing_executor")
				for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor {
					i++
				}
				continue
			}
			executorChanged := false
			for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor {
				queue := keys[i].queue
				queueMap, ok := executorMap.Get(queue)
				if !ok || queueMap == nil {
					recordAggregateInvariantViolation("remove_missing_queue")
					for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor && keys[i].queue == queue {
						i++
					}
					continue
				}
				queueChanged := false
				for i < len(keys) && keys[i].pool == pool && keys[i].executor == executor && keys[i].queue == queue {
					key := keys[i]
					current, ok := queueMap.Get(key.priorityClass)
					if !ok {
						recordAggregateInvariantViolation("remove_missing_priority_class")
						i++
						continue
					}
					remaining, ok := current.subtractBucket(batch[key].toBucket())
					if !ok {
						i++
						continue
					}
					if remaining.jobs == 0 {
						queueMap = queueMap.Delete(key.priorityClass)
					} else {
						queueMap = queueMap.Set(key.priorityClass, remaining)
					}
					queueChanged = true
					i++
				}
				if queueChanged {
					executorChanged = true
					if queueMap.Len() == 0 {
						executorMap = executorMap.Delete(queue)
					} else {
						executorMap = executorMap.Set(queue, queueMap)
					}
				}
			}
			if executorChanged {
				poolChanged = true
				if executorMap.Len() == 0 {
					poolMap = poolMap.Delete(executor)
				} else {
					poolMap = poolMap.Set(executor, executorMap)
				}
			}
		}
		if poolChanged {
			if poolMap.Len() == 0 {
				a.allocatedByExecutor = a.allocatedByExecutor.Delete(pool)
			} else {
				a.allocatedByExecutor = a.allocatedByExecutor.Set(pool, poolMap)
			}
		}
	}
}

func (a *JobAggregate) removeRunningJobsByNodeBatch(batch map[string][]string) {
	for nodeId, jobIds := range batch {
		nodeJobs, ok := a.runningJobsByNode.Get(nodeId)
		if !ok || nodeJobs == nil {
			continue
		}
		for _, jobId := range jobIds {
			nodeJobs = nodeJobs.Delete(jobId)
		}
		if nodeJobs.Len() == 0 {
			a.runningJobsByNode = a.runningJobsByNode.Delete(nodeId)
		} else {
			a.runningJobsByNode = a.runningJobsByNode.Set(nodeId, nodeJobs)
		}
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
	if !job.StoppingForPreemption() {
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
	a.addRunningJobToNode(run.NodeId(), job)
}

func (a *JobAggregate) addRunningJobToNode(nodeId string, job *Job) {
	nodeJobs, _ := a.runningJobsByNode.Get(nodeId)
	if nodeJobs == nil {
		nodeJobs = immutable.NewMap[string, *Job](nil)
	}
	a.runningJobsByNode = a.runningJobsByNode.Set(nodeId, nodeJobs.Set(job.Id(), job))
}

func (a *JobAggregate) applyRunningJobsByNodeBatch(batch map[string][]*Job) {
	for nodeId, jobs := range batch {
		nodeJobs, _ := a.runningJobsByNode.Get(nodeId)
		if nodeJobs == nil {
			nodeJobs = immutable.NewMap[string, *Job](nil)
		}
		for _, job := range jobs {
			nodeJobs = nodeJobs.Set(job.Id(), job)
		}
		a.runningJobsByNode = a.runningJobsByNode.Set(nodeId, nodeJobs)
	}
}

func (a *JobAggregate) removeRunningJobFromNode(nodeId string, jobId string) {
	nodeJobs, ok := a.runningJobsByNode.Get(nodeId)
	if !ok || nodeJobs == nil {
		return
	}
	nodeJobs = nodeJobs.Delete(jobId)
	if nodeJobs.Len() == 0 {
		a.runningJobsByNode = a.runningJobsByNode.Delete(nodeId)
	} else {
		a.runningJobsByNode = a.runningJobsByNode.Set(nodeId, nodeJobs)
	}
}

func (a *JobAggregate) removeLeased(job *Job, run *JobRun) {
	a.removeRunningJobFromNode(run.NodeId(), job.Id())
	if job.StoppingForPreemption() {
		return
	}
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

// getPoolDemand returns queued demand for the given pool by queue, then
// priority class, iterating the pool's map once.
func (a *JobAggregate) getPoolDemand(pool string) map[string]map[string]internaltypes.ResourceList {
	if a == nil || a.queuedDemand == nil {
		return map[string]map[string]internaltypes.ResourceList{}
	}
	poolMap, ok := a.queuedDemand.Get(pool)
	if !ok || poolMap == nil {
		return map[string]map[string]internaltypes.ResourceList{}
	}
	demand := make(map[string]map[string]internaltypes.ResourceList, poolMap.Len())
	queueIt := poolMap.Iterator()
	for !queueIt.Done() {
		queue, pcMap, _ := queueIt.Next()
		if pcMap == nil {
			continue
		}
		byPriorityClass := make(map[string]internaltypes.ResourceList, pcMap.Len())
		pcIt := pcMap.Iterator()
		for !pcIt.Done() {
			pc, bucket, _ := pcIt.Next()
			byPriorityClass[pc] = bucket.resources
		}
		demand[queue] = byPriorityClass
	}
	return demand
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

// addPoolResources adds demand and allocation for one running pool to info.
// Demand and allocation come from the home pool; away pools only contribute
// allocation on active executors.
func addPoolResources(
	info *SchedulingInfo,
	executorMap *immutable.Map[string, *immutable.Map[string, *immutable.Map[string, *aggregateBucket]]],
	activeExecutorsSet map[string]bool,
	knownQueues map[string]bool,
	homePool bool,
	awayPool bool,
	allocate bool,
) {
	executorIt := executorMap.Iterator()
	for !executorIt.Done() {
		executor, queueMap, _ := executorIt.Next()
		if queueMap == nil {
			continue
		}
		active := activeExecutorsSet[executor]
		queueIt := queueMap.Iterator()
		for !queueIt.Done() {
			queue, pcMap, _ := queueIt.Next()
			if pcMap == nil || (knownQueues != nil && !knownQueues[queue]) {
				continue
			}
			pcIt := pcMap.Iterator()
			for !pcIt.Done() {
				pc, bucket, _ := pcIt.Next()
				rl := bucket.resources
				info.InUsePriorityClasses[pc] = true
				if homePool {
					addResource(info.DemandByQueueAndPriorityClass, queue, pc, rl)
				}
				if active && allocate {
					if homePool {
						addResource(info.AllocatedByQueueAndPriorityClass, queue, pc, rl)
					} else if awayPool {
						addResource(info.AwayAllocatedByQueueAndPriorityClass, queue, pc, rl)
					}
				}
			}
		}
	}
}

func addResource(dst map[string]map[string]internaltypes.ResourceList, queue string, pc string, rl internaltypes.ResourceList) {
	byPriorityClass, ok := dst[queue]
	if !ok {
		byPriorityClass = map[string]internaltypes.ResourceList{}
		dst[queue] = byPriorityClass
	}
	byPriorityClass[pc] = byPriorityClass[pc].Add(rl)
}
