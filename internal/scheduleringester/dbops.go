package scheduleringester

import (
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"golang.org/x/exp/maps"

	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

type Operation int

const (
	// JobDataImpactingOperation are any operations that touch tables containing job data
	JobDataImpactingOperation      Operation = iota
	ExecutorDataImpactingOperation Operation = iota
)

// DbOperationsWithMessageIds bundles a sequence of schedulerdb ops with the ids of all Pulsar
// messages that were consumed to produce it.
type DbOperationsWithMessageIds struct {
	Ops        []DbOperation
	MessageIds []pulsar.MessageID
}

func (d *DbOperationsWithMessageIds) GetMessageIDs() []pulsar.MessageID {
	return d.MessageIds
}

type JobRunFailed struct {
	JobId         string
	LeaseReturned bool
	RunAttempted  bool
	FailureTime   time.Time
}

// RunEnd is the end time of a run, with the job of the run. The ordering of operations needs the
// job, because a job cancellation writes the end time of every run of its job.
type RunEnd struct {
	JobId string
	Time  time.Time
}

type JobSchedulingInfoUpdate struct {
	JobSchedulingInfo        []byte
	JobSchedulingInfoVersion int32
}

type JobSetCancelAction struct {
	cancelQueued bool
	cancelLeased bool
}

type JobSetKey struct {
	queue  string
	jobSet string
}

type JobReprioritiseKey struct {
	JobSetKey
	Priority int64
}

type JobRunDetails struct {
	Queue string
	DbRun *schedulerdb.Run
}

type JobInsertion struct {
	Job      *schedulerdb.Job
	Metadata JobInsertionMetadata
}

type JobInsertionMetadata struct {
	SubmitMessage []byte
	Groups        []byte
}

type JobQueuedStateUpdate struct {
	Queued             bool
	QueuedStateVersion int32
}

type ExecutorSettingsUpsert struct {
	ExecutorID   string
	Cordoned     bool
	CordonReason string
	SetByUser    string
	SetAtTime    time.Time
}

type ExecutorSettingsDelete struct {
	ExecutorID string
}

type ExecutorDelete struct {
	ExecutorID string
	Requestor  string
}

type PreemptOnExecutor struct {
	Name            string
	Queues          []string
	PriorityClasses []string
	Pools           []string
	Requestor       string
}

type PreemptOnNode struct {
	Name            string
	Executor        string
	Queues          []string
	PriorityClasses []string
	Requestor       string
}

type CancelOnNode struct {
	Name            string
	Executor        string
	Queues          []string
	PriorityClasses []string
	Requestor       string
}

type CancelOnExecutor struct {
	Name            string
	Queues          []string
	PriorityClasses []string
	Pools           []string
	Requestor       string
}

type PreemptOnQueue struct {
	Name            string
	PriorityClasses []string
	Pools           []string
	Requestor       string
}

type CancelOnQueue struct {
	Name            string
	PriorityClasses []string
	JobStates       []controlplaneevents.ActiveJobState
	Pools           []string
	Requestor       string
}

// DbOperation captures a generic batch database operation.
//
// There are 5 types of operations:
// - Insert jobs (i.e., add new jobs to the schedulerdb).
// - Insert runs (i.e., add new runs to the schedulerdb).
// - Job set operations (i.e., modify all jobs and runs in the schedulerdb part of a given job set).
// - Job operations (i.e., modify particular jobs).
// - Job run operations (i.e., modify particular runs).
// - Control Plane Operations (i.e., upsert settings for a given executor)
//
// To improve performance, several ops can be merged into a single op if of the same type.
// To increase the number of ops that can be merged, ops can sometimes be reordered.
//
// Specifically, an op can be applied before another if:
// - Insert jobs: if prior op doesn't affect the job set.
// - Insert runs: if prior op doesn't affect the job set or defines the corresponding job.
// - Job set operations: if not affecting a job defined in prior op.
// - Job operations: if not affecting a job defined in a prior op.
// - Job run operations: if not affecting a run defined in a prior op.
// - Control Plane Operations: if not conflicting with prior op.
//
// In addition, UpdateJobPriorities can never be applied beforee UpdateJobSetPriorities
// and vice versa, since one may overwrite values set by the other.
type DbOperation interface {
	// a.Merge(b) attempts to merge b into a, creating a single combined op.
	// Returns true if merging was successful.
	// If successful, modifies a in-place.
	// If not successful, neither op is mutated.
	Merge(DbOperation) bool
	// a.CanBeAppliedBefore(b) returns true if a can be placed before b
	// without changing the end result of the overall set of operations.
	CanBeAppliedBefore(DbOperation) bool
	// GetOperation returns the Operation/grouping that this DbOperation belongs to.
	GetOperation() Operation
}

// AppendDbOperation appends a sql operation,
// possibly merging it with a previous operation if that can be done in such a way
// that the end result of applying the entire sequence of operations is unchanged.
func AppendDbOperation(ops []DbOperation, op DbOperation) []DbOperation {
	ops = append(ops, op)
	for i := len(ops) - 1; i > 0; i-- {
		if ops[i-1] == nil || ops[i] == nil {
			continue
		}
		if ops[i-1].Merge(ops[i]) {
			ops[i] = nil
			break
		} else if ops[i].CanBeAppliedBefore(ops[i-1]) {
			ops[i-1], ops[i] = ops[i], ops[i-1]
		} else {
			break
		}
	}
	return discardNilOps(ops)
}

func discardNilOps(ops []DbOperation) []DbOperation {
	rv := make([]DbOperation, 0, len(ops))
	for _, op := range ops {
		if op != nil {
			rv = append(rv, op)
		}
	}
	return rv
}

type (
	InsertJobs             map[string]*JobInsertion
	InsertRuns             map[string]*JobRunDetails
	UpdateJobSetPriorities struct {
		jobSets   map[JobSetKey]int64
		Requestor string
	}
	MarkJobSetsCancelRequested struct {
		cancelUser   string
		cancelReason string
		jobSets      map[JobSetKey]*JobSetCancelAction
	}
	MarkJobsCancelRequested struct {
		cancelUser   string
		cancelReason string
		jobIds       map[JobSetKey][]string
	}
	// MarkJobsCancelled, MarkRunsSucceeded, and MarkRunsFailed keep the first end time of a run in a
	// merge, because the database keeps the first end time.
	MarkJobsCancelled              map[string]time.Time
	MarkJobsSucceeded              map[string]bool
	MarkJobsFailed                 map[string]bool
	UpdateJobSchedulingInfo        map[string]*JobSchedulingInfoUpdate
	UpdateJobQueuedState           map[string]*JobQueuedStateUpdate
	MarkRunsSucceeded              map[string]RunEnd
	MarkRunsFailed                 map[string]*JobRunFailed
	MarkRunsForJobPreemptRequested struct {
		preemptUser string
		jobSets     map[JobSetKey]map[string]string
	}
	MarkRunsRunning   map[string]time.Time
	MarkRunsPending   map[string]time.Time
	MarkRunsPreempted map[string]time.Time
	// MarkRunsStopRequested holds the marshalled JobRunStopRequested of each run. MarkRunsStopRequested
	// and MarkRunsStopped keep the first entry of a run. The first stop request decides how the job
	// ends, and the first stop time is the time that the pod stopped.
	MarkRunsStopRequested map[string][]byte
	MarkRunsStopped       map[string]RunEnd
	InsertJobRunErrors    map[string]*schedulerdb.JobRunError
	UpdateJobPriorities   struct {
		key       JobReprioritiseKey
		jobIds    []string
		Requestor string
	}
	MarkJobsValidated     map[string][]string
	InsertPartitionMarker struct {
		markers []*schedulerdb.Marker
	}

	UpsertExecutorSettings map[string]*ExecutorSettingsUpsert
	DeleteExecutorSettings map[string]*ExecutorSettingsDelete
	DeleteExecutor         map[string]*ExecutorDelete
	PreemptExecutor        map[string]*PreemptOnExecutor
	CancelExecutor         map[string]*CancelOnExecutor
	PreemptNode            map[NodeOnExecutor]*PreemptOnNode
	CancelNode             map[NodeOnExecutor]*CancelOnNode
	PreemptQueue           map[string]*PreemptOnQueue
	CancelQueue            map[string]*CancelOnQueue
)

type NodeOnExecutor struct {
	Node     string
	Executor string
}

type jobSetOperation interface {
	AffectsJobSet(queue string, jobSet string) bool
}

func (a UpdateJobSetPriorities) AffectsJobSet(queue string, jobSet string) bool {
	_, ok := a.jobSets[JobSetKey{queue: queue, jobSet: jobSet}]
	return ok
}

func (a MarkJobSetsCancelRequested) AffectsJobSet(queue string, jobSet string) bool {
	_, ok := a.jobSets[JobSetKey{queue: queue, jobSet: jobSet}]
	return ok
}

func (a InsertJobs) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a InsertRuns) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a UpdateJobSetPriorities) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case UpdateJobSetPriorities:
		if a.Requestor != op.Requestor {
			return false
		}
		maps.Copy(a.jobSets, op.jobSets)
		return true
	}
	return false
}

func (a MarkJobSetsCancelRequested) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case MarkJobSetsCancelRequested:
		if a.cancelUser != op.cancelUser || a.cancelReason != op.cancelReason {
			return false
		}
		maps.Copy(a.jobSets, op.jobSets)
		return true
	}
	return false
}

func (a MarkJobsCancelRequested) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case MarkJobsCancelRequested:
		if a.cancelUser != op.cancelUser || a.cancelReason != op.cancelReason {
			return false
		}
		for k, v := range op.jobIds {
			if _, present := a.jobIds[k]; present {
				a.jobIds[k] = append(a.jobIds[k], v...)
			} else {
				a.jobIds[k] = v
			}
		}
		return true
	}
	return false
}

func (a MarkRunsForJobPreemptRequested) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case MarkRunsForJobPreemptRequested:
		if a.preemptUser != op.preemptUser {
			return false
		}
		for k, v := range op.jobSets {
			if _, present := a.jobSets[k]; present {
				for jobId, reason := range v {
					a.jobSets[k][jobId] = reason
				}
			} else {
				a.jobSets[k] = v
			}
		}
		return true
	}
	return false
}

func (a UpdateJobSchedulingInfo) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case UpdateJobSchedulingInfo:
		for key, value := range op {
			aValue, present := a[key]
			if !present {
				a[key] = value
			} else {
				if value.JobSchedulingInfoVersion > aValue.JobSchedulingInfoVersion {
					a[key] = value
				}
			}
		}
		return true
	}
	return false
}

func (a UpdateJobQueuedState) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case UpdateJobQueuedState:
		for key, value := range op {
			currentValue, present := a[key]
			if !present {
				a[key] = value
			} else {
				if value.QueuedStateVersion > currentValue.QueuedStateVersion {
					a[key] = value
				}
			}
		}
		return true
	}
	return false
}

func (a MarkJobsCancelled) Merge(b DbOperation) bool {
	return mergeInMapKeepFirst(a, b)
}

func (a MarkJobsSucceeded) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a MarkJobsFailed) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a *UpdateJobPriorities) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case *UpdateJobPriorities:
		if a.key == op.key && a.Requestor == op.Requestor {
			a.jobIds = append(a.jobIds, op.jobIds...)
			return true
		}
	}
	return false
}

func (a MarkRunsSucceeded) Merge(b DbOperation) bool {
	return mergeInMapKeepFirst(a, b)
}

// Merge gives the result of two separate writes: the first failure time stays, and a run is
// returned or attempted when any report says so.
func (a MarkRunsFailed) Merge(b DbOperation) bool {
	op, ok := b.(MarkRunsFailed)
	if !ok {
		return false
	}
	for runId, later := range op {
		first, ok := a[runId]
		if !ok {
			a[runId] = later
			continue
		}
		a[runId] = &JobRunFailed{
			JobId:         first.JobId,
			LeaseReturned: first.LeaseReturned || later.LeaseReturned,
			RunAttempted:  first.RunAttempted || later.RunAttempted,
			FailureTime:   first.FailureTime,
		}
	}
	return true
}

func (a MarkRunsRunning) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a MarkRunsPending) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a MarkRunsPreempted) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a MarkRunsStopRequested) Merge(b DbOperation) bool {
	return mergeInMapKeepFirst(a, b)
}

func (a MarkRunsStopped) Merge(b DbOperation) bool {
	return mergeInMapKeepFirst(a, b)
}

func (a InsertJobRunErrors) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a MarkJobsValidated) Merge(b DbOperation) bool {
	return mergeInMap(a, b)
}

func (a *InsertPartitionMarker) Merge(b DbOperation) bool {
	switch op := b.(type) {
	case *InsertPartitionMarker:
		a.markers = append(a.markers, op.markers...)
		return true
	}
	return false
}

func (a UpsertExecutorSettings) Merge(_ DbOperation) bool {
	return false
}

func (a DeleteExecutorSettings) Merge(_ DbOperation) bool {
	return false
}

func (a DeleteExecutor) Merge(_ DbOperation) bool {
	return false
}

func (pe PreemptExecutor) Merge(_ DbOperation) bool {
	return false
}

func (pn PreemptNode) Merge(_ DbOperation) bool {
	return false
}

func (cn CancelNode) Merge(_ DbOperation) bool {
	return false
}

func (ce CancelExecutor) Merge(_ DbOperation) bool {
	return false
}

func (pq PreemptQueue) Merge(_ DbOperation) bool {
	return false
}

func (cq CancelQueue) Merge(_ DbOperation) bool {
	return false
}

// MergeInMap merges an op b into a, provided that b is of the same type as a.
// For example, if a is of type MarkJobSetsCancelRequested, b is only merged if also of type MarkJobSetsCancelRequested.
// Returns true if the ops were merged and false otherwise.
func mergeInMap[M ~map[K]V, K comparable, V any](a M, b DbOperation) bool {
	// Using a type switch here, since using a type assertion
	// (which should also work in theory) crashes the go1.19 compiler.
	switch op := b.(type) {
	case M:
		maps.Copy(a, op)
		return true
	}
	return false
}

// mergeInMapKeepFirst merges an op b into a, as mergeInMap does, but keeps the entry of a
// for a key that both ops hold.
func mergeInMapKeepFirst[M ~map[K]V, K comparable, V any](a M, b DbOperation) bool {
	switch op := b.(type) {
	case M:
		for k, v := range op {
			if _, ok := a[k]; !ok {
				a[k] = v
			}
		}
		return true
	}
	return false
}

func (a InsertJobs) CanBeAppliedBefore(b DbOperation) bool {
	// We don't check for job and run ops here,
	// since job and run ops can never appear before the corresponding InsertJobs.
	switch op := b.(type) {
	case jobSetOperation:
		for _, job := range a {
			if op.AffectsJobSet(job.Job.Queue, job.Job.JobSet) {
				return false
			}
		}
	}
	return true
}

func (a InsertRuns) CanBeAppliedBefore(b DbOperation) bool {
	// We don't check for run ops here,
	// since run ops can never appear before the corresponding InsertRuns.
	switch op := b.(type) {
	case jobSetOperation:
		for _, run := range a {
			if op.AffectsJobSet(run.Queue, run.DbRun.JobSet) {
				return false
			}
		}
	case InsertJobs:
		for _, run := range a {
			if _, ok := op[run.DbRun.JobID]; ok {
				return false
			}
		}
	}
	return true
}

func (a UpdateJobSetPriorities) CanBeAppliedBefore(b DbOperation) bool {
	_, isUpdateJobPriorities := b.(*UpdateJobPriorities)
	_, isUpdateJobSetPriorities := b.(UpdateJobSetPriorities)
	return !isUpdateJobPriorities && !isUpdateJobSetPriorities && !definesJobInSet(a.jobSets, b)
}

func (a MarkJobSetsCancelRequested) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJobInSet(a.jobSets, b) && !definesRunInSet(a.jobSets, b)
}

func (a MarkJobsCancelRequested) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJobInSet(a.jobIds, b) && !definesRunInSet(a.jobIds, b)
}

func (a MarkRunsForJobPreemptRequested) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJobInSet(a.jobSets, b) && !definesRunInSet(a.jobSets, b)
}

func (a MarkJobsSucceeded) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJob(a, b)
}

func (a MarkJobsFailed) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJob(a, b)
}

// CanBeAppliedBefore keeps a job cancellation after every write of an end time, because the
// cancellation writes the end time of every run of the job. A check of the jobs would scan every run
// of the older, merged operation for each cancellation. The run ends move before the cancellations of
// other jobs instead. A run end that waits behind the insert of its run splits the cancellations of
// the batch into two operations.
func (a MarkJobsCancelled) CanBeAppliedBefore(b DbOperation) bool {
	switch b.(type) {
	case MarkRunsStopped, MarkRunsSucceeded, MarkRunsFailed:
		return false
	}
	return !definesJob(a, b)
}

func (a UpdateJobSchedulingInfo) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJob(a, b)
}

func (a UpdateJobQueuedState) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJob(a, b)
}

func (a *UpdateJobPriorities) CanBeAppliedBefore(b DbOperation) bool {
	_, isUpdateJobSetPriorities := b.(UpdateJobSetPriorities)
	_, isUpdateJobPriorities := b.(*UpdateJobPriorities)
	return !isUpdateJobPriorities && !isUpdateJobSetPriorities &&
		!definesJobInSet(map[JobSetKey]bool{a.key.JobSetKey: true}, b) &&
		!definesRunInSet(map[JobSetKey]bool{a.key.JobSetKey: true}, b)
}

func (a MarkRunsSucceeded) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case MarkRunsStopped:
		return !sharesKey(a, op)
	case MarkRunsFailed:
		return !sharesKey(a, op)
	case MarkJobsCancelled:
		return !endsRunOfJob(a, func(e RunEnd) string { return e.JobId }, op)
	}
	return !definesRun(a, b)
}

func (a MarkRunsFailed) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case MarkRunsStopped:
		return !sharesKey(a, op)
	case MarkRunsSucceeded:
		return !sharesKey(a, op)
	case MarkJobsCancelled:
		return !endsRunOfJob(a, func(f *JobRunFailed) string { return f.JobId }, op)
	}
	return !definesRun(a, b)
}

func (a MarkRunsRunning) CanBeAppliedBefore(b DbOperation) bool {
	return !definesRun(a, b)
}

func (a MarkRunsPending) CanBeAppliedBefore(b DbOperation) bool {
	return !definesRun(a, b)
}

func (a MarkRunsPreempted) CanBeAppliedBefore(b DbOperation) bool {
	return !definesRun(a, b)
}

func (a MarkRunsStopRequested) CanBeAppliedBefore(b DbOperation) bool {
	return !definesRun(a, b)
}

// CanBeAppliedBefore keeps the order of the writes of the end time of a run. Each write keeps an
// existing value, so the first write in the stream decides the stored time. Each check loops over
// the runs of the new operation, which come from one event, and not over the older, merged operation.
func (a MarkRunsStopped) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case MarkRunsSucceeded:
		return !sharesKey(a, op)
	case MarkRunsFailed:
		return !sharesKey(a, op)
	case MarkJobsCancelled:
		return !endsRunOfJob(a, func(e RunEnd) string { return e.JobId }, op)
	}
	return !definesRun(a, b)
}

func (a *InsertPartitionMarker) CanBeAppliedBefore(b DbOperation) bool {
	// Partition markers can never be brought forward
	return false
}

func (a InsertJobRunErrors) CanBeAppliedBefore(_ DbOperation) bool {
	// Inserting errors before a run has been marked as failed is ok.
	// We only require that errors are written to the schedulerdb before the run is marked as failed.
	return true
}

func (a MarkJobsValidated) CanBeAppliedBefore(b DbOperation) bool {
	return !definesJob(a, b)
}

// Can be applied before another operation only if it relates to a different executor
func (a UpsertExecutorSettings) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case executorOperation:
		for executor := range a {
			if affectsExecutor := op.affectsExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

// Can be applied before another operation only if it relates to a different executor
func (a DeleteExecutorSettings) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case executorOperation:
		for executor := range a {
			if affectsExecutor := op.affectsExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (a DeleteExecutor) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case executorOperation:
		for executor := range a {
			if affectsExecutor := op.affectsExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (pe PreemptExecutor) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case executorOperation:
		for executor := range pe {
			if affectsExecutor := op.affectsExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (ce CancelExecutor) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case executorOperation:
		for executor := range ce {
			if affectsExecutor := op.affectsExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (pe PreemptNode) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case nodeOperation:
		for executor := range pe {
			if affectsExecutor := op.affectsNodeOnExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (cn CancelNode) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case nodeOperation:
		for executor := range cn {
			if affectsExecutor := op.affectsNodeOnExecutor(executor); affectsExecutor {
				return false
			}
		}
	}
	return true
}

func (pq PreemptQueue) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case queueOperation:
		for queue := range pq {
			if affectsQueue := op.affectsQueue(queue); affectsQueue {
				return false
			}
		}
	}
	return true
}

func (cq CancelQueue) CanBeAppliedBefore(b DbOperation) bool {
	switch op := b.(type) {
	case queueOperation:
		for queue := range cq {
			if affectsQueue := op.affectsQueue(queue); affectsQueue {
				return false
			}
		}
	}
	return true
}

// definesJobInSet returns true if b is an InsertJobs operation
// that inserts at least one job in any of the job sets that make
// up the keys of a.
func definesJobInSet[M ~map[JobSetKey]V, V any](a M, b DbOperation) bool {
	if op, ok := b.(InsertJobs); ok {
		for _, job := range op {
			if _, ok := a[JobSetKey{queue: job.Job.Queue, jobSet: job.Job.JobSet}]; ok {
				return true
			}
		}
	}
	return false
}

// Like definesJobInSet, but checks if b defines a run.
func definesRunInSet[M ~map[JobSetKey]V, V any](a M, b DbOperation) bool {
	if op, ok := b.(InsertRuns); ok {
		for _, run := range op {
			if _, ok := a[JobSetKey{queue: run.Queue, jobSet: run.DbRun.JobSet}]; ok {
				return true
			}
		}
	}
	return false
}

// definesJob returns true if b is an InsertJobs operation
// that inserts at least one job with id equal to any of the keys of a.
func definesJob[M ~map[string]V, V any](a M, b DbOperation) bool {
	if op, ok := b.(InsertJobs); ok {
		for _, job := range op {
			if _, ok := a[job.Job.JobID]; ok {
				return true
			}
		}
	}
	return false
}

// endsRunOfJob reports whether one of the runs in runs belongs to a job in cancelled.
func endsRunOfJob[M ~map[string]V, V any](runs M, jobOf func(V) string, cancelled MarkJobsCancelled) bool {
	for _, run := range runs {
		if _, ok := cancelled[jobOf(run)]; ok {
			return true
		}
	}
	return false
}

// sharesKey reports whether the two maps have a key in common.
func sharesKey[M ~map[string]V, N ~map[string]W, V, W any](a M, b N) bool {
	for key := range a {
		if _, ok := b[key]; ok {
			return true
		}
	}
	return false
}

// definesRun returns true if b is an InsertRuns operation
// that inserts at least one run with id equal to any of the keys of a.
func definesRun[M ~map[string]V, V any](a M, b DbOperation) bool {
	if op, ok := b.(InsertRuns); ok {
		for _, run := range op {
			if _, ok := a[run.DbRun.RunID]; ok {
				return true
			}
		}
	}
	return false
}

func (a InsertJobs) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a InsertRuns) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a UpdateJobSetPriorities) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobSetsCancelRequested) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobsCancelRequested) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsForJobPreemptRequested) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a UpdateJobSchedulingInfo) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a UpdateJobQueuedState) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobsCancelled) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobsSucceeded) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobsFailed) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a *UpdateJobPriorities) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsSucceeded) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsFailed) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsRunning) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsPending) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsPreempted) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsStopRequested) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkRunsStopped) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a InsertJobRunErrors) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a MarkJobsValidated) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a *InsertPartitionMarker) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (a UpsertExecutorSettings) GetOperation() Operation {
	return ExecutorDataImpactingOperation
}

func (a DeleteExecutorSettings) GetOperation() Operation {
	return ExecutorDataImpactingOperation
}

func (a DeleteExecutor) GetOperation() Operation {
	return ExecutorDataImpactingOperation
}

func (pe PreemptExecutor) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (ce CancelExecutor) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (ne PreemptNode) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (cn CancelNode) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (pq PreemptQueue) GetOperation() Operation {
	return JobDataImpactingOperation
}

func (cq CancelQueue) GetOperation() Operation {
	return JobDataImpactingOperation
}

type executorOperation interface {
	affectsExecutor(string) bool
}

func (a UpsertExecutorSettings) affectsExecutor(executor string) bool {
	_, ok := a[executor]
	return ok
}

func (a DeleteExecutorSettings) affectsExecutor(executor string) bool {
	_, ok := a[executor]
	return ok
}

func (a DeleteExecutor) affectsExecutor(executor string) bool {
	_, ok := a[executor]
	return ok
}

func (pe PreemptExecutor) affectsExecutor(executor string) bool {
	_, ok := pe[executor]
	return ok
}

func (ce CancelExecutor) affectsExecutor(executor string) bool {
	_, ok := ce[executor]
	return ok
}

type nodeOperation interface {
	affectsNodeOnExecutor(NodeOnExecutor) bool
}

func (ne PreemptNode) affectsNodeOnExecutor(nodeOnExecutor NodeOnExecutor) bool {
	_, ok := ne[nodeOnExecutor]
	return ok
}

func (cn CancelNode) affectsNodeOnExecutor(nodeOnExecutor NodeOnExecutor) bool {
	_, ok := cn[nodeOnExecutor]
	return ok
}

type queueOperation interface {
	affectsQueue(string) bool
}

func (pq PreemptQueue) affectsQueue(queue string) bool {
	_, ok := pq[queue]
	return ok
}

func (cq CancelQueue) affectsQueue(queue string) bool {
	_, ok := cq[queue]
	return ok
}
