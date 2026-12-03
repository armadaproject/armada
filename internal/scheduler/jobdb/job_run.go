package jobdb

import (
	"fmt"
	"time"

	"github.com/hashicorp/go-multierror"
	"github.com/pkg/errors"
	"k8s.io/utils/ptr"

	"github.com/armadaproject/armada/pkg/armadaevents"
)

// JobRun is the scheduler-internal representation of a job run.
//
// There are columns in the `runs` table that are not needed in the scheduler,
// such as `pod_requirements_overlay`; these are not represented here.
type JobRun struct {
	// Unique identifier for the run.
	id string
	// Id of the job this run is associated with.
	jobId string
	// Time at which the run was created.
	created int64
	// The name of the executor this run has been leased to.
	executor string
	// The id of the node this run has been leased to.
	// Identifies the node within the Armada scheduler.
	nodeId string
	// The name of the node this run has been leased to.
	// Identifies the node within the target executor cluster.
	nodeName string
	// The pool this run was scheduled to
	// This will be retrieved from the node at the time of scheduling
	pool string
	// Priority class priority that this job was scheduled at.
	scheduledAtPriority *int32
	// True if the run has been reported as pending by the executor.
	pending bool
	// The time at which the run was reported as pending by the executor.
	pendingTime *time.Time
	// True if the run has been leased to an executor.
	leased bool
	// The time at which the run was leased to it's current executor.
	leaseTime *time.Time
	// True if the run has been reported as running by the executor.
	running bool
	// The time at which the run was reported as running by the executor.
	runningTime *time.Time
	// True if a user has requested this run be preempted.
	preemptRequested bool
	// The user who requested this run be preempted.
	preemptUser *string
	// The reason provided when preemption was requested.
	preemptReason *string
	// True if the run has been reported as preempted by the executor.
	preempted bool
	// True if the run was ever preempted, even after another terminal state
	// takes precedence over preempted during reconciliation. Job.FailureCount
	// reads this to exclude a run that is both failed and preempted (the
	// API-preemption path marks preempted runs failed to terminate them on the
	// executor) from the job's genuine-failure count.
	everPreempted bool
	// The time at which the run was reported as preempted by the executor.
	preemptedTime *time.Time
	// True if the job has been reported as succeeded by the executor.
	succeeded bool
	// True if the job has been reported as failed by the executor.
	failed bool
	// True if the job has been reported as cancelled by the executor.
	cancelled bool
	// The time at which the job was reported as cancelled, failed or succeeded by the executor.
	terminatedTime *time.Time
	// True if the job has been returned by the executor.
	returned bool
	// True if the job has been returned and the job was given a chance to run.
	runAttempted bool
	// The first request to stop this run, or nil. The run and the job end after the pod stops.
	stopRequest *StopRequest
}

// StopCause is the cause of a stop request.
type StopCause string

const (
	StopCausePreemption   StopCause = "preemption"
	StopCauseCancellation StopCause = "cancellation"
)

// StopRequest is the request of the scheduler to stop a run of a job that it preempts or cancels.
// It holds all the data that ends the job after the pod of the run stops.
type StopRequest struct {
	Cause           StopCause
	Reason          string
	Requestor       string
	PreemptionType  string
	PreemptingJobId string
}

// stopRequestFromProto converts a stored stop request.
func stopRequestFromProto(stopRequest *armadaevents.JobRunStopRequested) *StopRequest {
	var cause StopCause
	switch stopRequest.Cause {
	case armadaevents.StopCause_STOP_CAUSE_PREEMPTION:
		cause = StopCausePreemption
	case armadaevents.StopCause_STOP_CAUSE_CANCELLATION:
		cause = StopCauseCancellation
	default:
		// The sync runs in every cycle, so an error here would stop all scheduling. A cause that this
		// scheduler does not know keeps the job stopping, not for a preemption, so the job keeps its
		// resources and no decision changes it.
		cause = StopCause(stopRequest.Cause.String())
	}
	return &StopRequest{
		Cause:           cause,
		Reason:          stopRequest.Reason,
		Requestor:       stopRequest.Requestor,
		PreemptionType:  stopRequest.PreemptionType,
		PreemptingJobId: stopRequest.PreemptingJobId,
	}
}

func (r *StopRequest) equal(other *StopRequest) bool {
	if r == nil || other == nil {
		return r == other
	}
	return *r == *other
}

func (run *JobRun) String() string {
	// Include field names in string representation by default.
	return fmt.Sprintf("%#v", run)
}

// Assert makes the assertions outlined below and returns
// - nil if the run is valid and
// - an error explaining why not otherwise.
//
// Assertions:
// Required fields must be set.
//
// The states {Running, Cancelled, Failed, Succeeded, Returned} are mutually exclusive.
func (run *JobRun) Assert() error {
	if run == nil {
		return errors.Errorf("run is nil")
	}
	var result *multierror.Error

	// Assert that required fields are set.
	if run.String() == "" {
		result = multierror.Append(result, errors.New("run has an empty id"))
	}
	if run.JobId() == "" {
		result = multierror.Append(result, errors.New("run has an empty jobId"))
	}
	if run.Executor() == "" {
		result = multierror.Append(result, errors.New("run has an empty executor"))
	}
	if run.NodeId() == "" {
		result = multierror.Append(result, errors.New("run has an empty nodeId"))
	}
	if run.NodeName() == "" {
		result = multierror.Append(result, errors.New("run has an empty nodeName"))
	}

	// Assertions specific to the state of the run.
	if run.Running() {
		if run.Succeeded() {
			result = multierror.Append(result, errors.New("run is marked as both running and succeeded"))
		}
		if run.Failed() {
			result = multierror.Append(result, errors.New("run is marked as both running and failed"))
		}
		if run.Cancelled() {
			result = multierror.Append(result, errors.New("run is marked as both running and cancelled"))
		}
		if run.Returned() {
			result = multierror.Append(result, errors.New("run is marked as both running and returned"))
		}
	} else if run.Succeeded() {
		if run.Failed() {
			result = multierror.Append(result, errors.New("run is marked as both succeeded and failed"))
		}
		if run.Cancelled() {
			result = multierror.Append(result, errors.New("run is marked as both succeeded and cancelled"))
		}
		if run.Returned() {
			result = multierror.Append(result, errors.New("run is marked as both succeeded and returned"))
		}
	} else if run.Failed() {
		if run.Cancelled() {
			result = multierror.Append(result, errors.New("run is marked as both failed and cancelled"))
		}
	} else if run.Cancelled() {
		if run.Returned() {
			result = multierror.Append(result, errors.New("run is marked as both cancelled and returned"))
		}
	} else if run.Returned() {
		// Nothing to do.
	} else {
		// Run is leased or pending; nothing to do.
	}
	if err := result.ErrorOrNil(); err != nil {
		// Avoid allocating the message "... invalid state" string if there were no errors.
		return errors.WithMessagef(err, "invalid run: %s", run)
	}
	return nil
}

func (run *JobRun) Equal(other *JobRun) bool {
	if run == other {
		return true
	}
	if run == nil && other != nil {
		return false
	}
	if run != nil && other == nil {
		return false
	}
	if run.id != other.id {
		return false
	}
	if run.everPreempted != other.everPreempted {
		return false
	}
	if run.jobId != other.jobId {
		return false
	}
	if run.created != other.created {
		return false
	}
	if run.executor != other.executor {
		return false
	}
	if run.nodeId != other.nodeId {
		return false
	}
	if run.nodeName != other.nodeName {
		return false
	}
	if run.scheduledAtPriority != other.scheduledAtPriority {
		if run.scheduledAtPriority != nil && other.scheduledAtPriority != nil {
			if *run.scheduledAtPriority != *other.scheduledAtPriority {
				return false
			}
		} else {
			return false
		}
	}
	if run.running != other.running {
		return false
	}
	if run.succeeded != other.succeeded {
		return false
	}
	if run.failed != other.failed {
		return false
	}
	if run.cancelled != other.cancelled {
		return false
	}
	if run.returned != other.returned {
		return false
	}
	if run.runAttempted != other.runAttempted {
		return false
	}
	if !ptr.Equal(run.preemptUser, other.preemptUser) {
		return false
	}
	// A decision that only adds a stop request must count as a change, so that the
	// scheduler stores the job.
	if !run.stopRequest.equal(other.stopRequest) {
		return false
	}
	return true
}

func MinimalRun(id string, creationTime int64) *JobRun {
	return &JobRun{
		id:                  id,
		created:             creationTime,
		scheduledAtPriority: nil,
	}
}

// CreateRun creates a new scheduler job run from a database job run
func (jobDb *JobDb) CreateRun(
	id string,
	jobId string,
	creationTime int64,
	executor string,
	nodeId string,
	nodeName string,
	pool string,
	scheduledAtPriority *int32,
	leased bool,
	pending bool,
	running bool,
	preemptRequested bool,
	preemptReason *string,
	preempted bool,
	succeeded bool,
	failed bool,
	cancelled bool,
	leaseTime *time.Time,
	pendingTime *time.Time,
	runningTime *time.Time,
	preemptedTime *time.Time,
	terminatedTime *time.Time,
	returned bool,
	runAttempted bool,
) *JobRun {
	return &JobRun{
		id:                  id,
		jobId:               jobId,
		created:             creationTime,
		executor:            jobDb.stringInterner.Intern(executor),
		nodeId:              jobDb.stringInterner.Intern(nodeId),
		nodeName:            jobDb.stringInterner.Intern(nodeName),
		pool:                jobDb.stringInterner.Intern(pool),
		scheduledAtPriority: scheduledAtPriority,
		leased:              leased,
		pending:             pending,
		running:             running,
		preemptRequested:    preemptRequested,
		preemptReason:       preemptReason,
		preempted:           preempted,
		everPreempted:       preempted,
		succeeded:           succeeded,
		failed:              failed,
		cancelled:           cancelled,
		leaseTime:           leaseTime,
		pendingTime:         pendingTime,
		runningTime:         runningTime,
		preemptedTime:       preemptedTime,
		terminatedTime:      terminatedTime,
		returned:            returned,
		runAttempted:        runAttempted,
	}
}

// Id returns the id of the JobRun.
func (run *JobRun) Id() string {
	return run.id
}

// JobId returns the id of the job this run is associated with.
func (run *JobRun) JobId() string {
	return run.jobId
}

// Executor returns the executor to which the JobRun is assigned.
func (run *JobRun) Executor() string {
	return run.executor
}

// WithExecutor returns a copy of the job run with the executor updated.
func (run *JobRun) WithExecutor(executor string) *JobRun {
	run = run.DeepCopy()
	run.executor = executor
	return run
}

// NodeId returns the id of the node to which the JobRun is assigned.
func (run *JobRun) NodeId() string {
	return run.nodeId
}

// Pool returns the pool this JobRun was scheduled on.
func (run *JobRun) Pool() string {
	return run.pool
}

// WithPool returns a copy of the job run with the pool updated
func (run *JobRun) WithPool(pool string) *JobRun {
	run = run.DeepCopy()
	run.pool = pool
	return run
}

// NodeName returns the name of the node to which the JobRun is assigned.
func (run *JobRun) NodeName() string {
	return run.nodeName
}

// WithNodeName returns a copy of the job run with the node name updated.
func (run *JobRun) WithNodeName(nodeName string) *JobRun {
	run = run.DeepCopy()
	run.nodeName = nodeName
	return run
}

func (run *JobRun) ScheduledAtPriority() *int32 {
	return run.scheduledAtPriority
}

// Succeeded Returns true if the executor has reported the job run as successful
func (run *JobRun) Succeeded() bool {
	return run.succeeded
}

// WithSucceeded returns a copy of the job run with the succeeded status updated.
func (run *JobRun) WithSucceeded(succeeded bool) *JobRun {
	run = run.DeepCopy()
	run.succeeded = succeeded
	return run
}

// Failed Returns true if the executor has reported the job run as failed
func (run *JobRun) Failed() bool {
	return run.failed
}

// WithFailed returns a copy of the job run with the failed status updated.
func (run *JobRun) WithFailed(failed bool) *JobRun {
	run = run.DeepCopy()
	run.failed = failed
	return run
}

// Cancelled Returns true if the user has cancelled the job run
func (run *JobRun) Cancelled() bool {
	return run.cancelled
}

// WithCancelled returns a copy of the job run with the cancelled status updated.
func (run *JobRun) WithCancelled(cancelled bool) *JobRun {
	run = run.DeepCopy()
	run.cancelled = cancelled
	return run
}

func (run *JobRun) WithTerminatedTime(terminatedTime *time.Time) *JobRun {
	run = run.DeepCopy()
	run.terminatedTime = terminatedTime
	return run
}

func (run *JobRun) Pending() bool {
	return run.pending
}

func (run *JobRun) WithPending(pending bool) *JobRun {
	run = run.DeepCopy()
	run.pending = pending
	return run
}

func (run *JobRun) PendingTime() *time.Time {
	return run.pendingTime
}

func (run *JobRun) WithPendingTime(pendingTime *time.Time) *JobRun {
	run = run.DeepCopy()
	run.pendingTime = pendingTime
	return run
}

func (run *JobRun) Leased() bool {
	return run.leased
}

func (run *JobRun) LeaseTime() *time.Time {
	return run.leaseTime
}

func (run *JobRun) WithLeased(leased bool) *JobRun {
	run = run.DeepCopy()
	run.leased = leased
	return run
}

func (run *JobRun) WithLeasedTime(leaseTime *time.Time) *JobRun {
	run = run.DeepCopy()
	run.leaseTime = leaseTime
	return run
}

// Running Returns true if the executor has reported the job run as running
func (run *JobRun) Running() bool {
	return run.running
}

func (run *JobRun) RunningTime() *time.Time {
	return run.runningTime
}

// WithRunning returns a copy of the job run with the running status updated.
func (run *JobRun) WithRunning(running bool) *JobRun {
	run = run.DeepCopy()
	run.running = running
	return run
}

func (run *JobRun) WithRunningTime(runningTime *time.Time) *JobRun {
	run = run.DeepCopy()
	run.runningTime = runningTime
	return run
}

// PreemptRequested Returns true if there has been a request this run is preempted
func (run *JobRun) PreemptRequested() bool {
	return run.preemptRequested
}

// WithPreemptRequested returns a copy of the job run with the preemptRequested status updated.
func (run *JobRun) WithPreemptRequested(preemptRequested bool) *JobRun {
	run = run.DeepCopy()
	run.preemptRequested = preemptRequested
	return run
}

// StopRequest returns the first request to stop this run, or nil.
func (run *JobRun) StopRequest() *StopRequest {
	return run.stopRequest
}

// WithStopRequest returns a copy of the job run with the stop request updated.
func (run *JobRun) WithStopRequest(stopRequest *StopRequest) *JobRun {
	run = run.DeepCopy()
	run.stopRequest = stopRequest
	return run
}

// PreemptUser returns the user who requested this run be preempted, or nil if no user was provided.
func (run *JobRun) PreemptUser() *string {
	return run.preemptUser
}

// WithPreemptUser returns a copy of the job run with the preemptUser updated.
func (run *JobRun) WithPreemptUser(preemptUser *string) *JobRun {
	run = run.DeepCopy()
	run.preemptUser = preemptUser
	return run
}

// PreemptReason returns the reason provided when preemption was requested, or nil if no reason was provided.
func (run *JobRun) PreemptReason() *string {
	return run.preemptReason
}

// WithPreemptReason returns a copy of the job run with the preemptReason updated.
func (run *JobRun) WithPreemptReason(preemptReason *string) *JobRun {
	run = run.DeepCopy()
	run.preemptReason = preemptReason
	return run
}

// Preempted Returns true if the executor has reported the job run as preempted
func (run *JobRun) Preempted() bool {
	return run.preempted
}

func (run *JobRun) PreemptedTime() *time.Time {
	return run.preemptedTime
}

// WithPreempted returns a copy of the job run with the preempted status updated.
func (run *JobRun) WithPreempted(preempted bool) *JobRun {
	run = run.DeepCopy()
	run.preempted = preempted
	if preempted {
		run.everPreempted = true
	}
	return run
}

// EverPreempted returns true if the run was preempted at any point, even when
// a later terminal state (typically failed) replaced preempted as the run's
// single terminal state. Unlike Preempted, this survives WithoutTerminal.
func (run *JobRun) EverPreempted() bool {
	return run.everPreempted
}

func (run *JobRun) WithPreemptedTime(preemptedTime *time.Time) *JobRun {
	run = run.DeepCopy()
	run.preemptedTime = preemptedTime
	return run
}

// Returned Returns true if the executor has returned the job run.
func (run *JobRun) Returned() bool {
	return run.returned
}

func (run *JobRun) WithReturned(returned bool) *JobRun {
	run = run.DeepCopy()
	run.returned = returned
	return run
}

func (run *JobRun) TerminatedTime() *time.Time {
	return run.terminatedTime
}

// RunAttempted Returns true if the executor has attempted to run the job.
func (run *JobRun) RunAttempted() bool {
	return run.runAttempted
}

// WithAttempted returns a copy of the job run with the runAttempted status updated.
func (run *JobRun) WithAttempted(attempted bool) *JobRun {
	run = run.DeepCopy()
	run.runAttempted = attempted
	return run
}

// Created Returns the creation time of the job run
func (run *JobRun) Created() int64 {
	return run.created
}

// WithoutTerminal returns a copy of the job run with the terminal states set to false to prevent conflicts.
// terminal states are {succeeded, failed, cancelled, preempted}.
func (run *JobRun) WithoutTerminal() *JobRun {
	run = run.DeepCopy()
	run.succeeded = false
	run.failed = false
	run.cancelled = false
	run.preempted = false
	return run
}

// InTerminalState returns true if the JobRun is in a terminal state
func (run *JobRun) InTerminalState() bool {
	return run.succeeded || run.failed || run.cancelled || run.returned
}

func (run *JobRun) DeepCopy() *JobRun {
	v := *run
	return &v
}
