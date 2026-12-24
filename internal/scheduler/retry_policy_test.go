package scheduler

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"k8s.io/utils/ptr"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	clock "k8s.io/utils/clock/testing"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/errormatch"
	"github.com/armadaproject/armada/internal/common/pointer"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/leaderelection"
	schedulerconfig "github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/pricing"
	"github.com/armadaproject/armada/internal/scheduler/retry"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/runner"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

// fakePolicyCache backs the retry-policy lookup with a fixed in-memory map.
// Tests use this to drive the engine's failure-handling path without going
// through the gRPC cache implementation.
type fakePolicyCache map[string]*retry.Policy

func (c fakePolicyCache) Get(name string) (*retry.Policy, bool) {
	if p, ok := c[name]; ok {
		return p, true
	}
	return nil, false
}

// makeRetryTestScheduler builds a Scheduler wired with the bare minimum
// dependencies needed to exercise the failure path through
// generateUpdateMessagesFromJob. The legacy maxAttemptedRuns and the queue
// cache are still needed even with the feature flag off, so we set them.
func makeRetryTestScheduler(t *testing.T, ffEnabled bool, policyCache retry.PolicyCache) *Scheduler {
	// GlobalMaxRetries 0 is the kill switch, so default to a cap high enough
	// that per-policy limits are the only gate in most tests.
	return makeRetryTestSchedulerWithGlobalMax(t, ffEnabled, policyCache, 10)
}

// makeRetryTestSchedulerWithGlobalMax is the same as makeRetryTestScheduler
// but lets the caller set the global retry cap, used to pin the contract
// that the cap counts failed runs only.
func makeRetryTestSchedulerWithGlobalMax(t *testing.T, ffEnabled bool, policyCache retry.PolicyCache, globalMaxRetries uint) *Scheduler {
	t.Helper()
	jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)

	queueCache := &testQueueCache{queues: []*api.Queue{
		{Name: "testQueue", RetryPolicies: []string{"test-policy"}},
	}}

	sched, err := NewScheduler(
		jobDb,
		&testJobRepository{},
		&testExecutorRepository{},
		runner.NewSyncSchedulingRunner(&testSchedulingAlgo{}),
		leaderelection.NewStandaloneLeaderController(),
		newTestPublisher(),
		&testSubmitChecker{checkSuccess: true},
		&testGangValidator{validateSuccess: true},
		1*time.Second,
		5*time.Second,
		1*time.Hour,
		nil,
		maxNumberOfAttempts,
		nodeIdLabel,
		schedulerMetrics,
		pricing.NoopBidPriceProvider{},
		[]string{},
		queueCache,
		schedulerconfig.RetryPolicyConfig{Enabled: ffEnabled, GlobalMaxRetries: globalMaxRetries},
		policyCache,
		false,
	)
	require.NoError(t, err)
	sched.clock = clock.NewFakeClock(time.Now())
	return sched
}

// mkPolicy converts an api.RetryPolicy named "test-policy" into the engine
// Policy the fakePolicyCache serves, failing the test on a conversion error.
func mkPolicy(t *testing.T, limit uint32, defaultAction api.RetryAction, rules ...*api.RetryRule) *retry.Policy {
	t.Helper()
	policy, err := retry.ConvertPolicy(&api.RetryPolicy{
		Name:          "test-policy",
		RetryLimit:    limit,
		DefaultAction: defaultAction,
		Rules:         rules,
	})
	require.NoError(t, err)
	return policy
}

// jobRunOpts describes the run history to stamp onto a retry-test job: zero or
// more preempted runs, zero or more failed runs, and an optional active
// leased/running run added last so it becomes the job's LatestRun.
type jobRunOpts struct {
	schedulingInfo   *schedulerobjects.JobSchedulingInfo
	leased           bool
	running          bool
	preemptRequested bool
	failedRuns       int
	preemptedRuns    int
	returned         bool
	runAttempted     bool
}

// makeRetryJob builds a job whose run history matches opts, centralizing the
// error-prone 24-positional-arg CreateRun call the retry tests share.
func makeRetryJob(t *testing.T, sched *Scheduler, opts jobRunOpts) *jobdb.Job {
	t.Helper()
	jobId := util.NewULID()
	job := testfixtures.NewJob(
		jobId, "testJobset", "testQueue", uint32(10),
		toInternalSchedulingInfo(opts.schedulingInfo),
		false, 1, false, false, false, 1, true,
	)
	terminalRun := func(preempted, failed bool) *jobdb.JobRun {
		return sched.jobDb.CreateRun(
			uuid.NewString(), jobId, 1, "testExecutor", "testNodeId", "testNode", "testPool", nil,
			false, false, false, false, nil,
			preempted, false, failed, false,
			nil, nil, nil, nil, nil,
			opts.returned, opts.runAttempted,
		)
	}
	for i := 0; i < opts.preemptedRuns; i++ {
		job = job.WithUpdatedRun(terminalRun(true, false))
	}
	for i := 0; i < opts.failedRuns; i++ {
		job = job.WithUpdatedRun(terminalRun(false, true))
	}
	if opts.running {
		run := sched.jobDb.CreateRun(
			uuid.NewString(), jobId, 1, "testExecutor", "testNodeId", "testNode", "testPool", nil,
			opts.leased, false, true, opts.preemptRequested, nil,
			false, false, false, false,
			nil, nil, nil, nil, nil,
			opts.returned, opts.runAttempted,
		)
		job = job.WithUpdatedRun(run)
	}
	return job
}

// runFailurePath drives generateUpdateMessagesFromJob for a single job through
// the standard {"testQueue":"test-policy"} mapping and returns the emitted
// events plus the open write txn (the caller must defer txn.Abort()).
func runFailurePath(t *testing.T, sched *Scheduler, job *jobdb.Job, runErr *armadaevents.Error) (*armadaevents.EventSequence, *jobdb.Txn) {
	t.Helper()
	txn := sched.jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*jobdb.Job{job}))
	jobErrors := map[string]*armadaevents.Error{job.LatestRun().Id(): runErr}
	queueRetryPolicies := map[string]string{"testQueue": "test-policy"}
	events, err := sched.generateUpdateMessagesFromJob(armadacontext.Background(), job, jobErrors, queueRetryPolicies, txn)
	require.NoError(t, err)
	require.NotNil(t, events)
	return events, txn
}

// runLeaseExpiryPath drives expireJobsIfNecessary for a single job whose
// executor stopped heartbeating well past the 1h executorTimeout, and returns
// the emitted event sequences plus the open write txn (the caller must defer
// txn.Abort()).
func runLeaseExpiryPath(t *testing.T, sched *Scheduler, job *jobdb.Job) ([]*armadaevents.EventSequence, *jobdb.Txn) {
	t.Helper()
	sched.executorRepository = &testExecutorRepository{
		updateTimes: map[string]time.Time{"testExecutor": sched.clock.Now().Add(-2 * time.Hour)},
	}
	txn := sched.jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*jobdb.Job{job}))
	eventSequences, err := sched.expireJobsIfNecessary(armadacontext.Background(), txn)
	require.NoError(t, err)
	return eventSequences, txn
}

// makeFailedJobForRetry builds a job with one failed run, ready for the
// failure-handling code path to evaluate.
func makeFailedJobForRetry(t *testing.T, sched *Scheduler) *jobdb.Job {
	t.Helper()
	return makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, failedRuns: 1})
}

func containerErrorWithExitCode(code int32) *armadaevents.Error {
	return &armadaevents.Error{
		Reason: &armadaevents.Error_PodError{
			PodError: &armadaevents.PodError{
				ContainerErrors: []*armadaevents.ContainerError{
					{
						ExitCode: code,
						Message:  "exit",
					},
				},
				KubernetesReason: armadaevents.KubernetesReason_AppError,
			},
		},
	}
}

// categorizedError returns a container run error tagged with the given failure
// category, so tests can drive the category-only retry engine.
func categorizedError(category string) *armadaevents.Error {
	err := containerErrorWithExitCode(42)
	err.FailureCategory = category
	return err
}

func TestRetryPolicy_FFOn_DefaultPolicyNameFallback(t *testing.T) {
	policy, err := retry.ConvertPolicy(&api.RetryPolicy{
		Name:          "default-policy",
		RetryLimit:    3,
		DefaultAction: api.RetryAction_RETRY_ACTION_RETRY,
	})
	require.NoError(t, err)

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"default-policy": policy})
	sched.retryPolicyConfig.DefaultPolicyName = "default-policy"

	job := makeFailedJobForRetry(t, sched)

	// An empty queue map means the queue has no attached policy, so resolution
	// must fall back to the default.
	result, policyName, decided := sched.evaluateRetryPolicy(
		armadacontext.Background(), job, categorizedError("app-error"), map[string]string{})
	assert.True(t, decided, "default policy must produce a decision for an unattached queue")
	assert.Equal(t, "default-policy", policyName, "the decision must be attributed to the default policy")
	assert.True(t, result.ShouldRetry, "default policy's Retry default action must apply")
}

func TestRetryPolicy_FFOn_UnattachedQueueWithoutDefaultIsUndecided(t *testing.T) {
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{})
	job := makeFailedJobForRetry(t, sched)

	// No attached queue policy and no configured default means the name resolves
	// to empty, so the engine must leave the decision to the legacy path.
	_, _, decided := sched.evaluateRetryPolicy(
		armadacontext.Background(), job, categorizedError("app-error"), map[string]string{})
	assert.False(t, decided, "an unattached queue with no default policy must not be decided by the engine")
}

func TestRetryPolicy_FFOn_NilRunErrorIsUndecided(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeFailedJobForRetry(t, sched)

	// A nil runError is the ingester-race branch: the engine has nothing to match
	// on and must defer rather than fabricate a retry from a resolvable policy.
	_, _, decided := sched.evaluateRetryPolicy(
		armadacontext.Background(), job, nil, map[string]string{"testQueue": "test-policy"})
	assert.False(t, decided, "a nil runError must leave the decision to the legacy path even with a resolvable policy")
}

func TestRetryPolicy_FFOn_LeaseReturnDefersToLegacy(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeFailedJobForRetry(t, sched)

	leaseReturned := &armadaevents.Error{
		Reason: &armadaevents.Error_PodLeaseReturned{
			PodLeaseReturned: &armadaevents.PodLeaseReturned{Message: "node drained"},
		},
	}
	result, _, decided := sched.evaluateRetryPolicy(
		armadacontext.Background(), job, leaseReturned, map[string]string{"testQueue": "test-policy"})
	assert.False(t, decided, "lease returns must not be decided by the engine, even under a Fail-default policy")
	assert.False(t, result.ShouldRetry, "undecided verdict must not signal retry")
	assert.Empty(t, result.Reason, "undecided verdict must not carry a reason")
}

func TestRetryPolicy_FFOn_RetryDecision(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.True(t, hasRequeued(events.Events), "FF on with matching retry rule must emit JobRequeued")
	assert.True(t, hasJobErrors(events.Events), "FF on with retry decision must emit a non-terminal JobErrors so the api event stream surfaces the retry")
	assert.Nil(t, terminalError(events.Events), "the emitted JobErrors must be non-terminal (Terminal=false) so it converts to JobFailedEvent{retryable=true}")
	if retryErr := nonTerminalError(events.Events); assert.NotNil(t, retryErr) {
		assert.Equal(t, "test-policy", retryErr.RetryPolicyName, "the retry event must record the deciding policy")
	}
}

func TestRetryPolicy_FFOn_PolicyLimitCapsRetries(t *testing.T) {
	policy := mkPolicy(t, 2, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})

	// The policy allows two retries. This job has already failed three times
	// (the initial attempt plus two retries), so the next failure must fail it.
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, failedRuns: 3})
	require.Equal(t, uint32(3), job.FailureCount())

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "engine at retry limit must not emit JobRequeued")
	assert.Contains(t, terminalError(events.Events).GetMaxRunsExceeded().GetMessage(), "Retry policy:",
		"terminal failure must surface the engine reason (operators rely on it for audit)")
}

func TestRetryPolicy_FFOn_EngineRetryOverridesMaxAttemptedRuns(t *testing.T) {
	policy := mkPolicy(t, 10, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})

	// Three failed runs exceed the harness maxAttemptedRuns of 2. The legacy
	// path would fail this job. The engine verdict must still requeue it.
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, failedRuns: 3, runAttempted: true})
	require.Greater(t, int(job.NumAttempts()), int(maxNumberOfAttempts))

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.True(t, hasRequeued(events.Events), "a decided engine retry must override the legacy attempt cap")
}

func TestRetryPolicy_FFOn_TerminalFailPreservesOriginalError(t *testing.T) {
	policy := mkPolicy(t, 0, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_FAIL,
		OnCategory: "user-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeFailedJobForRetry(t, sched)

	runError := &armadaevents.Error{
		FailureCategory:    "user-error",
		FailureSubcategory: "OutOfMemory",
		Reason: &armadaevents.Error_PodError{
			PodError: &armadaevents.PodError{
				Message:         "OOMKilled",
				ContainerErrors: []*armadaevents.ContainerError{{ExitCode: 137, Message: "out of memory"}},
			},
		},
	}
	events, txn := runFailurePath(t, sched, job, runError)
	defer txn.Abort()

	terminal := terminalError(events.Events)
	require.NotNil(t, terminal, "policy Fail must emit a terminal JobErrors event")
	assert.Equal(t, "user-error", terminal.FailureCategory,
		"policy-fail terminal error must carry the original FailureCategory")
	assert.Equal(t, "OutOfMemory", terminal.FailureSubcategory,
		"policy-fail terminal error must carry the original FailureSubcategory")

	mre := terminal.GetMaxRunsExceeded()
	require.NotNil(t, mre, "the terminal error must be a MaxRunsExceeded policy verdict")
	assert.Contains(t, mre.Message, "Retry policy:", "must surface the policy verdict")
	assert.Contains(t, mre.Message, "OOMKilled", "must preserve the original pod error message")
	assert.Contains(t, mre.Message, "137", "must preserve the original container exit code")
}

func TestRetryPolicy_FFOn_MissingPolicyFallsThrough(t *testing.T) {
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{}) // empty cache

	job := makeFailedJobForRetry(t, sched)
	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.True(t, hasJobErrors(events.Events), "missing policy must not crash; falls back to legacy terminal-failure path")
	assert.False(t, hasRequeued(events.Events), "missing policy must not requeue; the legacy path terminally fails the job")
}

func hasRequeued(events []*armadaevents.EventSequence_Event) bool {
	for _, e := range events {
		if e.GetJobRequeued() != nil {
			return true
		}
	}
	return false
}

func hasJobErrors(events []*armadaevents.EventSequence_Event) bool {
	for _, e := range events {
		if e.GetJobErrors() != nil {
			return true
		}
	}
	return false
}

// terminalError returns the terminal Error carried by an emitted JobErrors
// event, or nil if none is terminal.
func terminalError(events []*armadaevents.EventSequence_Event) *armadaevents.Error {
	for _, e := range events {
		if je := e.GetJobErrors(); je != nil {
			for _, errEv := range je.Errors {
				if errEv.Terminal {
					return errEv
				}
			}
		}
	}
	return nil
}

func nonTerminalError(events []*armadaevents.EventSequence_Event) *armadaevents.Error {
	for _, e := range events {
		if je := e.GetJobErrors(); je != nil {
			for _, errEv := range je.Errors {
				if !errEv.Terminal {
					return errEv
				}
			}
		}
	}
	return nil
}

func TestRetryPolicy_FFOn_GlobalCapCountsPreemptions(t *testing.T) {
	// RetryLimit is set high so the per-policy limit is never the gate; this
	// test isolates the global cap.
	policy := mkPolicy(t, 10, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestSchedulerWithGlobalMax(t, true, fakePolicyCache{"test-policy": policy}, 2)
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, preemptedRuns: 2, failedRuns: 1})
	require.Equal(t, uint32(3), job.FailureCount())

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "two preemptions and one failure use up a global cap of 2")
}

func TestRetryPolicy_FFOn_GlobalMaxZeroDisablesRetries(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestSchedulerWithGlobalMax(t, true, fakePolicyCache{"test-policy": policy}, 0)
	job := makeFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "GlobalMaxRetries 0 must never retry")
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "GlobalMaxRetries 0 kill switch must terminally fail the job")
}

// makeRunningJobOnExecutor builds a leased, running, non-gang job on
// testExecutor, the state the lease-expiry sweep sees for jobs on an executor
// that stopped heartbeating.
func makeRunningJobOnExecutor(t *testing.T, sched *Scheduler) *jobdb.Job {
	t.Helper()
	return makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, leased: true, running: true})
}

func TestRetryPolicy_FFOn_LeaseExpiryRetriesWhenPolicyMatches(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:        api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory:    errormatch.CategoryInternal,
		OnSubcategory: errormatch.SubcategoryLeaseExpired,
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRunningJobOnExecutor(t, sched)

	eventSequences, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()
	require.Len(t, eventSequences, 1)

	evs := eventSequences[0].Events
	require.Len(t, evs, 3, "lease-expiry retry must emit terminal JobRunErrors + non-terminal JobErrors + JobRequeued")

	// The first event must be the run-scoped JobRunErrors: it marks the run
	// terminated in the DB so a returning executor cancels it. The JobErrors and
	// JobRequeued that follow are order-independent, so match them by type.
	jre := evs[0].GetJobRunErrors()
	require.NotNil(t, jre, "first event must be the terminal run-scoped JobRunErrors")
	require.Len(t, jre.Errors, 1)
	assert.True(t, jre.Errors[0].Terminal, "the run error must be terminal")
	assert.NotNil(t, jre.Errors[0].GetLeaseExpired(), "the run error reason must be LeaseExpired")

	var je *armadaevents.JobErrors
	var rq *armadaevents.JobRequeued
	for _, e := range evs {
		if x := e.GetJobErrors(); x != nil {
			je = x
		}
		if x := e.GetJobRequeued(); x != nil {
			rq = x
		}
	}

	require.NotNil(t, je, "a JobErrors event must be emitted")
	require.Len(t, je.Errors, 1)
	assert.False(t, je.Errors[0].Terminal, "the JobErrors must be non-terminal so the api stream sees retryable=true")
	assert.NotNil(t, je.Errors[0].GetLeaseExpired(), "the error reason must be LeaseExpired")
	assert.Equal(t, "test-policy", je.Errors[0].RetryPolicyName, "the retry event must record the deciding policy")

	require.NotNil(t, rq, "a JobRequeued event must be emitted")
	assert.Equal(t, int32(2), rq.UpdateSequenceNumber, "JobRequeued must carry the bumped queued version")

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Queued(), "job must be requeued instead of terminally failed")
	assert.False(t, updated.Failed(), "job must not be terminally failed on lease-expiry retry")
	assert.True(t, updated.LatestRun().Failed(), "the expired run must be marked failed")
	assert.False(t, updated.LatestRun().Running(), "the expired run must stop running")
}

func TestRetryPolicy_FFOn_LeaseExpiryTerminalWhenNoMatch(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "some-other-category",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRunningJobOnExecutor(t, sched)

	eventSequences, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()
	require.Len(t, eventSequences, 1)

	// The policy was consulted and declined to retry, so the terminal event is a
	// policy MaxRunsExceeded verdict tagged with the lease-expiry taxonomy rather
	// than a bare LeaseExpired, letting operators tell the two apart.
	terminal := terminalError(eventSequences[0].Events)
	require.NotNil(t, terminal, "lease expiry with no matching rule must emit a terminal error")
	require.NotNil(t, terminal.GetMaxRunsExceeded(), "the terminal error must be a policy MaxRunsExceeded verdict")
	assert.Equal(t, errormatch.CategoryInternal, terminal.FailureCategory, "terminal error must keep the internal failure category")
	assert.Equal(t, errormatch.SubcategoryLeaseExpired, terminal.FailureSubcategory, "terminal error must keep the lease-expired subcategory")

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "job must be terminally failed when the policy does not match")
	assert.False(t, updated.LatestRun().Running(), "the expired run must stop running")
}

// makeAttemptedFailedJobForRetry is makeFailedJobForRetry with
// runAttempted=true, so the node anti-affinity path applies on requeue.
func makeAttemptedFailedJobForRetry(t *testing.T, sched *Scheduler) *jobdb.Job {
	t.Helper()
	return makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, failedRuns: 1, runAttempted: true})
}

// requeuedSchedulingInfo extracts the SchedulingInfo carried by the
// JobRequeued event, failing the test if no requeue event is present.
func requeuedSchedulingInfo(t *testing.T, events []*armadaevents.EventSequence_Event) *schedulerobjects.JobSchedulingInfo {
	t.Helper()
	for _, e := range events {
		if rq := e.GetJobRequeued(); rq != nil {
			return rq.SchedulingInfo
		}
	}
	t.Fatal("expected a JobRequeued event")
	return nil
}

func nodeAntiAffinityValues(si *schedulerobjects.JobSchedulingInfo) []string {
	req := si.GetPodRequirements()
	if req == nil || req.Affinity == nil || req.Affinity.NodeAffinity == nil ||
		req.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	for _, term := range req.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		for _, me := range term.MatchExpressions {
			if me.Key == nodeIdLabel && me.Operator == v1.NodeSelectorOpNotIn {
				return me.Values
			}
		}
	}
	return nil
}

func memorySchedulingInfoFixture() *schedulerobjects.JobSchedulingInfo {
	return &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		PriorityClassName: testfixtures.PriorityClass2NonPreemptible,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{{
			Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
				PodRequirements: &schedulerobjects.PodRequirements{
					ResourceRequirements: &v1.ResourceRequirements{
						Requests: v1.ResourceList{"memory": resource.MustParse("1Gi")},
						Limits:   v1.ResourceList{"memory": resource.MustParse("1Gi")},
					},
				},
			},
		}},
		Version: 1,
	}
}

func TestRetryPolicy_FFOn_MemoryBumpGrowsRequeuedJob(t *testing.T) {
	tests := map[string]struct {
		bump           *api.RetryResourceBump
		expectedMemory string
		expectedFactor float64
		expectedStatic string
	}{
		"factor grows by half":   {bump: &api.RetryResourceBump{Factor: 1.5}, expectedMemory: "1536Mi", expectedFactor: 1.5},
		"static adds a quantity": {bump: &api.RetryResourceBump{Static: "512Mi"}, expectedMemory: "1536Mi", expectedStatic: "512Mi"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
				Action:     api.RetryAction_RETRY_ACTION_RETRY,
				OnCategory: "app-error",
				Mutate:     &api.RetryMutation{Resources: &api.RetryResourceMutation{Memory: tc.bump}},
			})
			sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
			job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: memorySchedulingInfoFixture(), failedRuns: 1, runAttempted: true})

			events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
			defer txn.Abort()

			si := requeuedSchedulingInfo(t, events.Events)
			expected := resource.MustParse(tc.expectedMemory)
			request := si.GetPodRequirements().ResourceRequirements.Requests["memory"]
			assert.Equal(t, expected.Value(), request.Value(), "request must grow")
			limit := si.GetPodRequirements().ResourceRequirements.Limits["memory"]
			assert.Equal(t, expected.Value(), limit.Value(), "limit must grow")
			require.NotNil(t, si.ResourceMutations, "the requeued job must carry the cumulative record")
			assert.Equal(t, tc.expectedFactor, si.ResourceMutations.MemoryFactor)
			assert.Equal(t, tc.expectedStatic, si.ResourceMutations.MemoryStatic)
		})
	}
}

func TestRetryPolicy_FFOn_MemoryBumpFailsWhenUnschedulable(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
		Mutate:     &api.RetryMutation{Resources: &api.RetryResourceMutation{Memory: &api.RetryResourceBump{Factor: 2}}},
	})
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	sched.submitChecker = &testSubmitChecker{checkSuccess: false}
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: memorySchedulingInfoFixture(), failedRuns: 1, runAttempted: true})

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "a bumped job that fits no node must fail instead of requeueing")
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed())
	assert.Contains(t, terminalError(events.Events).GetMaxRunsExceeded().GetMessage(), "fits no node",
		"the terminal reason must state the abandoned retry, not the granted verdict")
}

func TestScheduler_MemoryBumpCompoundsAndSkipsMixedKinds(t *testing.T) {
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{})
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: memorySchedulingInfoFixture(), failedRuns: 1, runAttempted: true})
	ctx := armadacontext.Background()

	factorBump := retry.ResourceBump{Factor: 1.5}
	bumped, schedulable, err := sched.applyMemoryBumpIfSchedulable(ctx, job, factorBump)
	require.NoError(t, err)
	require.True(t, schedulable)
	bumped, schedulable, err = sched.applyMemoryBumpIfSchedulable(ctx, bumped, factorBump)
	require.NoError(t, err)
	require.True(t, schedulable)

	info := bumped.JobSchedulingInfo()
	assert.Equal(t, 2.25, info.ResourceMutations.MemoryFactor, "factors must compound")
	grown := info.PodRequirements.ResourceRequirements.Requests["memory"]
	assert.Equal(t, int64(2415919104), grown.Value(), "1Gi times 1.5 twice")

	// A bump of the other kind is skipped: the record stays one kind and the
	// job is returned unchanged.
	staticBump := retry.ResourceBump{Static: pointer.MustParseResource("256Mi")}
	same, schedulable, err := sched.applyMemoryBumpIfSchedulable(ctx, bumped, staticBump)
	require.NoError(t, err)
	assert.True(t, schedulable)
	assert.Equal(t, 2.25, same.JobSchedulingInfo().ResourceMutations.MemoryFactor)
	assert.Equal(t, "", same.JobSchedulingInfo().ResourceMutations.MemoryStatic)
	unchanged := same.JobSchedulingInfo().PodRequirements.ResourceRequirements.Requests["memory"]
	assert.Equal(t, int64(2415919104), unchanged.Value())
}

func TestRetryPolicy_FFOn_EngineRetryOptInAddsNodeAntiAffinity(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
		Mutate:     &api.RetryMutation{Affinity: &api.RetryAffinityMutation{AvoidSameNode: true}},
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeAttemptedFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	si := requeuedSchedulingInfo(t, events.Events)
	assert.Equal(t, []string{"testNode"}, nodeAntiAffinityValues(si),
		"a rule opting into mutate.affinity.avoidSameNode must add a NotIn anti-affinity for the node the run failed on")
}

func TestRetryPolicy_FFOn_EngineRetryOptInFailsWhenUnschedulable(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
		Mutate:     &api.RetryMutation{Affinity: &api.RetryAffinityMutation{AvoidSameNode: true}},
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	sched.submitChecker = &testSubmitChecker{checkSuccess: false}
	job := makeAttemptedFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	// Opt-in matches the legacy path: if the anti-affinity makes the job
	// unschedulable, it is failed terminally rather than requeued.
	assert.False(t, hasRequeued(events.Events), "opt-in anti-affinity must fail the job when it becomes unschedulable")
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed())
	assert.Contains(t, terminalError(events.Events).GetMaxRunsExceeded().GetMessage(), "no untried node",
		"the terminal reason must state the abandoned retry, not the granted verdict")
}

func TestRetryPolicy_FFOn_EngineRetryWithoutOptInSkipsAntiAffinity(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	// The checker would report unschedulable, but a rule that does not opt into
	// mutate.affinity.avoidSameNode skips the probe entirely, so the job requeues
	// without anti-affinity and is never failed by it.
	sched.submitChecker = &testSubmitChecker{checkSuccess: false}
	job := makeAttemptedFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.True(t, hasRequeued(events.Events), "an engine retry without opt-in must requeue without consulting the scheduling probe")
	si := requeuedSchedulingInfo(t, events.Events)
	assert.Empty(t, nodeAntiAffinityValues(si),
		"an engine retry without opt-in must not carry any node anti-affinity")
}

// The flag-off identity tests below prove, event by event, that with
// retryPolicy.enabled=false the scheduler produces exactly the legacy (flag-off)
// event sequences for a failed run and for an API preemption.

func TestRetryPolicy_FFOff_FailedRunIdentity(t *testing.T) {
	sched := makeRetryTestScheduler(t, false, fakePolicyCache{})
	job := makeFailedJobForRetry(t, sched)

	txn := sched.jobDb.WriteTxn()
	defer txn.Abort()
	require.NoError(t, txn.Upsert([]*jobdb.Job{job}))

	runError := containerErrorWithExitCode(42)
	jobErrors := map[string]*armadaevents.Error{job.LatestRun().Id(): runError}

	events, err := sched.generateUpdateMessagesFromJob(armadacontext.Background(), job, jobErrors, nil, txn)
	require.NoError(t, err)
	require.NotNil(t, events)

	// Upstream emits exactly one JobErrors event carrying the run error
	// verbatim for a failed, non-returned run.
	expected := []*armadaevents.EventSequence_Event{
		{
			Created: protoutil.ToTimestamp(sched.clock.Now()),
			Event: &armadaevents.EventSequence_Event_JobErrors{
				JobErrors: &armadaevents.JobErrors{
					JobId:  job.Id(),
					Errors: []*armadaevents.Error{runError},
				},
			},
		},
	}
	assert.Equal(t, expected, events.Events)

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed())
	assert.False(t, updated.Queued())
}

func TestRetryPolicy_FFOff_ApiPreemptionIdentity(t *testing.T) {
	sched := makeRetryTestScheduler(t, false, fakePolicyCache{})
	// A leased, preemptible job whose run has PreemptRequested=true and is not
	// yet marked failed: the state the scheduler sees the cycle after
	// `armadactl preempt job` lands.
	job := makeRetryJob(t, sched, jobRunOpts{
		schedulingInfo: preemptibleSchedulingInfo, leased: true, running: true, preemptRequested: true,
	})
	requestor := "preempt-requestor"
	job = job.WithUpdatedRun(job.LatestRun().WithPreemptUser(&requestor))

	txn := sched.jobDb.WriteTxn()
	defer txn.Abort()
	require.NoError(t, txn.Upsert([]*jobdb.Job{job}))

	events, err := sched.generateUpdateMessagesFromJob(armadacontext.Background(), job, nil, nil, txn)
	require.NoError(t, err)
	require.NotNil(t, events)

	expected := createEventsForPreemptedJob(
		job.Id(), job.LatestRun().Id(), "",
		"Preempted - preemption requested via API",
		requestor,
		schedulercontext.PreemptedViaApi,
		sched.clock.Now(),
		sched.clock.Now(),
	)
	assert.Equal(t, expected, events.Events)

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed())
	assert.True(t, updated.LatestRun().Failed())
	assert.False(t, updated.LatestRun().Preempted(),
		"flag off must not pre-mark the run preempted; that lands via the ingester as before")
}

func TestRetryPolicy_FFOn_FailFastLeaseExpiryFailsTerminally(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:        api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory:    errormatch.CategoryInternal,
		OnSubcategory: errormatch.SubcategoryLeaseExpired,
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: failFastSchedulingInfo, leased: true, running: true})
	require.False(t, job.IsInGang(), "fail-fast fixture must not be a gang, so the failFast guard is what excludes it")

	_, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "fail-fast job must fail terminally on lease expiry even when the policy would retry the category")
	assert.False(t, updated.Queued(), "fail-fast job must not be requeued by the lease-expiry retry path")
}

func TestRetryPolicy_FFOn_FailFastFailurePathFailsTerminally(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: failFastSchedulingInfo, failedRuns: 1})

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "fail-fast job must not be requeued even when a retry rule matches")

	// Fail-fast bypasses the engine entirely, so the original run error is
	// emitted verbatim rather than rewritten into a policy MaxRunsExceeded verdict.
	var emitted *armadaevents.Error
	for _, e := range events.Events {
		if je := e.GetJobErrors(); je != nil && len(je.Errors) > 0 {
			emitted = je.Errors[len(je.Errors)-1]
		}
	}
	require.NotNil(t, emitted, "fail-fast job must emit its failure event")
	assert.NotNil(t, emitted.GetPodError(), "the original pod error must be preserved")
	assert.Nil(t, emitted.GetMaxRunsExceeded(), "the engine must not rewrite a fail-fast failure")

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "fail-fast job must be terminally failed")
	assert.False(t, updated.Queued())
}

func TestRetryPolicy_FFOn_GangSkipIncrementsMetricAndDoesNotRetry(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})

	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: preemptibleGangSchedulingInfo, failedRuns: 1})
	require.True(t, job.IsInGang(), "gang fixture must be a gang for this test to exercise the gang-skip branch")

	before := testutil.ToFloat64(retryPolicyGangSkippedCounter.WithLabelValues("test-policy"))
	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "a gang job must never be retried by the engine even when a rule matches")
	after := testutil.ToFloat64(retryPolicyGangSkippedCounter.WithLabelValues("test-policy"))
	assert.Equal(t, before+1, after, "the gang skip must increment the counter for the attached policy")
}

func TestRetryPolicy_FFOff_LeaseExpiryIdentity(t *testing.T) {
	sched := makeRetryTestScheduler(t, false, fakePolicyCache{})
	job := makeRunningJobOnExecutor(t, sched)

	eventSequences, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()
	require.Len(t, eventSequences, 1)

	expected := createEventsForFailedJob(
		job.Id(), job.LatestRun().Id(),
		&armadaevents.Error{
			Terminal:           true,
			FailureCategory:    errormatch.CategoryInternal,
			FailureSubcategory: errormatch.SubcategoryLeaseExpired,
			Reason: &armadaevents.Error_LeaseExpired{
				LeaseExpired: &armadaevents.LeaseExpired{},
			},
		},
		sched.clock.Now(),
	)
	assert.Equal(t, expected, eventSequences[0].Events,
		"flag off must emit the legacy (flag-off) lease-expiry failure events unchanged")

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "flag off must terminally fail the lease-expired job")
	assert.False(t, updated.Queued())
}

// The two gating tests below populate a cache with a policy that would retry, so
// they fail if the feature-flag guard is removed from either engine call site.

func TestRetryPolicy_FFOff_FailurePathIgnoresPopulatedPolicy(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: "app-error",
	})
	sched := makeRetryTestScheduler(t, false, fakePolicyCache{"test-policy": policy})
	job := makeFailedJobForRetry(t, sched)

	events, txn := runFailurePath(t, sched, job, categorizedError("app-error"))
	defer txn.Abort()

	assert.False(t, hasRequeued(events.Events), "flag off must not consult the engine, so a cached Retry policy must not requeue the job")
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "flag off must terminally fail the job via the legacy path despite the cached Retry policy")
}

func TestRetryPolicy_FFOff_LeaseExpiryIgnoresPopulatedPolicy(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:        api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory:    errormatch.CategoryInternal,
		OnSubcategory: errormatch.SubcategoryLeaseExpired,
	})
	sched := makeRetryTestScheduler(t, false, fakePolicyCache{"test-policy": policy})
	// DefaultPolicyName makes the policy resolvable on the lease-expiry path
	// without the flag-gated queue map, so only the Enabled guard can stop it.
	sched.retryPolicyConfig.DefaultPolicyName = "test-policy"
	job := makeRunningJobOnExecutor(t, sched)

	_, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()

	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Failed(), "flag off must terminally fail the lease-expired job even when the default policy would retry it")
	assert.False(t, updated.Queued(), "flag off must not requeue via the engine on lease expiry")
}

func TestRetryPolicy_DecidesAPreemptionAtTheStop(t *testing.T) {
	retryPreemptions := &api.RetryRule{Action: api.RetryAction_RETRY_ACTION_RETRY, OnCategory: errormatch.CategoryPreemption}
	const preemptionReason = "preempted by a job of a higher priority"
	stopRequest := func(cause armadaevents.StopCause) *jobdb.StopRequest {
		return &jobdb.StopRequest{Cause: cause, Reason: preemptionReason, PreemptionType: "fairshare"}
	}
	globalMaxRetries := uint(10)
	tests := map[string]struct {
		ffEnabled bool
		policy    *retry.Policy
		// noPolicy leaves the policy of the queue out of the policy cache.
		noPolicy                bool
		globalMaxRetries        *uint
		schedulingInfo          *schedulerobjects.JobSchedulingInfo
		failedRuns              int
		cause                   armadaevents.StopCause
		cancelRequested         bool
		cancelByJobSetRequested bool
		runSucceeded            bool
		runReturned             bool
		requestedPriority       uint32
		expectedEvents          []string
		expectedTerminal        bool
		expectedPolicyName      string
		expectedReason          string
		expectedQueued          bool
		expectedJobFailed       bool
		expectedJobCancelled    bool
		expectedMemory          string
	}{
		"a policy that retries preemptions queues the job again": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "JobRequeued"},
			expectedTerminal:   false,
			expectedPolicyName: "test-policy",
			expectedQueued:     true,
		},
		"a policy whose default action is retry queues the job again": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "JobRequeued"},
			expectedTerminal:   false,
			expectedPolicyName: "test-policy",
			expectedQueued:     true,
		},
		"a policy without a matching rule ends the job as preempted and gives its reason": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:   true,
			expectedPolicyName: "test-policy",
			expectedReason:     preemptionReason + "\n\nRetry policy: no rule matched, using default action",
			expectedJobFailed:  true,
		},
		"a rule for another preemption type does not match": {
			ffEnabled: true,
			policy: mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
				Action:        api.RetryAction_RETRY_ACTION_RETRY,
				OnCategory:    errormatch.CategoryPreemption,
				OnSubcategory: "api",
			}),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:   true,
			expectedPolicyName: "test-policy",
			expectedReason:     preemptionReason + "\n\nRetry policy: no rule matched, using default action",
			expectedJobFailed:  true,
		},
		"a policy at its retry limit ends the job as preempted": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 1, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			failedRuns:         1,
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:   true,
			expectedPolicyName: "test-policy",
			expectedReason:     preemptionReason + "\n\nRetry policy: policy retry limit exceeded (1/1)",
			expectedJobFailed:  true,
		},
		"the stopped run counts once against the retry limit": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 1, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "JobRequeued"},
			expectedTerminal:   false,
			expectedPolicyName: "test-policy",
			expectedQueued:     true,
		},
		"a run that was returned while it stopped counts against the retry limit": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 1, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			failedRuns:         1,
			runReturned:        true,
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:   true,
			expectedPolicyName: "test-policy",
			expectedReason:     preemptionReason + "\n\nRetry policy: policy retry limit exceeded (1/1)",
			expectedJobFailed:  true,
		},
		"a global max of 0 ends the job as preempted": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			globalMaxRetries:   ptr.To(uint(0)),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:   true,
			expectedPolicyName: "test-policy",
			expectedReason:     preemptionReason + "\n\nRetry policy: global max retries is 0, retries disabled",
			expectedJobFailed:  true,
		},
		"a queue whose policy does not exist ends the job as preempted": {
			ffEnabled:         true,
			noPolicy:          true,
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a fail-fast job ends as preempted": {
			ffEnabled:         true,
			policy:            mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			schedulingInfo:    failFastSchedulingInfo,
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a gang job ends as preempted": {
			ffEnabled:         true,
			policy:            mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			schedulingInfo:    preemptibleGangSchedulingInfo,
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a retry with a memory bump grows the requeued job": {
			ffEnabled: true,
			policy: mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
				Action:     api.RetryAction_RETRY_ACTION_RETRY,
				OnCategory: errormatch.CategoryPreemption,
				Mutate:     &api.RetryMutation{Resources: &api.RetryResourceMutation{Memory: &api.RetryResourceBump{Factor: 1.5}}},
			}),
			schedulingInfo:     memorySchedulingInfoFixture(),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "JobRequeued"},
			expectedTerminal:   false,
			expectedPolicyName: "test-policy",
			expectedQueued:     true,
			expectedMemory:     "1536Mi",
		},
		"with the retry engine off a preemption ends the job": {
			ffEnabled:         false,
			policy:            mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a job with a cancel request ends as preempted": {
			ffEnabled:         true,
			policy:            mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			cancelRequested:   true,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a job with a job set cancel request ends as preempted": {
			ffEnabled:               true,
			policy:                  mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:                   armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			cancelByJobSetRequested: true,
			expectedEvents:          []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:        true,
			expectedReason:          preemptionReason,
			expectedJobFailed:       true,
		},
		"a run that succeeded before its stop is not retried": {
			ffEnabled:         true,
			policy:            mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:             armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			runSucceeded:      true,
			expectedEvents:    []string{"JobRunPreempted", "JobRunErrors", "JobErrors"},
			expectedTerminal:  true,
			expectedReason:    preemptionReason,
			expectedJobFailed: true,
		},
		"a retried job takes its requested priority": {
			ffEnabled:          true,
			policy:             mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, retryPreemptions),
			cause:              armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			requestedPriority:  7,
			expectedEvents:     []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "ReprioritisedJob", "JobRequeued"},
			expectedTerminal:   false,
			expectedPolicyName: "test-policy",
			expectedQueued:     true,
		},
		"a cancellation is never retried": {
			ffEnabled:            true,
			policy:               mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY, retryPreemptions),
			cause:                armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
			expectedEvents:       []string{"JobRunCancelled", "CancelledJob"},
			expectedJobCancelled: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			policies := fakePolicyCache{"test-policy": tc.policy}
			if tc.noPolicy {
				policies = fakePolicyCache{}
			}
			sched := makeRetryTestSchedulerWithGlobalMax(t, tc.ffEnabled, policies, ptr.Deref(tc.globalMaxRetries, globalMaxRetries))
			jobSchedulingInfo := schedulingInfo
			if tc.schedulingInfo != nil {
				jobSchedulingInfo = tc.schedulingInfo
			}
			job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: jobSchedulingInfo, leased: true, running: true, failedRuns: tc.failedRuns})
			stopTime := sched.clock.Now().Add(-time.Second)
			job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(stopRequest(tc.cause)).WithTerminatedTime(&stopTime))
			if tc.cancelRequested {
				job = job.WithCancelRequested(true)
			}
			if tc.cancelByJobSetRequested {
				job = job.WithCancelByJobsetRequested(true)
			}
			if tc.runReturned {
				job = job.WithUpdatedRun(job.LatestRun().WithReturned(true))
			}
			if tc.runSucceeded {
				job = job.WithUpdatedRun(job.LatestRun().WithSucceeded(true))
			}
			if tc.requestedPriority != 0 {
				job = job.WithRequestedPriority(tc.requestedPriority)
			}

			sequence, txn := runFailurePath(t, sched, job, nil)
			defer txn.Abort()

			updated := txn.GetById(job.Id())
			require.NotNil(t, updated)
			var eventTypes []string
			var jobError *armadaevents.Error
			for _, event := range sequence.Events {
				eventTypes = append(eventTypes, eventTypeName(event))
				if jobErrors := event.GetJobErrors(); jobErrors != nil {
					jobError = jobErrors.Errors[0]
				}
				if runPreempted := event.GetJobRunPreempted(); runPreempted != nil {
					assert.Equal(t, tc.expectedQueued, runPreempted.Retryable)
				}
				if reprioritised := event.GetReprioritisedJob(); reprioritised != nil {
					assert.Equal(t, tc.requestedPriority, reprioritised.Priority)
				}
				if requeued := event.GetJobRequeued(); requeued != nil {
					assert.Equal(t, updated.QueuedVersion(), requeued.UpdateSequenceNumber)
				}
			}
			assert.Equal(t, tc.expectedEvents, eventTypes)
			if jobError != nil {
				assert.Equal(t, tc.expectedTerminal, jobError.Terminal)
				assert.Equal(t, tc.expectedPolicyName, jobError.RetryPolicyName)
				require.NotNil(t, jobError.GetJobRunPreemptedError())
				if tc.expectedTerminal {
					assert.Equal(t, tc.expectedReason, jobError.GetJobRunPreemptedError().Reason)
				}
				assert.Equal(t, errormatch.CategoryPreemption, jobError.FailureCategory)
			}
			if tc.expectedMemory != "" {
				expected := resource.MustParse(tc.expectedMemory)
				request := requeuedSchedulingInfo(t, sequence.Events).GetPodRequirements().ResourceRequirements.Requests["memory"]
				assert.Equal(t, expected.Value(), request.Value())
			}
			assert.Equal(t, tc.expectedQueued, updated.Queued())
			assert.Equal(t, tc.expectedJobFailed, updated.Failed())
			assert.Equal(t, tc.expectedJobCancelled, updated.Cancelled())
			assert.False(t, updated.LatestRun().Running())
			if tc.expectedQueued {
				assert.Equal(t, job.QueuedVersion()+1, updated.QueuedVersion())
				assert.False(t, updated.Stopping())
				assert.Equal(t, job.RequestedPriority(), updated.Priority())
			}
		})
	}
}

func TestRetryPolicy_DecidesAPreemptionOnALostExecutor(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{Action: api.RetryAction_RETRY_ACTION_RETRY, OnCategory: errormatch.CategoryPreemption})
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
	job := makeRunningJobOnExecutor(t, sched)
	job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION, PreemptionType: "fairshare"}))

	eventSequences, txn := runLeaseExpiryPath(t, sched, job)
	defer txn.Abort()

	require.Len(t, eventSequences, 1)
	var eventTypes []string
	for _, event := range eventSequences[0].Events {
		eventTypes = append(eventTypes, eventTypeName(event))
		if runPreempted := event.GetJobRunPreempted(); runPreempted != nil {
			assert.True(t, runPreempted.Retryable)
		}
	}
	assert.Equal(t, []string{"JobRunPreempted", "JobRunErrors", "JobErrors", "JobRequeued"}, eventTypes)
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Queued())
	assert.False(t, updated.Failed())
	preemptedRun := updated.RunById(job.LatestRun().Id())
	require.NotNil(t, preemptedRun)
	assert.Equal(t, sched.clock.Now(), *preemptedRun.PreemptedTime(), "a run without a stored end time ends at now")
}

func TestRetryPolicy_APreemptionOnALostExecutorAppliesNoRetryMutations(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: errormatch.CategoryPreemption,
		Mutate:     &api.RetryMutation{Resources: &api.RetryResourceMutation{Memory: &api.RetryResourceBump{Factor: 1.5}}},
	})
	tests := map[string]func(t *testing.T, sched *Scheduler, job *jobdb.Job) ([]*armadaevents.EventSequence_Event, *jobdb.Txn){
		"the expiry sweep of a stale executor": func(t *testing.T, sched *Scheduler, job *jobdb.Job) ([]*armadaevents.EventSequence_Event, *jobdb.Txn) {
			eventSequences, txn := runLeaseExpiryPath(t, sched, job)
			require.Len(t, eventSequences, 1)
			return eventSequences[0].Events, txn
		},
		"a stop of a run whose executor has no database row": func(t *testing.T, sched *Scheduler, job *jobdb.Job) ([]*armadaevents.EventSequence_Event, *jobdb.Txn) {
			sched.knownExecutors = map[string]time.Time{}
			sequence, txn := runFailurePath(t, sched, job, nil)
			return sequence.Events, txn
		},
	}
	for name, endStop := range tests {
		t.Run(name, func(t *testing.T) {
			sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
			job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: memorySchedulingInfoFixture(), leased: true, running: true})
			job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION, PreemptionType: "fairshare"}))

			events, txn := endStop(t, sched, job)
			defer txn.Abort()

			request := requeuedSchedulingInfo(t, events).GetPodRequirements().ResourceRequirements.Requests["memory"]
			expected := resource.MustParse("1Gi")
			assert.Equal(t, expected.Value(), request.Value(), "a lost executor gets no memory bump")
		})
	}
}

// eventTypeName returns the name of the event in the oneof of an event sequence, for example "JobRequeued".
func eventTypeName(event *armadaevents.EventSequence_Event) string {
	return strings.TrimPrefix(fmt.Sprintf("%T", event.GetEvent()), "*armadaevents.EventSequence_Event_")
}

func TestRetryPolicy_APreemptionRequestOnARetriedRunHasNoEffect(t *testing.T) {
	sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_RETRY)})
	job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: preemptibleSchedulingInfo, leased: true, running: true, preemptRequested: true})
	stopRequest := &jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION, PreemptionType: string(schedulercontext.PreemptedViaApi)}
	job = job.WithQueued(true).WithQueuedVersion(job.QueuedVersion() + 1).WithUpdatedRun(job.LatestRun().WithStopRequest(stopRequest).WithRunning(false).WithFailed(true))

	txn := sched.jobDb.WriteTxn()
	defer txn.Abort()
	require.NoError(t, txn.Upsert([]*jobdb.Job{job}))
	sequence, err := sched.generateUpdateMessagesFromJob(armadacontext.Background(), job, map[string]*armadaevents.Error{}, map[string]string{"testQueue": "test-policy"}, txn)
	require.NoError(t, err)

	assert.Nil(t, sequence)
	updated := txn.GetById(job.Id())
	require.NotNil(t, updated)
	assert.True(t, updated.Queued())
	assert.False(t, updated.Failed())
}

func TestRetryPolicy_APreemptionRetryAppliesTheRetryGates(t *testing.T) {
	policy := mkPolicy(t, 3, api.RetryAction_RETRY_ACTION_FAIL, &api.RetryRule{
		Action:     api.RetryAction_RETRY_ACTION_RETRY,
		OnCategory: errormatch.CategoryPreemption,
		Mutate:     &api.RetryMutation{Affinity: &api.RetryAffinityMutation{AvoidSameNode: true}},
	})
	tests := map[string]struct {
		schedulable          bool
		expectedQueued       bool
		expectedAntiAffinity []string
	}{
		"a rule that avoids the same node adds a node anti-affinity": {
			schedulable:          true,
			expectedQueued:       true,
			expectedAntiAffinity: []string{"testNode"},
		},
		"a retry that the anti-affinity makes unschedulable ends the job as preempted": {
			schedulable:    false,
			expectedQueued: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sched := makeRetryTestScheduler(t, true, fakePolicyCache{"test-policy": policy})
			sched.submitChecker = &testSubmitChecker{checkSuccess: tc.schedulable}
			job := makeRetryJob(t, sched, jobRunOpts{schedulingInfo: schedulingInfo, leased: true, running: true})
			stopTime := sched.clock.Now().Add(-time.Second)
			stopRequest := &jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION, PreemptionType: "fairshare"}
			job = job.WithUpdatedRun(job.LatestRun().WithStopRequest(stopRequest).WithTerminatedTime(&stopTime))

			sequence, txn := runFailurePath(t, sched, job, nil)
			defer txn.Abort()

			assert.Equal(t, tc.expectedQueued, hasRequeued(sequence.Events))
			if tc.expectedQueued {
				assert.Equal(t, tc.expectedAntiAffinity, nodeAntiAffinityValues(requeuedSchedulingInfo(t, sequence.Events)))
			} else {
				terminal := terminalError(sequence.Events)
				require.NotNil(t, terminal)
				assert.Equal(t, "\n\nRetry policy: retry granted, but no untried node fits the job", terminal.GetJobRunPreemptedError().GetReason())
				assert.Equal(t, "test-policy", terminal.RetryPolicyName)
			}
		})
	}
}
