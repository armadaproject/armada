package scheduler

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/gogo/protobuf/types"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/armadaerrors"
	apiconfig "github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/errormatch"
	"github.com/armadaproject/armada/internal/common/ingest/utils"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/pulsarutils"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/leaderelection"
	schedulerconfig "github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/kubernetesobjects/affinity"
	"github.com/armadaproject/armada/internal/scheduler/metrics"
	"github.com/armadaproject/armada/internal/scheduler/pricing"
	"github.com/armadaproject/armada/internal/scheduler/publisher"
	"github.com/armadaproject/armada/internal/scheduler/retry"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/scheduling"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/runner"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/internal/scheduleringester"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/bidstore"
	"github.com/armadaproject/armada/pkg/metricevents"
)

// Data to be used in tests
const (
	maxNumberOfAttempts = 2
	nodeIdLabel         = "kubernetes.io/hostname"
)

var (
	failFastSchedulingInfo = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		PriorityClassName: testfixtures.PriorityClass2NonPreemptible,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{
						Annotations: map[string]string{
							apiconfig.FailFastAnnotation: "true",
						},
					},
				},
			},
		},
		Version: 1,
	}
	failFastSchedulingInfoBytes = protoutil.MustMarshall(failFastSchedulingInfo)
	preemptibleSchedulingInfo   = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		Preemptible:       true,
		PriorityClassName: testfixtures.PriorityClass1,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{},
				},
			},
		},
		Version: 1,
	}
	preemptibleSchedulingInfoBytes = protoutil.MustMarshall(preemptibleSchedulingInfo)
	preemptibleGangSchedulingInfo  = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		Preemptible:       true,
		PriorityClassName: testfixtures.PriorityClass1,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{
						Annotations: map[string]string{
							apiconfig.GangCardinalityAnnotation:         "4",
							apiconfig.GangIdAnnotation:                  "id",
							apiconfig.GangNodeUniformityLabelAnnotation: "uniformity",
						},
					},
				},
			},
		},
		Version: 1,
	}
	schedulingInfo = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		PriorityClassName: testfixtures.PriorityClass2NonPreemptible,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{},
				},
			},
		},
		Version: 1,
	}
	schedulingInfoBytes    = protoutil.MustMarshall(schedulingInfo)
	shortJobSchedulingInfo = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		PriorityClassName: testfixtures.PriorityClass2NonPreemptible,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{
						ResourceRequirements: &v1.ResourceRequirements{
							Requests: v1.ResourceList{
								"cpu":    resource.MustParse("1"),
								"memory": resource.MustParse("1Gi"),
							},
						},
					},
				},
			},
		},
		Version: 1,
	}
	updatedSchedulingInfo = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce: true,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{},
				},
			},
		},
		Version: 2,
	}
	updatedSchedulingInfoBytes        = protoutil.MustMarshall(updatedSchedulingInfo)
	schedulingInfoWithUpdatedPriority = &schedulerobjects.JobSchedulingInfo{
		AtMostOnce:        true,
		PriorityClassName: testfixtures.PriorityClass2NonPreemptible,
		ObjectRequirements: []*schedulerobjects.ObjectRequirements{
			{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: &schedulerobjects.PodRequirements{},
				},
			},
		},
		Version: 2,
	}
	schedulingInfoWithUpdatedPriorityBytes = protoutil.MustMarshall(schedulingInfoWithUpdatedPriority)

	schedulerMetrics = metrics.New(nil, []time.Duration{}, 12*time.Hour, pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
)

var queuedJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	uint32(10),
	toInternalSchedulingInfo(schedulingInfo),
	true,
	0,
	false,
	false,
	false,
	1,
	true,
)

var queuedJobCordonedQueue = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"cordonedQueue",
	uint32(10),
	toInternalSchedulingInfo(schedulingInfo),
	true,
	0,
	false,
	false,
	false,
	1,
	true,
)

var queuedGangJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	uint32(10),
	toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
	true,
	0,
	false,
	false,
	false,
	1,
	true,
)

var leasedJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	0,
	toInternalSchedulingInfo(schedulingInfo),
	false,
	1,
	false,
	false,
	false,
	1,
	true,
).WithNewRun("testExecutor", "test-node", "node", "pool", 5)

var preemptibleLeasedJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	0,
	toInternalSchedulingInfo(preemptibleSchedulingInfo),
	false,
	1,
	false,
	false,
	false,
	1,
	true,
).WithNewRun("testExecutor", "test-node", "node", "pool", 5)

var preemptibleRunningJob = preemptibleLeasedJob.WithUpdatedRun(preemptibleLeasedJob.LatestRun().WithRunning(true))

var cancelledJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	0,
	toInternalSchedulingInfo(schedulingInfo),
	false,
	1,
	true,
	false,
	true,
	1,
	true,
).WithNewRun("testExecutor", "test-node", "node", "pool", 5)

var returnedOnceLeasedJob = testfixtures.NewJob(
	"01h3w2wtdchtc80hgyp782shrv",
	"testJobset",
	"testQueue",
	uint32(10),
	toInternalSchedulingInfo(schedulingInfo),
	false,
	3,
	false,
	false,
	false,
	1,
	true,
).WithUpdatedRun(testfixtures.JobDb.CreateRun(
	uuid.NewString(),
	"01h3w2wtdchtc80hgyp782shrv",
	0,
	"testExecutor",
	"testNodeId",
	"testNodeName",
	"pool",
	&scheduledAtPriority,
	false,
	false,
	false,
	false,
	nil,
	false,
	false,
	true,
	false,
	nil,
	nil,
	nil,
	nil,
	nil,
	true,
	true,
)).WithNewRun("testExecutor", "test-node", "node", "pool", 5)

var defaultJobError = &armadaevents.Error{
	Terminal: true,
	Reason: &armadaevents.Error_PodError{
		PodError: &armadaevents.PodError{
			Message: "generic pod error",
		},
	},
}

func defaultJobRunError(jobId string, runId string) *armadaevents.JobRunErrors {
	return &armadaevents.JobRunErrors{
		JobId: jobId,
		RunId: runId,
		Errors: []*armadaevents.Error{
			defaultJobError,
		},
	}
}

var leasedFailFastJob = testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	uint32(10),
	toInternalSchedulingInfo(failFastSchedulingInfo),
	false,
	1,
	false,
	false,
	false,
	1,
	true,
).WithNewRun("testExecutor", "test-node", "node", "pool", 5)

var shortJobRunningTime = time.Now()

func shortJobRun(job *jobdb.Job) *jobdb.Job {
	job = job.WithNewRun("testExecutor", "test-node", "node", "pool", 5)
	return job.WithUpdatedRun(job.LatestRun().WithRunningTime(&shortJobRunningTime))
}

var shortLeasedJob = shortJobRun(testfixtures.NewJob(
	util.NewULID(),
	"testJobset",
	"testQueue",
	uint32(10),
	toInternalSchedulingInfo(shortJobSchedulingInfo),
	false,
	1,
	false,
	false,
	false,
	1,
	true,
))

var shortUnschedulableJob = func() *jobdb.Job {
	job := shortJobRun(testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		uint32(10),
		toInternalSchedulingInfo(shortJobSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		false,
	))
	return job.WithUpdatedRun(job.LatestRun().WithFailed(true).WithReturned(true))
}()

var (
	preemptibleGangJob1 = createPreemptibleGangJob()
	preemptibleGangJob2 = createPreemptibleGangJob()
)

var (
	testExecutor        = "test-executor"
	testNode            = "test-node"
	testPool            = "test-pool"
	testNodeId          = api.NodeIdFromExecutorAndNodeName(testExecutor, testNode)
	scheduledAtPriority = int32(2)
	requeuedJobId       = util.NewULID()
	requeuedJob         = testfixtures.NewJob(
		requeuedJobId,
		"testJobset",
		"testQueue",
		uint32(10),
		toInternalSchedulingInfo(schedulingInfo),
		true,
		2,
		false,
		false,
		false,
		1,
		true,
	).WithUpdatedRun(testfixtures.JobDb.CreateRun(
		uuid.NewString(),
		requeuedJobId,
		time.Now().Unix(),
		"testExecutor",
		"test-node",
		"node",
		"pool",
		&scheduledAtPriority,
		false,
		false,
		false,
		false,
		nil,
		false,
		false,
		true,
		false,
		nil,
		nil,
		nil,
		nil,
		nil,
		true,
		true,
	))
)

var (
	stopTime              = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	preemptionStopRequest = &jobdb.StopRequest{
		Cause:           armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
		Reason:          "preempted by a fair share job",
		Requestor:       "preempt-user",
		PreemptionType:  string(schedulercontext.PreemptedWithFairsharePreemption),
		PreemptingJobId: "preempting-job",
	}
	cancellationStopRequest = &jobdb.StopRequest{
		Cause:     armadaevents.StopCause_STOP_CAUSE_CANCELLATION,
		Reason:    "cancelled by the user",
		Requestor: "cancel-user",
	}
	reconciliationStopRequest = &jobdb.StopRequest{
		Cause:          armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
		Reason:         "reconciliation failure",
		PreemptionType: string(schedulercontext.PreemptedViaNodeReconciler),
	}
	requeuedFailedRunJob = func() *jobdb.Job {
		job := testfixtures.NewJob(util.NewULID(), "testJobset", "testQueue", 0, toInternalSchedulingInfo(schedulingInfo), true, 1, false, false, false, 1, true).
			WithNewRun("testExecutor", "test-node", "node", "pool", 5)
		return job.WithUpdatedRun(job.LatestRun().WithFailed(true))
	}()
	requeuedPreemptibleJob = func() *jobdb.Job {
		job := preemptibleLeasedJob.WithQueued(true)
		return job.WithUpdatedRun(job.LatestRun().WithFailed(true))
	}()
	queuedUnfinishedRunJob = testfixtures.NewJob(util.NewULID(), "testJobset", "testQueue", 0, toInternalSchedulingInfo(schedulingInfo), true, 2, false, false, false, 1, true).
				WithNewRun("testExecutor", "test-node", "node", "pool", 5)
	preemptionStoppingJob        = newLeasedJobWithStopRequest(preemptionStopRequest)
	cancellationStoppingJob      = newLeasedJobWithStopRequest(cancellationStopRequest).WithCancelRequested(true)
	shortCancellationStoppingJob = func() *jobdb.Job {
		job := shortJobRun(testfixtures.NewJob(util.NewULID(), "testJobset", "testQueue", 0, toInternalSchedulingInfo(schedulingInfo), false, 1, false, false, false, 1, true))
		return job.WithUpdatedRun(job.LatestRun().WithStopRequest(cancellationStopRequest)).WithCancelRequested(true)
	}()
)

func newLeasedJobWithStopRequest(stopRequest *jobdb.StopRequest) *jobdb.Job {
	job := testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(schedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	).WithNewRun("testExecutor", "test-node", "node", "pool", 5)
	return job.WithUpdatedRun(job.LatestRun().WithRunning(true).WithStopRequest(stopRequest))
}

func stoppedRunUpdate(job *jobdb.Job) database.Run {
	return database.Run{
		RunID:               job.LatestRun().Id(),
		JobID:               job.Id(),
		JobSet:              "testJobSet",
		Executor:            "testExecutor",
		TerminatedTimestamp: &stopTime,
		Serial:              1,
	}
}

func preemptionStoppingJobEvents(job *jobdb.Job, runEnd time.Time, jobEnd time.Time) []*armadaevents.EventSequence {
	preemptedError := &armadaevents.Error{
		Terminal:           true,
		FailureCategory:    errormatch.CategoryPreemption,
		FailureSubcategory: preemptionStopRequest.PreemptionType,
		Reason: &armadaevents.Error_JobRunPreemptedError{
			JobRunPreemptedError: &armadaevents.JobRunPreemptedError{Reason: preemptionStopRequest.Reason},
		},
	}
	return []*armadaevents.EventSequence{
		{
			Queue:      job.Queue(),
			JobSetName: job.Jobset(),
			UserId:     preemptionStopRequest.Requestor,
			Events: []*armadaevents.EventSequence_Event{
				{
					Created: protoutil.ToTimestamp(runEnd),
					Event: &armadaevents.EventSequence_Event_JobRunPreempted{
						JobRunPreempted: &armadaevents.JobRunPreempted{
							PreemptedRunId:  job.LatestRun().Id(),
							PreemptedJobId:  job.Id(),
							Reason:          preemptionStopRequest.Reason,
							PreemptingJobId: preemptionStopRequest.PreemptingJobId,
							Requestor:       preemptionStopRequest.Requestor,
						},
					},
				},
				{
					Created: protoutil.ToTimestamp(runEnd),
					Event: &armadaevents.EventSequence_Event_JobRunErrors{
						JobRunErrors: &armadaevents.JobRunErrors{
							RunId:  job.LatestRun().Id(),
							JobId:  job.Id(),
							Errors: []*armadaevents.Error{preemptedError},
						},
					},
				},
				{
					Created: protoutil.ToTimestamp(jobEnd),
					Event: &armadaevents.EventSequence_Event_JobErrors{
						JobErrors: &armadaevents.JobErrors{
							JobId:  job.Id(),
							Errors: []*armadaevents.Error{preemptedError},
						},
					},
				},
			},
		},
	}
}

func cancellationStoppingJobEvents(job *jobdb.Job, stopRequest *jobdb.StopRequest, runEnd time.Time, jobEnd time.Time) []*armadaevents.EventSequence {
	return []*armadaevents.EventSequence{
		{
			Queue:      job.Queue(),
			JobSetName: job.Jobset(),
			Events: []*armadaevents.EventSequence_Event{
				{
					Created: protoutil.ToTimestamp(runEnd),
					Event: &armadaevents.EventSequence_Event_JobRunCancelled{
						JobRunCancelled: &armadaevents.JobRunCancelled{
							RunId:     job.LatestRun().Id(),
							JobId:     job.Id(),
							Requestor: stopRequest.Requestor,
							Reason:    stopRequest.Reason,
						},
					},
				},
				{
					Created: protoutil.ToTimestamp(jobEnd),
					Event: &armadaevents.EventSequence_Event_CancelledJob{
						CancelledJob: &armadaevents.CancelledJob{
							JobId:     job.Id(),
							Requestor: stopRequest.Requestor,
						},
					},
				},
			},
		},
	}
}

type jobRunId struct {
	jobId string
	runId string
}

// Test a single scheduler cycle
func TestScheduler_TestCycle(t *testing.T) {
	tests := map[string]struct {
		initialJobs                        []*jobdb.Job                          // jobs in the jobDb at the start of the cycle
		jobUpdates                         []database.Job                        // job updates from the database
		runUpdates                         []database.Run                        // run updates from the database
		jobRunErrors                       map[string]*armadaevents.Error        // job run errors in the database
		staleExecutor                      bool                                  // if true then the executorRepository will report the executor as stale
		fetchError                         bool                                  // if true then the jobRepository will throw an error
		scheduleError                      error                                 // if true then the scheduling algo will throw an error
		publishError                       bool                                  // if true the publisher will throw an error
		submitCheckerFailure               bool                                  // if true the submit checker will say the job is unschedulable
		submitGangValidateFailure          bool                                  // if true the gang validator will say the gang job is invalid
		jobIdsToFailDueToReconciliation    []string                              // job ids that will be failed by the scheduler due to reconciliation issues
		jobIdsToPreemptDueToReconciliation []string                              // job ids that will be preempted by the scheduler due to reconciliation issues
		expectedJobRunLeased               []string                              // ids of jobs we expect to have produced leased messages
		expectedJobRunErrors               []jobRunId                            // ids of jobs we expect to have produced jobRunErrors messages
		expectedJobErrors                  []string                              // ids of jobs we expect to have produced jobErrors messages
		expectedJobsRunsToPreempt          []string                              // ids of jobs we expect to be preempted by the scheduler
		expectedJobRunPreempted            []jobRunId                            // ids of jobs we expect to have produced jobRunPreempted messages
		expectedJobRunCancelled            []jobRunId                            // ids of jobs we expect to have produced jobRunPreempted messages
		expectedJobCancelled               []string                              // ids of jobs we expect to have  produced cancelled messages
		expectedJobCancelledRequestors     map[string]string                     // expected requestor on CancelledJob events by job id
		expectedJobRequestCancel           []string                              // ids of jobs we expect to have produced request cancel
		expectedJobRequestCancelRequestors map[string]string                     // expected requestor on CancelJob events by job id
		expectedJobReprioritised           []string                              // ids of jobs we expect to have  produced reprioritised messages
		expectedJobReprioritisedRequestors map[string]string                     // expected requestor on ReprioritisedJob events by job id
		expectedQueued                     []string                              // ids of jobs we expect to have  produced requeued messages
		expectedJobSucceeded               []string                              // ids of jobs we expect to have  produced succeeded messages
		expectedLeased                     []string                              // ids of jobs we expected to be leased in jobdb at the end of the cycle
		expectedRequeued                   []string                              // ids of jobs we expected to be requeued in jobdb at the end of the cycle
		expectedValidated                  []string                              // ids of jobs we expected to have produced submit checked messages
		expectedTerminal                   []string                              // ids of jobs we expected to be terminal in jobdb at the end of the cycle
		expectedJobPriority                map[string]uint32                     // expected priority of jobs at the end of the cycle
		expectedNodeAntiAffinities         []string                              // list of nodes there is expected to be anti affinities for on job scheduling info
		expectedJobSchedulingInfoVersion   int                                   // expected scheduling info version of jobs at the end of the cycle
		expectedQueuedVersion              int32                                 // expected queued version of jobs at the end of the cycle
		cordonedQueues                     []string                              // queues that are cordoned
		queueCacheError                    bool                                  // if true then the queue cache will throw an error
		expectedPreemptReasons             map[string]string                     // map of job id to expected preempt reason on the latest run
		expectedShortJobPenalties          map[string]internaltypes.ResourceList // map of queue to the short-job penalty resources expected for testPool
		now                                time.Time                             // time of the cycle, or the current time when zero
		updateAll                          bool                                  // if true then the cycle updates all jobs, as the first cycle of a leader does
		executorWithoutRow                 bool                                  // if true then the executorRepository has no row for the executor
		knownExecutors                     map[string]time.Time                  // executors that the scheduler saw in an earlier cycle, or nil for no earlier cycle
		expectedEventSequences             []*armadaevents.EventSequence         // all published event sequences, if not nil
		expectedPreemptedTimes             map[string]time.Time                  // map of job id to the expected preempted time of the latest run
		expectedKnownExecutors             []string                              // executors that the scheduler knows at the end of the cycle, if not nil
		awaitPodTermination                bool                                  // if true then the scheduler requests the stop of the run of a preempted or cancelled job
		expectedJobRunStopRequested        []jobRunId                            // ids of jobs we expect to have produced jobRunStopRequested messages
		expectedStopRequests               map[string]*jobdb.StopRequest         // map of job id to the expected stop request on the latest run and in its jobRunStopRequested message
	}{
		"Lease a single job already in the db": {
			initialJobs:           []*jobdb.Job{queuedJob},
			expectedJobRunLeased:  []string{queuedJob.Id()},
			expectedLeased:        []string{queuedJob.Id()},
			expectedQueuedVersion: 1,
		},
		"Submit check a job": {
			initialJobs:           []*jobdb.Job{queuedJob.WithValidated(false)},
			expectedQueued:        []string{queuedJob.Id()},
			expectedValidated:     []string{queuedJob.Id()},
			expectedQueuedVersion: 0,
		},
		"Submit check skips cordoned queue": {
			initialJobs:           []*jobdb.Job{queuedJobCordonedQueue.WithValidated(false)},
			cordonedQueues:        []string{"cordonedQueue"},
			expectedQueued:        []string{queuedJobCordonedQueue.Id()},
			expectedQueuedVersion: 0,
		},
		"Submit check validates non-cordoned queue but skips cordoned queue": {
			initialJobs:           []*jobdb.Job{queuedJob.WithValidated(false), queuedJobCordonedQueue.WithValidated(false)},
			cordonedQueues:        []string{"cordonedQueue"},
			expectedQueued:        []string{queuedJob.Id(), queuedJobCordonedQueue.Id()},
			expectedValidated:     []string{queuedJob.Id()},
			expectedQueuedVersion: 0,
		},
		"Submit check fails fast when queue cache errors": {
			initialJobs:           []*jobdb.Job{queuedJob.WithValidated(false)},
			queueCacheError:       true,
			expectedQueued:        []string{queuedJob.Id()},
			expectedQueuedVersion: 0,
		},
		"Lease a single job from an update": {
			jobUpdates: []database.Job{
				{
					JobID:                 queuedJob.Id(),
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Queued:                true,
					QueuedVersion:         0,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
					Validated:             true,
				},
			},
			expectedJobRunLeased:  []string{queuedJob.Id()},
			expectedLeased:        []string{queuedJob.Id()},
			expectedQueuedVersion: 1,
		},
		"Lease two jobs from an update": {
			jobUpdates: []database.Job{
				{
					JobID:                 "01h3w2wtdchtc80hgyp782shrv",
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Queued:                true,
					QueuedVersion:         0,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
					Validated:             true,
				},
				{
					JobID:                 "01h434g4hxww2pknb2q1nfmfph",
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Queued:                true,
					QueuedVersion:         0,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
					Validated:             true,
				},
			},
			expectedJobRunLeased:  []string{"01h3w2wtdchtc80hgyp782shrv", "01h434g4hxww2pknb2q1nfmfph"},
			expectedLeased:        []string{"01h3w2wtdchtc80hgyp782shrv", "01h434g4hxww2pknb2q1nfmfph"},
			expectedQueuedVersion: 1,
		},
		"New failed job with no runs": {
			// This happens if the scheduler decides to fail a job, e.g., due to min-max gang scheduling.
			jobUpdates: []database.Job{
				{
					JobID:                 queuedJob.Id(),
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Failed:                true,
					QueuedVersion:         0,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
				},
			},
			expectedQueuedVersion: 0,
		},
		"Queued job transitions straight to failed without running": {
			// This happens if the scheduler decides to fail a job, e.g., due to min-max gang scheduling.
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:                 queuedJob.Id(),
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Failed:                true,
					QueuedVersion:         0,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
				},
			},
			expectedQueuedVersion: 0,
		},
		"Nothing leased": {
			initialJobs:           []*jobdb.Job{queuedJob},
			expectedQueued:        []string{queuedJob.Id()},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
		},
		"No updates to an already leased job": {
			initialJobs:           []*jobdb.Job{leasedJob},
			expectedLeased:        []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"No updates to a requeued job already db": {
			initialJobs:           []*jobdb.Job{requeuedJob},
			expectedQueued:        []string{requeuedJob.Id()},
			expectedQueuedVersion: requeuedJob.QueuedVersion(),
		},
		"No updates to a requeued job from update": {
			jobUpdates: []database.Job{
				{
					JobID:                 requeuedJob.Id(),
					JobSet:                "testJobSet",
					Queue:                 "testQueue",
					Queued:                true,
					QueuedVersion:         2,
					SchedulingInfo:        schedulingInfoBytes,
					SchedulingInfoVersion: int32(schedulingInfo.Version),
					Serial:                1,
					Validated:             true,
				},
			},
			runUpdates: []database.Run{
				{
					RunID:        requeuedJob.LatestRun().Id(),
					JobID:        requeuedJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Node:         "node",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       1,
				},
			},
			expectedQueued:        []string{requeuedJob.Id()},
			expectedQueuedVersion: requeuedJob.QueuedVersion(),
		},
		"Lease returned and re-queued when run attempted": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:        leasedJob.LatestRun().Id(),
					JobID:        leasedJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       1,
				},
			},
			expectedQueued:   []string{leasedJob.Id()},
			expectedRequeued: []string{leasedJob.Id()},
			// Should add node anti affinities for nodes of any attempted runs
			expectedNodeAntiAffinities:       []string{leasedJob.LatestRun().NodeName()},
			expectedJobSchedulingInfoVersion: 2,
			expectedQueuedVersion:            leasedJob.QueuedVersion() + 1,
		},
		"Lease returned and re-queued when run not attempted": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:        leasedJob.LatestRun().Id(),
					JobID:        leasedJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: false,
					Serial:       1,
				},
			},
			expectedQueued:        []string{leasedJob.Id()},
			expectedRequeued:      []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion() + 1,
		},
		// When a lease is returned and the run was attempted, a node anti affinity is added
		// If this node anti-affinity makes the job unschedulable, it should be failed.
		"Lease returned and failed": {
			initialJobs: []*jobdb.Job{leasedJob.WithValidated(true)},
			runUpdates: []database.Run{
				{
					RunID:        leasedJob.LatestRun().Id(),
					JobID:        leasedJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       1,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				leasedJob.LatestRun().Id(): defaultJobError,
			},
			submitCheckerFailure:  true,
			expectedJobErrors:     []string{leasedJob.Id()},
			expectedTerminal:      []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Lease returned too many times": {
			initialJobs: []*jobdb.Job{returnedOnceLeasedJob},
			runUpdates: []database.Run{
				{
					RunID:        returnedOnceLeasedJob.LatestRun().Id(),
					JobID:        returnedOnceLeasedJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Node:         "testNode",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       2,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				returnedOnceLeasedJob.LatestRun().Id(): defaultJobError,
			},
			expectedJobErrors:     []string{returnedOnceLeasedJob.Id()},
			expectedTerminal:      []string{returnedOnceLeasedJob.Id()},
			expectedQueuedVersion: 3,
		},
		"Lease returned for fail fast job": {
			initialJobs: []*jobdb.Job{leasedFailFastJob},
			// Fail fast should mean there is only ever 1 attempted run
			runUpdates: []database.Run{
				{
					RunID:        leasedFailFastJob.LatestRun().Id(),
					JobID:        leasedFailFastJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: false,
					Serial:       1,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				leasedFailFastJob.LatestRun().Id(): defaultJobError,
			},
			expectedJobErrors:     []string{leasedFailFastJob.Id()},
			expectedTerminal:      []string{leasedFailFastJob.Id()},
			expectedQueuedVersion: leasedFailFastJob.QueuedVersion(),
		},
		"Job cancelled": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:           leasedJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					CancelRequested: true,
					Serial:          1,
				},
			},
			expectedJobRunCancelled: []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{leasedJob.Id()},
			expectedTerminal:        []string{leasedJob.Id()},
			expectedQueuedVersion:   leasedJob.QueuedVersion(),
		},
		"Job cancelled with the setting on requests the stop of its run": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:           leasedJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					CancelRequested: true,
					CancelUser:      pointer.String("cancel-user"),
					CancelReason:    pointer.String("cancelled by the user"),
					Serial:          1,
				},
			},
			awaitPodTermination:         true,
			expectedJobRunStopRequested: []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedStopRequests:        map[string]*jobdb.StopRequest{leasedJob.Id(): cancellationStopRequest},
			expectedLeased:              []string{leasedJob.Id()},
			expectedQueuedVersion:       leasedJob.QueuedVersion(),
		},
		"Job set cancellation of a leased job ends the job": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:                   leasedJob.Id(),
					JobSet:                  "testJobSet",
					Queue:                   "testQueue",
					CancelByJobsetRequested: true,
					CancelUser:              pointer.String("cancel-user"),
					Serial:                  1,
				},
			},
			expectedJobRequestCancel: []string{leasedJob.Id()},
			expectedJobRunCancelled:  []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedJobCancelled:     []string{leasedJob.Id()},
			expectedTerminal:         []string{leasedJob.Id()},
			expectedQueuedVersion:    leasedJob.QueuedVersion(),
		},
		"Job set cancellation of a leased job with the setting on requests the stop of its run": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:                   leasedJob.Id(),
					JobSet:                  "testJobSet",
					Queue:                   "testQueue",
					CancelByJobsetRequested: true,
					CancelUser:              pointer.String("cancel-user"),
					CancelReason:            pointer.String("cancelled by the user"),
					Serial:                  1,
				},
			},
			awaitPodTermination:                true,
			expectedJobRequestCancel:           []string{leasedJob.Id()},
			expectedJobRequestCancelRequestors: map[string]string{leasedJob.Id(): "cancel-user"},
			expectedJobRunStopRequested:        []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedStopRequests:               map[string]*jobdb.StopRequest{leasedJob.Id(): cancellationStopRequest},
			expectedLeased:                     []string{leasedJob.Id()},
			expectedQueuedVersion:              leasedJob.QueuedVersion(),
		},
		"Queued job cancelled with the setting on ends at once": {
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:           queuedJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					Queued:          true,
					CancelRequested: true,
					SchedulingInfo:  schedulingInfoBytes,
					Priority:        int64(queuedJob.Priority()),
					Serial:          1,
				},
			},
			awaitPodTermination:   true,
			expectedJobCancelled:  []string{queuedJob.Id()},
			expectedTerminal:      []string{queuedJob.Id()},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
		},
		"Job set cancellation of a queued job with the setting on ends it at once": {
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:                   queuedJob.Id(),
					JobSet:                  "testJobSet",
					Queue:                   "testQueue",
					Queued:                  true,
					CancelByJobsetRequested: true,
					SchedulingInfo:          schedulingInfoBytes,
					Priority:                int64(queuedJob.Priority()),
					Serial:                  1,
				},
			},
			awaitPodTermination:      true,
			expectedJobRequestCancel: []string{queuedJob.Id()},
			expectedJobCancelled:     []string{queuedJob.Id()},
			expectedTerminal:         []string{queuedJob.Id()},
			expectedQueuedVersion:    queuedJob.QueuedVersion(),
		},
		"Requeued job cancelled with the setting on ends at once": {
			initialJobs: []*jobdb.Job{requeuedFailedRunJob},
			jobUpdates: []database.Job{
				{
					JobID:           requeuedFailedRunJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					Queued:          true,
					QueuedVersion:   requeuedFailedRunJob.QueuedVersion(),
					CancelRequested: true,
					SchedulingInfo:  schedulingInfoBytes,
					Priority:        int64(requeuedFailedRunJob.Priority()),
					Serial:          1,
				},
			},
			awaitPodTermination:     true,
			expectedJobRunCancelled: []jobRunId{{jobId: requeuedFailedRunJob.Id(), runId: requeuedFailedRunJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{requeuedFailedRunJob.Id()},
			expectedTerminal:        []string{requeuedFailedRunJob.Id()},
			expectedQueuedVersion:   requeuedFailedRunJob.QueuedVersion(),
		},
		"Queued job with an unfinished run cancelled with the setting on ends at once": {
			initialJobs: []*jobdb.Job{queuedUnfinishedRunJob},
			jobUpdates: []database.Job{
				{
					JobID:           queuedUnfinishedRunJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					Queued:          true,
					QueuedVersion:   queuedUnfinishedRunJob.QueuedVersion(),
					CancelRequested: true,
					SchedulingInfo:  schedulingInfoBytes,
					Priority:        int64(queuedUnfinishedRunJob.Priority()),
					Serial:          1,
				},
			},
			awaitPodTermination:     true,
			expectedJobRunCancelled: []jobRunId{{jobId: queuedUnfinishedRunJob.Id(), runId: queuedUnfinishedRunJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{queuedUnfinishedRunJob.Id()},
			expectedTerminal:        []string{queuedUnfinishedRunJob.Id()},
			expectedQueuedVersion:   queuedUnfinishedRunJob.QueuedVersion(),
		},
		"Job whose run succeeded cancelled with the setting on ends at once": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:           leasedJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					CancelRequested: true,
					Serial:          1,
				},
			},
			runUpdates: []database.Run{
				{
					RunID:     leasedJob.LatestRun().Id(),
					JobID:     leasedJob.Id(),
					JobSet:    "testJobSet",
					Executor:  "testExecutor",
					Succeeded: true,
					Serial:    1,
				},
			},
			awaitPodTermination:     true,
			expectedJobRunCancelled: []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{leasedJob.Id()},
			expectedTerminal:        []string{leasedJob.Id()},
			expectedQueuedVersion:   leasedJob.QueuedVersion(),
		},
		"Job Run preemption requested with the setting on requests the stop of the run": {
			initialJobs: []*jobdb.Job{preemptibleLeasedJob},
			runUpdates: []database.Run{
				{
					RunID:            preemptibleLeasedJob.LatestRun().Id(),
					JobID:            preemptibleLeasedJob.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					PreemptRequested: true,
					PreemptUser:      pointer.String("preempt-user"),
					PreemptReason:    pointer.String("preempted by an operator"),
					Serial:           1,
				},
			},
			awaitPodTermination:         true,
			expectedJobRunStopRequested: []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedStopRequests: map[string]*jobdb.StopRequest{preemptibleLeasedJob.Id(): {
				Cause:          armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
				Reason:         "preempted by an operator",
				Requestor:      "preempt-user",
				PreemptionType: string(schedulercontext.PreemptedViaApi),
			}},
			expectedLeased:        []string{preemptibleLeasedJob.Id()},
			expectedQueuedVersion: preemptibleLeasedJob.QueuedVersion(),
		},
		"Requeued job with a preemption request and the setting on ends at once": {
			initialJobs: []*jobdb.Job{requeuedPreemptibleJob},
			runUpdates: []database.Run{
				{
					RunID:            requeuedPreemptibleJob.LatestRun().Id(),
					JobID:            requeuedPreemptibleJob.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					Failed:           true,
					PreemptRequested: true,
					Serial:           1,
				},
			},
			awaitPodTermination:     true,
			expectedJobRunPreempted: []jobRunId{{jobId: requeuedPreemptibleJob.Id(), runId: requeuedPreemptibleJob.LatestRun().Id()}},
			expectedJobErrors:       []string{requeuedPreemptibleJob.Id()},
			expectedJobRunErrors:    []jobRunId{{jobId: requeuedPreemptibleJob.Id(), runId: requeuedPreemptibleJob.LatestRun().Id()}},
			expectedTerminal:        []string{requeuedPreemptibleJob.Id()},
			expectedQueuedVersion:   requeuedPreemptibleJob.QueuedVersion(),
		},
		"Job preempted with the setting on requests the stop of the run": {
			initialJobs:                 []*jobdb.Job{leasedJob},
			awaitPodTermination:         true,
			expectedJobsRunsToPreempt:   []string{leasedJob.Id()},
			expectedJobRunStopRequested: []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedStopRequests:        map[string]*jobdb.StopRequest{leasedJob.Id(): preemptionStopRequest},
			expectedLeased:              []string{leasedJob.Id()},
			expectedQueuedVersion:       leasedJob.QueuedVersion(),
		},
		"Reconciliation failure with the setting on requests the stop of a preemptible run": {
			initialJobs:                        []*jobdb.Job{preemptibleLeasedJob},
			awaitPodTermination:                true,
			jobIdsToPreemptDueToReconciliation: []string{preemptibleLeasedJob.Id()},
			expectedJobRunStopRequested:        []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedStopRequests:               map[string]*jobdb.StopRequest{preemptibleLeasedJob.Id(): reconciliationStopRequest},
			expectedLeased:                     []string{preemptibleLeasedJob.Id()},
			expectedQueuedVersion:              preemptibleLeasedJob.QueuedVersion(),
		},
		"Reconciliation failure with the setting on fails a non-preemptible job": {
			initialJobs:                     []*jobdb.Job{leasedJob},
			awaitPodTermination:             true,
			jobIdsToFailDueToReconciliation: []string{leasedJob.Id()},
			expectedJobErrors:               []string{leasedJob.Id()},
			expectedJobRunErrors:            []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedTerminal:                []string{leasedJob.Id()},
			expectedQueuedVersion:           leasedJob.QueuedVersion(),
		},
		"Job Run preemption requested": {
			initialJobs: []*jobdb.Job{preemptibleLeasedJob},
			runUpdates: []database.Run{
				{
					RunID:            preemptibleLeasedJob.LatestRun().Id(),
					JobID:            preemptibleLeasedJob.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					PreemptRequested: true,
					Serial:           1,
				},
			},
			expectedJobRunPreempted: []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptibleLeasedJob.Id()},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedTerminal:        []string{preemptibleLeasedJob.Id()},
			expectedQueuedVersion:   preemptibleLeasedJob.QueuedVersion(),
		},
		"Job Run preemption requested for a running job": {
			initialJobs: []*jobdb.Job{preemptibleRunningJob},
			runUpdates: []database.Run{
				{
					RunID:            preemptibleRunningJob.LatestRun().Id(),
					JobID:            preemptibleRunningJob.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					Running:          true,
					PreemptRequested: true,
					Serial:           1,
				},
			},
			expectedJobRunPreempted: []jobRunId{{jobId: preemptibleRunningJob.Id(), runId: preemptibleRunningJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptibleRunningJob.Id()},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptibleRunningJob.Id(), runId: preemptibleRunningJob.LatestRun().Id()}},
			expectedTerminal:        []string{preemptibleRunningJob.Id()},
			expectedQueuedVersion:   preemptibleRunningJob.QueuedVersion(),
		},
		"Gang Job Run preemption requested - preempts all members of the same gang": {
			initialJobs: []*jobdb.Job{preemptibleGangJob1, preemptibleGangJob2},
			runUpdates: []database.Run{
				{
					RunID:            preemptibleGangJob1.LatestRun().Id(),
					JobID:            preemptibleGangJob1.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					PreemptRequested: true,
					Serial:           1,
				},
			},
			expectedJobRunPreempted: []jobRunId{
				{jobId: preemptibleGangJob1.Id(), runId: preemptibleGangJob1.LatestRun().Id()},
				{jobId: preemptibleGangJob2.Id(), runId: preemptibleGangJob2.LatestRun().Id()},
			},
			expectedJobErrors: []string{preemptibleGangJob1.Id(), preemptibleGangJob2.Id()},
			expectedJobRunErrors: []jobRunId{
				{jobId: preemptibleGangJob1.Id(), runId: preemptibleGangJob1.LatestRun().Id()},
				{jobId: preemptibleGangJob2.Id(), runId: preemptibleGangJob2.LatestRun().Id()},
			},
			expectedTerminal:      []string{preemptibleGangJob1.Id(), preemptibleGangJob2.Id()},
			expectedQueuedVersion: preemptibleGangJob1.QueuedVersion(),
		},
		"Gang Job Run preemption requested - preempt reason propagated to all gang members": {
			initialJobs: []*jobdb.Job{preemptibleGangJob1, preemptibleGangJob2},
			runUpdates: []database.Run{
				{
					RunID:            preemptibleGangJob1.LatestRun().Id(),
					JobID:            preemptibleGangJob1.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					PreemptRequested: true,
					PreemptReason:    pointer.String("Preempted by test-user"),
					Serial:           1,
				},
			},
			expectedJobRunPreempted: []jobRunId{
				{jobId: preemptibleGangJob1.Id(), runId: preemptibleGangJob1.LatestRun().Id()},
				{jobId: preemptibleGangJob2.Id(), runId: preemptibleGangJob2.LatestRun().Id()},
			},
			expectedJobErrors: []string{preemptibleGangJob1.Id(), preemptibleGangJob2.Id()},
			expectedJobRunErrors: []jobRunId{
				{jobId: preemptibleGangJob1.Id(), runId: preemptibleGangJob1.LatestRun().Id()},
				{jobId: preemptibleGangJob2.Id(), runId: preemptibleGangJob2.LatestRun().Id()},
			},
			expectedTerminal: []string{preemptibleGangJob1.Id(), preemptibleGangJob2.Id()},
			expectedPreemptReasons: map[string]string{
				preemptibleGangJob1.Id(): "Preempted by test-user",
				preemptibleGangJob2.Id(): "Preempted by test-user",
			},
			expectedQueuedVersion: preemptibleGangJob1.QueuedVersion(),
		},
		"Job Run preemption requested - job not pre-emptible - no action expected": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:            leasedJob.LatestRun().Id(),
					JobID:            leasedJob.Id(),
					JobSet:           "testJobSet",
					Executor:         "testExecutor",
					PreemptRequested: true,
					Serial:           1,
				},
			},
			expectedLeased:        []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"New postgres job with cancel requested results in cancel messages": {
			jobUpdates: []database.Job{
				{
					JobID:           queuedJob.Id(),
					JobSet:          queuedJob.Jobset(),
					Queue:           queuedJob.Queue(),
					Queued:          queuedJob.Queued(),
					QueuedVersion:   queuedJob.QueuedVersion(),
					Serial:          1,
					Submitted:       queuedJob.Created(),
					CancelRequested: true,
					CancelUser:      pointer.String("cancel-user"),
					Cancelled:       false,
					SchedulingInfo:  schedulingInfoBytes,
				},
			},

			// We have already got a request cancel from the DB, so only publish a cancelled message.
			// The job should also be removed from the queue and set to a terminal state.#
			expectedJobCancelled: []string{queuedJob.Id()},
			expectedJobCancelledRequestors: map[string]string{
				queuedJob.Id(): "cancel-user",
			},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
			expectedTerminal:      []string{queuedJob.Id()},
		},
		"Postgres job with cancel requested results in cancel messages": {
			initialJobs: []*jobdb.Job{queuedJob.WithCancelRequested(true).WithCancelUser(pointer.String("cancel-user"))},
			jobUpdates: []database.Job{
				{
					JobID:           queuedJob.Id(),
					JobSet:          queuedJob.Jobset(),
					Queue:           queuedJob.Queue(),
					Queued:          queuedJob.Queued(),
					QueuedVersion:   queuedJob.QueuedVersion(),
					Serial:          1,
					Submitted:       queuedJob.Created(),
					CancelRequested: true,
					CancelUser:      pointer.String("cancel-user"),
					Cancelled:       false,
					SchedulingInfo:  schedulingInfoBytes,
					Priority:        int64(queuedJob.Priority()),
				},
			},

			// We have already got a request cancel from the DB/existing job state, so only publish a cancelled message.
			// The job should also be removed from the queue and set to a terminal state.
			expectedJobCancelled: []string{queuedJob.Id()},
			expectedJobCancelledRequestors: map[string]string{
				queuedJob.Id(): "cancel-user",
			},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
			expectedTerminal:      []string{queuedJob.Id()},
		},
		"Postgres job with cancel requested and stale requestor emits cancel-user requestor": {
			initialJobs: []*jobdb.Job{queuedJob.WithReprioritiseUser(pointer.String("charlie"))},
			jobUpdates: []database.Job{
				{
					JobID:           queuedJob.Id(),
					JobSet:          queuedJob.Jobset(),
					Queue:           queuedJob.Queue(),
					Queued:          queuedJob.Queued(),
					QueuedVersion:   queuedJob.QueuedVersion(),
					Serial:          1,
					Submitted:       queuedJob.Created(),
					CancelRequested: true,
					CancelUser:      pointer.String("alice"),
					Cancelled:       false,
					SchedulingInfo:  schedulingInfoBytes,
					Priority:        int64(queuedJob.Priority()),
				},
			},

			expectedJobCancelled: []string{queuedJob.Id()},
			expectedJobCancelledRequestors: map[string]string{
				queuedJob.Id(): "alice",
			},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
			expectedTerminal:      []string{queuedJob.Id()},
		},
		"Postgres job with cancel by job set requested and stale requestor emits cancel-user requestor": {
			initialJobs: []*jobdb.Job{queuedJob.WithReprioritiseUser(pointer.String("charlie"))},
			jobUpdates: []database.Job{
				{
					JobID:                   queuedJob.Id(),
					JobSet:                  queuedJob.Jobset(),
					Queue:                   queuedJob.Queue(),
					Queued:                  queuedJob.Queued(),
					QueuedVersion:           queuedJob.QueuedVersion(),
					Serial:                  1,
					Submitted:               queuedJob.Created(),
					CancelByJobsetRequested: true,
					CancelUser:              pointer.String("alice"),
					Cancelled:               false,
					SchedulingInfo:          schedulingInfoBytes,
					Priority:                int64(queuedJob.Priority()),
				},
			},

			expectedJobRequestCancel: []string{queuedJob.Id()},
			expectedJobRequestCancelRequestors: map[string]string{
				queuedJob.Id(): "alice",
			},
			expectedJobCancelled: []string{queuedJob.Id()},
			expectedJobCancelledRequestors: map[string]string{
				queuedJob.Id(): "alice",
			},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
			expectedTerminal:      []string{queuedJob.Id()},
		},
		"Queued job reprioritised": {
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:            queuedJob.Id(),
					JobSet:           "testJobSet",
					Queue:            "testQueue",
					Priority:         2,
					ReprioritiseUser: pointer.String("requestor"),
					Serial:           1,
				},
			},
			expectedJobReprioritised: []string{queuedJob.Id()},
			expectedJobReprioritisedRequestors: map[string]string{
				queuedJob.Id(): "requestor",
			},
			expectedQueued:        []string{queuedJob.Id()},
			expectedJobPriority:   map[string]uint32{queuedJob.Id(): 2},
			expectedQueuedVersion: queuedJob.QueuedVersion(),
		},
		"Leased job reprioritised": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:            leasedJob.Id(),
					JobSet:           "testJobSet",
					Queue:            "testQueue",
					Priority:         2,
					ReprioritiseUser: pointer.String("requestor"),
					Serial:           1,
				},
			},
			expectedJobReprioritised: []string{leasedJob.Id()},
			expectedJobReprioritisedRequestors: map[string]string{
				leasedJob.Id(): "requestor",
			},
			expectedLeased:        []string{leasedJob.Id()},
			expectedJobPriority:   map[string]uint32{leasedJob.Id(): 2},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Terminal job reprioritised": {
			initialJobs: []*jobdb.Job{cancelledJob},
			jobUpdates: []database.Job{
				{
					JobID:    cancelledJob.Id(),
					JobSet:   "testJobSet",
					Queue:    "testQueue",
					Priority: 2,
					Serial:   1,
				},
			},
			// No events should be sent for a terminal job when it is reprioritised
			expectedJobReprioritised: []string{},
			expectedLeased:           []string{},
			expectedJobPriority:      map[string]uint32{cancelledJob.Id(): cancelledJob.Priority()},
			expectedQueuedVersion:    cancelledJob.QueuedVersion(),
		},
		"Lease expired": {
			initialJobs:           []*jobdb.Job{leasedJob},
			staleExecutor:         true,
			expectedJobRunErrors:  []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedJobErrors:     []string{leasedJob.Id()},
			expectedTerminal:      []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Submit check failed": {
			initialJobs:          []*jobdb.Job{queuedJob.WithValidated(false)},
			submitCheckerFailure: true,
			expectedJobErrors:    []string{queuedJob.Id()},
			expectedTerminal:     []string{queuedJob.Id()},
		},
		"Gang validation check failure": {
			initialJobs:               []*jobdb.Job{queuedGangJob.WithValidated(false)},
			submitGangValidateFailure: true,
			expectedJobErrors:         []string{queuedGangJob.Id()},
			expectedTerminal:          []string{queuedGangJob.Id()},
		},
		"Reconciliation failure - preempted": {
			initialJobs:                        []*jobdb.Job{preemptibleLeasedJob},
			jobIdsToPreemptDueToReconciliation: []string{preemptibleLeasedJob.Id()},
			expectedJobRunPreempted:            []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedJobErrors:                  []string{preemptibleLeasedJob.Id()},
			expectedJobRunErrors:               []jobRunId{{jobId: preemptibleLeasedJob.Id(), runId: preemptibleLeasedJob.LatestRun().Id()}},
			expectedTerminal:                   []string{preemptibleLeasedJob.Id()},
			expectedQueuedVersion:              preemptibleLeasedJob.QueuedVersion(),
		},
		"Reconciliation failure - failed": {
			initialJobs:                     []*jobdb.Job{leasedJob},
			jobIdsToFailDueToReconciliation: []string{leasedJob.Id()},
			expectedJobErrors:               []string{leasedJob.Id()},
			expectedJobRunErrors:            []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedTerminal:                []string{leasedJob.Id()},
			expectedQueuedVersion:           leasedJob.QueuedVersion(),
		},
		"Reconciliation failure - leased and failed in same round": {
			initialJobs:                     []*jobdb.Job{queuedJob},
			expectedJobRunLeased:            []string{queuedJob.Id()},
			jobIdsToFailDueToReconciliation: []string{queuedJob.Id()},
			expectedJobErrors:               []string{queuedJob.Id()},
			expectedJobRunErrors:            []jobRunId{{jobId: queuedJob.Id()}},
			expectedTerminal:                []string{queuedJob.Id()},
			expectedQueuedVersion:           leasedJob.QueuedVersion(),
		},
		"Job failed": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:    leasedJob.LatestRun().Id(),
					JobID:    leasedJob.Id(),
					JobSet:   "testJobSet",
					Executor: "testExecutor",
					Failed:   true,
					Serial:   1,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				leasedJob.LatestRun().Id(): defaultJobError,
			},
			expectedJobErrors:     []string{leasedJob.Id()},
			expectedTerminal:      []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Job succeeded": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:     leasedJob.LatestRun().Id(),
					JobID:     leasedJob.Id(),
					JobSet:    "testJobSet",
					Executor:  "testExecutor",
					Succeeded: true,
					Serial:    1,
				},
			},
			expectedJobSucceeded:  []string{leasedJob.Id()},
			expectedTerminal:      []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Job preempted": {
			initialJobs:               []*jobdb.Job{leasedJob},
			expectedJobsRunsToPreempt: []string{leasedJob.Id()},
			expectedJobRunPreempted:   []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedJobErrors:         []string{leasedJob.Id()},
			expectedJobRunErrors:      []jobRunId{{jobId: leasedJob.Id(), runId: leasedJob.LatestRun().Id()}},
			expectedTerminal:          []string{leasedJob.Id()},
			expectedQueuedVersion:     leasedJob.QueuedVersion(),
		},
		"Fetch fails": {
			initialJobs:           []*jobdb.Job{leasedJob},
			fetchError:            true,
			expectedLeased:        []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Schedule fails": {
			initialJobs:           []*jobdb.Job{leasedJob},
			scheduleError:         fmt.Errorf("schedule error"),
			expectedLeased:        []string{leasedJob.Id()}, // job should still be leased as error was thrown and transaction rolled back
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Publish fails": {
			initialJobs:           []*jobdb.Job{leasedJob},
			publishError:          true,
			expectedLeased:        []string{leasedJob.Id()}, // job should still be leased as error was thrown and transaction rolled back
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Publish fails with pending updates does not advance the serial cursor": {
			initialJobs: []*jobdb.Job{leasedJob},
			runUpdates: []database.Run{
				{
					RunID:     leasedJob.LatestRun().Id(),
					JobID:     leasedJob.Id(),
					JobSet:    "testJobSet",
					Executor:  "testExecutor",
					Succeeded: true,
					Serial:    1,
				},
			},
			publishError:          true,
			expectedLeased:        []string{leasedJob.Id()},
			expectedQueuedVersion: leasedJob.QueuedVersion(),
		},
		"Short job succeeded reports a penalty": {
			initialJobs: []*jobdb.Job{shortLeasedJob},
			runUpdates: []database.Run{
				{
					RunID:     shortLeasedJob.LatestRun().Id(),
					JobID:     shortLeasedJob.Id(),
					JobSet:    "testJobSet",
					Executor:  "testExecutor",
					Succeeded: true,
					Serial:    1,
				},
			},
			expectedJobSucceeded:  []string{shortLeasedJob.Id()},
			expectedTerminal:      []string{shortLeasedJob.Id()},
			expectedQueuedVersion: shortLeasedJob.QueuedVersion(),
			expectedShortJobPenalties: map[string]internaltypes.ResourceList{
				"testQueue": shortLeasedJob.AllResourceRequirements(),
			},
		},
		"Short job expired reports a penalty": {
			initialJobs:           []*jobdb.Job{shortLeasedJob},
			staleExecutor:         true,
			expectedJobRunErrors:  []jobRunId{{jobId: shortLeasedJob.Id(), runId: shortLeasedJob.LatestRun().Id()}},
			expectedJobErrors:     []string{shortLeasedJob.Id()},
			expectedTerminal:      []string{shortLeasedJob.Id()},
			expectedQueuedVersion: shortLeasedJob.QueuedVersion(),
			expectedShortJobPenalties: map[string]internaltypes.ResourceList{
				"testQueue": shortLeasedJob.AllResourceRequirements(),
			},
		},
		"Short job failing submit check reports a penalty": {
			initialJobs:           []*jobdb.Job{shortUnschedulableJob},
			submitCheckerFailure:  true,
			expectedJobErrors:     []string{shortUnschedulableJob.Id()},
			expectedTerminal:      []string{shortUnschedulableJob.Id()},
			expectedQueuedVersion: shortUnschedulableJob.QueuedVersion(),
			expectedShortJobPenalties: map[string]internaltypes.ResourceList{
				"testQueue": shortUnschedulableJob.AllResourceRequirements(),
			},
		},
		"Stopping job for preemption ends with the stored stop data after its run stops": {
			initialJobs:             []*jobdb.Job{preemptionStoppingJob},
			runUpdates:              []database.Run{stoppedRunUpdate(preemptionStoppingJob)},
			now:                     stopTime.Add(30 * time.Second),
			expectedJobRunPreempted: []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptionStoppingJob.Id()},
			expectedTerminal:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion:   preemptionStoppingJob.QueuedVersion(),
			expectedEventSequences:  preemptionStoppingJobEvents(preemptionStoppingJob, stopTime, stopTime.Add(30*time.Second)),
			expectedPreemptedTimes:  map[string]time.Time{preemptionStoppingJob.Id(): stopTime},
		},
		"Stopping job for cancellation ends with the stored stop data after its run stops": {
			initialJobs:             []*jobdb.Job{cancellationStoppingJob},
			runUpdates:              []database.Run{stoppedRunUpdate(cancellationStoppingJob)},
			now:                     stopTime.Add(30 * time.Second),
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
			expectedEventSequences:  cancellationStoppingJobEvents(cancellationStoppingJob, cancellationStopRequest, stopTime, stopTime.Add(30*time.Second)),
		},
		"Stopping job ends with its stop cause when its run succeeds": {
			initialJobs: []*jobdb.Job{preemptionStoppingJob},
			runUpdates: []database.Run{
				{
					RunID:     preemptionStoppingJob.LatestRun().Id(),
					JobID:     preemptionStoppingJob.Id(),
					JobSet:    "testJobSet",
					Executor:  "testExecutor",
					Succeeded: true,
					Serial:    1,
				},
			},
			expectedJobRunPreempted: []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptionStoppingJob.Id()},
			expectedTerminal:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion:   preemptionStoppingJob.QueuedVersion(),
		},
		"Stopping job for cancellation ends as cancelled when its lease is returned": {
			initialJobs: []*jobdb.Job{cancellationStoppingJob},
			runUpdates: []database.Run{
				{
					RunID:        cancellationStoppingJob.LatestRun().Id(),
					JobID:        cancellationStoppingJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       1,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				cancellationStoppingJob.LatestRun().Id(): defaultJobError,
			},
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
		},
		"Stopping job ends with its stop cause when its lease is returned": {
			initialJobs: []*jobdb.Job{preemptionStoppingJob},
			runUpdates: []database.Run{
				{
					RunID:        preemptionStoppingJob.LatestRun().Id(),
					JobID:        preemptionStoppingJob.Id(),
					JobSet:       "testJobSet",
					Executor:     "testExecutor",
					Failed:       true,
					Returned:     true,
					RunAttempted: true,
					Serial:       1,
				},
			},
			jobRunErrors: map[string]*armadaevents.Error{
				preemptionStoppingJob.LatestRun().Id(): defaultJobError,
			},
			expectedJobRunPreempted: []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptionStoppingJob.Id()},
			expectedTerminal:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion:   preemptionStoppingJob.QueuedVersion(),
		},
		"Stopping job without a stop time sends no events": {
			initialJobs: []*jobdb.Job{preemptionStoppingJob},
			runUpdates: []database.Run{
				{
					RunID:    preemptionStoppingJob.LatestRun().Id(),
					JobID:    preemptionStoppingJob.Id(),
					JobSet:   "testJobSet",
					Executor: "testExecutor",
					Running:  true,
					Serial:   1,
				},
			},
			expectedLeased:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion: preemptionStoppingJob.QueuedVersion(),
		},
		"Stopping job ignores a cancel request": {
			initialJobs: []*jobdb.Job{preemptionStoppingJob},
			jobUpdates: []database.Job{
				{
					JobID:           preemptionStoppingJob.Id(),
					JobSet:          "testJobSet",
					Queue:           "testQueue",
					CancelRequested: true,
					Serial:          1,
				},
			},
			expectedLeased:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion: preemptionStoppingJob.QueuedVersion(),
		},
		"Stopping job ignores a reprioritisation": {
			initialJobs: []*jobdb.Job{preemptionStoppingJob},
			jobUpdates: []database.Job{
				{
					JobID:            preemptionStoppingJob.Id(),
					JobSet:           "testJobSet",
					Queue:            "testQueue",
					Priority:         2,
					ReprioritiseUser: pointer.String("requestor"),
					Serial:           1,
				},
			},
			expectedLeased:        []string{preemptionStoppingJob.Id()},
			expectedJobPriority:   map[string]uint32{preemptionStoppingJob.Id(): preemptionStoppingJob.Priority()},
			expectedQueuedVersion: preemptionStoppingJob.QueuedVersion(),
		},
		"Short stopping job reports a penalty after its run stops": {
			initialJobs:             []*jobdb.Job{shortCancellationStoppingJob},
			runUpdates:              []database.Run{stoppedRunUpdate(shortCancellationStoppingJob)},
			expectedJobRunCancelled: []jobRunId{{jobId: shortCancellationStoppingJob.Id(), runId: shortCancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{shortCancellationStoppingJob.Id()},
			expectedTerminal:        []string{shortCancellationStoppingJob.Id()},
			expectedQueuedVersion:   shortCancellationStoppingJob.QueuedVersion(),
			expectedShortJobPenalties: map[string]internaltypes.ResourceList{
				"testQueue": shortCancellationStoppingJob.AllResourceRequirements(),
			},
		},
		"Stopping job on a stale executor ends with its stop cause at the cycle time": {
			initialJobs:             []*jobdb.Job{preemptionStoppingJob},
			staleExecutor:           true,
			now:                     stopTime,
			expectedJobRunPreempted: []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobRunErrors:    []jobRunId{{jobId: preemptionStoppingJob.Id(), runId: preemptionStoppingJob.LatestRun().Id()}},
			expectedJobErrors:       []string{preemptionStoppingJob.Id()},
			expectedTerminal:        []string{preemptionStoppingJob.Id()},
			expectedQueuedVersion:   preemptionStoppingJob.QueuedVersion(),
			expectedEventSequences:  preemptionStoppingJobEvents(preemptionStoppingJob, stopTime, stopTime),
			expectedPreemptedTimes:  map[string]time.Time{preemptionStoppingJob.Id(): stopTime},
		},
		"Short stopping job on a stale executor reports a penalty": {
			initialJobs:             []*jobdb.Job{shortCancellationStoppingJob},
			staleExecutor:           true,
			expectedJobRunCancelled: []jobRunId{{jobId: shortCancellationStoppingJob.Id(), runId: shortCancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{shortCancellationStoppingJob.Id()},
			expectedTerminal:        []string{shortCancellationStoppingJob.Id()},
			expectedQueuedVersion:   shortCancellationStoppingJob.QueuedVersion(),
			expectedShortJobPenalties: map[string]internaltypes.ResourceList{
				"testQueue": shortCancellationStoppingJob.AllResourceRequirements(),
			},
		},
		"Stopping job on an executor without a database row ends with its stop cause in the first cycle": {
			initialJobs:             []*jobdb.Job{cancellationStoppingJob, leasedJob},
			executorWithoutRow:      true,
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedLeased:          []string{leasedJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
			expectedKnownExecutors:  []string{},
		},
		"Stopping job on a removed executor ends with its stop cause": {
			initialJobs:             []*jobdb.Job{cancellationStoppingJob},
			executorWithoutRow:      true,
			knownExecutors:          map[string]time.Time{"testExecutor": {}},
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
			expectedKnownExecutors:  []string{},
		},
		"Stopping job on an executor without a database row waits when no executor was removed": {
			initialJobs:           []*jobdb.Job{cancellationStoppingJob},
			executorWithoutRow:    true,
			knownExecutors:        map[string]time.Time{},
			expectedLeased:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion: cancellationStoppingJob.QueuedVersion(),
		},
		"Stopping job whose stop request arrives after its executor lost its row ends with its stop cause": {
			initialJobs: []*jobdb.Job{cancellationStoppingJob},
			runUpdates: []database.Run{
				{
					RunID:    cancellationStoppingJob.LatestRun().Id(),
					JobID:    cancellationStoppingJob.Id(),
					JobSet:   "testJobSet",
					Executor: "testExecutor",
					Running:  true,
					Serial:   1,
				},
			},
			executorWithoutRow:      true,
			knownExecutors:          map[string]time.Time{},
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
		},
		"Executor with a new database row joins the known executors": {
			initialJobs:            []*jobdb.Job{leasedJob},
			knownExecutors:         map[string]time.Time{},
			expectedLeased:         []string{leasedJob.Id()},
			expectedQueuedVersion:  leasedJob.QueuedVersion(),
			expectedKnownExecutors: []string{"testExecutor"},
		},
		"Executor that replaces a removed executor joins the known executors": {
			initialJobs:            []*jobdb.Job{leasedJob},
			knownExecutors:         map[string]time.Time{"removedExecutor": {}},
			expectedLeased:         []string{leasedJob.Id()},
			expectedQueuedVersion:  leasedJob.QueuedVersion(),
			expectedKnownExecutors: []string{"testExecutor"},
		},
		"Full update keeps a stopping job on an executor that joined after an earlier leader term": {
			initialJobs:            []*jobdb.Job{cancellationStoppingJob},
			knownExecutors:         map[string]time.Time{},
			updateAll:              true,
			expectedLeased:         []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:  cancellationStoppingJob.QueuedVersion(),
			expectedKnownExecutors: []string{"testExecutor"},
		},
		"Full update ends a stopping job on an executor without a database row after an earlier cycle": {
			initialJobs:             []*jobdb.Job{cancellationStoppingJob},
			executorWithoutRow:      true,
			knownExecutors:          map[string]time.Time{},
			updateAll:               true,
			expectedJobRunCancelled: []jobRunId{{jobId: cancellationStoppingJob.Id(), runId: cancellationStoppingJob.LatestRun().Id()}},
			expectedJobCancelled:    []string{cancellationStoppingJob.Id()},
			expectedTerminal:        []string{cancellationStoppingJob.Id()},
			expectedQueuedVersion:   cancellationStoppingJob.QueuedVersion(),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			clusterTimeout := 1 * time.Hour

			// Test objects
			jobRepo := &testJobRepository{
				updatedJobs: tc.jobUpdates,
				updatedRuns: tc.runUpdates,
				errors:      tc.jobRunErrors,
				shouldError: tc.fetchError,
			}
			now := time.Now()
			if !tc.now.IsZero() {
				now = tc.now
			}
			testClock := clock.NewFakeClock(now)
			schedulingAlgo := &testSchedulingAlgo{
				jobsToSchedule:                   tc.expectedJobRunLeased,
				jobsToPreempt:                    tc.expectedJobsRunsToPreempt,
				jobsToFailDueToReconciliation:    tc.jobIdsToFailDueToReconciliation,
				jobsToPreemptDueToReconciliation: tc.jobIdsToPreemptDueToReconciliation,
				err:                              tc.scheduleError,
				awaitPodTermination:              tc.awaitPodTermination,
			}
			publisher := &testPublisher{shouldError: tc.publishError}
			submitChecker := &testSubmitChecker{checkSuccess: !tc.submitCheckerFailure}
			gangValidator := &testGangValidator{validateSuccess: !tc.submitGangValidateFailure}

			heartbeatTime := testClock.Now()
			if tc.staleExecutor {
				heartbeatTime = heartbeatTime.Add(-2 * clusterTimeout)
			}
			updateTimes := map[string]time.Time{"testExecutor": heartbeatTime}
			if tc.executorWithoutRow {
				updateTimes = map[string]time.Time{}
			}
			clusterRepo := &testExecutorRepository{
				updateTimes: updateTimes,
			}
			var queues []*api.Queue
			for _, name := range tc.cordonedQueues {
				queues = append(queues, &api.Queue{Name: name, Cordoned: true})
			}
			queueCache := &testQueueCache{queues: queues, shouldError: tc.queueCacheError}
			shortJobPenalty := scheduling.NewShortJobPenalty(map[string]time.Duration{"pool": time.Minute})
			shortJobPenalty.SetNow(shortJobRunningTime.Add(time.Second))
			sched, err := NewScheduler(
				testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
				jobRepo,
				clusterRepo,
				runner.NewSyncSchedulingRunner(schedulingAlgo),
				leaderelection.NewStandaloneLeaderController(),
				publisher,
				submitChecker,
				gangValidator,
				1*time.Second,
				5*time.Second,
				clusterTimeout,
				shortJobPenalty,
				maxNumberOfAttempts,
				nodeIdLabel,
				schedulerMetrics,
				pricing.NoopBidPriceProvider{},
				[]string{},
				queueCache,
				schedulerconfig.RetryPolicyConfig{},
				retry.NoopPolicyCache{},
				tc.awaitPodTermination,
			)
			require.NoError(t, err)
			sched.EnableAssertions()

			sched.clock = testClock
			sched.knownExecutors = tc.knownExecutors

			// insert initial jobs
			txn := sched.jobDb.WriteTxn()
			err = txn.Upsert(tc.initialJobs)
			require.NoError(t, err)
			txn.Commit()

			// run a scheduler cycle
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			_, err = sched.cycle(ctx, tc.updateAll, sched.leaderController.GetToken(), true, 1)
			if tc.fetchError || tc.publishError || tc.scheduleError != nil || tc.queueCacheError {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			// Assert that all expected eventSequences are generated and that all eventSequences are expected.
			outstandingJobEventsByType := map[string]map[string]eventDetails{
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunLeased{}):        stringsToSetWithEventDetails(tc.expectedJobRunLeased),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobErrors{}):           stringsToSetWithEventDetails(tc.expectedJobErrors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunErrors{}):        jobRunIdToSetWithEventDetails(tc.expectedJobRunErrors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunPreempted{}):     jobRunIdToSetWithEventDetails(tc.expectedJobRunPreempted),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunCancelled{}):     jobRunIdToSetWithEventDetails(tc.expectedJobRunCancelled),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_CancelledJob{}):        stringsToSetWithRequestorEventDetails(tc.expectedJobCancelled, tc.expectedJobCancelledRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_ReprioritisedJob{}):    stringsToSetWithRequestorEventDetails(tc.expectedJobReprioritised, tc.expectedJobReprioritisedRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobSucceeded{}):        stringsToSetWithEventDetails(tc.expectedJobSucceeded),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRequeued{}):         stringsToSetWithEventDetails(tc.expectedRequeued),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_CancelJob{}):           stringsToSetWithRequestorEventDetails(tc.expectedJobRequestCancel, tc.expectedJobRequestCancelRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobValidated{}):        stringsToSetWithEventDetails(tc.expectedValidated),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunStopRequested{}): jobRunIdToSetWithEventDetails(tc.expectedJobRunStopRequested),
			}
			err = subtractEventsFromOutstandingEventsByType(publisher.eventSequences, outstandingJobEventsByType)
			require.NoError(t, err)
			for eventType, m := range outstandingJobEventsByType {
				assert.Empty(t, m, "%d outstanding eventSequences of type %s", len(m), eventType)
			}

			for _, sequence := range publisher.eventSequences {
				for _, event := range sequence.Events {
					if stopRequested := event.GetJobRunStopRequested(); stopRequested != nil {
						assert.Equal(t, tc.expectedStopRequests[stopRequested.JobId], &jobdb.StopRequest{
							Cause:           stopRequested.Cause,
							Reason:          stopRequested.Reason,
							Requestor:       stopRequested.Requestor,
							PreemptionType:  stopRequested.PreemptionType,
							PreemptingJobId: stopRequested.PreemptingJobId,
						})
						assert.Equal(t, protoutil.ToTimestamp(testClock.Now()), event.Created)
					}
				}
			}
			for jobId, expectedStopRequest := range tc.expectedStopRequests {
				job := sched.jobDb.ReadTxn().GetById(jobId)
				require.NotNil(t, job)
				assert.Equal(t, expectedStopRequest, job.LatestRun().StopRequest())
				assert.False(t, job.LatestRun().InTerminalState())
			}

			assertInternalFailureCategories(t, publisher.eventSequences)
			if tc.expectedEventSequences != nil {
				assert.Equal(t, tc.expectedEventSequences, publisher.eventSequences)
			}

			// assert that the serials are where we expect them to be.
			// On publish failure the cursor must not advance, so that the next cycle re-fetches
			// and re-publishes the same updates. This is what guarantees at-least-once delivery
			// across transient Pulsar outages.
			if tc.publishError {
				assert.Equal(t, int64(-1), sched.jobsSerial)
				assert.Equal(t, int64(-1), sched.runsSerial)
			} else {
				if len(tc.jobUpdates) > 0 {
					assert.Equal(t, tc.jobUpdates[len(tc.jobUpdates)-1].Serial, sched.jobsSerial)
				} else {
					assert.Equal(t, int64(-1), sched.jobsSerial)
				}
				if len(tc.runUpdates) > 0 {
					assert.Equal(t, tc.runUpdates[len(tc.runUpdates)-1].Serial, sched.runsSerial)
				} else {
					assert.Equal(t, int64(-1), sched.runsSerial)
				}
			}

			// assert that the job db is in the state we expect
			jobs := sched.jobDb.ReadTxn().GetAll()
			remainingLeased := stringSet(tc.expectedLeased)
			remainingQueued := stringSet(tc.expectedQueued)
			remainingTerminal := stringSet(tc.expectedTerminal)
			for _, job := range jobs {
				if job.InTerminalState() {
					_, ok := remainingTerminal[job.Id()]
					assert.True(t, ok)
					allRunsTerminal := true
					for _, run := range job.AllRuns() {
						if !run.InTerminalState() {
							allRunsTerminal = false
						}
					}
					assert.True(t, allRunsTerminal)
					delete(remainingTerminal, job.Id())
				} else if job.Queued() {
					_, ok := remainingQueued[job.Id()]
					assert.True(t, ok)
					delete(remainingQueued, job.Id())
				} else {
					_, ok := remainingLeased[job.Id()]
					assert.True(t, ok)
					delete(remainingLeased, job.Id())
				}
				if expectedPriority, ok := tc.expectedJobPriority[job.Id()]; ok {
					assert.Equal(t, expectedPriority, job.Priority())
				}
				if len(tc.expectedNodeAntiAffinities) > 0 {
					affinity := job.JobSchedulingInfo().PodRequirements.Affinity
					assert.NotNil(t, affinity)
					expectedAffinity := createAntiAffinity(t, nodeIdLabel, tc.expectedNodeAntiAffinities)
					assert.Equal(t, expectedAffinity, affinity)
				}
				podRequirements := job.PodRequirements()
				assert.NotNil(t, podRequirements)

				assert.Equal(t, tc.expectedQueuedVersion, job.QueuedVersion())
				expectedSchedulingInfoVersion := 1
				if tc.expectedJobSchedulingInfoVersion != 0 {
					expectedSchedulingInfoVersion = tc.expectedJobSchedulingInfoVersion
				}
				assert.Equal(t, uint32(expectedSchedulingInfoVersion), job.JobSchedulingInfo().Version)
			}
			assert.Equal(t, 0, len(remainingLeased))
			assert.Equal(t, 0, len(remainingQueued))
			assert.Equal(t, 0, len(remainingTerminal))

			// assert preempt reasons on latest runs
			if len(tc.expectedPreemptReasons) > 0 {
				for _, job := range sched.jobDb.ReadTxn().GetAll() {
					if expectedReason, ok := tc.expectedPreemptReasons[job.Id()]; ok {
						run := job.LatestRun()
						require.NotNil(t, run)
						require.NotNil(t, run.PreemptReason())
						assert.Equal(t, expectedReason, *run.PreemptReason())
					}
				}
			}

			if tc.expectedKnownExecutors != nil {
				assert.ElementsMatch(t, tc.expectedKnownExecutors, maps.Keys(sched.knownExecutors))
			}

			for jobId, expectedTime := range tc.expectedPreemptedTimes {
				job := sched.jobDb.ReadTxn().GetById(jobId)
				require.NotNil(t, job)
				require.NotNil(t, job.LatestRun().PreemptedTime())
				assert.Equal(t, expectedTime, *job.LatestRun().PreemptedTime())
			}

			// assert short-job penalties reported during terminalisation
			penalties := shortJobPenalty.Snapshot().GetPenaltiesForPool("pool")
			for queue, expectedResources := range tc.expectedShortJobPenalties {
				assert.True(t, penalties[queue].Equal(expectedResources),
					"expected short-job penalty for queue %s to equal %s, got %s", queue, expectedResources, penalties[queue])
			}
			assert.Len(t, penalties, len(tc.expectedShortJobPenalties))
			cancel()
		})
	}
}

// TestScheduler_PublishFailureRepublishesOnNextCycle directly verifies the at-least-once
// publish property: when publishing fails on one cycle, the same state-transition events
// must be regenerated and published on the next successful cycle. The TestCycle table-driven
// test only asserts that the cursor does not advance, which is a proxy for this property.
func TestScheduler_PublishFailureRepublishesOnNextCycle(t *testing.T) {
	jobRepo := &testJobRepository{
		updatedRuns: []database.Run{
			{
				RunID:     leasedJob.LatestRun().Id(),
				JobID:     leasedJob.Id(),
				JobSet:    "testJobSet",
				Executor:  "testExecutor",
				Succeeded: true,
				Serial:    1,
			},
		},
	}
	testClock := clock.NewFakeClock(time.Now())
	publisher := &testPublisher{shouldError: true}
	clusterRepo := &testExecutorRepository{
		updateTimes: map[string]time.Time{"testExecutor": testClock.Now()},
	}
	sched, err := NewScheduler(
		testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		jobRepo,
		clusterRepo,
		runner.NewSyncSchedulingRunner(&testSchedulingAlgo{}),
		leaderelection.NewStandaloneLeaderController(),
		publisher,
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
		&testQueueCache{},
		schedulerconfig.RetryPolicyConfig{},
		retry.NoopPolicyCache{},
		false,
	)
	require.NoError(t, err)
	sched.EnableAssertions()
	sched.clock = testClock

	txn := sched.jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*jobdb.Job{leasedJob}))
	txn.Commit()

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()

	// First cycle: publishing fails, no events should reach the publisher and the cursor
	// must not advance.
	_, err = sched.cycle(ctx, false, sched.leaderController.GetToken(), true, 1)
	require.Error(t, err)
	assert.Empty(t, publisher.eventSequences)
	assert.Equal(t, int64(-1), sched.runsSerial)

	// Second cycle: publishing succeeds. The same run update is still pending (cursor did
	// not advance), so a JobSucceeded event must be regenerated and published.
	publisher.shouldError = false
	_, err = sched.cycle(ctx, false, sched.leaderController.GetToken(), true, 2)
	require.NoError(t, err)
	assert.Equal(t, int64(1), sched.runsSerial)

	jobSucceededEventType := fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobSucceeded{})
	outstanding := map[string]map[string]eventDetails{
		jobSucceededEventType: stringsToSetWithEventDetails([]string{leasedJob.Id()}),
	}
	require.NoError(t, subtractEventsFromOutstandingEventsByType(publisher.eventSequences, outstanding))
	assert.Empty(t, outstanding[jobSucceededEventType], "expected JobSucceeded event for job %s to be republished after the failed cycle", leasedJob.Id())
}

// TestScheduler_NonLeaderAdvancesCursors verifies that non-leader cycles advance the DB
// serial cursors. Non-leaders generate no events to publish, so they must still progress
// through the cursor; otherwise every cycle re-fetches the same growing window of DB rows.
func TestScheduler_NonLeaderAdvancesCursors(t *testing.T) {
	jobRepo := &testJobRepository{
		updatedRuns: []database.Run{
			{
				RunID:     leasedJob.LatestRun().Id(),
				JobID:     leasedJob.Id(),
				JobSet:    "testJobSet",
				Executor:  "testExecutor",
				Succeeded: true,
				Serial:    1,
			},
		},
	}
	testClock := clock.NewFakeClock(time.Now())
	publisher := &testPublisher{}
	clusterRepo := &testExecutorRepository{
		updateTimes: map[string]time.Time{"testExecutor": testClock.Now()},
	}
	leaderController := leaderelection.NewStandaloneLeaderController()
	sched, err := NewScheduler(
		testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		jobRepo,
		clusterRepo,
		runner.NewSyncSchedulingRunner(&testSchedulingAlgo{}),
		leaderController,
		publisher,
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
		&testQueueCache{},
		schedulerconfig.RetryPolicyConfig{},
		retry.NoopPolicyCache{},
		false,
	)
	require.NoError(t, err)
	sched.clock = testClock

	txn := sched.jobDb.WriteTxn()
	require.NoError(t, txn.Upsert([]*jobdb.Job{leasedJob}))
	txn.Commit()

	leaderController.SetToken(leaderelection.InvalidLeaderToken())

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()

	_, err = sched.cycle(ctx, false, leaderController.GetToken(), true, 1)
	require.NoError(t, err)

	assert.Equal(t, int64(1), sched.runsSerial, "non-leader cycle must advance runsSerial to consume the run update")
	assert.Empty(t, publisher.eventSequences, "non-leader must not publish any events")
}

func TestScheduler_AsyncRunner(t *testing.T) {
	tests := map[string]struct {
		initialJob             *jobdb.Job
		jobToSchedule          string
		shouldUpdateInitialJob bool
		scheduleErr            error
	}{
		"schedules a job": {
			initialJob:    queuedJob,
			jobToSchedule: queuedJob.Id(),
		},
		"schedules a job - job updated during scheduling": {
			initialJob:             queuedJob,
			jobToSchedule:          queuedJob.Id(),
			shouldUpdateInitialJob: true,
		},
		"handles error": {
			initialJob:    queuedJob,
			jobToSchedule: queuedJob.Id(),
			scheduleErr:   errors.New("scheduling error"),
		},
		"handles error - job updated during scheduling": {
			initialJob:             queuedJob,
			jobToSchedule:          queuedJob.Id(),
			shouldUpdateInitialJob: true,
			scheduleErr:            errors.New("scheduling error"),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			updatedPriority := queuedJob.Priority() + 100
			jobRepo := &testJobRepository{}
			testClock := clock.NewFakeClock(time.Now())
			clusterRepo := &testExecutorRepository{
				updateTimes: map[string]time.Time{"testExecutor": testClock.Now()},
			}
			publisher := newTestPublisher()
			algo := &testSchedulingAlgo{
				jobsToSchedule: []string{tc.jobToSchedule},
				err:            tc.scheduleErr,
			}

			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			asyncRunner := runner.NewAsyncSchedulingRunner(ctx, algo, jobDb)
			sched, err := NewScheduler(
				jobDb,
				jobRepo,
				clusterRepo,
				asyncRunner,
				leaderelection.NewStandaloneLeaderController(),
				publisher,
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
				&testQueueCache{},
				schedulerconfig.RetryPolicyConfig{},
				retry.NoopPolicyCache{},
				false,
			)
			require.NoError(t, err)
			sched.clock = testClock

			txn := sched.jobDb.WriteTxn()
			require.NoError(t, txn.Upsert([]*jobdb.Job{tc.initialJob}))
			txn.Commit()

			leasedEventType := fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunLeased{})

			// First cycle: no result is ready yet, should trigger scheduler to run
			schedulingAttempted, err := sched.cycle(ctx, false, sched.leaderController.GetToken(), true, 1)
			require.NoError(t, err)
			assert.False(t, schedulingAttempted)
			assert.Empty(t, publisher.eventSequences)

			// The Run loop triggers the next async run after a clean leader cycle;
			// this test drives cycle() directly, so trigger explicitly to model that.
			sched.runner.Trigger()

			// Wait for the background run triggered after the first cycle to produce a result.
			require.Eventually(t, func() bool {
				return asyncRunner.GetCurrentState() == runner.ResultReady
			}, 2*time.Second, 5*time.Millisecond, "expected the async runner to have result")

			// Update the job before we merge in the async result,
			//  so we can validate these updates are still present after the async state merging
			if tc.shouldUpdateInitialJob {
				updateTxn := sched.jobDb.WriteTxn()
				require.NoError(t, updateTxn.Upsert([]*jobdb.Job{updateTxn.GetById(queuedJob.Id()).WithPriority(updatedPriority)}))
				updateTxn.Commit()
			}

			// Second cycle: consumes the pending result
			schedulingAttempted, err = sched.cycle(ctx, false, sched.leaderController.GetToken(), true, 2)
			assert.True(t, schedulingAttempted)

			if tc.shouldUpdateInitialJob {
				updatedJob := jobDb.ReadTxn().GetById(queuedJob.Id())
				assert.Equal(t, updatedPriority, updatedJob.Priority())
			}

			if tc.scheduleErr != nil {
				assert.Error(t, err)
				assert.Empty(t, publisher.eventSequences)
				assert.True(t, sched.jobDb.ReadTxn().GetById(tc.initialJob.Id()).Queued())
			} else {
				assert.NoError(t, err)
				outstanding := map[string]map[string]eventDetails{
					leasedEventType: stringsToSetWithEventDetails([]string{tc.initialJob.Id()}),
				}
				require.NoError(t, subtractEventsFromOutstandingEventsByType(publisher.eventSequences, outstanding))
				assert.Empty(t, outstanding[leasedEventType], tc.initialJob.Id())
				assert.False(t, sched.jobDb.ReadTxn().GetById(tc.initialJob.Id()).Queued())
			}
		})
	}
}

func createAntiAffinity(t *testing.T, key string, values []string) *v1.Affinity {
	newAffinity := &v1.Affinity{}
	for _, value := range values {
		err := affinity.AddNodeAntiAffinity(newAffinity, key, value)
		assert.NoError(t, err)
	}
	return newAffinity
}

func subtractEventsFromOutstandingEventsByType(eventSequences []*armadaevents.EventSequence, outstandingEventsByType map[string]map[string]eventDetails) error {
	for _, eventSequence := range eventSequences {
		for _, event := range eventSequence.Events {
			jobId, err := armadaevents.JobIdFromEvent(event)
			if err != nil {
				return err
			}
			key := fmt.Sprintf("%T", event.Event)
			details, ok := outstandingEventsByType[key][jobId]
			if !ok {
				return errors.Errorf("received unexpected event for job %s: %T - %v", jobId, event.Event, event.Event)
			}

			if details.runId != "" {
				runId, err := RunIdFromEvent(event)
				if err != nil {
					return err
				}

				if runId != details.runId {
					return errors.Errorf("received expected event for job with unexpected runId %s: %T - %v", jobId, event.Event, event.Event)
				}
			}

			requestor := eventSequence.UserId
			switch e := event.Event.(type) {
			case *armadaevents.EventSequence_Event_CancelJob:
				requestor = e.CancelJob.Requestor
			case *armadaevents.EventSequence_Event_CancelledJob:
				requestor = e.CancelledJob.Requestor
			case *armadaevents.EventSequence_Event_ReprioritisedJob:
				requestor = e.ReprioritisedJob.Requestor
			case *armadaevents.EventSequence_Event_JobRunPreempted:
				requestor = e.JobRunPreempted.Requestor
			case *armadaevents.EventSequence_Event_JobRunCancelled:
				requestor = e.JobRunCancelled.Requestor
			}
			if details.requestor != "" && requestor != details.requestor {
				return errors.Errorf("received expected event for job %s with unexpected requestor %q: %T - %v", jobId, requestor, event.Event, event.Event)
			}

			delete(outstandingEventsByType[key], jobId)
		}
	}
	return nil
}

func RunIdFromEvent(event *armadaevents.EventSequence_Event) (string, error) {
	switch e := event.Event.(type) {
	case *armadaevents.EventSequence_Event_JobRunErrors:
		return e.JobRunErrors.RunId, nil
	case *armadaevents.EventSequence_Event_JobRunPreempted:
		return e.JobRunPreempted.PreemptedRunId, nil
	case *armadaevents.EventSequence_Event_JobRunCancelled:
		return e.JobRunCancelled.RunId, nil
	case *armadaevents.EventSequence_Event_JobRunStopRequested:
		return e.JobRunStopRequested.RunId, nil
	default:
		err := errors.WithStack(&armadaerrors.ErrInvalidArgument{
			Name:    "event.Event",
			Value:   e,
			Message: "event doesn't contain a jobId",
		})
		return "", err
	}
}

// Test running multiple scheduler cycles
func TestRun(t *testing.T) {
	// Test objects
	jobRepo := testJobRepository{numReceivedPartitions: 100}
	testClock := clock.NewFakeClock(time.Now())
	schedulingAlgo := &testSchedulingAlgo{}
	publisher := &testPublisher{}
	clusterRepo := &testExecutorRepository{}
	leaderController := leaderelection.NewStandaloneLeaderController()
	submitChecker := &testSubmitChecker{checkSuccess: true}
	gangValidator := &testGangValidator{validateSuccess: true}
	sched, err := NewScheduler(
		testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		&jobRepo,
		clusterRepo,
		runner.NewSyncSchedulingRunner(schedulingAlgo),
		leaderController,
		publisher,
		submitChecker,
		gangValidator,
		1*time.Second,
		15*time.Second,
		1*time.Hour,
		nil,
		maxNumberOfAttempts,
		nodeIdLabel,
		schedulerMetrics,
		pricing.NoopBidPriceProvider{},
		[]string{},
		&testQueueCache{},
		schedulerconfig.RetryPolicyConfig{},
		retry.NoopPolicyCache{},
		false,
	)
	require.NoError(t, err)
	sched.EnableAssertions()

	sched.clock = testClock

	ctx, cancel := armadacontext.WithCancel(armadacontext.Background())
	defer cancel()

	//nolint:errcheck
	go sched.Run(ctx)

	require.Eventually(t, testClock.HasWaiters, time.Second, time.Millisecond)

	// Function that runs a cycle and waits until it sees published messages
	fireCycle := func() {
		publisher.Reset()
		wg := sync.WaitGroup{}
		wg.Add(1)
		sched.onCycleCompleted = func() { wg.Done() }
		jobId := util.NewULID()
		jobRepo.updatedJobs = []database.Job{{JobID: jobId, Queue: "testQueue", Queued: true, Validated: true, SchedulingInfo: schedulingInfoBytes}}
		schedulingAlgo.jobsToSchedule = []string{jobId}
		testClock.Step(10 * time.Second)
		wg.Wait()
	}

	// fire a cycle and assert that we became leader and published
	fireCycle()
	assert.Equal(t, 1, len(publisher.eventSequences))
	assert.Equal(t, schedulingAlgo.NumberOfScheduleCalls(), 1)

	// invalidate our leadership: we should not publish
	leaderController.SetToken(leaderelection.InvalidLeaderToken())
	fireCycle()
	assert.Equal(t, 0, len(publisher.eventSequences))
	assert.Equal(t, schedulingAlgo.NumberOfScheduleCalls(), 1)

	// become master again: we should publish
	leaderController.SetToken(leaderelection.NewLeaderToken())
	fireCycle()
	assert.Equal(t, 1, len(publisher.eventSequences))
	assert.Equal(t, schedulingAlgo.NumberOfScheduleCalls(), 2)

	cancel()
}

// recordingRunner is a SchedulingRunner double that reports as async and counts
// Reset/Trigger calls, so tests can assert the scheduler drives the async
// lifecycle correctly. It never produces a result.
type recordingRunner struct {
	mu           sync.Mutex
	resetCalls   int
	triggerCalls int
}

func (r *recordingRunner) Trigger() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.triggerCalls++
	return true
}

func (r *recordingRunner) GetSchedulerResult(_ *armadacontext.Context, _ *jobdb.Txn) (*scheduling.SchedulerResult, error) {
	return nil, nil
}

func (r *recordingRunner) IsAsync() bool { return true }

func (r *recordingRunner) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.resetCalls++
}

func (r *recordingRunner) resets() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resetCalls
}

// TestRun_AsyncRunnerResetOnLeadershipChange verifies that the scheduler calls
// Reset() on the async runner every time it (re)acquires leadership. This is the
// mechanism that discards any run/result computed against pre-failover state, so
// it must fire on each become-leader transition — not just the first.
func TestRun_AsyncRunnerResetOnLeadershipChange(t *testing.T) {
	jobRepo := testJobRepository{numReceivedPartitions: 100}
	testClock := clock.NewFakeClock(time.Now())
	publisher := &testPublisher{}
	clusterRepo := &testExecutorRepository{}
	leaderController := leaderelection.NewStandaloneLeaderController()
	asyncRunner := &recordingRunner{}
	sched, err := NewScheduler(
		testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		&jobRepo,
		clusterRepo,
		asyncRunner,
		leaderController,
		publisher,
		&testSubmitChecker{checkSuccess: true},
		&testGangValidator{validateSuccess: true},
		1*time.Second,
		15*time.Second,
		1*time.Hour,
		nil,
		maxNumberOfAttempts,
		nodeIdLabel,
		schedulerMetrics,
		pricing.NoopBidPriceProvider{},
		[]string{},
		&testQueueCache{},
		schedulerconfig.RetryPolicyConfig{},
		retry.NoopPolicyCache{},
		false,
	)
	require.NoError(t, err)
	sched.clock = testClock

	ctx, cancel := armadacontext.WithCancel(armadacontext.Background())
	defer cancel()

	//nolint:errcheck
	go sched.Run(ctx)
	require.Eventually(t, testClock.HasWaiters, time.Second, time.Millisecond)

	fireCycle := func() {
		wg := sync.WaitGroup{}
		wg.Add(1)
		sched.onCycleCompleted = func() { wg.Done() }
		testClock.Step(10 * time.Second)
		wg.Wait()
	}

	// First cycle: we start as leader, so this is a become-leader transition.
	fireCycle()
	assert.Equal(t, 1, asyncRunner.resets(), "Reset should fire on the initial become-leader transition")

	// Lose leadership: no further Reset while we remain a non-leader.
	leaderController.SetToken(leaderelection.InvalidLeaderToken())
	fireCycle()
	assert.Equal(t, 1, asyncRunner.resets(), "Reset must not fire while not leader")

	// Regain leadership: Reset must fire again to discard pre-failover state.
	leaderController.SetToken(leaderelection.NewLeaderToken())
	fireCycle()
	assert.Equal(t, 2, asyncRunner.resets(), "Reset should fire again on re-acquiring leadership")

	// Staying leader across cycles must not Reset repeatedly.
	fireCycle()
	assert.Equal(t, 2, asyncRunner.resets(), "Reset must not fire while leadership is unchanged")
}

// Test job pricing data is updated through subsequent scheduling rounds
func TestJobPriceUpdates(t *testing.T) {
	queuedJob := database.Job{JobID: util.NewULID(), Queue: "testQueue", Queued: true, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: schedulingInfoBytes, PriceBand: 2}
	runningJob := database.Job{JobID: util.NewULID(), Queue: "testQueue", Queued: false, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: schedulingInfoBytes, PriceBand: 2}
	queuedJobNoPricingInfo := database.Job{JobID: util.NewULID(), Queue: "testQueue2", Queued: true, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: schedulingInfoBytes, PriceBand: 2}
	runningJobNoPricingInfo := database.Job{JobID: util.NewULID(), Queue: "testQueue2", Queued: false, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: schedulingInfoBytes, PriceBand: 2}
	queuedPreemptibleJob := database.Job{JobID: util.NewULID(), Queue: "testQueue", Queued: true, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: preemptibleSchedulingInfoBytes, PriceBand: 2}
	runningPreemptibleJob := database.Job{JobID: util.NewULID(), Queue: "testQueue", Queued: false, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: preemptibleSchedulingInfoBytes, PriceBand: 2}
	queuedPreemptibleJobNoPricingInfo := database.Job{JobID: util.NewULID(), Queue: "testQueue2", Queued: true, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: preemptibleSchedulingInfoBytes, PriceBand: 2}
	runningPreemptibleJobNoPricingInfo := database.Job{JobID: util.NewULID(), Queue: "testQueue2", Queued: false, Validated: true, Pools: []string{testfixtures.TestPool}, SchedulingInfo: preemptibleSchedulingInfoBytes, PriceBand: 2}
	jobWithoutMarketDrivenPools := database.Job{JobID: util.NewULID(), Queue: "testQueue", Queued: true, Validated: true, Pools: []string{"other"}, SchedulingInfo: schedulingInfoBytes}

	expectedInitialBid := map[string]pricing.Bid{testfixtures.TestPool: {QueuedBid: 2, RunningBid: 2}}
	expectedUpdatedBid := map[string]pricing.Bid{testfixtures.TestPool: {QueuedBid: 3, RunningBid: 3}}

	// Test runs for 3 rounds
	// - 1. Run as leader
	// - 2. Run as follower, prices updated
	// - 3. Run as leader
	tests := map[string]struct {
		marketDrivenPools             []string
		initialJob                    database.Job
		expectedNumberOfProviderCalls []int
		expectedJobBid                []map[string]pricing.Bid
		expectedJobBidPrice           []float64
	}{
		"no market driven pools": {
			// No market driven pools, so prices shouldn't be getting updated
			marketDrivenPools:             []string{},
			initialJob:                    queuedJob,
			expectedNumberOfProviderCalls: []int{0, 0, 0},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{0, 0, 0},
		},
		"job with no market driven pools": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    jobWithoutMarketDrivenPools,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{0, 0, 0},
		},
		"non-preemptible queued job": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    queuedJob,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{expectedInitialBid, expectedInitialBid, expectedUpdatedBid},
			expectedJobBidPrice:           []float64{2, 2, 3},
		},
		"non-preemptible running job": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    runningJob,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{expectedInitialBid, expectedInitialBid, expectedUpdatedBid},
			expectedJobBidPrice:           []float64{pricing.NonPreemptibleRunningPrice, pricing.NonPreemptibleRunningPrice, pricing.NonPreemptibleRunningPrice},
		},
		"non-preemptible queued job with no pricing info": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    queuedJobNoPricingInfo,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{0, 0, 0},
		},
		"non-preemptible running job with no pricing info": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    runningJobNoPricingInfo,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{pricing.NonPreemptibleRunningPrice, pricing.NonPreemptibleRunningPrice, pricing.NonPreemptibleRunningPrice},
		},
		"preemptible queued job": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    queuedPreemptibleJob,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{expectedInitialBid, expectedInitialBid, expectedUpdatedBid},
			expectedJobBidPrice:           []float64{2, 2, 3},
		},
		"preemptible running job": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    runningPreemptibleJob,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{expectedInitialBid, expectedInitialBid, expectedUpdatedBid},
			expectedJobBidPrice:           []float64{2, 2, 3},
		},
		"preemptible queued job - no pricing info": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    queuedPreemptibleJobNoPricingInfo,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{0, 0, 0},
		},
		"preemptible running job - no pricing info": {
			marketDrivenPools:             []string{testfixtures.TestPool},
			initialJob:                    runningPreemptibleJobNoPricingInfo,
			expectedNumberOfProviderCalls: []int{1, 1, 2},
			expectedJobBid:                []map[string]pricing.Bid{{}, {}, {}},
			expectedJobBidPrice:           []float64{0, 0, 0},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// Test objects
			key := pricing.PriceKey{Queue: "testQueue", Band: bidstore.PriceBand_PRICE_BAND_B}
			bid := func(q, r float64) map[string]pricing.Bid {
				return map[string]pricing.Bid{"testPool": {QueuedBid: q, RunningBid: r}}
			}
			snapshot1 := pricing.BidPriceSnapshot{Id: uuid.New(), Bids: map[pricing.PriceKey]map[string]pricing.Bid{key: bid(2, 2)}}
			snapshot2 := pricing.BidPriceSnapshot{Id: uuid.New(), Bids: map[pricing.PriceKey]map[string]pricing.Bid{key: bid(3, 3)}}

			jobDb := testfixtures.NewJobDb(testfixtures.TestResourceListFactory)
			jobRepo := testJobRepository{numReceivedPartitions: 100}
			testClock := clock.NewFakeClock(time.Now())
			schedulingAlgo := &testSchedulingAlgo{}
			publisher := &testPublisher{}
			priceProvider := &testBidPriceProvider{
				currentSnapshot: snapshot1,
			}
			clusterRepo := &testExecutorRepository{}
			leaderController := leaderelection.NewStandaloneLeaderController()
			submitChecker := &testSubmitChecker{checkSuccess: true}
			gangValidator := &testGangValidator{validateSuccess: true}
			sched, err := NewScheduler(
				jobDb,
				&jobRepo,
				clusterRepo,
				runner.NewSyncSchedulingRunner(schedulingAlgo),
				leaderController,
				publisher,
				submitChecker,
				gangValidator,
				1*time.Second,
				15*time.Second,
				1*time.Hour,
				nil,
				maxNumberOfAttempts,
				nodeIdLabel,
				schedulerMetrics,
				priceProvider,
				tc.marketDrivenPools,
				&testQueueCache{},
				schedulerconfig.RetryPolicyConfig{},
				retry.NoopPolicyCache{},
				false,
			)
			require.NoError(t, err)

			sched.clock = testClock

			ctx, cancel := armadacontext.WithCancel(armadacontext.Background())
			defer cancel()
			jobRepo.initialJobs = []database.Job{tc.initialJob}

			//nolint:errcheck
			go sched.Run(ctx)

			require.Eventually(t, testClock.HasWaiters, time.Second, time.Millisecond)

			// Function that runs a cycle and waits until it sees published messages
			fireCycle := func() {
				publisher.Reset()
				wg := sync.WaitGroup{}
				wg.Add(1)
				sched.onCycleCompleted = func() { wg.Done() }
				testClock.Step(10 * time.Second)
				wg.Wait()
			}

			// fire a cycle and assert that we became leader and published
			fireCycle()
			currentJob := jobDb.ReadTxn().GetById(tc.initialJob.JobID)
			assert.NotNil(t, currentJob)
			assert.Equal(t, tc.expectedJobBid[0], currentJob.GetAllBidPrices())
			assert.Equal(t, tc.expectedJobBidPrice[0], currentJob.GetBidPrice(testfixtures.TestPool))
			assert.Equal(t, priceProvider.numberOfCalls, tc.expectedNumberOfProviderCalls[0])
			if len(tc.marketDrivenPools) > 0 {
				assert.Equal(t, jobDb.ReadTxn().GetBidPriceSnapshot().Id, snapshot1.Id)
			} else {
				assert.Nil(t, jobDb.ReadTxn().GetBidPriceSnapshot())
			}

			// invalidate our leadership: we shouldn't update prices
			leaderController.SetToken(leaderelection.InvalidLeaderToken())
			priceProvider.currentSnapshot = snapshot2
			fireCycle()
			currentJob = jobDb.ReadTxn().GetById(tc.initialJob.JobID)
			assert.NotNil(t, currentJob)
			assert.Equal(t, tc.expectedJobBid[1], currentJob.GetAllBidPrices())
			assert.Equal(t, tc.expectedJobBidPrice[1], currentJob.GetBidPrice(testfixtures.TestPool))
			assert.Equal(t, priceProvider.numberOfCalls, tc.expectedNumberOfProviderCalls[1])
			if len(tc.marketDrivenPools) > 0 {
				assert.Equal(t, jobDb.ReadTxn().GetBidPriceSnapshot().Id, snapshot1.Id)
			} else {
				assert.Nil(t, jobDb.ReadTxn().GetBidPriceSnapshot())
			}

			// become master again: we should update prices
			leaderController.SetToken(leaderelection.NewLeaderToken())
			fireCycle()
			currentJob = jobDb.ReadTxn().GetById(tc.initialJob.JobID)
			assert.NotNil(t, currentJob)
			assert.Equal(t, tc.expectedJobBid[2], currentJob.GetAllBidPrices())
			assert.Equal(t, tc.expectedJobBidPrice[2], currentJob.GetBidPrice(testfixtures.TestPool))
			assert.Equal(t, priceProvider.numberOfCalls, tc.expectedNumberOfProviderCalls[2])
			if len(tc.marketDrivenPools) > 0 {
				assert.Equal(t, jobDb.ReadTxn().GetBidPriceSnapshot().Id, snapshot2.Id)
			} else {
				assert.Nil(t, jobDb.ReadTxn().GetBidPriceSnapshot())
			}

			cancel()
		})
	}
}

func TestScheduler_TestSyncInitialState(t *testing.T) {
	var maxJobSerial int64 = 5
	var maxRunSerial int64 = 3
	tests := map[string]struct {
		jobRepo                  *testJobRepository
		expectedInitialJobs      []*jobdb.Job
		expectedInitialJobDbIds  []string
		expectedJobsSerial       int64
		expectedRunsSerial       int64
		expectedInitialJobSerial int64
		expectedInitialRunSerial int64
	}{
		"empty db": {
			jobRepo:                  &testJobRepository{},
			expectedInitialJobs:      []*jobdb.Job{},
			expectedInitialJobDbIds:  []string{},
			expectedJobsSerial:       -1,
			expectedRunsSerial:       -1,
			expectedInitialJobSerial: -1,
			expectedInitialRunSerial: -1,
		},
		"no initial jobs": {
			jobRepo: &testJobRepository{
				maxJobSerial: &maxJobSerial,
				maxRunSerial: &maxRunSerial,
			},
			expectedInitialJobs:      []*jobdb.Job{},
			expectedInitialJobDbIds:  []string{},
			expectedJobsSerial:       5,
			expectedRunsSerial:       3,
			expectedInitialJobSerial: 5,
			expectedInitialRunSerial: 3,
		},
		"initial jobs are present": {
			jobRepo: &testJobRepository{
				initialJobs: []database.Job{
					{
						JobID:          queuedJob.Id(),
						JobSet:         queuedJob.Jobset(),
						Queue:          queuedJob.Queue(),
						Queued:         false,
						QueuedVersion:  1,
						Priority:       int64(queuedJob.Priority()),
						SchedulingInfo: schedulingInfoBytes,
						Serial:         1,
						Validated:      true,
						Submitted:      1,
						PriceBand:      3,
					},
				},
				initialRuns: []database.Run{
					{
						RunID:    leasedJob.LatestRun().Id(),
						JobID:    queuedJob.Id(),
						JobSet:   queuedJob.Jobset(),
						Executor: "test-executor",
						Node:     "test-node",
						Created:  123,
						ScheduledAtPriority: func() *int32 {
							scheduledAtPriority := int32(5)
							return &scheduledAtPriority
						}(),
						Serial: 1,
					},
				},
				maxJobSerial: &maxJobSerial,
				maxRunSerial: &maxRunSerial,
			},
			expectedInitialJobs: []*jobdb.Job{
				queuedJob.WithUpdatedRun(
					testfixtures.JobDb.CreateRun(
						leasedJob.LatestRun().Id(),
						queuedJob.Id(),
						123,
						"test-executor",
						"test-executor-test-node",
						"test-node",
						"pool",
						pointer.Int32(5),
						false,
						false,
						false,
						false,
						nil,
						false,
						false,
						false,
						false,
						nil,
						nil,
						nil,
						nil,
						nil,
						false,
						false,
					),
				).WithQueued(false).WithQueuedVersion(1).WithPriceBand(bidstore.PriceBand_PRICE_BAND_C),
			},
			expectedInitialJobDbIds: []string{queuedJob.Id()},
			expectedJobsSerial:      1,
			expectedRunsSerial:      1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// Test objects
			schedulingAlgo := &testSchedulingAlgo{}
			publisher := &testPublisher{}
			clusterRepo := &testExecutorRepository{}
			leaderController := leaderelection.NewStandaloneLeaderController()
			sched, err := NewScheduler(
				testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
				tc.jobRepo,
				clusterRepo,
				runner.NewSyncSchedulingRunner(schedulingAlgo),
				leaderController,
				publisher,
				nil,
				nil,
				1*time.Second,
				5*time.Second,
				1*time.Hour,
				nil,
				maxNumberOfAttempts,
				nodeIdLabel,
				schedulerMetrics,
				pricing.NoopBidPriceProvider{},
				[]string{},
				&testQueueCache{},
				schedulerconfig.RetryPolicyConfig{},
				retry.NoopPolicyCache{},
				false,
			)
			require.NoError(t, err)
			sched.EnableAssertions()

			// The SchedulingKeyGenerator embedded in the jobDb has some randomness,
			// which must be consistent within tests.
			sched.jobDb = testfixtures.NewJobDb(testfixtures.TestResourceListFactory)

			initialJobs, _, newJobsSerial, newRunsSerial, err := sched.syncState(ctx, true)
			require.NoError(t, err)
			sched.jobsSerial = newJobsSerial
			sched.runsSerial = newRunsSerial

			expectedJobDb := testfixtures.NewJobDbWithJobs(tc.expectedInitialJobs)
			actualJobDb := testfixtures.NewJobDbWithJobs(initialJobs)
			assert.NoError(t, expectedJobDb.ReadTxn().AssertEqual(actualJobDb.ReadTxn()))
			allDbJobs := sched.jobDb.ReadTxn().GetAll()

			expectedIds := stringSet(tc.expectedInitialJobDbIds)
			require.Equal(t, len(tc.expectedInitialJobDbIds), len(allDbJobs))
			for _, job := range allDbJobs {
				_, ok := expectedIds[job.Id()]
				assert.True(t, ok)
			}

			require.Equal(t, tc.expectedJobsSerial, sched.jobsSerial)
			require.Equal(t, tc.expectedRunsSerial, sched.runsSerial)
		})
	}
}

func TestScheduler_TestSyncState(t *testing.T) {
	tests := map[string]struct {
		initialJobs         []*jobdb.Job   // jobs in the jobdb at the start of the cycle
		jobUpdates          []database.Job // job updates from the database
		runUpdates          []database.Run // run updates from the database
		expectedUpdatedJobs []*jobdb.Job
		expectedJobDbIds    []string
	}{
		"insert job": {
			jobUpdates: []database.Job{
				{
					JobID:          queuedJob.Id(),
					JobSet:         queuedJob.Jobset(),
					Queue:          queuedJob.Queue(),
					Submitted:      queuedJob.Created(),
					Queued:         true,
					QueuedVersion:  0,
					Priority:       int64(queuedJob.Priority()),
					SchedulingInfo: schedulingInfoBytes,
					Serial:         1,
					Validated:      true,
				},
			},
			expectedUpdatedJobs: []*jobdb.Job{queuedJob},
			expectedJobDbIds:    []string{queuedJob.Id()},
		},
		"insert job that already exists": {
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:          queuedJob.Id(),
					JobSet:         queuedJob.Jobset(),
					Queue:          queuedJob.Queue(),
					Submitted:      queuedJob.Created(),
					Priority:       int64(queuedJob.Priority()),
					SchedulingInfo: schedulingInfoBytes,
					Serial:         1,
				},
			},
			expectedUpdatedJobs: []*jobdb.Job{queuedJob},
			expectedJobDbIds:    []string{queuedJob.Id()},
		},
		"add job run": {
			initialJobs: []*jobdb.Job{queuedJob},
			jobUpdates: []database.Job{
				{
					JobID:          queuedJob.Id(),
					JobSet:         queuedJob.Jobset(),
					Queue:          queuedJob.Queue(),
					Queued:         false,
					QueuedVersion:  2,
					Priority:       int64(queuedJob.Priority()),
					SchedulingInfo: schedulingInfoBytes,
					Serial:         2,
				},
			},
			runUpdates: []database.Run{
				{
					RunID:    leasedJob.LatestRun().Id(),
					JobID:    queuedJob.Id(),
					JobSet:   queuedJob.Jobset(),
					Executor: "test-executor",
					Node:     "test-node",
					Created:  123,
					ScheduledAtPriority: func() *int32 {
						scheduledAtPriority := int32(5)
						return &scheduledAtPriority
					}(),
				},
			},
			expectedUpdatedJobs: []*jobdb.Job{
				queuedJob.WithUpdatedRun(
					testfixtures.JobDb.CreateRun(
						leasedJob.LatestRun().Id(),
						queuedJob.Id(),
						123,
						"test-executor",
						"test-executor-test-node",
						"test-node",
						"pool",
						pointer.Int32(5),
						false,
						false,
						false,
						false,
						nil,
						false,
						false,
						false,
						false,
						nil,
						nil,
						nil,
						nil,
						nil,
						false,
						false,
					),
				).WithQueued(false).WithQueuedVersion(2),
			},
			expectedJobDbIds: []string{queuedJob.Id()},
		},
		"job succeeded": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:          leasedJob.Id(),
					JobSet:         leasedJob.Jobset(),
					Queue:          leasedJob.Queue(),
					Submitted:      leasedJob.Created(),
					Priority:       int64(leasedJob.Priority()),
					SchedulingInfo: schedulingInfoBytes,
					Succeeded:      true,
					Serial:         1,
				},
			},
			runUpdates: []database.Run{
				{
					RunID:     leasedJob.LatestRun().Id(),
					JobID:     leasedJob.LatestRun().JobId(),
					JobSet:    leasedJob.Jobset(),
					Succeeded: true,
				},
			},
			expectedUpdatedJobs: []*jobdb.Job{leasedJob.
				WithUpdatedRun(leasedJob.LatestRun().WithSucceeded(true)).
				WithSucceeded(true)},
			expectedJobDbIds: []string{},
		},
		"job requeued": {
			initialJobs: []*jobdb.Job{leasedJob},
			jobUpdates: []database.Job{
				{
					JobID:                 leasedJob.Id(),
					JobSet:                leasedJob.Jobset(),
					Queue:                 leasedJob.Queue(),
					Submitted:             leasedJob.Created(),
					Queued:                true,
					QueuedVersion:         3,
					Priority:              int64(leasedJob.Priority()),
					SchedulingInfo:        updatedSchedulingInfoBytes,
					SchedulingInfoVersion: int32(updatedSchedulingInfo.Version),
					Serial:                1,
				},
			},
			expectedUpdatedJobs: []*jobdb.Job{
				jobdb.JobWithJobSchedulingInfo(leasedJob, toInternalSchedulingInfo(updatedSchedulingInfo)).
					WithQueued(true).
					WithQueuedVersion(3),
			},
			expectedJobDbIds: []string{leasedJob.Id()},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			// Test objects
			jobRepo := &testJobRepository{
				updatedJobs: tc.jobUpdates,
				updatedRuns: tc.runUpdates,
			}
			schedulingAlgo := &testSchedulingAlgo{}
			publisher := &testPublisher{}
			clusterRepo := &testExecutorRepository{}
			leaderController := leaderelection.NewStandaloneLeaderController()
			sched, err := NewScheduler(
				testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
				jobRepo,
				clusterRepo,
				runner.NewSyncSchedulingRunner(schedulingAlgo),
				leaderController,
				publisher,
				nil,
				nil,
				1*time.Second,
				5*time.Second,
				1*time.Hour,
				nil,
				maxNumberOfAttempts,
				nodeIdLabel,
				schedulerMetrics,
				pricing.NoopBidPriceProvider{},
				[]string{},
				&testQueueCache{},
				schedulerconfig.RetryPolicyConfig{},
				retry.NoopPolicyCache{},
				false,
			)
			require.NoError(t, err)
			sched.EnableAssertions()

			// The SchedulingKeyGenerator embedded in the jobDb has some randomness,
			// which must be consistent within tests.
			sched.jobDb = testfixtures.NewJobDb(testfixtures.TestResourceListFactory)

			// insert initial jobs
			txn := sched.jobDb.WriteTxn()
			err = txn.Upsert(tc.initialJobs)
			require.NoError(t, err)
			txn.Commit()

			updatedJobs, _, _, _, err := sched.syncState(ctx, false)
			require.NoError(t, err)

			expectedJobDb := testfixtures.NewJobDbWithJobs(tc.expectedUpdatedJobs)
			actualJobDb := testfixtures.NewJobDbWithJobs(updatedJobs)
			assert.NoError(t, expectedJobDb.ReadTxn().AssertEqual(actualJobDb.ReadTxn()))
			allDbJobs := sched.jobDb.ReadTxn().GetAll()

			expectedIds := stringSet(tc.expectedJobDbIds)
			require.Equal(t, len(tc.expectedJobDbIds), len(allDbJobs))
			for _, job := range allDbJobs {
				_, ok := expectedIds[job.Id()]
				assert.True(t, ok)
			}
		})
	}
}

type testGangValidator struct {
	validateSuccess bool
}

func (t *testGangValidator) Validate(txn *jobdb.Txn, jobs []*jobdb.Job) ([]*invalidGangJobDetails, error) {
	if t.validateSuccess {
		return nil, nil
	}
	result := make([]*invalidGangJobDetails, 0, len(jobs))
	for _, job := range jobs {
		result = append(result, &invalidGangJobDetails{jobId: job.Id(), reason: "invalid"})
	}
	return result, nil
}

type testSubmitChecker struct {
	checkSuccess bool
}

func (t *testSubmitChecker) Check(_ *armadacontext.Context, jobs []*jobdb.Job) (map[string]schedulingResult, map[string]time.Duration, error) {
	result := make(map[string]schedulingResult)
	for _, job := range jobs {
		if t.checkSuccess {
			result[job.Id()] = schedulingResult{isSchedulable: true}
		} else {
			result[job.Id()] = schedulingResult{isSchedulable: false, reason: "job not schedulable"}
		}
	}
	return result, nil, nil
}

type testQueueCache struct {
	queues      []*api.Queue
	shouldError bool
}

func (t *testQueueCache) GetAll(_ *armadacontext.Context) ([]*api.Queue, error) {
	if t.shouldError {
		return nil, fmt.Errorf("queue cache error")
	}
	return t.queues, nil
}

// Test implementations of the interfaces needed by the Scheduler
type testJobRepository struct {
	initialJobs           []database.Job
	initialRuns           []database.Run
	updatedJobs           []database.Job
	updatedRuns           []database.Run
	errors                map[string]*armadaevents.Error
	shouldError           bool
	numReceivedPartitions uint32
	maxJobSerial          *int64
	maxRunSerial          *int64
}

func (t *testJobRepository) CheckExecutorRuns(ctx *armadacontext.Context, executor string, runIds []string) (*database.ExecutorRunCheck, error) {
	// TODO implement me
	panic("implement me")
}

func (t *testJobRepository) FetchJobRunLeases(ctx *armadacontext.Context, executor string, maxResults uint, excludedRunIds []string) ([]*database.JobRunLease, error) {
	// TODO implement me
	panic("implement me")
}

func (t *testJobRepository) FetchJobUpdates(ctx *armadacontext.Context, jobSerial int64, jobRunSerial int64) ([]database.Job, []database.Run, error) {
	if t.shouldError {
		return nil, nil, errors.New("error fetching job updates")
	}
	return t.updatedJobs, t.updatedRuns, nil
}

func (t *testJobRepository) FetchJobRunErrors(ctx *armadacontext.Context, runIds []string) (map[string]*armadaevents.Error, error) {
	if t.shouldError {
		return nil, errors.New("error fetching job run errors")
	}
	return t.errors, nil
}

func (t *testJobRepository) CountReceivedPartitions(ctx *armadacontext.Context, groupId uuid.UUID) (uint32, error) {
	if t.shouldError {
		return 0, errors.New("error counting received partitions")
	}
	return t.numReceivedPartitions, nil
}

func (t *testJobRepository) FetchInitialJobs(ctx *armadacontext.Context) ([]database.Job, []database.Run, *int64, *int64, error) {
	if t.shouldError {
		return nil, nil, nil, nil, errors.New("error fetching job updates")
	}
	return t.initialJobs, t.initialRuns, t.maxJobSerial, t.maxRunSerial, nil
}

type testExecutorRepository struct {
	updateTimes map[string]time.Time
	shouldError bool
}

func (t testExecutorRepository) GetExecutors(ctx *armadacontext.Context) ([]*schedulerobjects.Executor, error) {
	panic("not implemented")
}

func (t testExecutorRepository) GetExecutorSettings(ctx *armadacontext.Context) ([]*schedulerobjects.ExecutorSettings, error) {
	panic("not implemented")
}

func (t testExecutorRepository) GetLastUpdateTimes(ctx *armadacontext.Context) (map[string]time.Time, error) {
	if t.shouldError {
		return nil, errors.New("error getting last update time")
	}
	return t.updateTimes, nil
}

func (t testExecutorRepository) StoreExecutor(ctx *armadacontext.Context, executor *schedulerobjects.Executor) error {
	panic("not implemented")
}

type testSchedulingAlgo struct {
	numberOfScheduleCalls            atomic.Int64
	jobsToPreempt                    []string
	jobsToSchedule                   []string
	jobsToFailDueToReconciliation    []string
	jobsToPreemptDueToReconciliation []string
	err                              error
	// If true, preempted jobs get a stop request on their latest run instead of failing.
	awaitPodTermination bool
	// Set to true to indicate that preemption/scheduling/failure decisions have been persisted.
	// Until persisted is set to true, the same jobs are preempted/scheduled/failed on every call.
	persisted bool
}

func (t *testSchedulingAlgo) Schedule(_ *armadacontext.Context, txn *jobdb.Txn) (*scheduling.SchedulerResult, error) {
	t.numberOfScheduleCalls.Add(1)
	if t.err != nil {
		return nil, t.err
	}
	if t.persisted {
		// Exit right away if decisions have already been persisted.
		return &scheduling.SchedulerResult{}, nil
	}
	preemptedJobs := make([]*jobdb.Job, 0, len(t.jobsToPreempt))
	scheduledJobs := make([]*jobdb.Job, 0, len(t.jobsToSchedule))
	failedDueToReconciliation := make([]*jobdb.Job, 0, len(t.jobsToFailDueToReconciliation))
	preemptedDueToReconciliation := make([]*jobdb.Job, 0, len(t.jobsToPreemptDueToReconciliation))
	for _, id := range t.jobsToPreempt {
		job := txn.GetById(id)
		if job == nil {
			return nil, errors.Errorf("was asked to preempt job %s but job does not exist", id)
		}
		if job.InTerminalState() {
			return nil, errors.Errorf("was asked to preempt job %s but job is in terminal state", id)
		}
		if job.Queued() {
			return nil, errors.Errorf("was asked to preempt job %s but job is still queued", job.Id())
		}
		run := job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to preempt job %s with no associated runs", job.Id())
		}
		if t.awaitPodTermination {
			job = job.WithUpdatedRun(run.WithStopRequest(preemptionStopRequest))
		} else {
			job = job.WithUpdatedRun(run.WithRunning(false).WithFailed(true)).WithQueued(false).WithFailed(true)
		}
		preemptedJobs = append(preemptedJobs, job)
	}
	if err := txn.Upsert(preemptedJobs); err != nil {
		return nil, err
	}

	for _, id := range t.jobsToSchedule {
		job := txn.GetById(id)
		if job == nil {
			return nil, errors.Errorf("was asked to lease %s but job does not exist", id)
		}
		if !job.Queued() {
			return nil, errors.Errorf("was asked to lease %s but job is not queued", job.Id())
		}
		job = job.WithQueuedVersion(job.QueuedVersion()+1).WithQueued(false).WithNewRun(
			testExecutor,
			testNodeId,
			testNode,
			testPool,
			job.PriorityClass().Priority,
		)
		scheduledJobs = append(scheduledJobs, job)
	}
	if err := txn.Upsert(scheduledJobs); err != nil {
		return nil, err
	}

	for _, id := range t.jobsToFailDueToReconciliation {
		job := txn.GetById(id)
		if job == nil {
			return nil, errors.Errorf("was asked to fail %s but job does not exist", id)
		}
		if job.InTerminalState() {
			return nil, errors.Errorf("was asked to fail job %s but job is in terminal state", id)
		}
		if job.Queued() {
			return nil, errors.Errorf("was asked to fail job %s but job is still queued", job.Id())
		}
		if run := job.LatestRun(); run != nil {
			job = job.WithUpdatedRun(run.WithRunning(false).WithFailed(true))
		} else {
			return nil, errors.Errorf("attempting to fail job %s with no associated runs", job.Id())
		}
		job = job.WithQueued(false).WithFailed(true)
		failedDueToReconciliation = append(failedDueToReconciliation, job)
	}
	if err := txn.Upsert(failedDueToReconciliation); err != nil {
		return nil, err
	}

	for _, id := range t.jobsToPreemptDueToReconciliation {
		job := txn.GetById(id)
		if job == nil {
			return nil, errors.Errorf("was asked to preempt %s but job does not exist", id)
		}
		if job.InTerminalState() {
			return nil, errors.Errorf("was asked to preempt job %s but job is in terminal state", id)
		}
		if job.Queued() {
			return nil, errors.Errorf("was asked to preempt job %s but job is still queued", job.Id())
		}
		run := job.LatestRun()
		if run == nil {
			return nil, errors.Errorf("attempting to preempt job %s with no associated runs", job.Id())
		}
		if t.awaitPodTermination {
			job = job.WithUpdatedRun(run.WithStopRequest(reconciliationStopRequest))
		} else {
			job = job.WithUpdatedRun(run.WithRunning(false).WithFailed(true)).WithQueued(false).WithFailed(true)
		}
		preemptedDueToReconciliation = append(preemptedDueToReconciliation, job)
	}
	if err := txn.Upsert(preemptedDueToReconciliation); err != nil {
		return nil, err
	}
	return NewSchedulerResultForTest(preemptedJobs, scheduledJobs, failedDueToReconciliation, preemptedDueToReconciliation), nil
}

func (t *testSchedulingAlgo) NumberOfScheduleCalls() int {
	return int(t.numberOfScheduleCalls.Load())
}

func (t *testSchedulingAlgo) Persist() {
	if t.NumberOfScheduleCalls() == 0 {
		// Nothing to persist if there have been no calls to schedule.
		return
	}
	t.persisted = true
	return
}

func NewSchedulerResultForTest[S ~[]T, T *jobdb.Job](
	preemptedJobs S,
	scheduledJobs S,
	failedReconciliationJobs S,
	preemptedReconciliationJobs S,
) *scheduling.SchedulerResult {
	return &scheduling.SchedulerResult{
		PoolResults: []*scheduling.PoolSchedulingResult{
			{
				SchedulingResult: &scheduling.SchedulingResult{
					PreemptedJobs:     schedulercontext.JobSchedulingContextsFromJobs(preemptedJobs),
					ScheduledJobs:     schedulercontext.JobSchedulingContextsFromJobs(scheduledJobs),
					SchedulingContext: &schedulercontext.SchedulingContext{PriorityClasses: testfixtures.TestPriorityClasses},
				},
				ReconciliationResult: &scheduling.ReconciliationResult{
					FailedJobs:    FailedReconciliationResultFromJobs(failedReconciliationJobs, "reconciliation failure"),
					PreemptedJobs: FailedReconciliationResultFromJobs(preemptedReconciliationJobs, "reconciliation failure"),
				},
			},
		},
	}
}

func FailedReconciliationResultFromJobs[J *jobdb.Job](jobs []J, reason string) []*scheduling.FailedReconciliationResult {
	results := make([]*scheduling.FailedReconciliationResult, 0, len(jobs))
	for _, job := range jobs {
		results = append(results, &scheduling.FailedReconciliationResult{
			Job:    job,
			Reason: reason,
		})
	}
	return results
}

type testBidPriceProvider struct {
	numberOfCalls   int
	currentSnapshot pricing.BidPriceSnapshot
}

func (t *testBidPriceProvider) GetBidPrices(ctx *armadacontext.Context) (pricing.BidPriceSnapshot, error) {
	t.numberOfCalls++
	return t.currentSnapshot, nil
}

type testPublisher struct {
	i              int
	eventSequences []*armadaevents.EventSequence
	shouldError    bool
}

func newTestPublisher() *testPublisher {
	// Initialise with an empty slice to make require.Equal comparison with an initialised slice work.
	return &testPublisher{eventSequences: make([]*armadaevents.EventSequence, 0)}
}

func (t *testPublisher) PublishMessages(_ *armadacontext.Context, events []*armadaevents.EventSequence, shouldPublish func() bool) error {
	if t.shouldError {
		return errors.New("testPublisher error")
	}
	if shouldPublish() {
		t.eventSequences = append(t.eventSequences, events...)
	}
	return nil
}

func (t *testPublisher) ReadAll() []*armadaevents.EventSequence {
	if len(t.eventSequences) == 0 {
		return nil
	}
	rv := t.eventSequences[t.i:len(t.eventSequences)]
	t.i += len(rv)
	return rv
}

func (t *testPublisher) Reset() {
	t.eventSequences = nil
}

func (t *testPublisher) PublishMarkers(ctx *armadacontext.Context, groupId uuid.UUID) (uint32, error) {
	return 100, nil
}

func stringSet(src []string) map[string]bool {
	set := make(map[string]bool, len(src))
	for _, s := range src {
		set[s] = true
	}
	return set
}

type eventDetails struct {
	runId     string
	requestor string
}

func stringsToSetWithEventDetails(src []string) map[string]eventDetails {
	set := make(map[string]eventDetails, len(src))
	for _, s := range src {
		set[s] = eventDetails{}
	}
	return set
}

func stringsToSetWithRequestorEventDetails(src []string, requestors map[string]string) map[string]eventDetails {
	set := make(map[string]eventDetails, len(src))
	for _, s := range src {
		set[s] = eventDetails{requestor: requestors[s]}
	}
	return set
}

func jobRunIdToSetWithEventDetails(src []jobRunId) map[string]eventDetails {
	set := make(map[string]eventDetails, len(src))
	for _, s := range src {
		set[s.jobId] = eventDetails{runId: s.runId}
	}
	return set
}

var (
	queuedJobA = &database.Job{
		JobID:                 util.NewULID(),
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Queued:                true,
		QueuedVersion:         0,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	queuedJobWithFailFastA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Queued:                true,
		QueuedVersion:         0,
		SchedulingInfo:        failFastSchedulingInfoBytes,
		SchedulingInfoVersion: int32(failFastSchedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	queuedJobWithUpdatedPriorityA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Queued:                true,
		QueuedVersion:         0,
		SchedulingInfo:        schedulingInfoWithUpdatedPriorityBytes,
		SchedulingInfoVersion: int32(schedulingInfoWithUpdatedPriority.Version),
		Validated:             true,
		Serial:                1,
	}
	runningJobA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		QueuedVersion:         1,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	failedJobA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Failed:                true,
		QueuedVersion:         0,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	cancelledJobA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Cancelled:             true,
		QueuedVersion:         0,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	cancelRequestedJobA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Queued:                true,
		CancelRequested:       true,
		CancelUser:            pointer.String("cancel-user-a"),
		QueuedVersion:         0,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	cancelByJobSetRequestedJobA = &database.Job{
		JobID:                   queuedJobA.JobID,
		JobSet:                  "testJobSet",
		Queue:                   "testQueue",
		Queued:                  true,
		CancelByJobsetRequested: true,
		CancelUser:              pointer.String("cancel-user-a"),
		QueuedVersion:           0,
		SchedulingInfo:          schedulingInfoBytes,
		SchedulingInfoVersion:   int32(schedulingInfo.Version),
		Validated:               true,
		Serial:                  0,
	}
	runningCancelRequestedJobA = &database.Job{
		JobID:                 queuedJobA.JobID,
		JobSet:                "testJobSet",
		Queue:                 "testQueue",
		Queued:                false,
		CancelRequested:       true,
		CancelUser:            pointer.String("cancel-user-a"),
		QueuedVersion:         1,
		SchedulingInfo:        schedulingInfoBytes,
		SchedulingInfoVersion: int32(schedulingInfo.Version),
		Validated:             true,
		Serial:                0,
	}
	runningCancelByJobSetRequestedJobA = &database.Job{
		JobID:                   queuedJobA.JobID,
		JobSet:                  "testJobSet",
		Queue:                   "testQueue",
		CancelByJobsetRequested: true,
		CancelUser:              pointer.String("cancel-user-a"),
		QueuedVersion:           1,
		SchedulingInfo:          schedulingInfoBytes,
		SchedulingInfoVersion:   int32(schedulingInfo.Version),
		Validated:               true,
		Serial:                  0,
	}
	newRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		RunAttempted:        true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
	runningRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		Pending:             true,
		Running:             true,
		RunAttempted:        true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
	successfulRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		Succeeded:           true,
		RunAttempted:        true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
	failedAttemptedRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		Failed:              true,
		RunAttempted:        true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
	failedRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		Failed:              true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
	failedReturnedRunA = &database.Run{
		RunID:               testfixtures.UUIDFromInt(1).String(),
		JobID:               queuedJobA.JobID,
		JobSet:              queuedJobA.JobSet,
		Executor:            testExecutor,
		Node:                testNode,
		Failed:              true,
		Returned:            true,
		Serial:              0,
		ScheduledAtPriority: &scheduledAtPriority,
	}
)

func requireEventSequencesEqual(t *testing.T, expected, actual []*armadaevents.EventSequence, msgAndArgs ...interface{}) {
	t.Helper()
	require.Len(t, actual, len(expected), msgAndArgs...)
	for i := range expected {
		require.Truef(t, proto.Equal(expected[i], actual[i]), "%s at index %d: expected %s, actual %s", fmt.Sprint(msgAndArgs...), i, expected[i], actual[i])
	}
}

func jobDbJobFromDbJob(resourceListFactory *internaltypes.ResourceListFactory, job *database.Job) *jobdb.Job {
	var schedulingInfo schedulerobjects.JobSchedulingInfo
	protoutil.MustUnmarshall(job.SchedulingInfo, &schedulingInfo)
	// Use a fresh jobDb instance to ensure run ids are consistent.
	result, err := testfixtures.NewJobDb(resourceListFactory).NewJob(
		job.JobID,
		job.JobSet,
		job.Queue,
		uint32(job.Priority),
		toInternalSchedulingInfo(&schedulingInfo),
		job.Queued,
		job.QueuedVersion,
		job.CancelRequested,
		job.CancelByJobsetRequested,
		job.Cancelled,
		0,
		job.Validated,
		job.Pools,
		0,
	)
	if err != nil {
		panic(err)
	}
	if job.CancelUser != nil {
		result = result.WithCancelUser(job.CancelUser)
	}
	if job.CancelReason != nil {
		result = result.WithCancelReason(job.CancelReason)
	}
	if job.ReprioritiseUser != nil {
		result = result.WithReprioritiseUser(job.ReprioritiseUser)
	}
	return result
}

// TestCycleConsistency runs two replicas of the scheduler and asserts that their state remains consistent
// under various permutations of making scheduling decisions and failing over.
//
// TODO(albin): Test lease expiry.
func TestCycleConsistency(t *testing.T) {
	resourceListFactory := testfixtures.MakeTestResourceListFactory()
	stopRequestedSequences := func(stopRequest *jobdb.StopRequest, userId string) []*armadaevents.EventSequence {
		return []*armadaevents.EventSequence{
			{
				Queue:      queuedJobA.Queue,
				JobSetName: queuedJobA.JobSet,
				UserId:     userId,
				Events: []*armadaevents.EventSequence_Event{
					createEventForStopRequest(queuedJobA.JobID, testfixtures.UUIDFromInt(1).String(), stopRequest, time.Unix(0, 0)),
				},
			},
		}
	}
	type schedulerDbUpdate struct {
		jobUpdates   []*database.Job              // Job updates from the database.
		runUpdates   []*database.Run              // Run updates from the database.
		jobRunErrors []*armadaevents.JobRunErrors // Job run errors from the database.
	}
	tests := map[string]struct {
		// Each test case consists of two updates written to the scheduler postgres.
		firstSchedulerDbUpdate  schedulerDbUpdate
		secondSchedulerDbUpdate schedulerDbUpdate

		// Inputs of the mocked scheduling algorithm.
		// Controls which jobs the scheduler should schedule/preempt/fail.
		idsOfJobsToSchedule []string
		idsOfJobsToPreempt  []string

		// Expected jobDbs for scenario 1, i.e., the baseline scenario.
		// Only compared against if not nil.
		expectedJobDbCycleOne   []*jobdb.Job
		expectedJobDbCycleTwo   []*jobdb.Job
		expectedJobDbCycleThree []*jobdb.Job

		// Expected published events for scenario 1, i.e., the baseline scenario.
		// Only compared against if not nil.
		expectedEventSequencesCycleOne   []*armadaevents.EventSequence
		expectedEventSequencesCycleTwo   []*armadaevents.EventSequence
		expectedEventSequencesCycleThree []*armadaevents.EventSequence

		// If true then will jobs will fail submit check
		failSubmitCheck bool

		// If true then the scheduler requests the stop of the run of a preempted or cancelled job.
		awaitPodTermination bool
	}{
		"Load a queued job": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA),
			},
			expectedJobDbCycleThree: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA),
			},
			expectedEventSequencesCycleThree: make([]*armadaevents.EventSequence, 0),
		},
		"Load a failed job": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					failedJobA,
				},
			},
			expectedJobDbCycleOne:            []*jobdb.Job{},
			expectedJobDbCycleTwo:            []*jobdb.Job{},
			expectedJobDbCycleThree:          []*jobdb.Job{},
			expectedEventSequencesCycleThree: make([]*armadaevents.EventSequence, 0),
		},
		"Load a cancelled job": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					cancelledJobA,
				},
			},
			expectedJobDbCycleOne:            []*jobdb.Job{},
			expectedJobDbCycleTwo:            []*jobdb.Job{},
			expectedJobDbCycleThree:          []*jobdb.Job{},
			expectedEventSequencesCycleThree: make([]*armadaevents.EventSequence, 0),
		},
		"Load a queued job with cancel requested": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					cancelRequestedJobA,
				},
			},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, cancelRequestedJobA).WithQueued(false).WithCancelled(true),
			},
			expectedJobDbCycleTwo:   []*jobdb.Job{},
			expectedJobDbCycleThree: []*jobdb.Job{},
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelledJob{
								CancelledJob: &armadaevents.CancelledJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
					},
				},
			},
		},
		"Load a queued job with cancel by job set requested": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					cancelByJobSetRequestedJobA,
				},
			},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, cancelByJobSetRequestedJobA).WithQueued(false).WithCancelled(true),
			},
			expectedJobDbCycleTwo:   []*jobdb.Job{},
			expectedJobDbCycleThree: []*jobdb.Job{},
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelJob{
								CancelJob: &armadaevents.CancelJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelledJob{
								CancelledJob: &armadaevents.CancelledJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
					},
				},
			},
		},
		"Load a running job with cancel requested": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelRequestedJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			expectedJobDbCycleOne: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, runningCancelRequestedJobA).WithCancelled(true).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2)
					return job.WithUpdatedRun(job.LatestRun().WithCancelled(true).WithAttempted(true))
				}(),
			},
			expectedJobDbCycleTwo:   []*jobdb.Job{},
			expectedJobDbCycleThree: []*jobdb.Job{},
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunCancelled{
								JobRunCancelled: &armadaevents.JobRunCancelled{
									RunId:     testfixtures.UUIDFromInt(1).String(),
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelledJob{
								CancelledJob: &armadaevents.CancelledJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
					},
				},
			},
		},
		"Load a running job with cancel by job set requested": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelByJobSetRequestedJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			expectedJobDbCycleOne: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, runningCancelByJobSetRequestedJobA).WithCancelled(true).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2)
					return job.WithUpdatedRun(job.LatestRun().WithCancelled(true).WithAttempted(true))
				}(),
			},
			expectedJobDbCycleTwo:   []*jobdb.Job{},
			expectedJobDbCycleThree: []*jobdb.Job{},
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelJob{
								CancelJob: &armadaevents.CancelJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunCancelled{
								JobRunCancelled: &armadaevents.JobRunCancelled{
									JobId:     queuedJobA.JobID,
									RunId:     testfixtures.UUIDFromInt(1).String(),
									Requestor: "cancel-user-a",
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelledJob{
								CancelledJob: &armadaevents.CancelledJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
					},
				},
			},
		},
		"Schedule a new job": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleThree: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunLeased{
								JobRunLeased: &armadaevents.JobRunLeased{
									RunId:                  testfixtures.UUIDFromInt(1).String(),
									JobId:                  queuedJobA.JobID,
									ExecutorId:             testExecutor,
									NodeId:                 testNode,
									UpdateSequenceNumber:   1,
									HasScheduledAtPriority: true,
									ScheduledAtPriority:    2,
									PodRequirementsOverlay: &schedulerobjects.PodRequirements{},
									Pool:                   testPool,
								},
							},
						},
					},
				},
			},
		},
		"Schedule a job that then succeeds": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					successfulRunA,
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2).WithSucceeded(true)
					return job.WithUpdatedRun(job.LatestRun().WithSucceeded(true).WithAttempted(true))
				}(),
			},
			expectedJobDbCycleThree: make([]*jobdb.Job, 0),
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunLeased{
								JobRunLeased: &armadaevents.JobRunLeased{
									JobId:                  queuedJobA.JobID,
									RunId:                  testfixtures.UUIDFromInt(1).String(),
									ExecutorId:             testExecutor,
									NodeId:                 testNode,
									UpdateSequenceNumber:   1,
									HasScheduledAtPriority: true,
									ScheduledAtPriority:    2,
									PodRequirementsOverlay: &schedulerobjects.PodRequirements{},
									Pool:                   testPool,
								},
							},
						},
					},
				},
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobSucceeded{
								JobSucceeded: &armadaevents.JobSucceeded{
									JobId: queuedJobA.JobID,
								},
							},
						},
					},
				},
			},
		},
		"Schedule a new job that then fails after starting to run": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					failedAttemptedRunA,
				},
				jobRunErrors: []*armadaevents.JobRunErrors{
					defaultJobRunError(queuedJobA.JobID, failedAttemptedRunA.RunID),
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2).WithFailed(true)
					return job.WithUpdatedRun(job.LatestRun().WithFailed(true).WithAttempted(true))
				}(),
			},
			expectedJobDbCycleThree: make([]*jobdb.Job, 0),
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunLeased{
								JobRunLeased: &armadaevents.JobRunLeased{
									JobId:                  queuedJobA.JobID,
									RunId:                  testfixtures.UUIDFromInt(1).String(),
									ExecutorId:             testExecutor,
									NodeId:                 testNode,
									UpdateSequenceNumber:   1,
									HasScheduledAtPriority: true,
									ScheduledAtPriority:    2,
									PodRequirementsOverlay: &schedulerobjects.PodRequirements{},
									Pool:                   testPool,
								},
							},
						},
					},
				},
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobErrors{
								JobErrors: &armadaevents.JobErrors{
									JobId: queuedJobA.JobID,
									Errors: []*armadaevents.Error{
										{
											Terminal: true,
											Reason: &armadaevents.Error_PodError{
												PodError: &armadaevents.PodError{
													Message: "generic pod error",
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		"Schedule a new job that then fails to start": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					failedRunA,
				},
				jobRunErrors: []*armadaevents.JobRunErrors{
					defaultJobRunError(queuedJobA.JobID, failedAttemptedRunA.RunID),
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2).WithFailed(true)
					// TODO(albin): RunAttempted is implicitly set to true for failed runs with error other than PodLeaseReturned.
					//              See func (c *JobSetEventsInstructionConverter) handleJobRunErrors.
					return job.WithUpdatedRun(job.LatestRun().WithFailed(true).WithAttempted(true))
				}(),
			},
			expectedJobDbCycleThree: []*jobdb.Job{},
		},
		"Schedule a new job that then fails to start and is returned": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					failedReturnedRunA,
				},
				jobRunErrors: []*armadaevents.JobRunErrors{
					defaultJobRunError(queuedJobA.JobID, failedAttemptedRunA.RunID),
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
			expectedJobDbCycleOne: []*jobdb.Job{
				jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2),
			},
			expectedJobDbCycleTwo: []*jobdb.Job{
				func() *jobdb.Job {
					job := jobDbJobFromDbJob(resourceListFactory, queuedJobA).WithQueued(false).WithQueuedVersion(1).WithNewRun(testExecutor, testNodeId, testNode, testPool, 2).WithFailed(true)
					return job.WithUpdatedRun(job.LatestRun().WithFailed(true).WithAttempted(true).WithReturned(true))
				}(),
			},
			expectedJobDbCycleThree: []*jobdb.Job{},
			failSubmitCheck:         true,
		},
		"Schedule a new job that then fails to start with fail-fast set to true": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobWithFailFastA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					failedRunA,
				},
				jobRunErrors: []*armadaevents.JobRunErrors{
					defaultJobRunError(queuedJobA.JobID, failedAttemptedRunA.RunID),
				},
			},
			idsOfJobsToSchedule: []string{queuedJobA.JobID},
		},
		// TODO(albin): Also test a job being attempted to many times.
		"Running job is preempted": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					runningRunA,
				},
			},
			idsOfJobsToPreempt:      []string{queuedJobA.JobID},
			expectedJobDbCycleThree: make([]*jobdb.Job, 0),
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunPreempted{
								JobRunPreempted: &armadaevents.JobRunPreempted{
									PreemptedRunId: testfixtures.UUIDFromInt(1).String(),
									PreemptedJobId: queuedJobA.JobID,
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobRunErrors{
								JobRunErrors: &armadaevents.JobRunErrors{
									JobId: queuedJobA.JobID,
									RunId: testfixtures.UUIDFromInt(1).String(),
									Errors: []*armadaevents.Error{
										{
											Terminal:           true,
											FailureCategory:    errormatch.CategoryPreemption,
											FailureSubcategory: string(schedulercontext.Unknown),
											Reason: &armadaevents.Error_JobRunPreemptedError{
												JobRunPreemptedError: &armadaevents.JobRunPreemptedError{},
											},
										},
									},
								},
							},
						},
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_JobErrors{
								JobErrors: &armadaevents.JobErrors{
									JobId: queuedJobA.JobID,
									Errors: []*armadaevents.Error{
										{
											Terminal:           true,
											FailureCategory:    errormatch.CategoryPreemption,
											FailureSubcategory: string(schedulercontext.Unknown),
											Reason: &armadaevents.Error_JobRunPreemptedError{
												JobRunPreemptedError: &armadaevents.JobRunPreemptedError{},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		"Queued job is cancelled": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					cancelRequestedJobA,
				},
			},
		},
		"Running job is cancelled": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					runningRunA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelRequestedJobA,
				},
			},
		},
		"Queued job is cancelled by job set": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					cancelByJobSetRequestedJobA,
				},
			},
		},
		"Running job is cancelled by job set": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					runningRunA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelByJobSetRequestedJobA,
				},
			},
		},
		"Running job is preempted with the setting on": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			idsOfJobsToPreempt:               []string{queuedJobA.JobID},
			awaitPodTermination:              true,
			expectedEventSequencesCycleOne:   stopRequestedSequences(preemptionStopRequest, preemptionStopRequest.Requestor),
			expectedEventSequencesCycleThree: stopRequestedSequences(preemptionStopRequest, preemptionStopRequest.Requestor),
		},
		"Running job that is preempted with the setting on ends after its run stops": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				runUpdates: []*database.Run{
					func() *database.Run {
						run := *newRunA
						stopTime := time.Unix(0, 0).UTC()
						run.TerminatedTimestamp = &stopTime
						return &run
					}(),
				},
			},
			idsOfJobsToPreempt:      []string{queuedJobA.JobID},
			awaitPodTermination:     true,
			expectedJobDbCycleThree: []*jobdb.Job{},
			expectedEventSequencesCycleThree: append(
				stopRequestedSequences(preemptionStopRequest, preemptionStopRequest.Requestor),
				&armadaevents.EventSequence{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					UserId:     preemptionStopRequest.Requestor,
					Events: createEventsForPreemptedJob(
						queuedJobA.JobID,
						testfixtures.UUIDFromInt(1).String(),
						preemptionStopRequest.PreemptingJobId,
						preemptionStopRequest.Reason,
						preemptionStopRequest.Requestor,
						schedulercontext.PreemptionType(preemptionStopRequest.PreemptionType),
						time.Unix(0, 0),
						time.Unix(0, 0),
					),
				},
			),
		},
		"Running job is cancelled with the setting on": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelRequestedJobA,
				},
			},
			awaitPodTermination:              true,
			expectedEventSequencesCycleThree: stopRequestedSequences(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION, Requestor: "cancel-user-a"}, ""),
		},
		"Running job is cancelled by job set with the setting on": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningJobA,
				},
				runUpdates: []*database.Run{
					newRunA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					runningCancelByJobSetRequestedJobA,
				},
			},
			awaitPodTermination: true,
			expectedEventSequencesCycleThree: []*armadaevents.EventSequence{
				{
					Queue:      queuedJobA.Queue,
					JobSetName: queuedJobA.JobSet,
					Events: []*armadaevents.EventSequence_Event{
						{
							Created: &types.Timestamp{},
							Event: &armadaevents.EventSequence_Event_CancelJob{
								CancelJob: &armadaevents.CancelJob{
									JobId:     queuedJobA.JobID,
									Requestor: "cancel-user-a",
								},
							},
						},
						createEventForStopRequest(queuedJobA.JobID, testfixtures.UUIDFromInt(1).String(), &jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION, Requestor: "cancel-user-a"}, time.Unix(0, 0)),
					},
				},
			},
		},
		"Queued job is re-prioritised": {
			firstSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobA,
				},
			},
			secondSchedulerDbUpdate: schedulerDbUpdate{
				jobUpdates: []*database.Job{
					queuedJobWithUpdatedPriorityA,
				},
			},
		},
	}
	for name, tc := range tests {
		runCase := func(t *testing.T, db *pgxpool.Pool) {
			ctx := armadacontext.Background()
			testClock := clock.NewFakeClock(time.Unix(0, 0))

			// Setup necessary for creating schedulerDb operations.
			queueByJobId := make(map[string]string)
			jobSetByJobId := make(map[string]string)
			for _, jobUpdate := range tc.firstSchedulerDbUpdate.jobUpdates {
				queueByJobId[jobUpdate.JobID] = jobUpdate.Queue
				jobSetByJobId[jobUpdate.JobID] = jobUpdate.JobSet
			}
			for _, jobUpdate := range tc.secondSchedulerDbUpdate.jobUpdates {
				queueByJobId[jobUpdate.JobID] = jobUpdate.Queue
				jobSetByJobId[jobUpdate.JobID] = jobUpdate.JobSet
			}
			instructionConverter, err := scheduleringester.NewJobSetEventsInstructionConverter(nil)
			require.NoError(t, err)

			// Declared here so the cycle/persist closures can reach the current
			// algo, but (re)assigned per withTestSetup invocation below. The algo's
			// `persisted` latch must start clear for each scenario; otherwise the
			// scheduling decisions of one scenario leak into the next.
			var (
				testAlgo     *testSchedulingAlgo
				sharedRunner runner.SchedulingRunner
			)

			// Helper function for creating new schedulers for use in tests.
			newScheduler := func(db *pgxpool.Pool) *Scheduler {
				scheduler, err := NewScheduler(
					testfixtures.NewJobDb(resourceListFactory),
					database.NewPostgresJobRepository(db, 1024),
					&testExecutorRepository{
						updateTimes: map[string]time.Time{"test-executor": testClock.Now()},
					},
					sharedRunner,
					leaderelection.NewStandaloneLeaderController(),
					newTestPublisher(),
					&testSubmitChecker{
						checkSuccess: !tc.failSubmitCheck,
					},
					&testGangValidator{
						validateSuccess: true,
					},
					1*time.Second,
					5*time.Second,
					0,
					nil,
					maxNumberOfAttempts,
					nodeIdLabel,
					schedulerMetrics,
					pricing.NoopBidPriceProvider{},
					[]string{},
					&testQueueCache{},
					schedulerconfig.RetryPolicyConfig{},
					retry.NoopPolicyCache{},
					tc.awaitPodTermination,
				)
				require.NoError(t, err)
				scheduler.clock = testClock
				scheduler.EnableAssertions()
				return scheduler
			}

			withTestSetup := func(f func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error) error {
				// Reset the scheduler state and serials while preserving real commits
				// within each failover scenario.
				if _, err := db.Exec(ctx, "TRUNCATE jobs, runs, markers, job_run_errors, job_metadata RESTART IDENTITY"); err != nil {
					return fmt.Errorf("reset cycle consistency database: %w", err)
				}
				// Create a schedulerDb using this db connection and initialise its state.
				schedulerDb := scheduleringester.NewSchedulerDb(
					db,
					nil,
					time.Second,
					time.Second,
					10*time.Second,
				)

				// Fresh algo + runner per scenario. Both schedulers below share this
				// single instance so they make the same scheduling decisions, but a new
				// instance per scenario keeps the algo's `persisted` latch from leaking
				// decisions across scenarios.
				testAlgo = &testSchedulingAlgo{
					jobsToSchedule:      tc.idsOfJobsToSchedule,
					jobsToPreempt:       tc.idsOfJobsToPreempt,
					awaitPodTermination: tc.awaitPodTermination,
				}
				sharedRunner = runner.NewSyncSchedulingRunner(testAlgo)

				// Create two scheduler using the same db connection. Both share
				// `sharedRunner` so they make the same scheduling decisions.
				a := newScheduler(db)
				b := newScheduler(db)

				// Initially, "a" is leader and "b" follower.
				b.leaderController.(*leaderelection.StandaloneLeaderController).SetToken(leaderelection.InvalidLeaderToken())

				return f(a, b, schedulerDb)
			}

			// Helper function for {first,second}DbUpdate.
			dbUpdate := func(
				schedulerDb *scheduleringester.SchedulerDb,
				jobUpdates []*database.Job,
				runUpdates []*database.Run,
				jobRunErrors []*armadaevents.JobRunErrors,
			) error {
				dbOps, err := dbOpsFromDbObjects(
					ctx,
					instructionConverter,
					queueByJobId,
					jobSetByJobId,
					jobUpdates,
					runUpdates,
					jobRunErrors,
				)
				if err != nil {
					return err
				}
				return schedulerDb.Store(ctx, &scheduleringester.DbOperationsWithMessageIds{Ops: dbOps})
			}

			// write the first schedulerDb update to postgres.
			firstDbUpdate := func(schedulerDb *scheduleringester.SchedulerDb) error {
				t.Log("writing first schedulerDb update")
				return dbUpdate(
					schedulerDb,
					tc.firstSchedulerDbUpdate.jobUpdates,
					tc.firstSchedulerDbUpdate.runUpdates,
					tc.firstSchedulerDbUpdate.jobRunErrors,
				)
			}

			// write the second schedulerDb update to postgres.
			secondDbUpdate := func(schedulerDb *scheduleringester.SchedulerDb) error {
				t.Log("writing second schedulerDb update")
				return dbUpdate(
					schedulerDb,
					tc.secondSchedulerDbUpdate.jobUpdates,
					tc.secondSchedulerDbUpdate.runUpdates,
					tc.secondSchedulerDbUpdate.jobRunErrors,
				)
			}

			// cycle runs one cycle.
			cycle := func(s *Scheduler, updateAll, shouldSchedule bool) error {
				t.Logf("cycle scheduler %p", s)
				_, err := s.cycle(ctx, updateAll, s.leaderController.GetToken(), shouldSchedule, 1)
				return err
			}

			// persist persists to the schedulerDb any published eventSequences.
			persist := func(s *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				publisher := s.publisher.(*testPublisher)
				events := publisher.ReadAll()
				sequences := &utils.EventsWithIds[*armadaevents.EventSequence]{
					Events: events,
				}
				dbOpsWithMessageIds := instructionConverter.Convert(ctx, sequences)

				// Mark scheduling decisions as persisted.
				// If not persisted, the same jobs are scheduled again on subsequent calls to schedule.
				testAlgo.Persist()

				// Logging
				numEvents := 0
				for _, eventSequence := range sequences.Events {
					numEvents += len(eventSequence.Events)
				}
				t.Logf("persist scheduler %p; %d eventSequences, %d eventSequences, %d ops", s, len(sequences.Events), numEvents, len(dbOpsWithMessageIds.Ops))
				for _, eventSequence := range sequences.Events {
					for _, event := range eventSequence.Events {
						t.Logf("\tevent %s, %s, %T", eventSequence.Queue, eventSequence.JobSetName, event.Event)
					}
				}
				for _, op := range dbOpsWithMessageIds.Ops {
					t.Logf("\toperation %T: %v", op, op)
				}

				return schedulerDb.Store(ctx, dbOpsWithMessageIds)
			}

			// failover swaps the leader tokens between a and b, thus swapping which scheduler is leader.
			failover := func(a, b *Scheduler) error {
				t.Logf("failover schedulers %p, %p", a, b)
				lca := a.leaderController.(*leaderelection.StandaloneLeaderController)
				lcb := b.leaderController.(*leaderelection.StandaloneLeaderController)
				lta := lca.GetToken()
				ltb := lcb.GetToken()
				lca.SetToken(ltb)
				lcb.SetToken(lta)
				return nil
			}

			eventsFromTestPublisher := func(p publisher.Publisher) []*armadaevents.EventSequence {
				return p.(*testPublisher).eventSequences
			}

			var (
				jobDbCycleOne   *jobdb.JobDb
				jobDbCycleTwo   *jobdb.JobDb
				jobDbCycleThree *jobdb.JobDb

				eventsCycleOne   []*armadaevents.EventSequence
				eventsCycleTwo   []*armadaevents.EventSequence
				eventsCycleThree []*armadaevents.EventSequence
			)

			// One scheduler performing three cycles.
			// Used for absolute assertions and as a baseline for relative assertions.
			t.Log("scenario 1")
			require.NoError(t, withTestSetup(func(a, _ *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))
				jobDbCycleOne = a.jobDb.Clone()
				eventsCycleOne = slices.Clone(eventsFromTestPublisher(a.publisher))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))
				jobDbCycleTwo = a.jobDb.Clone()
				eventsCycleTwo = slices.Clone(eventsFromTestPublisher(a.publisher))

				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))
				jobDbCycleThree = a.jobDb.Clone()
				eventsCycleThree = slices.Clone(eventsFromTestPublisher(a.publisher))

				return nil
			}))

			// Absolute assertions.
			if tc.expectedJobDbCycleOne != nil {
				jobDb := testfixtures.NewJobDbWithJobs(tc.expectedJobDbCycleOne)
				require.NoError(t, jobDb.ReadTxn().AssertEqual(jobDbCycleOne.ReadTxn()), "unexpected cycle one jobDb")
			}
			if tc.expectedJobDbCycleTwo != nil {
				jobDb := testfixtures.NewJobDbWithJobs(tc.expectedJobDbCycleTwo)
				require.NoError(t, jobDb.ReadTxn().AssertEqual(jobDbCycleTwo.ReadTxn()), "unexpected cycle two jobDb")
			}
			if tc.expectedJobDbCycleThree != nil {
				jobDb := testfixtures.NewJobDbWithJobs(tc.expectedJobDbCycleThree)
				require.NoError(t, jobDb.ReadTxn().AssertEqual(jobDbCycleThree.ReadTxn()), "unexpected cycle three jobDb")
			}

			if tc.expectedEventSequencesCycleOne != nil {
				requireEventSequencesEqual(t, tc.expectedEventSequencesCycleOne, eventsCycleOne, "unexpected cycle one events")
			}
			if tc.expectedEventSequencesCycleTwo != nil {
				requireEventSequencesEqual(t, tc.expectedEventSequencesCycleTwo, eventsCycleTwo, "unexpected cycle two events")
			}
			if tc.expectedEventSequencesCycleThree != nil {
				requireEventSequencesEqual(t, tc.expectedEventSequencesCycleThree, eventsCycleThree, "unexpected cycle three events")
			}

			// Test that the follower stays in sync with the leader.
			// TODO(albin): We need to cycle "a" again after each persist for now.
			//              The jobDb of the leader is supposed to be updated immediately to reflect published events.
			//              However, the jobDb is only updated immediately for schedule/preempt/fail decisions.
			//              For external changes, e.g., job succeeded, the jobDb is only updated on the second cycle.
			// TODO(albin): We actually need to fix this since we may preempt an already successful job as it is.
			// TODO(albin): Can we become leader again after failing over to become a follower when leader?
			//              Let's test multiple failovers where you go back and forth.
			t.Log("scenario 2")
			// TODO(albin): Compare a against baseline a.
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, jobDbCycleOne.ReadTxn().AssertEqual(a.jobDb.ReadTxn()))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))
				require.Empty(t, eventsFromTestPublisher(b.publisher))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, jobDbCycleTwo.ReadTxn().AssertEqual(a.jobDb.ReadTxn()))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))

			// Test that the follower stays in sync with the leader when the follower cycles once before "a" persists.
			t.Log("scenario 3")
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(a, false, true))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, persist(a, schedulerDb))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, a.jobDb.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))

			// Test follower failover.
			t.Log("scenario 4")
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(b, false, false))

				require.Empty(t, eventsFromTestPublisher(b.publisher))
				require.NoError(t, failover(a, b))
				require.NoError(t, cycle(b, true, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleOne.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, cycle(b, false, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleTwo.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(b, false, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleThree.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))

			// Test follower failover after the first db update.
			t.Log("scenario 5")
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, failover(a, b))
				require.NoError(t, cycle(b, true, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleTwo.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(b, false, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleThree.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))

			// Test follower failover after the first db update, when the follower has already cycled once.
			t.Log("scenario 6")
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))

				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, cycle(b, false, false))
				require.NoError(t, failover(a, b))
				require.NoError(t, cycle(b, true, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleTwo.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(b, false, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleThree.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))

			// Test follower failover after the first db update, when the follower has already cycled once before the second update.
			t.Log("scenario 7")
			require.NoError(t, withTestSetup(func(a, b *Scheduler, schedulerDb *scheduleringester.SchedulerDb) error {
				require.NoError(t, firstDbUpdate(schedulerDb))
				require.NoError(t, cycle(a, false, true))
				require.NoError(t, persist(a, schedulerDb))

				require.NoError(t, cycle(b, false, false))
				require.NoError(t, secondDbUpdate(schedulerDb))
				require.NoError(t, failover(a, b))
				require.NoError(t, cycle(b, true, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleTwo.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				require.NoError(t, cycle(b, false, true))
				require.NoError(t, persist(b, schedulerDb))
				require.NoError(t, jobDbCycleThree.ReadTxn().AssertEqual(b.jobDb.ReadTxn()))

				return nil
			}))
		}
		t.Run(name, func(t *testing.T) {
			require.NoError(t, schedulerdb.WithTestDb(func(_ *schedulerdb.Queries, db *pgxpool.Pool) error {
				runCase(t, db)
				return nil
			}))
		})
	}
}

func dbOpsFromDbObjects(
	ctx *armadacontext.Context,
	instructionConverter *scheduleringester.JobSetEventsInstructionConverter,
	queueByJobId map[string]string,
	jobSetByJobId map[string]string,
	jobUpdates []*database.Job,
	runUpdates []*database.Run,
	jobRunErrors []*armadaevents.JobRunErrors,
) ([]scheduleringester.DbOperation, error) {
	dbOps := make([]scheduleringester.DbOperation, 0)

	// jobUpdatesByJobId := make(map[string]*database.Job)
	insertJobsDbOp := make(scheduleringester.InsertJobs, len(jobUpdates))
	for _, dbJob := range jobUpdates {
		insertJobsDbOp[dbJob.JobID] = &scheduleringester.JobInsertion{Job: dbJob}
		// jobUpdatesByJobId[dbJob.JobID] = dbJob
	}
	dbOps = scheduleringester.AppendDbOperation(dbOps, fixInsertJobsDbOp(insertJobsDbOp))

	insertRunsDbOp := make(scheduleringester.InsertRuns, len(runUpdates))
	for _, dbRun := range runUpdates {
		queue, ok := queueByJobId[dbRun.JobID]
		if !ok {
			return nil, errors.Errorf("run %s is associated with non-existing job %s", dbRun.RunID, dbRun.JobID)
		}
		insertRunsDbOp[dbRun.RunID] = &scheduleringester.JobRunDetails{
			Queue: queue,
			DbRun: dbRun,
		}
	}
	dbOps = scheduleringester.AppendDbOperation(dbOps, insertRunsDbOp)

	jobRunErrorsEventSequences := make([]*armadaevents.EventSequence, 0, len(jobRunErrors))
	for _, jobRunError := range jobRunErrors {
		jobId := jobRunError.JobId
		queue, ok := queueByJobId[jobId]
		if !ok {
			return nil, errors.Errorf("jobRunError is associated with non-existing job %s", jobId)
		}
		jobSet, ok := jobSetByJobId[jobId]
		if !ok {
			return nil, errors.Errorf("jobRunError is associated with non-existing job %s", jobId)
		}
		eventSequence := &armadaevents.EventSequence{
			Queue:      queue,
			JobSetName: jobSet,
			Events: []*armadaevents.EventSequence_Event{
				{
					Event: &armadaevents.EventSequence_Event_JobRunErrors{JobRunErrors: jobRunError},
				},
			},
		}
		jobRunErrorsEventSequences = append(jobRunErrorsEventSequences, eventSequence)
	}
	insertJobRunErrorsDbOps := instructionConverter.Convert(
		ctx,
		&utils.EventsWithIds[*armadaevents.EventSequence]{
			Events: jobRunErrorsEventSequences,
		},
	)
	for _, dbOp := range insertJobRunErrorsDbOps.Ops {
		dbOps = scheduleringester.AppendDbOperation(dbOps, dbOp)
	}

	return dbOps, nil
}

func fixInsertJobsDbOp(dbOp scheduleringester.InsertJobs) scheduleringester.InsertJobs {
	for _, job := range dbOp {
		// This field must be non-null when written to postgres.
		job.Metadata.SubmitMessage = make([]byte, 0)
	}
	return dbOp
}

func toInternalSchedulingInfo(j *schedulerobjects.JobSchedulingInfo) *internaltypes.JobSchedulingInfo {
	internalJsi, err := internaltypes.FromSchedulerObjectsJobSchedulingInfo(j)
	if err != nil {
		panic(err)
	}
	return internalJsi
}

func createPreemptibleGangJob() *jobdb.Job {
	return testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	).WithNewRun("testExecutor", "test-node", "node", "pool", 5)
}

func TestPreemptingJobId(t *testing.T) {
	// nil job returns empty string
	assert.Equal(t, "", preemptingJobId(nil))

	// job returns its ID
	job := testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	)
	assert.Equal(t, job.Id(), preemptingJobId(job))
}

func TestAppendEventSequencesFromPreemptedJobs_PopulatesPreemptingJobId(t *testing.T) {
	preemptingJob := testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	)
	preemptingJobId := preemptingJob.Id()

	preemptedJob := testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	).WithNewRun("testExecutor", "test-node", "node", "pool", 5)
	requestor := "preempt-requestor"
	preemptedJob = preemptedJob.WithUpdatedRun(preemptedJob.LatestRun().WithPreemptUser(&requestor))
	preemptedRun := preemptedJob.LatestRun()

	jctx := &schedulercontext.JobSchedulingContext{
		Job:                   preemptedJob,
		PreemptionDetails:     &schedulercontext.PreemptionDetails{PreemptingJob: preemptingJob},
		PreemptionDescription: "preempted by fair-share",
	}

	sequences, err := AppendEventSequencesFromPreemptedJobs(nil, []*schedulercontext.JobSchedulingContext{jctx}, time.Now())
	assert.NoError(t, err)
	assert.Len(t, sequences, 1)
	assert.Equal(t, requestor, sequences[0].UserId)

	events := sequences[0].Events
	assert.Len(t, events, 3) // JobRunPreempted + JobRunErrors + JobErrors

	preemptedEvent := events[0].GetJobRunPreempted()
	assert.NotNil(t, preemptedEvent)
	assert.Equal(t, preemptedRun.Id(), preemptedEvent.PreemptedRunId)
	assert.Equal(t, preemptingJobId, preemptedEvent.PreemptingJobId)
	assert.Equal(t, requestor, preemptedEvent.Requestor)
}

func TestAppendEventSequencesFromPreemptedJobs_NilPreemptingJob(t *testing.T) {
	preemptedJob := testfixtures.NewJob(
		util.NewULID(),
		"testJobset",
		"testQueue",
		0,
		toInternalSchedulingInfo(preemptibleGangSchedulingInfo),
		false,
		1,
		false,
		false,
		false,
		1,
		true,
	).WithNewRun("testExecutor", "test-node", "node", "pool", 5)
	preemptedRun := preemptedJob.LatestRun()

	jctx := &schedulercontext.JobSchedulingContext{
		Job:                   preemptedJob,
		PreemptionDetails:     nil,
		PreemptionDescription: "preempted due to node resource change",
	}

	sequences, err := AppendEventSequencesFromPreemptedJobs(nil, []*schedulercontext.JobSchedulingContext{jctx}, time.Now())
	assert.NoError(t, err)
	assert.Len(t, sequences, 1)

	events := sequences[0].Events
	assert.Len(t, events, 3) // JobRunPreempted + JobRunErrors + JobErrors

	preemptedEvent := events[0].GetJobRunPreempted()
	assert.NotNil(t, preemptedEvent)
	assert.Equal(t, preemptedRun.Id(), preemptedEvent.PreemptedRunId)
	assert.Equal(t, "", preemptedEvent.PreemptingJobId)
}

// assertInternalFailureCategories checks that each published lease-expired,
// max-runs-exceeded, and job-rejected error carries the internal category
// and its matching subcategory.
func assertInternalFailureCategories(t *testing.T, sequences []*armadaevents.EventSequence) {
	t.Helper()
	for _, es := range sequences {
		for _, event := range es.Events {
			var runError *armadaevents.Error
			switch e := event.Event.(type) {
			case *armadaevents.EventSequence_Event_JobRunErrors:
				if len(e.JobRunErrors.Errors) > 0 {
					runError = e.JobRunErrors.Errors[0]
				}
			case *armadaevents.EventSequence_Event_JobErrors:
				if len(e.JobErrors.Errors) > 0 {
					runError = e.JobErrors.Errors[0]
				}
			}
			if runError == nil {
				continue
			}
			var wantSubcategory string
			switch runError.Reason.(type) {
			case *armadaevents.Error_LeaseExpired:
				wantSubcategory = errormatch.SubcategoryLeaseExpired
			case *armadaevents.Error_MaxRunsExceeded:
				wantSubcategory = errormatch.SubcategoryMaxRunsExceeded
			case *armadaevents.Error_JobRejected:
				wantSubcategory = errormatch.SubcategoryJobRejected
			default:
				continue
			}
			assert.Equal(t, errormatch.CategoryInternal, runError.GetFailureCategory())
			assert.Equal(t, wantSubcategory, runError.GetFailureSubcategory())
		}
	}
}

func TestAppendEventSequences_StopRequestOnlyForAStoppingJob(t *testing.T) {
	stoppingJob := preemptibleLeasedJob.WithUpdatedRun(preemptibleLeasedJob.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION}))
	endedJob := stoppingJob.WithFailed(true).WithUpdatedRun(stoppingJob.LatestRun().WithFailed(true))
	fromRound := func(job *jobdb.Job) ([]*armadaevents.EventSequence, error) {
		return AppendEventSequencesFromPreemptedJobs(nil, []*schedulercontext.JobSchedulingContext{schedulercontext.JobSchedulingContextFromJob(job)}, time.Now())
	}
	fromReconciler := func(job *jobdb.Job) ([]*armadaevents.EventSequence, error) {
		return AppendEventSequencesFromReconciliationFailureJobs(nil, &scheduling.ReconciliationResult{
			PreemptedJobs: []*scheduling.FailedReconciliationResult{{Job: job}},
		}, time.Now())
	}
	tests := map[string]struct {
		appendEvents func(job *jobdb.Job) ([]*armadaevents.EventSequence, error)
		job          *jobdb.Job
		expectedStop bool
	}{
		"round, stopping job":                       {appendEvents: fromRound, job: stoppingJob, expectedStop: true},
		"round, ended job with a stop request":      {appendEvents: fromRound, job: endedJob},
		"reconciler, stopping job":                  {appendEvents: fromReconciler, job: stoppingJob, expectedStop: true},
		"reconciler, ended job with a stop request": {appendEvents: fromReconciler, job: endedJob},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sequences, err := tc.appendEvents(tc.job)
			require.NoError(t, err)
			require.Len(t, sequences, 1)

			events := sequences[0].Events
			if tc.expectedStop {
				require.Len(t, events, 1)
				assert.NotNil(t, events[0].GetJobRunStopRequested())
				return
			}
			require.Len(t, events, 3)
			assert.NotNil(t, events[0].GetJobRunPreempted())
			assert.NotNil(t, events[1].GetJobRunErrors())
			assert.NotNil(t, events[2].GetJobErrors())
		})
	}
}

func TestScheduler_ReportPreemptedStateTransitions(t *testing.T) {
	preemptedTime := time.Now()
	endedJob := preemptibleLeasedJob.WithUpdatedRun(preemptibleLeasedJob.LatestRun().WithFailed(true).WithPreemptedTime(&preemptedTime))
	stoppingJob := preemptibleLeasedJob.WithUpdatedRun(preemptibleLeasedJob.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION}))
	endedAfterStopRequestJob := stoppingJob.WithFailed(true).WithUpdatedRun(stoppingJob.LatestRun().WithFailed(true).WithPreemptedTime(&preemptedTime))
	inRound := func(job *jobdb.Job) *scheduling.PoolSchedulingResult {
		return &scheduling.PoolSchedulingResult{SchedulingResult: &scheduling.SchedulingResult{
			PreemptedJobs: []*schedulercontext.JobSchedulingContext{schedulercontext.JobSchedulingContextFromJob(job)},
		}}
	}
	byReconciler := func(job *jobdb.Job) *scheduling.PoolSchedulingResult {
		return &scheduling.PoolSchedulingResult{ReconciliationResult: &scheduling.ReconciliationResult{
			PreemptedJobs: []*scheduling.FailedReconciliationResult{{Job: job}},
		}}
	}
	tests := map[string]struct {
		poolResult       *scheduling.PoolSchedulingResult
		expectedReported int
	}{
		"a job that the round preempted and ended reports its transition":      {poolResult: inRound(endedJob), expectedReported: 1},
		"a job that the round preempted with a stop request reports nothing":   {poolResult: inRound(stoppingJob), expectedReported: 0},
		"a job that the reconciler preempted and ended reports its transition": {poolResult: byReconciler(endedJob), expectedReported: 1},
		"a job that the reconciler preempted with a stop request reports nothing": {
			poolResult:       byReconciler(stoppingJob),
			expectedReported: 0,
		},
		"a job that the round ended reports its transition when its run has an earlier stop request": {
			poolResult:       inRound(endedAfterStopRequestJob),
			expectedReported: 1,
		},
		"a job that the reconciler ended reports its transition when its run has an earlier stop request": {
			poolResult:       byReconciler(endedAfterStopRequestJob),
			expectedReported: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			m := metrics.New(nil, []time.Duration{}, 12*time.Hour, pulsarutils.NoOpPublisher[*metricevents.Event]{}, "")
			m.EnableLeaderMetrics()
			sched := &Scheduler{metrics: m}

			sched.reportPreemptedStateTransitions(&scheduling.SchedulerResult{PoolResults: []*scheduling.PoolSchedulingResult{tc.poolResult}})

			assert.Equal(t, tc.expectedReported, testutil.CollectAndCount(m, metrics.ArmadaSchedulerMetricsPrefix+"job_state_counter_by_queue"))
		})
	}
}
