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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
			testClock := clock.NewFakeClock(time.Now())
			schedulingAlgo := &testSchedulingAlgo{
				jobsToSchedule:                   tc.expectedJobRunLeased,
				jobsToPreempt:                    tc.expectedJobsRunsToPreempt,
				jobsToFailDueToReconciliation:    tc.jobIdsToFailDueToReconciliation,
				jobsToPreemptDueToReconciliation: tc.jobIdsToPreemptDueToReconciliation,
				err:                              tc.scheduleError,
			}
			publisher := &testPublisher{shouldError: tc.publishError}
			submitChecker := &testSubmitChecker{checkSuccess: !tc.submitCheckerFailure}
			gangValidator := &testGangValidator{validateSuccess: !tc.submitGangValidateFailure}

			heartbeatTime := testClock.Now()
			if tc.staleExecutor {
				heartbeatTime = heartbeatTime.Add(-2 * clusterTimeout)
			}
			clusterRepo := &testExecutorRepository{
				updateTimes: map[string]time.Time{"testExecutor": heartbeatTime},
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
			)
			require.NoError(t, err)
			sched.EnableAssertions()

			sched.clock = testClock

			// insert initial jobs
			txn := sched.jobDb.WriteTxn()
			err = txn.Upsert(tc.initialJobs)
			require.NoError(t, err)
			txn.Commit()

			// run a scheduler cycle
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			_, err = sched.cycle(ctx, false, sched.leaderController.GetToken(), true, 1)
			if tc.fetchError || tc.publishError || tc.scheduleError != nil || tc.queueCacheError {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			// Assert that all expected eventSequences are generated and that all eventSequences are expected.
			outstandingJobEventsByType := map[string]map[string]eventDetails{
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunLeased{}):     stringsToSetWithEventDetails(tc.expectedJobRunLeased),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobErrors{}):        stringsToSetWithEventDetails(tc.expectedJobErrors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunErrors{}):     jobRunIdToSetWithEventDetails(tc.expectedJobRunErrors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunPreempted{}):  jobRunIdToSetWithEventDetails(tc.expectedJobRunPreempted),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRunCancelled{}):  jobRunIdToSetWithEventDetails(tc.expectedJobRunCancelled),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_CancelledJob{}):     stringsToSetWithRequestorEventDetails(tc.expectedJobCancelled, tc.expectedJobCancelledRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_ReprioritisedJob{}): stringsToSetWithRequestorEventDetails(tc.expectedJobReprioritised, tc.expectedJobReprioritisedRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobSucceeded{}):     stringsToSetWithEventDetails(tc.expectedJobSucceeded),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobRequeued{}):      stringsToSetWithEventDetails(tc.expectedRequeued),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_CancelJob{}):        stringsToSetWithRequestorEventDetails(tc.expectedJobRequestCancel, tc.expectedJobRequestCancelRequestors),
				fmt.Sprintf("%T", &armadaevents.EventSequence_Event_JobValidated{}):     stringsToSetWithEventDetails(tc.expectedValidated),
			}
			err = subtractEventsFromOutstandingEventsByType(publisher.eventSequences, outstandingJobEventsByType)
			require.NoError(t, err)
			for eventType, m := range outstandingJobEventsByType {
				assert.Empty(t, m, "%d outstanding eventSequences of type %s", len(m), eventType)
			}

			assertInternalFailureCategories(t, publisher.eventSequences)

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

func TestGenerateUpdateMessages_QueuedGangCancellation(t *testing.T) {
	s := &Scheduler{
		clock:           clock.NewFakeClock(time.Now()),
		shortJobPenalty: scheduling.NewShortJobPenalty(nil),
	}
	pc := testfixtures.PriorityClass1
	gang := testfixtures.WithGangAnnotationsJobs(testfixtures.N1GpuJobs("queue", pc, 3))
	for i, job := range gang {
		gang[i] = job.WithQueued(true).WithValidated(true).WithPools([]string{"pool"})
	}
	gang[0] = gang[0].WithCancelRequested(true)
	standalone := testfixtures.Test1GpuJob("queue", pc).WithQueued(true).WithValidated(true).WithPools([]string{"pool"})
	txn := testfixtures.NewJobDbWithJobs(append(gang, standalone)).WriteTxn()
	defer txn.Abort()

	// Three gang members and one standalone job each request one GPU.
	before := txn.GetQueueDemand("pool", "queue")[pc].GetByNameZeroIfMissing("nvidia.com/gpu")
	require.Equal(t, int64(4), before.Value())

	// Only the targeted member appears in the incremental database update.
	updatedJobs := []*jobdb.Job{gang[0]}
	events, err := s.generateUpdateMessages(armadacontext.Background(), txn, updatedJobs, nil)
	require.NoError(t, err)

	for _, job := range gang {
		updated := txn.GetById(job.Id())
		assert.True(t, updated.Cancelled(), "job %s should be cancelled", job.Id())
		assert.False(t, updated.Queued(), "job %s should no longer be queued", job.Id())
	}
	// Only the standalone job should still contribute to queued demand.
	require.True(t, txn.GetById(standalone.Id()).Queued())
	after := txn.GetQueueDemand("pool", "queue")[pc].GetByNameZeroIfMissing("nvidia.com/gpu")
	require.Equal(t, int64(1), after.Value())

	requireCancelledJobs(t, events, []string{gang[0].Id(), gang[1].Id(), gang[2].Id()})
}

func requireCancelledJobs(t *testing.T, events []*armadaevents.EventSequence, expectedIDs []string) {
	t.Helper()
	var cancelledIDs []string
	for _, seq := range events {
		require.Len(t, seq.Events, 1)
		cancelled := seq.Events[0].GetCancelledJob()
		require.NotNil(t, cancelled)
		cancelledIDs = append(cancelledIDs, cancelled.JobId)
	}
	require.ElementsMatch(t, expectedIDs, cancelledIDs)
}

func TestScheduler_GangCancellationPublishFailure(t *testing.T) {
	ctx := armadacontext.Background()
	gang := createNQueuedGangJob(3, "gang", 3)
	for i, member := range gang {
		gang[i] = member.WithValidated(true)
	}
	target := gang[0]
	repo := &testJobRepository{updatedJobs: []database.Job{{
		JobID:           target.Id(),
		Queue:           target.Queue(),
		JobSet:          target.Jobset(),
		Priority:        int64(target.Priority()),
		Queued:          true,
		Validated:       true,
		CancelRequested: true,
		Serial:          1,
	}}}
	publisher := &testPublisher{shouldError: true}
	s := newGangTimeoutScheduler(0, clock.NewFakeClock(time.Now()), &testSubmitChecker{checkSuccess: true})
	s.jobDb = testfixtures.NewJobDbWithJobs(gang)
	s.jobRepository = repo
	s.executorRepository = &testExecutorRepository{}
	s.leaderController = leaderelection.NewStandaloneLeaderController()
	s.publisher = publisher
	token := s.leaderController.GetToken()

	// The original request is synced separately. Failed publication must roll
	// back both the propagated requests and the terminal job transitions.
	jobsSerial, runsSerial := s.jobsSerial, s.runsSerial
	_, err := s.cycle(ctx, false, token, false, 1)
	require.ErrorContains(t, err, "testPublisher error")
	require.Empty(t, publisher.ReadAll())
	require.Equal(t, jobsSerial, s.jobsSerial)
	require.Equal(t, runsSerial, s.runsSerial)
	txn := s.jobDb.ReadTxn()
	for _, member := range gang {
		job := txn.GetById(member.Id())
		require.True(t, job.Queued())
		require.False(t, job.InTerminalState())
		require.Equal(t, member.Id() == target.Id(), job.CancelRequested())
	}

	// Retry the same database update with publication restored.
	publisher.shouldError = false
	_, err = s.cycle(ctx, false, token, false, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), s.jobsSerial)
	requireCancelledJobs(t, publisher.ReadAll(), []string{gang[0].Id(), gang[1].Id(), gang[2].Id()})
	txn = s.jobDb.ReadTxn()
	for _, member := range gang {
		job := txn.GetById(member.Id())
		require.True(t, job.Cancelled())
		require.False(t, job.Queued())
	}

	// Once the cursor advances, a normal cycle must not repeat the cancellation.
	repo.updatedJobs = nil
	_, err = s.cycle(ctx, false, token, false, 3)
	require.NoError(t, err)
	require.Empty(t, publisher.ReadAll())
}

func TestScheduler_GangCancellationRecovery(t *testing.T) {
	info := protoutil.MustMarshall(preemptibleGangSchedulingInfo)
	ids := []string{util.NewULID(), util.NewULID(), util.NewULID(), util.NewULID()}
	tests := map[string]struct {
		alreadyCancelledID   string
		expectedCancelledIDs []string
	}{
		"new leader processes a pending request without incremental updates": {
			expectedCancelledIDs: ids,
		},
		"partial delivery with a pending trigger cancels only remaining members": {
			alreadyCancelledID:   ids[3],
			expectedCancelledIDs: ids[:3],
		},
		// Once the sole trigger is terminal, no pending request remains to propagate.
		"partial delivery with a terminal trigger leaves siblings queued": {
			alreadyCancelledID: ids[0],
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx := armadacontext.Background()
			repo := &testJobRepository{}
			for i, id := range ids {
				repo.initialJobs = append(repo.initialJobs, database.Job{
					JobID:           id,
					Queue:           "queue",
					Queued:          true,
					Validated:       true,
					SchedulingInfo:  info,
					CancelRequested: i == 0,
					Serial:          int64(i + 1),
				})
			}
			publisher := &testPublisher{}
			s := newGangTimeoutScheduler(0, clock.NewFakeClock(time.Now()), &testSubmitChecker{checkSuccess: true})
			s.jobRepository = repo
			s.executorRepository = &testExecutorRepository{}
			s.leaderController = leaderelection.NewStandaloneLeaderController()
			s.publisher = publisher
			_, _, _, _, err := s.syncState(ctx, true)
			require.NoError(t, err)

			// A cancellation published by the previous leader may have reached
			// the database before the new leader performs its full reconciliation.
			if tc.alreadyCancelledID != "" {
				repo.updatedJobs = []database.Job{{JobID: tc.alreadyCancelledID, Cancelled: true, Serial: 5}}
			}
			token := s.leaderController.GetToken()
			_, err = s.cycle(ctx, true, token, false, 1)
			require.NoError(t, err)
			requireCancelledJobs(t, publisher.ReadAll(), tc.expectedCancelledIDs)
			txn := s.jobDb.ReadTxn()
			for _, id := range ids {
				job := txn.GetById(id)
				if id == tc.alreadyCancelledID {
					require.Nil(t, job)
					continue
				}
				require.NotNil(t, job)
				wantCancelled := slices.Contains(tc.expectedCancelledIDs, id)
				require.Equal(t, wantCancelled, job.Cancelled())
				require.Equal(t, !wantCancelled, job.Queued())
			}

			// Reprocessing the same state must not emit duplicate cancellations.
			repo.updatedJobs = nil
			_, err = s.cycle(ctx, true, token, false, 2)
			require.NoError(t, err)
			require.Empty(t, publisher.ReadAll())
		})
	}
}

func TestScheduler_QueuedGangCancellationEvents(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang", 3)
	// Give the individual target the smaller ID so it wins attribution in the mixed case.
	if gang[0].Id() > gang[1].Id() {
		gang[0], gang[1] = gang[1], gang[0]
	}
	gang[1] = gang[1].WithJobset("other-job-set")
	direct := gang[0].WithCancelRequested(true).WithCancelUser(pointer.String("alice")).WithCancelReason(pointer.String("bad input"))
	byJobSet := gang[1].WithCancelByJobsetRequested(true).WithCancelUser(pointer.String("bob")).WithCancelReason(pointer.String("stop batch"))

	tests := map[string]struct {
		updatedJobs []*jobdb.Job
		trigger     *jobdb.Job
	}{
		"individual request propagates across job sets": {
			updatedJobs: []*jobdb.Job{direct},
			trigger:     direct,
		},
		"job-set request propagates outside the targeted job set": {
			updatedJobs: []*jobdb.Job{byJobSet},
			trigger:     byJobSet,
		},
		"mixed requests retain their own metadata regardless of update order": {
			updatedJobs: []*jobdb.Job{byJobSet, direct},
			trigger:     direct,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			s := &Scheduler{
				clock:           clock.NewFakeClock(time.Now()),
				shortJobPenalty: scheduling.NewShortJobPenalty(nil),
			}
			txn := testfixtures.NewJobDbWithJobs(gang).WriteTxn()
			defer txn.Abort()
			require.NoError(t, txn.Upsert(tc.updatedJobs))

			events, err := s.generateUpdateMessages(armadacontext.Background(), txn, tc.updatedJobs, nil)
			require.NoError(t, err)
			var cancelledIDs []string
			for _, seq := range events {
				require.NotEmpty(t, seq.Events)
				cancelled := seq.Events[len(seq.Events)-1].GetCancelledJob()
				require.NotNil(t, cancelled)
				cancelledIDs = append(cancelledIDs, cancelled.JobId)
				job := txn.GetById(cancelled.JobId)
				require.NotNil(t, job)
				require.Equal(t, job.Queue(), seq.Queue)
				require.Equal(t, job.Jobset(), seq.JobSetName)

				// Only the original job-set target needs a CancelJob before CancelledJob.
				if cancelled.JobId == byJobSet.Id() && slices.Contains(tc.updatedJobs, byJobSet) {
					require.Len(t, seq.Events, 2)
					request := seq.Events[0].GetCancelJob()
					require.NotNil(t, request)
					require.Equal(t, byJobSet.Id(), request.JobId)
					require.Equal(t, "bob", request.Requestor)
					require.Equal(t, "stop batch", request.Reason)
				} else {
					require.Len(t, seq.Events, 1)
				}

				wantUser := *tc.trigger.CancelUser()
				wantReason := "Gang member " + tc.trigger.Id() + " cancelled: " + *tc.trigger.CancelReason()
				for _, target := range tc.updatedJobs {
					if cancelled.JobId == target.Id() {
						wantUser = *target.CancelUser()
						wantReason = *target.CancelReason()
					}
				}
				assert.Equal(t, wantUser, cancelled.Requestor)
				assert.Equal(t, wantReason, cancelled.Reason)
			}
			require.ElementsMatch(t, []string{gang[0].Id(), gang[1].Id(), gang[2].Id()}, cancelledIDs)
		})
	}
}

func TestScheduler_MixedStateGangCancellationPreservesOriginalScope(t *testing.T) {
	gang := createNQueuedGangJob(3, "gang", 3)
	for i, job := range gang {
		gang[i] = job.WithValidated(true)
	}
	queued, sibling := gang[0], gang[1]
	allocated := gang[2].WithQueued(false).WithQueuedVersion(1).WithNewRun("executor", "node", "node", "pool", 0)
	leased := allocated.WithUpdatedRun(allocated.LatestRun().WithLeased(true))
	pending := allocated.WithUpdatedRun(allocated.LatestRun().WithPending(true))
	running := allocated.WithUpdatedRun(allocated.LatestRun().WithRunning(true))

	tests := map[string]struct {
		target        *jobdb.Job
		otherMember   *jobdb.Job
		wantRunCancel bool
	}{
		"queued target with a leased sibling":  {target: queued, otherMember: leased},
		"queued target with a pending sibling": {target: queued, otherMember: pending},
		"queued target with a running sibling": {target: queued, otherMember: running},
		"running target with queued siblings":  {target: running, otherMember: queued, wantRunCancel: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			s := &Scheduler{
				clock:           clock.NewFakeClock(time.Now()),
				shortJobPenalty: scheduling.NewShortJobPenalty(nil),
			}
			target := tc.target.WithCancelRequested(true)
			txn := testfixtures.NewJobDbWithJobs([]*jobdb.Job{target, sibling, tc.otherMember}).WriteTxn()
			defer txn.Abort()

			// Only the target is in the update; the rest of the gang is in JobDB.
			events, err := s.generateUpdateMessages(armadacontext.Background(), txn, []*jobdb.Job{target}, nil)
			require.NoError(t, err)
			updated := txn.GetById(target.Id())
			require.True(t, updated.Cancelled())
			require.False(t, updated.Queued())
			for _, original := range []*jobdb.Job{sibling, tc.otherMember} {
				current := txn.GetById(original.Id())
				require.False(t, current.CancelRequested())
				require.False(t, current.Cancelled())
				require.Equal(t, original.Queued(), current.Queued())
				require.Equal(t, original.LatestRun(), current.LatestRun())
			}

			if !tc.wantRunCancel {
				requireCancelledJobs(t, events, []string{target.Id()})
				return
			}
			require.True(t, updated.LatestRun().Cancelled())
			require.False(t, updated.LatestRun().Running())
			require.Len(t, events, 1)
			require.Len(t, events[0].Events, 2)
			runCancelled := events[0].Events[0].GetJobRunCancelled()
			require.NotNil(t, runCancelled)
			require.Equal(t, target.Id(), runCancelled.JobId)
			require.Equal(t, target.LatestRun().Id(), runCancelled.RunId)
			require.Equal(t, target.Id(), events[0].Events[1].GetCancelledJob().GetJobId())
		})
	}
}

func TestScheduler_RequeuedGangCancellationPreservesRunHistory(t *testing.T) {
	gang := createNQueuedGangJob(2, "gang", 2)
	for i, job := range gang {
		// The previous lease was returned before the job was requeued.
		job = job.WithNewRun("executor", "node", "node", "pool", 0)
		previousRun := job.LatestRun().WithFailed(true).WithReturned(true)
		gang[i] = job.WithUpdatedRun(previousRun).WithQueuedVersion(2).WithValidated(true)
	}
	gang[1] = gang[1].WithJobset("other-job-set")

	tests := map[string]*jobdb.Job{
		"individual cancellation": gang[0].WithCancelRequested(true),
		"job-set cancellation":    gang[0].WithCancelByJobsetRequested(true),
	}
	for name, target := range tests {
		t.Run(name, func(t *testing.T) {
			s := &Scheduler{
				clock:           clock.NewFakeClock(time.Now()),
				shortJobPenalty: scheduling.NewShortJobPenalty(nil),
			}
			txn := testfixtures.NewJobDbWithJobs([]*jobdb.Job{target, gang[1]}).WriteTxn()
			defer txn.Abort()

			events, err := s.generateUpdateMessages(armadacontext.Background(), txn, []*jobdb.Job{target}, nil)
			require.NoError(t, err)
			for _, member := range gang {
				updated := txn.GetById(member.Id())
				require.True(t, updated.Cancelled())
				assert.Equal(t, member.LatestRun(), updated.LatestRun())
			}
			var cancelledIDs []string
			for _, seq := range events {
				for _, event := range seq.Events {
					assert.Nil(t, event.GetJobRunCancelled())
					if cancelled := event.GetCancelledJob(); cancelled != nil {
						cancelledIDs = append(cancelledIDs, cancelled.JobId)
					}
				}
			}
			require.ElementsMatch(t, []string{target.Id(), gang[1].Id()}, cancelledIDs)
		})
	}
}

func TestScheduler_GangCancellationAtTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	// The shared fixture sets gang ID "id" and a required cardinality of four.
	gangSchedulingInfo := protoutil.MustMarshall(preemptibleGangSchedulingInfo)
	tests := map[string]struct {
		cancelRequested bool
	}{
		"incomplete gang expires without cancellation":  {},
		"cancellation takes precedence over expiration": {cancelRequested: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			testClock := clock.NewFakeClock(start.Add(timeout))
			checker := &testSubmitChecker{checkSuccess: true}
			publisher := &testPublisher{}
			s := newGangTimeoutScheduler(timeout, testClock, checker)
			s.leaderController = leaderelection.NewStandaloneLeaderController()
			s.executorRepository = &testExecutorRepository{}
			s.publisher = publisher

			// Submit three distinct jobs to the same queue and gang, leaving it one member short.
			ids := []string{util.NewULID(), util.NewULID(), util.NewULID()}
			repo := &testJobRepository{}
			for _, id := range ids {
				repo.updatedJobs = append(repo.updatedJobs, database.Job{
					JobID:          id,
					Queue:          "queue",
					Queued:         true,
					Submitted:      start.UnixNano(),
					SchedulingInfo: gangSchedulingInfo,
				})
			}
			repo.updatedJobs[0].CancelRequested = tc.cancelRequested
			s.jobRepository = repo

			_, err := s.cycle(armadacontext.Background(), false, s.leaderController.GetToken(), false, 1)
			require.NoError(t, err)
			require.Empty(t, checker.checkedIDs)
			if !tc.cancelRequested {
				requireGangTimeoutRejections(t, publisher.eventSequences, ids, "gang id is incomplete after 10m0s: received 3 of 4 members")
				return
			}

			// Each member gets only a cancellation, never a timeout rejection.
			requireCancelledJobs(t, publisher.eventSequences, ids)
			txn := s.jobDb.ReadTxn()
			for _, id := range ids {
				job := txn.GetById(id)
				require.True(t, job.Cancelled())
				require.False(t, job.Failed())
				require.False(t, job.Queued())
			}
		})
	}
}

func TestScheduler_GangCancellationLateArrival(t *testing.T) {
	const timeout = 10 * time.Minute
	ctx := armadacontext.Background()
	testClock := clock.NewFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	checker := &testSubmitChecker{checkSuccess: true, pools: []string{"pool"}}
	publisher := &testPublisher{}
	repo := &testJobRepository{}
	s := newGangTimeoutScheduler(timeout, testClock, checker)
	s.leaderController = leaderelection.NewStandaloneLeaderController()
	s.executorRepository = &testExecutorRepository{}
	s.publisher = publisher
	s.jobRepository = repo

	// Cancel the three known members before the fourth member arrives.
	gangInfo := proto.Clone(preemptibleGangSchedulingInfo).(*schedulerobjects.JobSchedulingInfo)
	gangInfo.ObjectRequirements[0].GetPodRequirements().ResourceRequirements = &v1.ResourceRequirements{
		Requests: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
	}
	info := protoutil.MustMarshall(gangInfo)
	newMember := func() database.Job {
		return database.Job{
			JobID:          util.NewULID(),
			Queue:          "queue",
			Queued:         true,
			Submitted:      testClock.Now().UnixNano(),
			SchedulingInfo: info,
		}
	}
	repo.updatedJobs = []database.Job{newMember(), newMember(), newMember()}
	repo.updatedJobs[0].CancelRequested = true
	_, err := s.cycle(ctx, false, s.leaderController.GetToken(), false, 1)
	require.NoError(t, err)
	require.Len(t, publisher.ReadAll(), 3)
	txn := s.jobDb.ReadTxn()
	for _, member := range repo.updatedJobs {
		require.True(t, txn.GetById(member.JobID).Cancelled())
	}

	// The same gang ID must not carry over the cancellation or the original deadline.
	testClock.Step(timeout + time.Minute)
	late := newMember()
	repo.updatedJobs = []database.Job{late}
	_, err = s.cycle(ctx, false, s.leaderController.GetToken(), false, 2)
	require.NoError(t, err)
	require.Empty(t, publisher.ReadAll())
	txn = s.jobDb.ReadTxn()
	job := txn.GetById(late.JobID)
	require.True(t, job.Queued())
	require.False(t, job.CancelRequested())
	require.False(t, job.Validated())
	require.Empty(t, job.Pools())
	require.Empty(t, txn.GetQueueDemand("pool", "queue"))

	// With no further submissions, only the late member expires at its own deadline.
	repo.updatedJobs = nil
	testClock.Step(timeout - time.Nanosecond)
	_, err = s.cycle(ctx, false, s.leaderController.GetToken(), false, 3)
	require.NoError(t, err)
	require.Empty(t, publisher.ReadAll())
	testClock.Step(time.Nanosecond)
	_, err = s.cycle(ctx, false, s.leaderController.GetToken(), false, 4)
	require.NoError(t, err)
	requireGangTimeoutRejections(t, publisher.ReadAll(), []string{late.JobID}, "gang id is incomplete after 10m0s: received 1 of 4 members")
	require.Empty(t, checker.checkedIDs)
}

func TestSubmitCheck_InvalidGangResource(t *testing.T) {
	testClock := clock.NewFakeClock(time.Now())
	s := &Scheduler{
		queueCache: &testQueueCache{}, gangValidator: NewGangValidator(0, testClock),
		submitChecker: &testSubmitChecker{checkSuccess: true, pools: []string{"pool"}},
		metrics:       schedulerMetrics, clock: testClock,
		shortJobPenalty: scheduling.NewShortJobPenalty(nil),
	}
	gang := createNQueuedGangJob(2, "gang", 2)
	for i, job := range gang {
		gang[i] = job.WithValidated(false).WithPools(nil)
	}
	gang[1].PodRequirements().ResourceRequirements.Requests["example.org/unknown"] = resource.MustParse("1")
	txn := testfixtures.NewJobDbWithJobs(gang).WriteTxn()
	defer txn.Abort()
	events, err := s.submitCheck(armadacontext.Background(), txn)
	require.NoError(t, err)
	require.Len(t, events, 2)
	for _, job := range gang {
		updated := txn.GetById(job.Id())
		require.True(t, updated.Failed())
		require.False(t, updated.Validated())
		require.Empty(t, updated.Pools())
	}
	require.Empty(t, txn.GetQueueDemand("pool", "queue"))
}

func TestSubmitCheck_GangValidation(t *testing.T) {
	gang := createNQueuedGangJob(2, "gang", 2)
	first := gang[0].WithValidated(false).WithPools(nil)
	replacement := gang[1].WithValidated(false).WithPools(nil)
	standalone := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1).WithQueued(true).WithValidated(false).WithPools(nil)

	tests := map[string]struct {
		jobs               []*jobdb.Job
		expectedCheckedIDs []string
		expectedWaitingIDs []string
	}{
		"Incomplete gang awaits remaining members": {
			jobs:               []*jobdb.Job{first},
			expectedWaitingIDs: []string{first.Id()},
		},
		"Incomplete gang does not block standalone jobs": {
			jobs:               []*jobdb.Job{first, standalone},
			expectedCheckedIDs: []string{standalone.Id()},
			expectedWaitingIDs: []string{first.Id()},
		},
		"Previously validated members count towards completeness": {
			// After cancellation, only the replacement needs a submit check.
			jobs:               []*jobdb.Job{first.WithValidated(true).WithPools([]string{"pool"}), replacement},
			expectedCheckedIDs: []string{replacement.Id()},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			checker := &testSubmitChecker{checkSuccess: true, pools: []string{"pool"}}
			testClock := clock.NewFakeClock(time.Now())
			s := &Scheduler{
				queueCache: &testQueueCache{}, submitChecker: checker, gangValidator: NewGangValidator(0, testClock),
				metrics: schedulerMetrics, clock: testClock,
			}
			txn := testfixtures.NewJobDbWithJobs(tc.jobs).WriteTxn()
			defer txn.Abort()

			events, err := s.submitCheck(armadacontext.Background(), txn)
			require.NoError(t, err)
			require.ElementsMatch(t, tc.expectedCheckedIDs, checker.checkedIDs)
			require.Len(t, events, len(tc.expectedCheckedIDs))
			for _, id := range tc.expectedCheckedIDs {
				require.True(t, txn.GetById(id).Validated())
				require.Equal(t, checker.pools, txn.GetById(id).Pools())
			}
			for _, id := range tc.expectedWaitingIDs {
				require.False(t, txn.GetById(id).Validated())
				require.Empty(t, txn.GetById(id).Pools())
			}
		})
	}
}

func TestSubmitCheck_IncompleteGangBecomesComplete(t *testing.T) {
	ctx := armadacontext.Background()
	checker := &testSubmitChecker{checkSuccess: true, pools: []string{"pool"}}
	testClock := clock.NewFakeClock(time.Now())
	s := &Scheduler{
		queueCache: &testQueueCache{}, submitChecker: checker, gangValidator: NewGangValidator(0, testClock),
		metrics: schedulerMetrics, clock: testClock,
		jobDb: testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
	}

	// On startup, recover three of the four required members. Without the fourth,
	// none should reach the submit checker or receive pools that count towards demand.
	info := protoutil.MustMarshall(preemptibleGangSchedulingInfo)
	ids := []string{util.NewULID(), util.NewULID(), util.NewULID()}
	repo := &testJobRepository{}
	for _, id := range ids {
		repo.initialJobs = append(repo.initialJobs, database.Job{JobID: id, Queue: "queue", Queued: true, SchedulingInfo: info})
	}
	s.jobRepository = repo
	_, _, _, _, err := s.syncState(ctx, true)
	require.NoError(t, err)
	txn := s.jobDb.WriteTxn()
	defer txn.Abort()
	events, err := s.submitCheck(ctx, txn)
	require.NoError(t, err)
	require.Empty(t, checker.checkedIDs)
	require.Empty(t, events)
	for _, id := range ids {
		require.False(t, txn.GetById(id).Validated())
		require.Empty(t, txn.GetById(id).Pools())
	}

	// Submit the fourth member and simulate the submit checker reaching its deadline.
	// All four jobs reach the checker, but missing results must not trigger rejections.
	newMembers := testfixtures.WithGangJobDetails(testfixtures.N1Cpu4GiJobs("queue", testfixtures.PriorityClass1, 1), "id", 4, "uniformity")
	last := newMembers[0].WithQueued(true).WithValidated(false).WithPools(nil)
	ids = append(ids, last.Id())
	require.NoError(t, txn.Upsert([]*jobdb.Job{last}))
	checker.deferResults = true
	events, err = s.submitCheck(ctx, txn)
	require.NoError(t, err)
	require.Empty(t, events)
	require.ElementsMatch(t, ids, checker.checkedIDs)

	// Retry the whole gang together. Only now should all four jobs receive pools.
	checker.checkedIDs = nil
	checker.deferResults = false
	events, err = s.submitCheck(ctx, txn)
	require.NoError(t, err)
	require.ElementsMatch(t, ids, checker.checkedIDs)
	require.Len(t, events, 4)
	for _, id := range ids {
		require.True(t, txn.GetById(id).Validated())
		require.Equal(t, checker.pools, txn.GetById(id).Pools())
	}
}

func newGangTimeoutScheduler(timeout time.Duration, testClock *clock.FakeClock, checker *testSubmitChecker) *Scheduler {
	return &Scheduler{
		jobDb:           testfixtures.NewJobDb(testfixtures.TestResourceListFactory),
		queueCache:      &testQueueCache{},
		submitChecker:   checker,
		gangValidator:   NewGangValidator(timeout, testClock),
		clock:           testClock,
		metrics:         schedulerMetrics,
		shortJobPenalty: scheduling.NewShortJobPenalty(nil),
	}
}

func TestSubmitCheck_IncompleteGangExpires(t *testing.T) {
	const timeout = 10 * time.Minute
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ctx := armadacontext.Background()
	gangInfo := proto.Clone(preemptibleGangSchedulingInfo).(*schedulerobjects.JobSchedulingInfo)
	gangInfo.ObjectRequirements[0].GetPodRequirements().ResourceRequirements = &v1.ResourceRequirements{
		Requests: v1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
	}
	info := protoutil.MustMarshall(gangInfo)
	newMember := func(submitted time.Time) database.Job {
		return database.Job{
			JobID: util.NewULID(), Queue: "queue", Queued: true,
			Submitted: submitted.UnixNano(), SchedulingInfo: info,
		}
	}

	tests := map[string]struct {
		recoverAfterDeadline  bool
		cordon                bool
		completeWhileCordoned bool
	}{
		// All three members wait until the oldest reaches the timeout, then expire together.
		"expires at the deadline": {},
		// Loading jobs at startup must not reset the timeout measured from submission.
		"restart preserves the original deadline": {recoverAfterDeadline: true},
		// Cordoning delays rejection without pausing the clock.
		"expires on the first check after uncordoning": {cordon: true},
		// If the fourth member arrives before uncordoning, validate the complete gang despite its age.
		"completed while cordoned after the deadline": {cordon: true, completeWhileCordoned: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			now := start.Add(timeout - time.Nanosecond)
			if tc.recoverAfterDeadline {
				now = start.Add(timeout + time.Minute)
			}
			testClock := clock.NewFakeClock(now)
			queue := &api.Queue{Name: "queue"}
			checker := &testSubmitChecker{checkSuccess: true, pools: []string{"pool"}}
			repo := &testJobRepository{initialJobs: []database.Job{
				newMember(start), newMember(start.Add(time.Minute)), newMember(start.Add(2 * time.Minute)),
			}}
			ids := []string{repo.initialJobs[0].JobID, repo.initialJobs[1].JobID, repo.initialJobs[2].JobID}
			s := newGangTimeoutScheduler(timeout, testClock, checker)
			s.jobRepository = repo
			s.queueCache = &testQueueCache{queues: []*api.Queue{queue}}
			_, _, _, _, err := s.syncState(ctx, true)
			require.NoError(t, err)

			// Commit each check so the next cycle sees the previous job transitions.
			check := func() []*armadaevents.EventSequence {
				t.Helper()
				txn := s.jobDb.WriteTxn()
				defer txn.Abort()
				events, err := s.submitCheck(ctx, txn)
				require.NoError(t, err)
				txn.Commit()
				return events
			}
			if !tc.recoverAfterDeadline {
				require.Empty(t, check())
				require.Empty(t, checker.checkedIDs)
				txn := s.jobDb.ReadTxn()
				for _, id := range ids {
					job := txn.GetById(id)
					require.True(t, job.Queued())
					require.False(t, job.Validated())
					require.Empty(t, job.Pools())
				}
				require.Empty(t, txn.GetQueueDemand("pool", "queue"))
				queue.Cordoned = tc.cordon
				testClock.Step(time.Nanosecond)
			}
			if tc.cordon {
				testClock.Step(time.Minute)
				require.Empty(t, check())
				require.Empty(t, checker.checkedIDs)
				if tc.completeWhileCordoned {
					last := newMember(testClock.Now())
					repo.updatedJobs = []database.Job{last}
					_, _, _, _, err := s.syncState(ctx, false)
					require.NoError(t, err)
					ids = append(ids, last.JobID)

					// Completing the gang must not bypass queue cordoning.
					require.Empty(t, check())
					require.Empty(t, checker.checkedIDs)
				}
				queue.Cordoned = false
			}

			events := check()
			if tc.completeWhileCordoned {
				require.ElementsMatch(t, ids, checker.checkedIDs)
				require.Len(t, events, 4)
				var validatedIDs []string
				for _, es := range events {
					require.Len(t, es.Events, 1)
					validated := es.Events[0].GetJobValidated()
					require.NotNil(t, validated)
					validatedIDs = append(validatedIDs, validated.JobId)
				}
				require.ElementsMatch(t, ids, validatedIDs)

				txn := s.jobDb.ReadTxn()
				for _, id := range ids {
					require.True(t, txn.GetById(id).Validated())
					require.Equal(t, checker.pools, txn.GetById(id).Pools())
				}
				gpu := txn.GetQueueDemand("pool", "queue")[testfixtures.PriorityClass1].GetByNameZeroIfMissing("nvidia.com/gpu")
				require.Equal(t, int64(32), gpu.Value())
				return
			}

			requireGangTimeoutRejections(t, events, ids, "gang id is incomplete after 10m0s: received 3 of 4 members")
			txn := s.jobDb.ReadTxn()
			for _, id := range ids {
				job := txn.GetById(id)
				require.True(t, job.Failed())
				require.False(t, job.Queued())
				require.False(t, job.Validated())
				require.Empty(t, job.Pools())
			}
			require.Empty(t, txn.GetQueueDemand("pool", "queue"))
			require.Empty(t, check(), "terminal jobs must not be rejected again")
			require.Empty(t, checker.checkedIDs)
		})
	}
}

func TestSubmitCheck_IncompleteGangTimeoutMembership(t *testing.T) {
	const timeout = 10 * time.Minute
	start := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ctx := armadacontext.Background()
	newMember := func(submitted time.Time) *jobdb.Job {
		return createNQueuedGangJob(1, "example-gang", 3)[0].WithSubmittedTime(submitted.UnixNano()).WithValidated(false).WithPools(nil)
	}

	t.Run("validated sibling counts towards the deadline but is not rejected", func(t *testing.T) {
		testClock := clock.NewFakeClock(start.Add(timeout))
		checker := &testSubmitChecker{checkSuccess: true}
		s := newGangTimeoutScheduler(timeout, testClock, checker)
		sibling := newMember(start).WithValidated(true).WithPools([]string{"pool"})
		replacement := newMember(testClock.Now())
		txn := s.jobDb.WriteTxn()
		defer txn.Abort()
		require.NoError(t, txn.Upsert([]*jobdb.Job{sibling, replacement}))

		events, err := s.submitCheck(ctx, txn)
		require.NoError(t, err)
		requireGangTimeoutRejections(t, events, []string{replacement.Id()}, "gang example-gang is incomplete after 10m0s: received 2 of 3 members")
		require.Empty(t, checker.checkedIDs)
		require.True(t, txn.GetById(replacement.Id()).Failed())
		remaining := txn.GetById(sibling.Id())
		require.True(t, remaining.Queued())
		require.True(t, remaining.Validated())
		require.False(t, remaining.InTerminalState())
		require.Equal(t, sibling.Pools(), remaining.Pools())
	})

	t.Run("late arrival gets a fresh deadline after all members expire", func(t *testing.T) {
		testClock := clock.NewFakeClock(start.Add(timeout))
		checker := &testSubmitChecker{checkSuccess: true}
		s := newGangTimeoutScheduler(timeout, testClock, checker)
		first := newMember(start)
		txn := s.jobDb.WriteTxn()
		defer txn.Abort()
		require.NoError(t, txn.Upsert([]*jobdb.Job{first}))
		const reason = "gang example-gang is incomplete after 10m0s: received 1 of 3 members"
		events, err := s.submitCheck(ctx, txn)
		require.NoError(t, err)
		requireGangTimeoutRejections(t, events, []string{first.Id()}, reason)

		late := newMember(testClock.Now())
		require.NoError(t, txn.Upsert([]*jobdb.Job{late}))
		events, err = s.submitCheck(ctx, txn)
		require.NoError(t, err)
		require.Empty(t, events)
		require.True(t, txn.GetById(late.Id()).Queued())
		require.False(t, txn.GetById(late.Id()).Validated())

		testClock.Step(timeout)
		events, err = s.submitCheck(ctx, txn)
		require.NoError(t, err)
		requireGangTimeoutRejections(t, events, []string{late.Id()}, reason)
		require.Empty(t, checker.checkedIDs)
	})
}

func requireGangTimeoutRejections(t *testing.T, events []*armadaevents.EventSequence, ids []string, reason string) {
	t.Helper()
	var rejectedIDs []string
	for _, seq := range events {
		require.Len(t, seq.Events, 1)
		jobErrors := seq.Events[0].GetJobErrors()
		require.NotNil(t, jobErrors)
		require.Len(t, jobErrors.Errors, 1)
		jobErr := jobErrors.Errors[0]
		require.True(t, jobErr.Terminal)
		require.NotNil(t, jobErr.GetJobRejected())
		require.Equal(t, reason, jobErr.GetJobRejected().Message)
		rejectedIDs = append(rejectedIDs, jobErrors.JobId)
	}
	require.ElementsMatch(t, ids, rejectedIDs)
}

type testGangValidator struct {
	validateSuccess bool
}

func (t *testGangValidator) Validate(txn *jobdb.Txn, jobs []*jobdb.Job) ([]*gangJobValidationDetails, error) {
	if t.validateSuccess {
		return nil, nil
	}
	result := make([]*gangJobValidationDetails, 0, len(jobs))
	for _, job := range jobs {
		result = append(result, &gangJobValidationDetails{jobId: job.Id(), reason: "invalid"})
	}
	return result, nil
}

type testSubmitChecker struct {
	checkSuccess bool
	checkedIDs   []string
	pools        []string
	deferResults bool
}

func (t *testSubmitChecker) Check(_ *armadacontext.Context, jobs []*jobdb.Job) (map[string]schedulingResult, map[string]time.Duration, error) {
	result := make(map[string]schedulingResult)
	for _, job := range jobs {
		t.checkedIDs = append(t.checkedIDs, job.Id())
		if t.deferResults {
			continue
		}
		if t.checkSuccess {
			result[job.Id()] = schedulingResult{isSchedulable: true, pools: t.pools}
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

func (t *testJobRepository) FindInactiveRuns(ctx *armadacontext.Context, runIds []string) ([]string, error) {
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
		if run := job.LatestRun(); run != nil {
			job = job.WithUpdatedRun(run.WithRunning(false).WithFailed(true))
		} else {
			return nil, errors.Errorf("attempting to preempt job %s with no associated runs", job.Id())
		}
		job = job.WithQueued(false).WithFailed(true)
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
		if run := job.LatestRun(); run != nil {
			job = job.WithUpdatedRun(run.WithRunning(false).WithFailed(true))
		} else {
			return nil, errors.Errorf("attempting to preempt job %s with no associated runs", job.Id())
		}
		job = job.WithQueued(false).WithFailed(true)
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
					jobsToSchedule: tc.idsOfJobsToSchedule,
					jobsToPreempt:  tc.idsOfJobsToPreempt,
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
