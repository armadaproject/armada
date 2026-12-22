package scheduler

import (
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	testclock "k8s.io/utils/clock/testing"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/pointer"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	schedulermocks "github.com/armadaproject/armada/internal/scheduler/mocks"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/api"
)

func TestSubmitChecker_CheckJobDbJobs(t *testing.T) {
	defaultTimeout := 15 * time.Minute
	baseTime := time.Now().UTC()
	// expiredTime := baseTime.Add(-defaultTimeout).Add(-1 * time.Second)
	smallJob1 := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	smallJob2 := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	smallGpuJob := testfixtures.Test1GpuJob("queue", testfixtures.PriorityClass4PreemptibleAway)
	smallAwayJob := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass4PreemptibleAway)
	gpuTolerantCpuJob := testfixtures.Test1Cpu4GiJobWithGpuToleration("queue", testfixtures.PriorityClass4PreemptibleAway)
	largeJob1 := testfixtures.Test32Cpu256GiJobWithLargeJobToleration("queue", testfixtures.PriorityClass1)

	// This Gang job will fit
	smallGangJob := testfixtures.
		WithGangAnnotationsJobs(testfixtures.N1Cpu4GiJobs("queue", testfixtures.PriorityClass1, 2))

	// This gang job doesn't fit as we only have room for three of these jobs
	largeGangJob := testfixtures.
		WithGangAnnotationsJobs(testfixtures.N1Cpu4GiJobs("queue", testfixtures.PriorityClass1, 4))

	batchJobs := testfixtures.N1Cpu4GiJobs("queue", testfixtures.PriorityClass1, 20)

	schedulingConfig := testfixtures.TestSchedulingConfig()
	schedulingConfig.Pools = []configuration.PoolConfig{
		{Name: "cpu"},
		{Name: "cpu2"},
		{Name: "cpu-disallowed-resources", ExperimentalUnscheduledResources: []string{"cpu"}},
		{Name: "gpu"},
		{
			Name:                             "cpu-away",
			AwayPools:                        []configuration.AwayPoolConfig{{Name: "gpu"}},
			ExperimentalUnscheduledResources: []string{"nvidia.com/gpu"},
		},
		{Name: "cpu-grouped-1", ExperimentalSubmissionGroup: "group-1"},
		{Name: "cpu-grouped-2", ExperimentalSubmissionGroup: "group-1"},
	}

	type submitCheckCase struct {
		executorTimeout   time.Duration
		executors         []*schedulerobjects.Executor
		jobs              []*jobdb.Job
		expectedResult    map[string]schedulingResult
		queue             *api.Queue
		submitCheckConfig *configuration.SubmitCheckConfig
		clockStep         time.Duration
	}
	tests := map[string]submitCheckCase{
		"One job schedulable": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"One job schedulable, multiple executors": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu")),
				Executor(SmallNode("cpu")),
			},
			jobs: []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"One job schedulable, multiple executors but only fits on one": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu")), Executor()},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Job schedulable when its only node is cordoned": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(cordon(SmallNode("cpu")))},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"GPU job schedulable when all GPU nodes are cordoned": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(cordon(GpuNode("gpu")))},
			jobs:            []*jobdb.Job{smallGpuJob},
			expectedResult: map[string]schedulingResult{
				smallGpuJob.Id(): {isSchedulable: true, pools: []string{"gpu"}},
			},
		},
		"One job schedulable, jobs not assigned to pools with matching disallowed resources": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu")),
				Executor(SmallNode("cpu-disallowed-resources")),
				Executor(SmallNode("cpu2")),
			},
			jobs: []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu", "cpu2"}},
			},
		},
		"One job schedulable, home jobs not assigned to away pools": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(GpuNode("gpu")),
			},
			jobs: []*jobdb.Job{smallGpuJob},
			expectedResult: map[string]schedulingResult{
				// The job can theoretically schedule:
				// - On the "gpu" pool as a home job
				// - On the "cpu-away" pool, which has "gpu" as an away pool
				// It is kept off "cpu-away" by that pool banning nvidia.com/gpu, not by
				// anything in the pool sweep itself.
				smallGpuJob.Id(): {isSchedulable: true, pools: []string{"gpu"}},
			},
		},
		"One job schedulable, home job on an away pool, borrowing pool also viable": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(GpuNode("gpu")),
			},
			jobs: []*jobdb.Job{gpuTolerantCpuJob},
			expectedResult: map[string]schedulingResult{
				// This job requests no GPU but tolerates the gpu taint, so it is a home
				// job on the "gpu" pool and is not excluded from "cpu-away" by that
				// pool's nvidia.com/gpu ban. It is therefore eligible for both.
				gpuTolerantCpuJob.Id(): {isSchedulable: true, pools: []string{"cpu-away", "gpu"}},
			},
		},
		"One job schedulable, away pools": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu")),
				Executor(GpuNode("gpu")),
			},
			jobs: []*jobdb.Job{smallAwayJob},
			expectedResult: map[string]schedulingResult{
				smallAwayJob.Id(): {isSchedulable: true, pools: []string{"cpu", "cpu-away"}},
			},
		},
		"One job schedulable, away pools, multiple executors": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu")),
				Executor(GpuNode("gpu")),
				Executor(GpuNode("gpu")),
			},
			jobs: []*jobdb.Job{smallAwayJob},
			expectedResult: map[string]schedulingResult{
				smallAwayJob.Id(): {isSchedulable: true, pools: []string{"cpu", "cpu-away"}},
			},
		},
		"One job schedulable - scheduling group": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu-grouped-1"))},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu-grouped-1", "cpu-grouped-2"}},
			},
		},
		"One job schedulable, multiple pools": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu")),
				Executor(SmallNode("cpu2")),
			},
			jobs: []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu", "cpu2"}},
			},
		},
		"One job schedulable, one executor, multiple pools": {
			executorTimeout: defaultTimeout,
			executors: []*schedulerobjects.Executor{
				Executor(SmallNode("cpu"), SmallNode("cpu2")),
			},
			jobs: []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu", "cpu2"}},
			},
		},
		"Two jobs schedules": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{smallJob1, smallJob2},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
				smallJob2.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"One job schedulable, one not due to resources": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{smallJob1, largeJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeJob1.Id(): {isSchedulable: false},
			},
		},
		"No jobs schedulable due to resources": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{largeJob1},
			expectedResult: map[string]schedulingResult{
				largeJob1.Id(): {isSchedulable: false},
			},
		},
		"No jobs schedulable due to selector": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{testfixtures.WithNodeSelectorJob(map[string]string{"foo": "bar"}, smallJob1)},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: false},
			},
		},
		"Gang Schedules - one cluster one node": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            smallGangJob,
			expectedResult: map[string]schedulingResult{
				smallGangJob[0].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				smallGangJob[1].Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Gang Schedules - one cluster multiple node": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"), SmallNode("cpu"))},
			jobs:            largeGangJob,
			expectedResult: map[string]schedulingResult{
				largeGangJob[0].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[1].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[2].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[3].Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Gang Schedules - multiple cluster": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu")), Executor(SmallNode("cpu"))},
			jobs:            largeGangJob,
			expectedResult: map[string]schedulingResult{
				largeGangJob[0].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[1].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[2].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[3].Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Individual jobs fit but gang doesn't": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            largeGangJob,
			expectedResult: map[string]schedulingResult{
				largeGangJob[0].Id(): {isSchedulable: false},
				largeGangJob[1].Id(): {isSchedulable: false},
				largeGangJob[2].Id(): {isSchedulable: false},
				largeGangJob[3].Id(): {isSchedulable: false},
			},
		},
		"Individual jobs fit but gang doesn't on mixed pool cluster": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"), SmallNode("cpu2"))},
			jobs:            largeGangJob,
			expectedResult: map[string]schedulingResult{
				largeGangJob[0].Id(): {isSchedulable: false},
				largeGangJob[1].Id(): {isSchedulable: false},
				largeGangJob[2].Id(): {isSchedulable: false},
				largeGangJob[3].Id(): {isSchedulable: false},
			},
		},
		"One job fits, one gang doesn't, out of order": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{largeGangJob[0], smallJob1, largeGangJob[1], largeGangJob[2], largeGangJob[3]},
			expectedResult: map[string]schedulingResult{
				largeGangJob[0].Id(): {isSchedulable: false},
				largeGangJob[1].Id(): {isSchedulable: false},
				largeGangJob[2].Id(): {isSchedulable: false},
				largeGangJob[3].Id(): {isSchedulable: false},
				smallJob1.Id():       {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"One job exceeds queue fraction limit": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: false},
			},
			queue: &api.Queue{
				Name:           "queue",
				PriorityFactor: 100,
				ResourceLimitsByPriorityClassName: map[string]*api.PriorityClassResourceLimits{
					testfixtures.PriorityClass1: {
						MaximumResourceFraction: map[string]float64{
							"cpu": 0.0001,
						},
					},
				},
			},
		},
		"One job exceeds total floating resources": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs: testfixtures.WithRequestsJobs(
				schedulerobjects.ResourceList{
					Resources: map[string]*resource.Quantity{
						"test-floating-resource": pointer.MustParseResource("11"),
					},
				},
				[]*jobdb.Job{smallJob1}),
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: false},
			},
		},
		"Per-queue time limit stops checking jobs": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            batchJobs,
			submitCheckConfig: &configuration.SubmitCheckConfig{
				MaxDurationPerQueue: 5 * time.Second,
			},
			clockStep: time.Second,
			expectedResult: map[string]schedulingResult{
				batchJobs[0].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				batchJobs[1].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				batchJobs[2].Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Global time limit stops checking jobs": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            batchJobs,
			submitCheckConfig: &configuration.SubmitCheckConfig{
				MaxDuration: 8 * time.Second,
			},
			clockStep: time.Second,
			expectedResult: map[string]schedulingResult{
				batchJobs[0].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				batchJobs[1].Id(): {isSchedulable: true, pools: []string{"cpu"}},
				batchJobs[2].Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Generous time limit checks all jobs": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            append([]*jobdb.Job{smallJob1, smallJob2}, largeGangJob...),
			submitCheckConfig: &configuration.SubmitCheckConfig{
				MaxDuration:         9 * time.Second,
				MaxDurationPerQueue: 9 * time.Second,
			},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id():       {isSchedulable: true, pools: []string{"cpu"}},
				smallJob2.Id():       {isSchedulable: true, pools: []string{"cpu"}},
				largeGangJob[0].Id(): {isSchedulable: false, pools: []string(nil), reason: ""},
				largeGangJob[1].Id(): {isSchedulable: false, pools: []string(nil), reason: ""},
				largeGangJob[2].Id(): {isSchedulable: false, pools: []string(nil), reason: ""},
				largeGangJob[3].Id(): {isSchedulable: false, pools: []string(nil), reason: ""},
			},
		},
		"Zero limits mean no limit": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            []*jobdb.Job{smallJob1, smallJob2},
			submitCheckConfig: &configuration.SubmitCheckConfig{
				MaxDuration:         0,
				MaxDurationPerQueue: 0,
			},
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
				smallJob2.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
		"Partial gang deferred when time limit splits members": {
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(SmallNode("cpu"))},
			jobs:            append([]*jobdb.Job{smallJob1, smallJob2}, largeGangJob...),
			submitCheckConfig: &configuration.SubmitCheckConfig{
				MaxDurationPerQueue: 3 * time.Second,
			},
			clockStep: time.Second,
			expectedResult: map[string]schedulingResult{
				smallJob1.Id(): {isSchedulable: true, pools: []string{"cpu"}},
				smallJob2.Id(): {isSchedulable: true, pools: []string{"cpu"}},
			},
		},
	}
	for _, key := range map[string]string{
		"legacy master": "node-role.kubernetes.io/master",
		"control plane": "node-role.kubernetes.io/control-plane",
	} {
		masterTaint := &v1.Taint{Key: key, Effect: v1.TaintEffectNoSchedule}
		workerTaint := &v1.Taint{Key: "example.com/user", Effect: v1.TaintEffectNoSchedule}
		master := SmallNode("cpu")
		master.Unschedulable = true
		master.Taints = []*v1.Taint{masterTaint}
		master.NodeTaints = []*schedulerobjects.NodeTaint{{Taint: masterTaint}}
		worker := SmallNode("cpu")
		worker.Taints = []*v1.Taint{workerTaint}
		worker.NodeTaints = []*schedulerobjects.NodeTaint{{Taint: workerTaint, Category: "user", UserFacing: true}}
		tests["untolerated user and "+key+" taints reject job"] = submitCheckCase{
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(master, worker)},
			jobs:            []*jobdb.Job{smallJob1},
			expectedResult:  map[string]schedulingResult{smallJob1.Id(): {isSchedulable: false}},
		}

		requirements := testfixtures.Test1Cpu4GiPodReqs()
		requirements.Tolerations = []v1.Toleration{{Key: key, Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}}
		toleratingJob := testfixtures.TestJob("queue", util.ULID(), testfixtures.PriorityClass1, requirements)
		masterOnly := SmallNode("cpu")
		masterOnly.Unschedulable = true
		masterOnly.Taints = []*v1.Taint{masterTaint}
		masterOnly.NodeTaints = []*schedulerobjects.NodeTaint{{Taint: masterTaint}}
		tests["job tolerating "+key+" can use control-plane node"] = submitCheckCase{
			executorTimeout: defaultTimeout,
			executors:       []*schedulerobjects.Executor{Executor(masterOnly)},
			jobs:            []*jobdb.Job{toleratingJob},
			expectedResult:  map[string]schedulingResult{toleratingJob.Id(): {isSchedulable: true, pools: []string{"cpu"}}},
		}
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			var allQueues []*api.Queue
			if tc.queue != nil {
				allQueues = []*api.Queue{tc.queue}
			} else {
				allQueues = []*api.Queue{{Name: "queue"}}
			}

			ctrl := gomock.NewController(t)
			mockExecutorRepo := schedulermocks.NewMockExecutorRepository(ctrl)
			mockExecutorRepo.EXPECT().GetExecutors(ctx).Return(tc.executors, nil).AnyTimes()
			mockQueueCache := schedulermocks.NewMockQueueCache(ctrl)
			mockQueueCache.EXPECT().GetAll(ctx).Return(allQueues, nil).AnyTimes()
			floatingResources, _ := floatingresources.NewFloatingResourceTypes(
				[]configuration.FloatingResourceConfig{
					{
						Name: "test-floating-resource",
						Pools: []configuration.FloatingResourcePoolConfig{
							{
								Name:     "cpu",
								Quantity: resource.MustParse("10"),
							},
						},
					},
				},
				testfixtures.TestResourceListFactory)
			testSubmitCheckConfig := configuration.SubmitCheckConfig{}
			if tc.submitCheckConfig != nil {
				testSubmitCheckConfig = *tc.submitCheckConfig
			}
			fakeClock := testclock.NewFakeClock(baseTime)
			submitCheck := NewSubmitChecker(schedulingConfig,
				testSubmitCheckConfig,
				mockExecutorRepo,
				mockQueueCache,
				floatingResources,
				testfixtures.TestResourceListFactory)
			if tc.clockStep > 0 {
				submitCheck.clock = testfixtures.NewSteppingClock(baseTime, tc.clockStep)
			} else {
				submitCheck.clock = fakeClock
			}
			err := submitCheck.Initialise(ctx)
			assert.NoError(t, err)
			results, _, err := submitCheck.Check(ctx, tc.jobs)
			require.NoError(t, err)

			require.Equal(t, len(tc.expectedResult), len(results))
			for id, expected := range tc.expectedResult {
				actualResult, ok := results[id]
				require.True(t, ok)
				actualResult.reason = ""

				slices.Sort(actualResult.pools)
				slices.Sort(expected.pools)
				assert.Equal(t, expected, actualResult)
			}
		})
	}
}

func TestSubmitChecker_NoConfiguredPools(t *testing.T) {
	ctx := armadacontext.Background()
	ctrl := gomock.NewController(t)
	executors := schedulermocks.NewMockExecutorRepository(ctrl)
	executors.EXPECT().GetExecutors(ctx).Return([]*schedulerobjects.Executor{Executor(SmallNode("cpu"))}, nil)
	queues := schedulermocks.NewMockQueueCache(ctrl)
	queues.EXPECT().GetAll(ctx).Return([]*api.Queue{{Name: "queue"}}, nil)

	config := testfixtures.TestSchedulingConfig()
	// Keep an executor available so the rejection is specifically about pool configuration.
	config.Pools = nil
	resources, err := floatingresources.NewFloatingResourceTypes(nil, testfixtures.TestResourceListFactory)
	require.NoError(t, err)
	checker := NewSubmitChecker(config, configuration.SubmitCheckConfig{}, executors, queues, resources,
		testfixtures.TestResourceListFactory)
	require.NoError(t, checker.Initialise(ctx))

	job := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	gang := testfixtures.WithGangAnnotationsJobs(testfixtures.N1Cpu4GiJobs("queue", testfixtures.PriorityClass1, 2))
	jobs := append([]*jobdb.Job{job}, gang...)
	results, _, err := checker.Check(ctx, jobs)
	require.NoError(t, err)
	want := schedulingResult{reason: "no scheduler pools are configured; configure scheduling.pools"}
	require.Len(t, results, len(jobs))
	for _, job := range jobs {
		assert.Equal(t, want, results[job.Id()], "job %s", job.Id())
	}
}

func TestSubmitChecker_Initialise(t *testing.T) {
	tests := map[string]struct {
		queueCacheErr   error
		executorRepoErr error
		expectError     bool
	}{
		"Successful initialisation": {
			expectError: false,
		},
		"error on queue cache error": {
			expectError:   true,
			queueCacheErr: fmt.Errorf("failed to get queues"),
		},
		"error on executor repo err": {
			expectError:     true,
			executorRepoErr: fmt.Errorf("failed to get executors"),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
			defer cancel()

			queue := &api.Queue{Name: "queue"}
			executors := []*schedulerobjects.Executor{Executor(SmallNode("cpu"))}

			ctrl := gomock.NewController(t)
			mockExecutorRepo := schedulermocks.NewMockExecutorRepository(ctrl)
			if tc.executorRepoErr != nil {
				mockExecutorRepo.EXPECT().GetExecutors(ctx).Return(nil, tc.executorRepoErr).AnyTimes()
			} else {
				mockExecutorRepo.EXPECT().GetExecutors(ctx).Return(executors, nil).AnyTimes()
			}

			mockQueueCache := schedulermocks.NewMockQueueCache(ctrl)
			if tc.queueCacheErr != nil {
				mockQueueCache.EXPECT().GetAll(ctx).Return(nil, tc.queueCacheErr).AnyTimes()
			} else {
				mockQueueCache.EXPECT().GetAll(ctx).Return([]*api.Queue{queue}, nil).AnyTimes()
			}

			submitCheck := NewSubmitChecker(testfixtures.TestSchedulingConfig(),
				configuration.SubmitCheckConfig{},
				mockExecutorRepo,
				mockQueueCache,
				testfixtures.TestFloatingResources,
				testfixtures.TestResourceListFactory)

			err := submitCheck.Initialise(ctx)
			if tc.expectError {
				assert.Error(t, err)
				// The cause must stay in the chain so that its stack trace reaches the logger.
				if tc.queueCacheErr != nil {
					assert.ErrorIs(t, err, tc.queueCacheErr)
				}
				if tc.executorRepoErr != nil {
					assert.ErrorIs(t, err, tc.executorRepoErr)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func Executor(nodes ...*schedulerobjects.Node) *schedulerobjects.Executor {
	executorId := uuid.NewString()
	for _, node := range nodes {
		node.Executor = executorId
	}
	return &schedulerobjects.Executor{
		Id:    executorId,
		Pool:  "cpu",
		Nodes: nodes,
	}
}

func GpuNode(pool string) *schedulerobjects.Node {
	node := testfixtures.TestSchedulerObjectsNode(
		testfixtures.TestPriorities,
		map[string]*resource.Quantity{
			"cpu":            pointer.MustParseResource("30"),
			"memory":         pointer.MustParseResource("512Gi"),
			"nvidia.com/gpu": pointer.MustParseResource("8"),
		})
	node.Taints = []*v1.Taint{
		{
			Key:    "gpu",
			Value:  "true",
			Effect: v1.TaintEffectNoSchedule,
		},
	}
	node.NodeTaints = []*schedulerobjects.NodeTaint{{Taint: node.Taints[0]}}
	node.Pool = pool
	return node
}

// cordon simulates `kubectl cordon` on a node: it sets the unschedulable flag (which the scheduler
// turns into the armadaproject.io/unschedulable taint) and adds the Kubernetes-native unschedulable
// taint that kubectl applies. armadactl executor-level cordoning is unaffected as the submit checker
// does not read executor settings.
func cordon(node *schedulerobjects.Node) *schedulerobjects.Node {
	node.Unschedulable = true
	taint := &v1.Taint{
		Key:    v1.TaintNodeUnschedulable,
		Effect: v1.TaintEffectNoSchedule,
	}
	node.Taints = append(node.Taints, taint)
	node.NodeTaints = append(node.NodeTaints, &schedulerobjects.NodeTaint{Taint: taint})
	return node
}

func SmallNode(pool string) *schedulerobjects.Node {
	node := testfixtures.TestSchedulerObjectsNode(
		testfixtures.TestPriorities,
		map[string]*resource.Quantity{
			"cpu":    pointer.MustParseResource("2"),
			"memory": pointer.MustParseResource("64Gi"),
		})
	node.Pool = pool
	return node
}
