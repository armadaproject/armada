package executorstate

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
)

type ExecutorState struct {
	executorIds map[string]bool
	// Sorted by executor id, so the nodes of a pool are processed in the same order
	executors []executorEntry
}

type executorEntry struct {
	health      ExecutorHealth
	nodesByPool map[string][]*schedulerobjects.Node
}

func NewExecutorState(
	ctx *armadacontext.Context,
	executors []*schedulerobjects.Executor,
	executorSettings []*schedulerobjects.ExecutorSettings,
	leasedJobs []*jobdb.Job,
	now time.Time,
	config ExecutorHealthConfig,
) *ExecutorState {
	settingsByExecutor := make(map[string]*schedulerobjects.ExecutorSettings, len(executorSettings))
	for _, settings := range executorSettings {
		settingsByExecutor[settings.ExecutorId] = settings
	}
	leasedJobsByExecutor := groupLeasedJobsByExecutor(leasedJobs)

	state := &ExecutorState{
		executorIds: make(map[string]bool, len(executors)),
		executors:   make([]executorEntry, 0, len(executors)),
	}
	for _, executor := range executors {
		state.executorIds[executor.Id] = true
		state.executors = append(state.executors, executorEntry{
			health:      checkExecutorHealth(executor, settingsByExecutor[executor.Id], leasedJobsByExecutor[executor.Id], now, config),
			nodesByPool: groupNodesByPool(ctx, executor),
		})
	}
	slices.SortFunc(state.executors, func(a, b executorEntry) int {
		return strings.Compare(a.health.ExecutorId, b.health.ExecutorId)
	})
	return state
}

// groupNodesByPool groups the nodes of executor by pool.
// A node that names a different executor is logged and left out.
func groupNodesByPool(ctx *armadacontext.Context, executor *schedulerobjects.Executor) map[string][]*schedulerobjects.Node {
	result := map[string][]*schedulerobjects.Node{}
	for _, node := range executor.GetNodes() {
		if node.Executor != executor.Id {
			ctx.Errorf("Executor name mismatch: %q != %q", node.Executor, executor.Id)
			continue
		}
		result[node.Pool] = append(result[node.Pool], node)
	}
	return result
}

// ExecutorIds returns the ids of all executors, healthy or not.
func (s *ExecutorState) ExecutorIds() map[string]bool {
	return maps.Clone(s.executorIds)
}

// GetHealthyNodesForPool returns the nodes in pool that belong to healthy executors.
// Each call returns new nodes that the caller may modify.
func (s *ExecutorState) GetHealthyNodesForPool(pool string, nodeFactory *internaltypes.NodeFactory) []*internaltypes.Node {
	var result []*internaltypes.Node
	for _, executor := range s.executors {
		if !executor.health.IsHealthy() {
			continue
		}
		for _, node := range executor.nodesByPool[pool] {
			result = append(result, nodeFactory.FromSchedulerObjectsNode(node))
		}
	}
	return result
}

// GetNodeIdsForPool returns the ids of the nodes in pool, including those of unhealthy executors.
func (s *ExecutorState) GetNodeIdsForPool(pool string) []string {
	var result []string
	for _, executor := range s.executors {
		for _, node := range executor.nodesByPool[pool] {
			result = append(result, node.GetId())
		}
	}
	return result
}

// LogHealth logs why each unhealthy executor is not scheduled onto, and a summary.
func (s *ExecutorState) LogHealth(ctx *armadacontext.Context) {
	healthy := 0
	for _, executor := range s.executors {
		if executor.health.IsHealthy() {
			healthy++
			continue
		}
		ctx.Warnf("Not scheduling onto executor %s", executor.health)
	}
	ctx.Infof("%d of %d executors are healthy", healthy, len(s.executors))
}

func checkExecutorHealth(
	executor *schedulerobjects.Executor,
	settings *schedulerobjects.ExecutorSettings,
	leasedJobs []*jobdb.Job,
	now time.Time,
	config ExecutorHealthConfig,
) ExecutorHealth {
	health := ExecutorHealth{ExecutorId: executor.Id}

	lastUpdateTime := protoutil.ToStdTime(executor.LastUpdateTime)
	if !lastUpdateTime.After(now.Add(-config.ExecutorTimeout)) {
		health.Problems = append(health.Problems, ExecutorProblem{
			Reason: ExecutorStale,
			Detail: fmt.Sprintf("no heartbeat since %s", lastUpdateTime.UTC().Format(time.RFC3339)),
		})
	}
	if unacknowledgedJobs := countUnacknowledgedJobs(executor, leasedJobs); unacknowledgedJobs > config.MaxUnacknowledgedJobsPerExecutor {
		health.Problems = append(health.Problems, ExecutorProblem{
			Reason: ExecutorLagging,
			Detail: fmt.Sprintf("%d unacknowledged jobs, limit %d", unacknowledgedJobs, config.MaxUnacknowledgedJobsPerExecutor),
		})
	}
	if settings != nil && settings.Cordoned {
		health.Problems = append(health.Problems, ExecutorProblem{
			Reason: ExecutorCordoned,
			Detail: fmt.Sprintf("reason: %s", settings.CordonReason),
		})
	}
	return health
}

// groupLeasedJobsByExecutor groups leased jobs by the executor of their latest run.
func groupLeasedJobsByExecutor(leasedJobs []*jobdb.Job) map[string][]*jobdb.Job {
	result := map[string][]*jobdb.Job{}
	for _, job := range leasedJobs {
		if run := job.LatestRun(); run != nil {
			result[run.Executor()] = append(result[run.Executor()], job)
		}
	}
	return result
}

// countUnacknowledgedJobs counts the leased jobs on executor whose latest run the executor has not
// echoed back since the run was scheduled.
func countUnacknowledgedJobs(executor *schedulerobjects.Executor, leasedJobs []*jobdb.Job) uint {
	runs := executor.AllRuns()
	runIds := make(map[string]bool, len(runs))
	for _, run := range runs {
		runIds[run] = true
	}

	var unacknowledged uint
	for _, job := range leasedJobs {
		// The executor already acknowledged the run of a job that stops, and the lease API never
		// sends that run again.
		if job.Queued() || !job.HasRuns() || job.InTerminalState() || job.Stopping() {
			continue
		}
		if !runIds[job.LatestRun().Id()] {
			unacknowledged++
		}
	}
	return unacknowledged
}
