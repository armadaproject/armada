package scheduling

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/stringinterner"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

func TestEvictor_Evict_SkipsJobsInStopping(t *testing.T) {
	config := testfixtures.TestSchedulingConfig()
	node := testfixtures.Test32CpuNode(testfixtures.TestPriorities)
	jobs := testfixtures.N1Cpu4GiJobs("A", config.DefaultPriorityClassName, 2)
	for i, job := range jobs {
		jobs[i] = job.WithQueued(false).WithNewRun(node.GetExecutor(), node.GetId(), node.GetName(), node.GetPool(), job.PriorityClass().Priority)
	}
	running, stopping := jobs[0], jobs[1]
	stopping = stopping.WithUpdatedRun(stopping.LatestRun().WithStopRequest(&jobdb.StopRequest{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION}))
	jobs[1] = stopping

	nodeDb, err := NewNodeDb(config, stringinterner.New(1024))
	require.NoError(t, err)
	nodeDbTxn := nodeDb.WriteTxn()
	require.NoError(t, nodeDbTxn.CreateAndInsertWithJobDbJobs(jobs, node.DeepCopyNilKeys()))
	nodeDbTxn.Commit()
	jobDbTxn := testfixtures.NewJobDbWithJobs(jobs).ReadTxn()

	evictor := NewNodeEvictor(jobDbTxn, nodeDb, func(_ *armadacontext.Context, _ nodedb.ReadTxn, _ *jobdb.Job) (bool, string) {
		return true, ""
	})
	result, err := evictor.Evict(armadacontext.Background(), nodeDb.WriteTxn())
	require.NoError(t, err)

	evictedJobIds := make([]string, 0, len(result.EvictedJctxsByJobId))
	for jobId := range result.EvictedJctxsByJobId {
		evictedJobIds = append(evictedJobIds, jobId)
	}
	assert.Equal(t, []string{running.Id()}, evictedJobIds)
	require.Len(t, result.NodePreemptiblityStats, 1)
	assert.False(t, result.NodePreemptiblityStats[0].Preemptible)
	assert.Equal(t, "job_stopping", result.NodePreemptiblityStats[0].Reason)
}
