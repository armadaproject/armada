package replay

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestRemovePreemptedRunRejectsInvalidRun(t *testing.T) {
	job := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	scheduler := &productionScheduler{}

	for _, tc := range []struct {
		name string
		job  *jobdb.Job
		want string
	}{
		{"missing run", job, "has no associated run"},
		{"unknown node", job.WithNewRun("executor", "missing-node", "missing-node", "pool", 1), `references unknown node "missing-node"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := scheduler.removePreemptedRun(tc.job)
			require.ErrorContains(t, err, tc.want)
			require.ErrorContains(t, err, tc.job.Id())
		})
	}
}
