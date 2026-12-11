package queryapi

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/pkg/api"
)

// ListJobs gets the state of a job from Lookout as its name, which it takes to be the name of the state in the API.
func TestJobStatesOfLookoutAreNamedAsTheyAreInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobStateMap {
		assert.Equal(t, JobStateMap[int16(ordinal)], jobStateFromLookout(string(name)), "job state %s", name)
	}
}

func TestARunInAnyStateLookoutRecordsIsListedInIt(t *testing.T) {
	for ordinal, name := range lookout.JobRunStateMap {
		listed := jobRunSummaryFromModel(&model.Run{JobRunState: ordinal})
		assert.Equal(t, JobRunStateMap[int16(ordinal)], listed.State, "run state %s", name)
		assert.NotEqual(t, api.JobRunState_RUN_STATE_UNKNOWN, listed.State, "run state %s", name)
	}
}
