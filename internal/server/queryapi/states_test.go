package queryapi

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/lookout/model"
	"github.com/armadaproject/armada/pkg/api"
)

// A state that Lookout records and the API has no state for is reported as unknown, which a client cannot tell from a
// state that nobody has heard of. So when Lookout gets a state, the API has to as well, and this fails until it does.
func TestEveryRunStateLookoutRecordsHasOneInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobRunStateMap {
		state, ok := JobRunStateMap[int16(ordinal)]
		assert.True(t, ok, "Lookout has the run state %s (%d), which the API has no state for", name, ordinal)
		assert.NotEqual(t, api.JobRunState_RUN_STATE_UNKNOWN, state, "run state %s", name)
	}
}

func TestEveryJobStateLookoutRecordsHasOneInTheApi(t *testing.T) {
	for ordinal, name := range lookout.JobStateMap {
		state, ok := JobStateMap[int16(ordinal)]
		assert.True(t, ok, "Lookout has the job state %s (%d), which the API has no state for", name, ordinal)
		assert.NotEqual(t, api.JobState_UNKNOWN, state, "job state %s", name)
	}
}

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
