package queryapi

import (
	"testing"

	"github.com/armadaproject/armada/internal/common/mappingtest"
)

// jobSummaryFromModel and jobRunSummaryFromModel copy a job, and its runs, as Lookout reads them, into what the API
// lists, a field at a time, as the conversions of Lookout do for its own API. A field that is added to the job and not
// to the conversion is not a failure to compile or to run, it is a field that is never there, so these find it: they
// fail when a field of the job is not used, and when a field of what is listed is not set.

// The state of a job is the name of a state, and that of a run is the number of one: any other value is no state.
var (
	jobStates = map[string][2]any{"State": {"FAILED", "RUNNING"}}
	runStates = map[string][2]any{"JobRunState": {4, 3}}
)

func TestJobSummaryFromModel_UsesEveryFieldOfTheJob(t *testing.T) {
	mappingtest.EveryInputFieldIsUsed(t, jobSummaryFromModel, mappingtest.Options{Values: jobStates})
}

func TestJobSummaryFromModel_SetsEveryFieldOfWhatIsListed(t *testing.T) {
	mappingtest.EveryOutputFieldIsSet(t, jobSummaryFromModel, mappingtest.Options{Values: jobStates})
}

func TestJobRunSummaryFromModel_UsesEveryFieldOfTheRun(t *testing.T) {
	mappingtest.EveryInputFieldIsUsed(t, jobRunSummaryFromModel, mappingtest.Options{Values: runStates})
}

func TestJobRunSummaryFromModel_SetsEveryFieldOfWhatIsListed(t *testing.T) {
	mappingtest.EveryOutputFieldIsSet(t, jobRunSummaryFromModel, mappingtest.Options{Values: runStates})
}
