package job

import (
	"testing"

	"github.com/armadaproject/armada/internal/common/mappingtest"
	"github.com/armadaproject/armada/pkg/api"
)

// newJob and newRun copy a job, and its runs, as the API lists them into what armadactl prints, a field at a time. A
// field that the API gains and that is not added here is not a failure to compile or to run, it is a field that
// armadactl never shows, so these find it: they fail when a field of what the API lists is not used, and when a field
// that is printed is not set.

// The details of a job, which come from another request, not from the listing: the job spec, why the job was rejected,
// and why a run did not succeed.
var (
	notListed    = map[string]string{"JobSpec": "it comes from the details of the job, not from its listing", "Error": "it comes from the details of the job, not from its listing"}
	runNotListed = map[string]string{"RunDetails": "it comes from the details of the job, not from its listing"}
)

func TestNewJob_UsesEveryFieldOfWhatTheApiLists(t *testing.T) {
	mappingtest.EveryInputFieldIsUsed(t, newJob, mappingtest.Options{})
}

func TestNewJob_SetsEveryFieldItPrintsThatTheListingHas(t *testing.T) {
	mappingtest.EveryOutputFieldIsSet(t, newJob, mappingtest.Options{Ignore: notListed})
}

func TestNewRun_UsesEveryFieldOfWhatTheApiLists(t *testing.T) {
	mappingtest.EveryInputFieldIsUsed(t, newRun, mappingtest.Options{})
}

func TestNewRun_SetsEveryFieldItPrintsThatTheListingHas(t *testing.T) {
	mappingtest.EveryOutputFieldIsSet(t, newRun, mappingtest.Options{Ignore: runNotListed})
}

// The details of a job are added to what was listed, and every field of them has to go somewhere too.
func TestAddDetails_UsesEveryFieldOfTheDetailsOfARun(t *testing.T) {
	forRun := func(r *api.JobRunDetails) *RunDetails {
		job := &Job{Runs: []*Run{{RunId: r.RunId}}}
		_ = job.addDetails(&api.JobDetails{JobRuns: []*api.JobRunDetails{r}})
		return job.Runs[0].RunDetails
	}
	opts := mappingtest.Options{Ignore: map[string]string{
		"JobId": "the run is found by its id, not by the job it is of", "RunId": "it is what the details are matched to the run by",
		"State": "the state is in the listing", "Cluster": "the cluster is in the listing", "Node": "the node is in the listing",
		"LeasedTs": "the times are in the listing", "PendingTs": "the times are in the listing",
		"StartedTs": "the times are in the listing", "FinishedTs": "the times are in the listing",
		"IngressAddresses": "the addresses are in the listing", "PodName": "the name is in the listing",
		"Pool": "the pool is in the listing", "ExitCode": "the exit code is in the listing",
		"FailureCategory": "the category is in the listing", "FailureSubcategory": "the category is in the listing",
	}}
	mappingtest.EveryInputFieldIsUsed(t, forRun, opts)
}
