package mocks

import (
	"github.com/armadaproject/armada/internal/executor/job"
)

type FakeSubmitter struct {
	FailedSubmissionDetails []*job.FailedSubmissionDetails
	ReceivedSubmitJobs      []*job.SubmitJob
	// RunStateStore, when set, gets the Submitting mark of each run, as from the real submitter.
	RunStateStore job.RunStateStore
}

func (f *FakeSubmitter) SubmitJobs(jobsToSubmit []*job.SubmitJob) []*job.FailedSubmissionDetails {
	f.ReceivedSubmitJobs = append(f.ReceivedSubmitJobs, jobsToSubmit...)
	if f.RunStateStore != nil {
		for _, j := range jobsToSubmit {
			f.RunStateStore.MarkRunSubmitting(j.Meta.RunMeta.RunId)
		}
	}
	return f.FailedSubmissionDetails
}
