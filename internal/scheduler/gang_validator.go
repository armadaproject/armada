package scheduler

import (
	"fmt"
	"slices"
	"strings"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
)

type gangValidationResult struct {
	invalid map[string]string // job ID to rejection reason
	waiting map[gangKey]bool  // consistent gangs awaiting more members
}

type gangKey struct {
	queue  string
	gangId string
}

func gangKeyForJob(job *jobdb.Job) gangKey {
	return gangKey{queue: job.Queue(), gangId: job.GetGangInfo().Id()}
}

type SubmitGangValidator interface {
	Validate(txn *jobdb.Txn, jobs []*jobdb.Job) (gangValidationResult, error)
}

type GangValidator struct{}

func NewGangValidator() *GangValidator {
	return &GangValidator{}
}

func (g *GangValidator) Validate(txn *jobdb.Txn, jobs []*jobdb.Job) (gangValidationResult, error) {
	result := gangValidationResult{invalid: make(map[string]string), waiting: make(map[gangKey]bool)}
	for key, gangJobs := range armadaslices.GroupByFunc(jobs, gangKeyForJob) {
		if key.gangId == "" {
			continue
		}

		// Count live siblings even if they were validated in an earlier cycle.
		members, err := txn.GetGangJobsByGangId(key.queue, key.gangId)
		if err != nil {
			return gangValidationResult{}, err
		}
		members = slices.DeleteFunc(members, func(job *jobdb.Job) bool { return job.InTerminalState() })
		if len(members) < len(gangJobs) {
			return gangValidationResult{}, fmt.Errorf("jobs being validated missing from job db")
		}

		// Reject inconsistent declarations even if the gang is still undersized.
		if reason := invalidGangReason(members); reason != "" {
			for _, gangJob := range gangJobs {
				result.invalid[gangJob.Id()] = reason
			}
		} else if len(members) < members[0].GetGangInfo().Cardinality() {
			result.waiting[key] = true
		}
	}

	return result, nil
}

func invalidGangReason(members []*jobdb.Job) string {
	representativeJob := members[0]
	info := representativeJob.GetGangInfo()
	for _, gangJob := range members {
		if !gangJob.Queued() {
			return fmt.Sprintf("cannot submit to gang that has running jobs - example running job %s", gangJob.Id())
		}
		if representativeJob.PriorityClassName() != gangJob.PriorityClassName() {
			return fmt.Sprintf("cannot submit jobs with different priority classes to the same gang - job %s has priority class %s but job %s has %s",
				representativeJob.Id(), representativeJob.PriorityClassName(), gangJob.Id(), gangJob.PriorityClassName())
		}
		if gangJob.GetGangInfo() != info {
			byInfo := armadaslices.GroupByFunc(members, (*jobdb.Job).GetGangInfo)
			return fmt.Sprintf("cannot submit jobs with different gang info with the same gang id, found %d unique sets of gang info for gang id %s\n%s",
				len(byInfo), info.Id(), createGangInfoSummaryString(byInfo))
		}
	}

	if len(members) > info.Cardinality() {
		return fmt.Sprintf("cannot submit more jobs to gang than specified in gang cardinality - cardinality set to %d (based on job %s) but found %d jobs",
			info.Cardinality(), representativeJob.Id(), len(members))
	}

	return ""
}

func createGangInfoSummaryString(gangInfos map[jobdb.GangInfo][]*jobdb.Job) string {
	summary := "details:\n"
	count := 0
	for info, jobs := range gangInfos {
		summary = summary + fmt.Sprintf("gang (%s) - number of jobs %d - example id %s\n", info.String(), len(jobs), strings.ToLower(jobs[0].Id()))
		count++
		// Limit the error message to a sensible length
		if count >= 10 {
			summary = summary + "<truncated>"
			break
		}
	}
	return summary
}
