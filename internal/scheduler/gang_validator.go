package scheduler

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/utils/clock"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
)

type gangJobValidationDetails struct {
	jobId               string
	reason              string
	awaitingGangMembers bool
}

type gangKey struct {
	queue  string
	gangId string
}

func gangKeyForJob(job *jobdb.Job) gangKey {
	return gangKey{queue: job.Queue(), gangId: job.GetGangInfo().Id()}
}

type SubmitGangValidator interface {
	Validate(txn *jobdb.Txn, jobs []*jobdb.Job) ([]*gangJobValidationDetails, error)
}

type GangValidator struct {
	incompleteGangTimeout time.Duration
	clock                 clock.PassiveClock
}

func NewGangValidator(incompleteGangTimeout time.Duration, clk clock.PassiveClock) *GangValidator {
	return &GangValidator{
		incompleteGangTimeout: incompleteGangTimeout,
		clock:                 clk,
	}
}

func (g *GangValidator) Validate(txn *jobdb.Txn, jobs []*jobdb.Job) ([]*gangJobValidationDetails, error) {
	var result []*gangJobValidationDetails

	for key, gangJobs := range armadaslices.GroupByFunc(jobs, gangKeyForJob) {
		if key.gangId == "" {
			continue
		}

		awaitingGangMembers, reason, err := g.validateGang(txn, &key, gangJobs)
		if err != nil {
			return nil, err
		}

		if awaitingGangMembers || reason != "" {
			for _, gangJob := range gangJobs {
				result = append(result, &gangJobValidationDetails{
					jobId:               gangJob.Id(),
					reason:              reason,
					awaitingGangMembers: awaitingGangMembers,
				})
			}
		}
	}

	return result, nil
}

func (g *GangValidator) validateGang(txn *jobdb.Txn, key *gangKey, gangJobs []*jobdb.Job) (awaitingGangMembers bool, reason string, err error) {
	if len(gangJobs) == 0 {
		return false, "", fmt.Errorf("no gang jobs supplied for gang %s - %s", key.queue, key.gangId)
	}

	allGangMembersInDb, err := txn.GetGangJobsByGangId(key.queue, key.gangId)
	if err != nil {
		return false, "", err
	}
	// Count live siblings even if they were validated in an earlier cycle.
	allGangMembersInDb = slices.DeleteFunc(allGangMembersInDb, func(job *jobdb.Job) bool { return job.InTerminalState() })
	if len(allGangMembersInDb) < len(gangJobs) {
		return false, "", fmt.Errorf("jobs being validated missing from job db")
	}

	// Validate all gang members are queued and have consistent priority class
	representativeJob := allGangMembersInDb[0]
	earliestSubmitted := representativeJob.Created()
	for _, gangJob := range allGangMembersInDb {
		if g.incompleteGangTimeout > 0 {
			earliestSubmitted = min(earliestSubmitted, gangJob.Created())
		}
		if !gangJob.Queued() {
			reason := fmt.Sprintf("cannot submit to gang that has running jobs - example running job %s", gangJob.Id())
			return false, reason, nil
		}
		if representativeJob.PriorityClassName() != gangJob.PriorityClassName() {
			reason := fmt.Sprintf("cannot submit jobs with different priority classes to the same gang - job %s has priority class %s but job %s has %s",
				representativeJob.Id(), representativeJob.PriorityClassName(), gangJob.Id(), gangJob.PriorityClassName())
			return false, reason, nil
		}
		if gangJob.GetGangInfo() != representativeJob.GetGangInfo() {
			byInfo := armadaslices.GroupByFunc(allGangMembersInDb, (*jobdb.Job).GetGangInfo)
			reason := fmt.Sprintf("cannot submit jobs with different gang info with the same gang id, found %d unique sets of gang info for gang id %s\n%s",
				len(byInfo), key.gangId, createGangInfoSummaryString(byInfo))
			return false, reason, nil
		}
	}

	if len(allGangMembersInDb) > representativeJob.GetGangInfo().Cardinality() {
		reason := fmt.Sprintf("cannot submit more jobs to gang than specified in gang cardinality - cardinality set to %d (based on job %s) but found %d jobs",
			representativeJob.GetGangInfo().Cardinality(), representativeJob.Id(), len(allGangMembersInDb))
		return false, reason, nil
	}

	awaitingGangMembers = len(allGangMembersInDb) < representativeJob.GetGangInfo().Cardinality()
	if awaitingGangMembers && g.incompleteGangTimeout > 0 &&
		g.clock.Now().Sub(time.Unix(0, earliestSubmitted)) >= g.incompleteGangTimeout {
		reason := fmt.Sprintf("gang %s is incomplete after %s: received %d of %d members",
			key.gangId, g.incompleteGangTimeout, len(allGangMembersInDb), representativeJob.GetGangInfo().Cardinality())
		return false, reason, nil
	}
	return awaitingGangMembers, "", nil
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
