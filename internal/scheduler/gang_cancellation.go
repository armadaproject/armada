package scheduler

import (
	"slices"
	"strings"

	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
)

// expandGangCancellationRequests prepares job updates and records which gangs
// qualified for cancellation before any individual job transitions are applied.
func expandGangCancellationRequests(txn *jobdb.Txn, updatedJobs []*jobdb.Job) ([]*jobdb.Job, map[gangKey]bool, error) {
	candidates := gangCancellationCandidates(updatedJobs)
	if len(candidates) == 0 {
		return updatedJobs, nil, nil
	}

	// Keep each job's original position so a propagated cancellation replaces
	// its pending update rather than being processed a second time.
	expandedUpdates := make([]*jobdb.Job, 0, len(updatedJobs))
	jobIndexByID := make(map[string]int, len(updatedJobs))
	addOrReplaceJob := func(job *jobdb.Job) {
		if index, exists := jobIndexByID[job.Id()]; exists {
			expandedUpdates[index] = job
			return
		}
		jobIndexByID[job.Id()] = len(expandedUpdates)
		expandedUpdates = append(expandedUpdates, job)
	}
	for _, job := range updatedJobs {
		addOrReplaceJob(job)
	}
	cancelledGangs := make(map[gangKey]bool, len(candidates))
	for _, key := range candidates {
		members, trigger, err := gangMembersForCancellation(txn, key)
		if err != nil {
			return nil, nil, err
		}
		if trigger == nil {
			continue
		}
		cancelledGangs[key] = true
		for _, member := range propagateGangCancellation(members, trigger) {
			addOrReplaceJob(member)
		}
	}
	return expandedUpdates, cancelledGangs, nil
}

// gangCancellationCandidates identifies gangs to check against the full JobDB
// membership. The incremental updates may contain only the targeted member.
func gangCancellationCandidates(updatedJobs []*jobdb.Job) []gangKey {
	var candidates []gangKey
	seen := make(map[gangKey]bool)
	for _, job := range updatedJobs {
		if !job.CancelRequested() && !job.CancelByJobsetRequested() {
			continue
		}
		if !job.IsInGang() || !job.Queued() || job.InTerminalState() {
			continue
		}

		key := gangKeyForJob(job)
		if !seen[key] {
			seen[key] = true
			candidates = append(candidates, key)
		}
	}
	return candidates
}

// gangMembersForCancellation returns the active members and the cancellation
// request to use for propagation only if all active members are queued.
// A nonqueued member leaves cancellation scoped to the original request.
func gangMembersForCancellation(txn *jobdb.Txn, key gangKey) ([]*jobdb.Job, *jobdb.Job, error) {
	members, err := txn.GetGangJobsByGangId(key.queue, key.gangId)
	if err != nil {
		return nil, nil, err
	}

	active := members[:0]
	var trigger *jobdb.Job
	for _, member := range members {
		if member.InTerminalState() {
			continue
		}
		if !member.Queued() {
			return nil, nil, nil
		}
		active = append(active, member)
		// JobDB iteration order must not determine the propagated requestor and reason.
		if member.CancelRequested() || member.CancelByJobsetRequested() {
			if trigger == nil || member.Id() < trigger.Id() {
				trigger = member
			}
		}
	}
	return active, trigger, nil
}

// propagateGangCancellation preserves the original request on each targeted member.
func propagateGangCancellation(members []*jobdb.Job, trigger *jobdb.Job) []*jobdb.Job {
	if trigger == nil {
		return members
	}

	reason := "Gang member " + trigger.Id() + " cancelled"
	if original := trigger.CancelReason(); original != nil && *original != "" {
		reason += ": " + *original
	}
	// Match the API's 512-byte limit without leaving a partial UTF-8 character.
	reason = strings.ToValidUTF8(util.Truncate(reason, 512), "")

	updated := slices.Clone(members)
	for i, member := range members {
		if member.CancelRequested() || member.CancelByJobsetRequested() {
			continue
		}
		updated[i] = member.WithCancelRequested(true).
			WithCancelUser(trigger.CancelUser()).
			WithCancelReason(&reason)
	}
	return updated
}
