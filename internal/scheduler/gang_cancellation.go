package scheduler

import "github.com/armadaproject/armada/internal/scheduler/jobdb"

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
