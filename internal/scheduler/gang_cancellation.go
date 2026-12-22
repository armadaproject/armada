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

// gangMembersForCancellation returns the active members only if all are queued.
// A nonqueued member leaves cancellation scoped to the original request.
func gangMembersForCancellation(txn *jobdb.Txn, key gangKey) ([]*jobdb.Job, error) {
	members, err := txn.GetGangJobsByGangId(key.queue, key.gangId)
	if err != nil {
		return nil, err
	}

	active := members[:0]
	for _, member := range members {
		if member.InTerminalState() {
			continue
		}
		if !member.Queued() {
			return nil, nil
		}
		active = append(active, member)
	}
	return active, nil
}
