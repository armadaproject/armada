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
