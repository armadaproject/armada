package scheduling

import (
	"sync"

	"github.com/benbjohnson/immutable"
	"golang.org/x/exp/slices"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	schedulercontext "github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

type JobContextIterator interface {
	Next() (*schedulercontext.JobSchedulingContext, error)
	OnlyYieldEvicted()
	// ResumeNonEvicted reverses OnlyYieldEvicted, allowing non-evicted (new) jobs to be yielded again.
	// New jobs paused by OnlyYieldEvicted are resumed from where iteration left off.
	ResumeNonEvicted()
}

type InMemoryJobIterator struct {
	i                int
	onlyYieldEvicted bool
	jctxs            []*schedulercontext.JobSchedulingContext
}

func NewInMemoryJobIterator(jctxs []*schedulercontext.JobSchedulingContext) *InMemoryJobIterator {
	return &InMemoryJobIterator{
		jctxs: jctxs,
	}
}

func (it *InMemoryJobIterator) Next() (*schedulercontext.JobSchedulingContext, error) {
	if it.i >= len(it.jctxs) {
		return nil, nil
	}
	v := it.jctxs[it.i]
	it.i++
	if it.onlyYieldEvicted && !v.IsEvicted {
		for !v.IsEvicted {
			if it.i >= len(it.jctxs) {
				return nil, nil
			}
			v = it.jctxs[it.i]
			it.i++
		}
	}

	return v, nil
}

func (it *InMemoryJobIterator) OnlyYieldEvicted() {
	if it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = true
}

func (it *InMemoryJobIterator) ResumeNonEvicted() {
	if !it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = false
}

type InMemoryJobRepository struct {
	jctxsByQueue  map[string][]*schedulercontext.JobSchedulingContext
	jctxsById     map[string]*schedulercontext.JobSchedulingContext
	currentPool   string
	jobComparator immutable.Comparer[*jobdb.Job]
	// Protects the above fields.
	mu sync.Mutex
}

func NewInMemoryJobRepository(pool string, jobComparator immutable.Comparer[*jobdb.Job]) *InMemoryJobRepository {
	return NewInMemoryJobRepositoryWithJobs(pool, jobComparator, nil)
}

func NewInMemoryJobRepositoryWithJobs(pool string, jobComparator immutable.Comparer[*jobdb.Job], jctxs []*schedulercontext.JobSchedulingContext) *InMemoryJobRepository {
	repo := &InMemoryJobRepository{
		currentPool:   pool,
		jctxsByQueue:  make(map[string][]*schedulercontext.JobSchedulingContext),
		jctxsById:     make(map[string]*schedulercontext.JobSchedulingContext, len(jctxs)),
		jobComparator: jobComparator,
	}
	repo.EnqueueMany(jctxs)
	return repo
}

func (repo *InMemoryJobRepository) EnqueueMany(jctxs []*schedulercontext.JobSchedulingContext) {
	repo.mu.Lock()
	defer repo.mu.Unlock()
	updatedQueues := make(map[string]bool)
	for _, jctx := range jctxs {
		queue := jctx.Job.Queue()
		if jctx.Job.LatestRun() != nil && jctx.Job.LatestRun().Pool() != repo.currentPool {
			queue = schedulercontext.CalculateAwayQueueName(jctx.Job.Queue())
		}
		repo.jctxsByQueue[queue] = append(repo.jctxsByQueue[queue], jctx)
		repo.jctxsById[jctx.Job.Id()] = jctx
		updatedQueues[queue] = true
	}
	for queue := range updatedQueues {
		repo.sortQueue(queue)
	}
}

// sortQueue sorts jobs in a specified queue by the order in which they should be scheduled.
func (repo *InMemoryJobRepository) sortQueue(queue string) {
	slices.SortFunc(repo.jctxsByQueue[queue], func(a, b *schedulercontext.JobSchedulingContext) int {
		return repo.jobComparator.Compare(a.Job, b.Job)
	})
}

func (repo *InMemoryJobRepository) GetQueueJobIds(queue string) []string {
	return armadaslices.Map(
		repo.jctxsByQueue[queue],
		func(jctx *schedulercontext.JobSchedulingContext) string {
			return jctx.Job.Id()
		},
	)
}

func (repo *InMemoryJobRepository) GetExistingJobsByIds(jobIds []string) []*jobdb.Job {
	repo.mu.Lock()
	defer repo.mu.Unlock()
	rv := make([]*jobdb.Job, 0, len(jobIds))
	for _, jobId := range jobIds {
		if jctx, ok := repo.jctxsById[jobId]; ok {
			rv = append(rv, jctx.Job)
		}
	}
	return rv
}

func (repo *InMemoryJobRepository) GetJobIterator(queue string) JobContextIterator {
	repo.mu.Lock()
	defer repo.mu.Unlock()
	return NewInMemoryJobIterator(slices.Clone(repo.jctxsByQueue[queue]))
}

// QueuedJobsIterator is an iterator over all jobs in a queue.
type QueuedJobsIterator struct {
	jobIter          jobdb.JobIterator
	onlyYieldEvicted bool
	pool             string
}

func NewQueuedJobsIterator(queue string, pool string, sortOrder jobdb.JobSortOrder, repo jobdb.JobRepository) *QueuedJobsIterator {
	return &QueuedJobsIterator{
		jobIter: repo.QueuedJobs(queue, pool, sortOrder),
		pool:    pool,
	}
}

func (it *QueuedJobsIterator) Next() (*schedulercontext.JobSchedulingContext, error) {
	if it.onlyYieldEvicted {
		return nil, nil
	}
	job, _ := it.jobIter.Next()
	if job == nil {
		return nil, nil
	}
	return schedulercontext.JobSchedulingContextFromJob(job), nil
}

func (it *QueuedJobsIterator) OnlyYieldEvicted() {
	if it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = true
}

func (it *QueuedJobsIterator) ResumeNonEvicted() {
	if !it.onlyYieldEvicted {
		return
	}
	// The underlying jobIter cursor is untouched while paused, so clearing the flag resumes
	// yielding new jobs from where iteration left off.
	it.onlyYieldEvicted = false
}

// MultiJobsIterator chains several JobIterators together in the order provided.
type MultiJobsIterator struct {
	i                int
	onlyYieldEvicted bool
	its              []JobContextIterator
}

func NewMultiJobsIterator(its ...JobContextIterator) *MultiJobsIterator {
	return &MultiJobsIterator{
		its: its,
	}
}

func (it *MultiJobsIterator) Next() (*schedulercontext.JobSchedulingContext, error) {
	if it.i >= len(it.its) {
		return nil, nil
	}
	v, err := it.its[it.i].Next()
	if err != nil {
		return nil, err
	}
	if v == nil {
		it.i++
		return it.Next()
	}
	return v, nil
}

func (it *MultiJobsIterator) OnlyYieldEvicted() {
	if it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = true
	for _, iter := range it.its {
		iter.OnlyYieldEvicted()
	}
}

func (it *MultiJobsIterator) ResumeNonEvicted() {
	if !it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = false
	for _, iter := range it.its {
		iter.ResumeNonEvicted()
	}
	// Re-scan from the first sub-iterator. Already-drained sub-iterators (e.g. the evicted-jobs
	// iterator) return nil immediately and are skipped, so iteration continues with the resumed
	// new-jobs iterator.
	it.i = 0
}

// MarketDrivenMultiJobsIterator combines two iterators by price
type MarketDrivenMultiJobsIterator struct {
	it1              JobContextIterator
	it2              JobContextIterator
	pool             string
	onlyYieldEvicted bool

	// TODO: ideally we add peek() to JobContextIterator and remove these
	it1Value *schedulercontext.JobSchedulingContext
	it2Value *schedulercontext.JobSchedulingContext
}

func NewMarketDrivenMultiJobsIterator(pool string, it1, it2 JobContextIterator) *MarketDrivenMultiJobsIterator {
	return &MarketDrivenMultiJobsIterator{
		pool: pool,
		it1:  it1,
		it2:  it2,
	}
}

func (it *MarketDrivenMultiJobsIterator) Next() (*schedulercontext.JobSchedulingContext, error) {
	if it.it1Value == nil {
		j, err := it.it1.Next()
		if err != nil {
			return nil, err
		}
		it.it1Value = j
	}

	if it.it2Value == nil {
		j, err := it.it2.Next()
		if err != nil {
			return nil, err
		}
		it.it2Value = j
	}

	j1 := it.it1Value
	j2 := it.it2Value
	// Both iterators active.
	if j1 != nil && j2 != nil {
		if jobdb.MarketSchedulingOrderCompare(it.pool, j1.Job, j2.Job) < 0 {
			it.it1Value = nil
			return j1, nil
		} else {
			it.it2Value = nil
			return j2, nil
		}
	}

	// Only first iterator has job
	if j1 != nil {
		it.it1Value = nil
		return j1, nil
	}

	// Only second iterator has job
	if j2 != nil {
		it.it2Value = nil
		return j2, nil
	}

	// If we get to here then both iterators exhausted
	return nil, nil
}

func (it *MarketDrivenMultiJobsIterator) OnlyYieldEvicted() {
	if it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = true
	it.it1.OnlyYieldEvicted()
	if it.it1Value != nil && !it.it1Value.IsEvicted {
		it.it1Value = nil
	}
	it.it2.OnlyYieldEvicted()
	if it.it2Value != nil && !it.it2Value.IsEvicted {
		it.it2Value = nil
	}
}

// ResumeNonEvicted reverses OnlyYieldEvicted. Note: the preemption rate limit that drives the
// drain/resume flow is not applied on market-driven pools (see QueueScheduler.Schedule), so this
// is provided only to satisfy the interface.
func (it *MarketDrivenMultiJobsIterator) ResumeNonEvicted() {
	if !it.onlyYieldEvicted {
		return
	}
	it.onlyYieldEvicted = false
	it.it1.ResumeNonEvicted()
	it.it2.ResumeNonEvicted()
}
