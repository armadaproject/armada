package context

import (
	"fmt"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/pkg/errors"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	"golang.org/x/time/rate"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
)

// QueueSchedulingContext captures the decisions made by the scheduler during one invocation
// for a particular queue.
type QueueSchedulingContext struct {
	// The scheduling context to which this QueueSchedulingContext belongs.
	SchedulingContext *SchedulingContext
	// Time at which this context was created.
	Created time.Time
	// Queue name.
	Queue string
	// True if this is the away queue of a queue from a pool that schedules onto this one.
	Away bool
	// Determines the fair share of this queue relative to other queues.
	Weight float64
	// Queue weight derived from its own priority factor, before any priority factor override.
	// This is purely informational as all scheduling decisions are made using Weight
	RawWeight float64
	// Limits job scheduling rate for this queue.
	// Use the "Started" time to ensure limiter state remains constant within each scheduling round.
	Limiter *rate.Limiter
	// Total resources assigned to the queue across all clusters by priority class priority.
	// Includes jobs scheduled during this invocation of the scheduler.
	Allocated internaltypes.ResourceList
	// Resource which should be charged for when using market driven scheduling
	BillableResource internaltypes.ResourceList
	// Override price for the price-setting queue (second-price mechanics).
	// When present, billing components should use this price instead of
	// the pool spot price for billing this queue.
	BillablePriceOverride *float64
	// Used to penalize short jobs by pretending they are still running
	// if they started recently but then exited.
	ShortJobPenalty internaltypes.ResourceList
	// Total demand from this queue.  This is essentially the cumulative resources of all non-terminal jobs at the
	// start of the scheduling cycle
	Demand internaltypes.ResourceList
	// ConstrainedDemandByPriorityClass is the constrained demand for this queue, by priority class. This differs from
	// Demand in that it takes into account any constraints that we have placed on the queue.
	ConstrainedDemandByPriorityClass map[string]internaltypes.ResourceList
	// Fair share is the weight of this queue over the sum of the weights of all queues
	FairShare float64
	// UncappedAdjustedFairShare includes not only this queue's fairshare, but also this queue's share of any unused fairshare from other queues. It's
	// not capped by this queue's demand, so includes any fairshare unused by this queue. It's effectively the share this queue would get if it had infinite demand.
	// This measure is designed to not punish queues for being undemanding.
	UncappedAdjustedFairShare float64
	// DemandCappedAdjustedFairShare includes not only this queue's fairshare, but also this queue's share of any unused fairshare from other queues. It's
	// capped by this queue's demand, so does not include any fairshare unused by this queue.
	DemandCappedAdjustedFairShare float64
	// IdealisedValue is the total value of jobs that would be scheduled from this queue if there was no fragmentation.
	// This only applies if the pool was market priced
	IdealisedValue float64
	// IdealisedAllocated are the resources that would be allocated from this queue if there was no fragmentation.
	// This only applies if the pool was market priced
	IdealisedAllocated internaltypes.ResourceList
	// RealisedValue is the total value of jobs that were actually scheduled.  Note that this us only populated
	// on market driven pools
	RealisedValue float64
	// Total resources assigned to the queue across all clusters by priority class.
	// Includes jobs scheduled during this invocation of the scheduler.
	AllocatedByPriorityClass map[string]internaltypes.ResourceList
	// Resources assigned to this queue during this scheduling cycle.
	ScheduledResourcesByPriorityClass map[string]internaltypes.ResourceList
	// Resources evicted from this queue during this scheduling cycle.
	EvictedResourcesByPriorityClass map[string]internaltypes.ResourceList
	// Resources preempted from this queue during this scheduling cycle.
	PreemptedByOptimiserResourceByPriorityClass map[string]internaltypes.ResourceList
	// Job scheduling contexts associated with successful scheduling attempts.
	SuccessfulJobSchedulingContexts map[string]*JobSchedulingContext
	// Job scheduling contexts associated with rescheduled jobs.
	RescheduledJobSchedulingContexts map[string]*JobSchedulingContext
	// Job scheduling contexts associated with preempted jobs.
	PreemptedByOptimiserJobSchedulingContexts map[string]*JobSchedulingContext
	// Job scheduling contexts associated with unsuccessful scheduling attempts.
	UnsuccessfulJobSchedulingContexts map[string]*JobSchedulingContext
	// Jobs evicted in this round.
	EvictedJobsById map[string]bool
	// Time spent scheduling new jobs in this round.
	TotalNewJobSchedulingTime time.Duration
	// Why scheduling for this queue stopped in this round. Written once; the first reason wins.
	TerminationReason string
}

func (qctx *QueueSchedulingContext) SetTerminationReason(reason string) {
	if reason != "" && qctx.TerminationReason == "" {
		qctx.TerminationReason = reason
	}
}

func (qctx *QueueSchedulingContext) String() string {
	return qctx.ReportString(0)
}

// GetAllocation is necessary to implement the fairness.Queue interface.
func (qctx *QueueSchedulingContext) GetAllocation() internaltypes.ResourceList {
	return qctx.Allocated
}

func (qctx *QueueSchedulingContext) GetAllocationInclShortJobPenalty() internaltypes.ResourceList {
	return qctx.Allocated.Add(qctx.ShortJobPenalty)
}

func (qctx *QueueSchedulingContext) SetBillableResource() {
	billable := qctx.SchedulingContext.TotalResources.Factory().MakeAllZero()
	for _, jctx := range qctx.SuccessfulJobSchedulingContexts {
		jctx.Billable = true
		billable = billable.Add(jctx.KubernetesResourceRequirements)
	}
	for _, jctx := range qctx.RescheduledJobSchedulingContexts {
		jctx.Billable = true
		billable = billable.Add(jctx.KubernetesResourceRequirements)
	}
	qctx.BillableResource = billable
}

func (qctx *QueueSchedulingContext) GetBillableResource() internaltypes.ResourceList {
	return qctx.BillableResource.FloorAtZero()
}

func (qctx *QueueSchedulingContext) GetBillablePriceOverride() *float64 {
	return qctx.BillablePriceOverride
}

// GetWeight is necessary to implement the fairness.Queue interface.
func (qctx *QueueSchedulingContext) GetWeight() float64 {
	return qctx.Weight
}

const maxJobIdsToPrint = 1

func (qctx *QueueSchedulingContext) ReportString(verbosity int32) string {
	var sb strings.Builder
	w := tabwriter.NewWriter(&sb, 1, 1, 1, ' ', 0)
	if verbosity >= 0 {
		fmt.Fprintf(w, "Time:\t%s\n", qctx.Created)
		fmt.Fprintf(w, "Queue:\t%s\n", qctx.Queue)
	}
	fmt.Fprintf(w, "Scheduled resources:\t%s\n", internaltypes.RlMapSumValues(qctx.ScheduledResourcesByPriorityClass).String())
	fmt.Fprintf(w, "Scheduled resources (by priority):\t%s\n", internaltypes.RlMapToString(qctx.ScheduledResourcesByPriorityClass))
	fmt.Fprintf(w, "Preempted resources:\t%s\n", internaltypes.RlMapSumValues(qctx.EvictedResourcesByPriorityClass).String())
	fmt.Fprintf(w, "Preempted resources (by priority):\t%s\n", internaltypes.RlMapToString(qctx.EvictedResourcesByPriorityClass))
	fmt.Fprintf(w, "Preempted by optimiser resources:\t%s\n", internaltypes.RlMapSumValues(qctx.PreemptedByOptimiserResourceByPriorityClass).String())
	fmt.Fprintf(w, "Preempted by optimiser resources (by priority):\t%s\n", internaltypes.RlMapToString(qctx.PreemptedByOptimiserResourceByPriorityClass))
	if verbosity >= 0 {
		fmt.Fprintf(w, "Total allocated resources after scheduling:\t%s\n", qctx.Allocated.String())
		for pc, res := range qctx.AllocatedByPriorityClass {
			fmt.Fprintf(w, "Total allocated resources after scheduling by for priority class %s:\t%s\n", pc, res.String())
		}
		fmt.Fprintf(w, "Number of jobs scheduled:\t%d\n", len(qctx.SuccessfulJobSchedulingContexts))
		fmt.Fprintf(w, "Number of jobs preempted:\t%d\n", len(qctx.EvictedJobsById))
		fmt.Fprintf(w, "Number of jobs preempted by optimiser:\t%d\n", len(qctx.PreemptedByOptimiserJobSchedulingContexts))
		fmt.Fprintf(w, "Number of jobs that could not be scheduled:\t%d\n", len(qctx.UnsuccessfulJobSchedulingContexts))
		if len(qctx.SuccessfulJobSchedulingContexts) > 0 {
			jobIdsToPrint := maps.Keys(qctx.SuccessfulJobSchedulingContexts)
			if len(jobIdsToPrint) > maxJobIdsToPrint {
				jobIdsToPrint = jobIdsToPrint[0:maxJobIdsToPrint]
			}
			fmt.Fprintf(w, "Scheduled jobs:\t%v", jobIdsToPrint)
			if len(jobIdsToPrint) != len(qctx.SuccessfulJobSchedulingContexts) {
				fmt.Fprintf(w, " (and %d others not shown)\n", len(qctx.SuccessfulJobSchedulingContexts)-len(jobIdsToPrint))
			} else {
				fmt.Fprint(w, "\n")
			}
		}
		if len(qctx.EvictedJobsById) > 0 {
			jobIdsToPrint := maps.Keys(qctx.EvictedJobsById)
			if len(jobIdsToPrint) > maxJobIdsToPrint {
				jobIdsToPrint = jobIdsToPrint[0:maxJobIdsToPrint]
			}
			fmt.Fprintf(w, "Preempted jobs:\t%v", jobIdsToPrint)
			if len(jobIdsToPrint) != len(qctx.EvictedJobsById) {
				fmt.Fprintf(w, " (and %d others not shown)\n", len(qctx.EvictedJobsById)-len(jobIdsToPrint))
			} else {
				fmt.Fprint(w, "\n")
			}
		}
		if len(qctx.PreemptedByOptimiserJobSchedulingContexts) > 0 {
			jobIdsToPrint := maps.Keys(qctx.PreemptedByOptimiserJobSchedulingContexts)
			if len(jobIdsToPrint) > maxJobIdsToPrint {
				jobIdsToPrint = jobIdsToPrint[0:maxJobIdsToPrint]
			}
			fmt.Fprintf(w, "Preempted jobs (by optimiser):\t%v", jobIdsToPrint)
			if len(jobIdsToPrint) != len(qctx.PreemptedByOptimiserJobSchedulingContexts) {
				fmt.Fprintf(w, " (and %d others not shown)\n", len(qctx.PreemptedByOptimiserJobSchedulingContexts)-len(jobIdsToPrint))
			} else {
				fmt.Fprint(w, "\n")
			}
		}
		if len(qctx.UnsuccessfulJobSchedulingContexts) > 0 {
			fmt.Fprint(w, "Unschedulable jobs:\n")
			jobIdsByReason := armadaslices.MapAndGroupByFuncs(
				maps.Values(qctx.UnsuccessfulJobSchedulingContexts),
				func(jctx *JobSchedulingContext) string {
					return jctx.UnschedulableReason
				},
				func(jctx *JobSchedulingContext) string {
					return jctx.JobId
				},
			)
			reasons := maps.Keys(jobIdsByReason)
			slices.SortFunc(reasons, func(a, b string) int {
				if len(jobIdsByReason[a]) < len(jobIdsByReason[b]) {
					return -1
				} else if len(jobIdsByReason[a]) > len(jobIdsByReason[b]) {
					return 1
				} else {
					return 0
				}
			})
			for i := len(reasons) - 1; i >= 0; i-- {
				reason := reasons[i]
				jobIds := jobIdsByReason[reason]
				if len(jobIds) <= 0 {
					continue
				}
				fmt.Fprintf(w, "\t%d:\t%s (e.g., %s)\n", len(jobIds), reason, jobIds[0])
			}
		}
	}
	w.Flush()
	return sb.String()
}

// addJobSchedulingContext adds a job scheduling context.
// Automatically updates scheduled resources.
func (qctx *QueueSchedulingContext) addJobSchedulingContext(jctx *JobSchedulingContext) (bool, error) {
	if _, ok := qctx.SuccessfulJobSchedulingContexts[jctx.JobId]; ok {
		return false, errors.Errorf("failed adding job %s to queue: job already marked successful", jctx.JobId)
	}
	if _, ok := qctx.UnsuccessfulJobSchedulingContexts[jctx.JobId]; ok {
		delete(qctx.UnsuccessfulJobSchedulingContexts, jctx.JobId)
	}
	_, evictedInThisRound := qctx.EvictedJobsById[jctx.JobId]
	if jctx.IsSuccessful() {
		if jctx.PodRequirements == nil {
			return false, errors.Errorf("failed adding job %s to queue: job requirements are missing", jctx.JobId)
		}

		// Always update ResourcesByPriority.
		// Since ResourcesByPriority is used to order queues by fraction of fair share.
		pcName := jctx.Job.PriorityClassName()
		rl := jctx.Job.AllResourceRequirements()
		qctx.AllocatedByPriorityClass[pcName] = qctx.AllocatedByPriorityClass[pcName].Add(rl)
		qctx.Allocated = qctx.Allocated.Add(rl)

		// Only if the job is not evicted, update ScheduledResourcesByPriority.
		// Since ScheduledResourcesByPriority is used to control per-round scheduling constraints.
		if evictedInThisRound {
			delete(qctx.EvictedJobsById, jctx.JobId)
			qctx.EvictedResourcesByPriorityClass[pcName] = qctx.EvictedResourcesByPriorityClass[pcName].Subtract(rl)
			qctx.RescheduledJobSchedulingContexts[jctx.JobId] = jctx
		} else {
			qctx.SuccessfulJobSchedulingContexts[jctx.JobId] = jctx
			qctx.ScheduledResourcesByPriorityClass[pcName] = qctx.ScheduledResourcesByPriorityClass[pcName].Add(rl)
		}
	} else {
		qctx.UnsuccessfulJobSchedulingContexts[jctx.JobId] = jctx
	}
	return evictedInThisRound, nil
}

func (qctx *QueueSchedulingContext) UnscheduleJob(jctx *JobSchedulingContext) bool {
	jobId := jctx.Job.Id()

	pcName := jctx.Job.PriorityClassName()
	rl := jctx.Job.AllResourceRequirements()

	existingJctx, scheduledInThisRound := qctx.SuccessfulJobSchedulingContexts[jobId]
	if scheduledInThisRound {
		qctx.ScheduledResourcesByPriorityClass[pcName] = qctx.ScheduledResourcesByPriorityClass[pcName].Subtract(rl)
		delete(qctx.SuccessfulJobSchedulingContexts, jobId)
		qctx.AllocatedByPriorityClass[pcName] = qctx.AllocatedByPriorityClass[pcName].Subtract(rl)
		qctx.Allocated = qctx.Allocated.Subtract(rl)
		if existingJctx.Billable {
			qctx.BillableResource = qctx.BillableResource.Subtract(rl)
		}
	}

	return scheduledInThisRound
}

func (qctx *QueueSchedulingContext) RemoveJob(jctx *JobSchedulingContext) (bool, bool, bool) {
	jobId := jctx.Job.Id()

	pcName := jctx.Job.PriorityClassName()
	rl := jctx.Job.AllResourceRequirements()

	scheduledInRound := qctx.UnscheduleJob(jctx)

	existingJctx, rescheduledThisRound := qctx.RescheduledJobSchedulingContexts[jobId]
	if rescheduledThisRound {
		delete(qctx.RescheduledJobSchedulingContexts, jobId)
		qctx.AllocatedByPriorityClass[pcName] = qctx.AllocatedByPriorityClass[pcName].Subtract(rl)
		qctx.Allocated = qctx.Allocated.Subtract(rl)
		if existingJctx.Billable {
			qctx.BillableResource = qctx.BillableResource.Subtract(rl)
		}
	}

	_, preemptedByOptimiserThisRound := qctx.PreemptedByOptimiserJobSchedulingContexts[jobId]
	if preemptedByOptimiserThisRound {
		delete(qctx.PreemptedByOptimiserJobSchedulingContexts, jobId)
		qctx.PreemptedByOptimiserResourceByPriorityClass[pcName] = qctx.PreemptedByOptimiserResourceByPriorityClass[pcName].Subtract(rl)
	}

	evictedThisRound := qctx.EvictedJobsById[jobId]
	if evictedThisRound {
		delete(qctx.EvictedJobsById, jobId)
		qctx.EvictedResourcesByPriorityClass[pcName] = qctx.EvictedResourcesByPriorityClass[pcName].Subtract(rl)
	}

	qctx.Demand = qctx.Demand.Subtract(rl)

	return scheduledInRound, rescheduledThisRound, evictedThisRound
}

func (qctx *QueueSchedulingContext) preemptJob(jctx *JobSchedulingContext) (bool, error) {
	jobId := jctx.Job.Id()

	pcName := jctx.Job.PriorityClassName()
	rl := jctx.Job.AllResourceRequirements()
	existingJctx, scheduledInThisRound := qctx.SuccessfulJobSchedulingContexts[jobId]
	if scheduledInThisRound {
		qctx.ScheduledResourcesByPriorityClass[pcName] = qctx.ScheduledResourcesByPriorityClass[pcName].Subtract(rl)
		delete(qctx.SuccessfulJobSchedulingContexts, jobId)
		if existingJctx.Billable {
			qctx.BillableResource = qctx.BillableResource.Subtract(existingJctx.Job.AllResourceRequirements())
		}
	}
	existingJctx, rescheduledThisRound := qctx.RescheduledJobSchedulingContexts[jobId]
	if rescheduledThisRound {
		delete(qctx.RescheduledJobSchedulingContexts, jobId)
		if existingJctx.Billable {
			qctx.BillableResource = qctx.BillableResource.Subtract(existingJctx.Job.AllResourceRequirements())
		}
	}
	qctx.PreemptedByOptimiserResourceByPriorityClass[pcName] = qctx.PreemptedByOptimiserResourceByPriorityClass[pcName].Add(rl)
	qctx.PreemptedByOptimiserJobSchedulingContexts[jobId] = jctx

	qctx.AllocatedByPriorityClass[pcName] = qctx.AllocatedByPriorityClass[pcName].Subtract(jctx.Job.AllResourceRequirements())
	qctx.Allocated = qctx.Allocated.Subtract(jctx.Job.AllResourceRequirements())

	return scheduledInThisRound, nil
}

func (qctx *QueueSchedulingContext) evictJob(job *jobdb.Job) (bool, error) {
	jobId := job.Id()
	if _, ok := qctx.UnsuccessfulJobSchedulingContexts[jobId]; ok {
		return false, errors.Errorf("failed evicting job %s from queue: job already marked unsuccessful", jobId)
	}
	if _, ok := qctx.EvictedJobsById[jobId]; ok {
		return false, errors.Errorf("failed evicting job %s from queue: job already marked evicted", jobId)
	}
	pcName := job.PriorityClassName()
	rl := job.AllResourceRequirements()
	existingJctx, scheduledInThisRound := qctx.SuccessfulJobSchedulingContexts[jobId]
	existingRescheduledJctx, rescheduledThisRound := qctx.RescheduledJobSchedulingContexts[jobId]

	if scheduledInThisRound || rescheduledThisRound {
		if scheduledInThisRound {
			qctx.ScheduledResourcesByPriorityClass[pcName] = qctx.ScheduledResourcesByPriorityClass[pcName].Subtract(rl)
			delete(qctx.SuccessfulJobSchedulingContexts, jobId)
			if existingJctx.Billable {
				qctx.BillableResource = qctx.BillableResource.Subtract(existingJctx.Job.AllResourceRequirements())
			}
		}
		if rescheduledThisRound {
			delete(qctx.RescheduledJobSchedulingContexts, jobId)
			if existingRescheduledJctx.Billable {
				qctx.BillableResource = qctx.BillableResource.Subtract(existingRescheduledJctx.Job.AllResourceRequirements())
			}
		}
	} else {
		qctx.EvictedResourcesByPriorityClass[pcName] = qctx.EvictedResourcesByPriorityClass[pcName].Add(rl)
		qctx.EvictedJobsById[jobId] = true
	}
	qctx.AllocatedByPriorityClass[pcName] = qctx.AllocatedByPriorityClass[pcName].Subtract(job.AllResourceRequirements())
	qctx.Allocated = qctx.Allocated.Subtract(job.AllResourceRequirements())

	return scheduledInThisRound, nil
}

// ClearJobSpecs zeroes out job specs to reduce memory usage.
func (qctx *QueueSchedulingContext) ClearJobSpecs() {
	for _, jctx := range qctx.SuccessfulJobSchedulingContexts {
		jctx.Job = nil
	}
	for _, jctx := range qctx.RescheduledJobSchedulingContexts {
		jctx.Job = nil
	}
	for _, jctx := range qctx.UnsuccessfulJobSchedulingContexts {
		jctx.Job = nil
	}
	for _, jctx := range qctx.PreemptedByOptimiserJobSchedulingContexts {
		jctx.Job = nil
	}
}
