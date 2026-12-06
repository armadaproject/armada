# Scheduling and preempting jobs
- [Scheduling and preempting jobs](#scheduling-and-preempting-jobs)
	- [Jobs and queues](#jobs-and-queues)
	- [Resource usage and fairness](#resource-usage-and-fairness)
	- [Priority classes and preemption](#priority-classes-and-preemption)
	- [Gang scheduling](#gang-scheduling)
	- [Node selection and bin-packing](#node-selection-and-bin-packing)
	- [Graceful termination](#graceful-termination)
		- [End a job after its pod stops](#end-a-job-after-its-pod-stops)
	- [Job deadlines](#job-deadlines)
	- [Scheduler: implementation](#scheduler-implementation)
		- [Eviction](#eviction)
		- [Job scheduling order](#job-scheduling-order)

Here, we give an overview of the algorithm used by Armada to determine which jobs to schedule and preempt. This algorithm runs within the scheduling subsystem of the Armada control plane. Note that Armada does not rely on `kube-scheduler` (or other in-cluster schedulers) for scheduling and preemption.

Scheduling requires balancing throughput, timeliness and fairness. The Armada scheduler operates according to the following principles:

* throughput: Maximise resource utilisation by scheduling jobs onto available nodes whenever possible.
* timeliness: Schedule more urgent jobs before less urgent jobs. Always preempt less urgent jobs to make room for more urgent jobs, but never the opposite.
* fairness: Schedule jobs from queues allocated a smaller fraction of their fair share of resources before those allocated a larger fraction. Always preempt jobs from queues with a larger fraction of their fair share if doing so helps schedule jobs from queues with a smaller fraction.

The Armada scheduler also satisfies (with some exceptions as noted throughout the documentation) the following properties:

* sharing incentive: Each user should be better off sharing the cluster than exclusively using their own partition of the cluster.
* strategy-proofness: Users should not benefit from lying about their resource requirements.
* envy-freeness: A user should not prefer the allocation of another. This property embodies the notion of fairness.
* pareto efficiency: It should not be possible to increase the allocation of a user without decreasing the allocation of another.
* preemption stability: Whenever a job is preempted and subsequently re-submitted before any other jobs have completed, the re-submitted job should not trigger further preemptions.

Next, we cover some specific features of the scheduler.

## Jobs and queues

Each Armada job represents a computational task to be carried out and consists of:

* a Kubernetes podspec representing the workload to be run.
* auxiliary Kubernetes objects, e.g., services and ingresses.

All objects that make up the job are created at job startup and are deleted when the job terminates.

Jobs are annotated with the following Armada-specific metadata:

* queue: Each job belongs to a queue, which is the basis for fair share in Armada.
* job set: A per-queue logical grouping of jobs meant to make it easier to manage large number of jobs. Jobs within the same job set can be managed as a unit.
* priority: Controls the order in which jobs appear in the queue.
* Armada priority class, which itself contains a priority that controls preemption.

Jobs are totally ordered within each queue by:

* priority class priority
* job priority
* time submitted

Armada attempts to schedule one job at a time. When scheduling from a particular queue, Armada chooses the next job to schedule according to this order.

## Resource usage and fairness

Armada divides resources fairly between queues. In particular, Armada will schedule and preempt jobs to balance the vector

```
c_1/w_1, c_2/w_2, ..., c_n/w_n 
```

where `c_i` and `w_i`, is the cost and weight associated with the `i`-th active queue, respectively, and `n` is the number of active queues. Only active queues, i.e., queues with jobs either queued or running, are considered when computing fairness. Hence, the fair share of a queue may change over time as other queues become active or inactive.

The cost of each queue is computed from the resource requests of running jobs originating from the queue. In particular, Armada relies on dominant resource fairness to compute cost, such that

```
c_i = max(cpu_i/cpu_total, memory_i/memory_total, ...)
```

where `cpu_i` is the total CPU allocated to jobs from the `i`-th queue and so on, and the totals is the total amount of resources available for scheduling. This fairness model has several desirable properties; see

- [Dominant Resource Fairness: Fair Allocation of Multiple Resource Types](https://amplab.cs.berkeley.edu/wp-content/uploads/2011/06/Dominant-Resource-Fairness-Fair-Allocation-of-Multiple-Resource-Types.pdf)

The weight of each queue is the reciprocal of its priority factor, which is configured on a per-queue basis.

## Priority classes and preemption

Armada supports two forms of preemption:

* urgency-based preemption, i.e., making room for a job by preempting less urgent jobs. This form of preemption works in the same way as the normal Kubernetes preemption.
* preemption to fair share, i.e., preempting jobs belonging to users with more than their fair share of resources, such that those resources can be re-allocated to improve fairness.

Both forms of preemption are based on Armada priority classes (PCs). These are similar to but distinct from Kubernetes PCs. All Armada jobs have an Armada PC associated with them. Each Armada PC is represented by the following fields:

* name: A unique name associated with each Armada PC.
* priority: An integer encoding the urgency of jobs with this PC. Jobs with a PC with higher priority can always preempt jobs with a PC with lower priority.
* isFairSharePreemptible: A boolean indicating whether jobs with this PC can be preempted via preemption to fair share. Note that all jobs can be preempted via urgency-based preemption, unless there is no other job with a higher PC priority.

Job priority classes are set by setting the `priorityClassName` field of the podspec embedded in the job. Jobs with no PC are automatically assigned one. We describe both forms of preemption in more detail below.

## Gang scheduling

Armada supports gang scheduling of jobs, i.e., all-or-nothing scheduling of a set of jobs. Gang scheduling is controlled by the following annotations set on individual jobs submitted to Armada:

* `armadaproject.io/gangId`: Jobs with the same value for this annotation are considered part of the same gang. The value of this annotation should not be re-used. For example, a unique UUID generated for each gang is a good choice. For jobs that do not set this annotation, a randomly generated value is filled in, i.e., single jobs are considered gangs of cardinality one.
* `armadaproject.io/gangCardinality`: Total number of jobs in the gang. The Armada scheduler relies on this value to know when it has collected all jobs that make up the gang. It is the responsibility of the submitter to ensure this value is set correctly for gangs.
* `armadaproject.io/gangNodeUniformityLabel`: Constrains the jobs that make up a gang to be scheduled across a uniform set of nodes. Specifically, if set, all gang jobs are scheduled onto nodes for which the value of the provided label is equal. This can be used to ensure, e.g., that all gang jobs are scheduled onto the same cluster or rack.

## Node selection and bin-packing

Armada schedules one job at a time. This process consists of:

1. Selecting a job to schedule.
2. Assigning the selected job to a node.

Here, we explain the second stage. Armada adheres to the following principles in the order listed:

1. Avoid preempting running jobs if possible.
2. If necessary, preempt according to the following principles:
   * Preempt jobs of as low PC priority as possible.
   * For jobs of equal PC priority, preempt jobs from queues allocated the largest fraction of fair share possible.
3. Assign to a node with the smallest amount of resources possible.

These principles result in Armada doing the best it can to avoid preemptions, or at least preempt fairly, and then greedily bin-packing jobs.

## Graceful termination

Armada will sometimes kill pods, e.g., because the pod is being preempted or because the corresponding job has been cancelled. Pods can optionally specify a graceful termination period, i.e., an amount of time that the pod is given to exit gracefully before being terminated. Graceful termination works as follows:

1. The pod is sent a SIGTERM. Kubernetes stores the time at which the signal was sent.
2. After the amount of time specified in the graceful termination period field of the pod has elapsed, the job is sent a SIGKILL if still running.

Armada implements graceful termination periods as follows:

* Jobs submitted to Armada with no graceful termination period set, are assigned a 1s period.
* Armada validates that all submitted jobs have a termination period between 1s and a configurable maximum. It is important that the minimum is positive, since a 0s grace period is interpreted by Kubernetes as a "force delete", which may result in inconsistencies due to pods being deleted from etcd before they have stopped running.

Jobs that set a termination period of 0s will be updated in-place at submission to have a 1s termination period. This is to ensure that current workflows, some of which unnecessarily set a 0s termination period, are not disrupted.

Jobs that explicitly set a termination period higher than the limit will be rejected at submission. Jobs that set a termination period greater than 0s but less than 1s will also be rejected at submission.

### End a job after its pod stops

The scheduler setting `scheduling.awaitPodTermination` controls when a preempted or cancelled job ends. When the setting is false, the scheduler ends the job in the cycle of the decision, and the pod stops later. When the setting is true, the scheduler requests the stop of the run and ends the job after the pod stops. A cancelled job holds its resources until the pod stops, and a preempted job gives them to the preempting job at the decision. Watchers receive `JobPreemptedEvent` or `JobCancelledEvent` after the `SIGTERM` handler of the pod ends. The default is false. For the events of each step, see [End after the pod stops](developer/job-lifecycle-events.md#end-after-the-pod-stops).

When the setting is true, the retry policy of the job decides about a preemption after the pod stops. A policy with a rule for the category `preemption`, or with the default action `Retry`, queues the job again while the retry limits allow it. Watchers then receive `JobPreemptedEvent` with `Retryable` true, and the job gets a new run. A gang job, a fail-fast job, and a job with a cancel request end as preempted. For the rules and the limits, see [retry_policies.md](retry_policies.md). When an executor is lost, the scheduler ends the stop without the pod, and a retried job can meet its old pod under the same name. The pod create then fails, and the executor returns the lease. Each returned lease counts as an attempt, so the job fails when its attempts reach `scheduling.maxRetries` plus 1. The server setting `submission.runScopedPodNames` gives each run its own pod name, so a retried job never meets its old pod. It applies to the jobs that are submitted after you set it.

#### Rollout

Deploy the components in this order:

1. Deploy the executor. It needs nothing from the scheduler, so you can deploy it at any time.
2. Run the scheduler database migrations. The migration that adds the column `runs.stop_request` needs a short exclusive lock on `runs`. Run it while the scheduler ingester is stopped, or set a `lock_timeout`. The migration that creates the index `idx_runs_awaiting_stop` builds the index concurrently, and can run for a long time on a large `runs` table.
3. Deploy the scheduler ingester.
4. Deploy the Lookout ingester and the event ingester.
5. Deploy the server. If a client still waits for `JobFailedEvent` after a preemption, set the server setting `experimentalEmitJobFailedEventOnPreemption` to true before you deploy the server. Upgrade the clients, then set the setting to false.
6. Deploy the scheduler with `awaitPodTermination: false`. Wait until every replica runs the new version.
7. Set `awaitPodTermination: true` and restart every scheduler replica.

Set the setting to true only after step 3. A scheduler ingester of an earlier version does not write the stop request to the database, so the pod keeps running.

#### Rollback

Roll back in this order:

1. Set `awaitPodTermination: false` and restart the scheduler. The scheduler ends a job at once for each new preemption or cancellation.
2. Wait until no job waits for its pod. The gauge `armada_scheduler_stopping_jobs` has no series while no job waits, so wait until `sum(max by (pool, cause) (armada_scheduler_stopping_jobs)) or vector(0)` is 0. The jobs that already wait for their pod end when the pod stops.
3. Roll back the scheduler if necessary.

Do step 2 before step 3. A scheduler of an earlier version leases a run with a stop request again after its pod stops, and the executor creates a second pod. Do not roll back the scheduler ingester while a job waits for its pod. A scheduler ingester of an earlier version does not write the stop time, so the job does not end.

A job that a retry policy queued again after a preemption request through the API needs one more check before step 3. If the job is still queued, a scheduler of an earlier version acts on the old request again and ends the job as preempted. To keep the job, wait until it has a new run. The gauge does not count these jobs.

#### Metrics

| Metric | Meaning | Alert when |
| ------ | ------- | ---------- |
| `armada_scheduler_stopping_jobs{pool, cause}` | The number of jobs that wait for their pod to stop. `cause` is `preemption` or `cancellation`. A pool has no series while no job in it waits. Each scheduler replica reports the gauge from its own copy of the jobs, as for the queue gauges, so take the maximum over the replicas. | The value stays above 0 for longer than the longest grace period, plus `kubernetes.podKillTimeout` of the executor, plus the lag of the scheduler ingester. The gauge has no age per job, so while new stops keep arriving, the value can stay above 0 although no job is stuck. |

#### Operator notes

- A job whose pod has a finalizer waits until the finalizer is removed. Armada adds no finalizers.
- A force delete removes a pod before the kubelet confirms that the pod stopped. The containers of the pod can then run after the job ends.
- When an operator deletes an executor, the scheduler ends at once each job on it that waits for its pod.
- Run one executor process for each executor ID. If two processes use the same ID, the scheduler can end a job whose pod still runs.

## Job deadlines

All Armada jobs can be assigned default job deadlines, i.e., jobs have a default maximum runtime after which the job will be killed. Default deadlines are only added to jobs that do not already specify one. To manually specify a deadline, set the `ActiveDeadlineSeconds` field of the podspec embedded in the job.

## Scheduler: implementation

Each scheduling cycle can be seen as a pure function that takes the current state as its input and returns a new desired state. We could express this in code as the following function:

```go
// Schedule determines which queued jobs to schedule and which running jobs to preempt.
func Schedule(
	// Map from queues to the jobs in that queue.
	queues map[Queue][]Job
	// Nodes over which to schedule jobs.
	nodes []Node
    // Map from jobs to nodes. Queued jobs are not assigned to any node.
	nodeByJob map[Job]Node
) map[Job]Node {
	// Scheduling logic 
	... 

	// Return an updated mapping from jobs to nodes. 
	// - nodeByJob[job] == nil && updatedNodeByJob != nil: job was scheduled. 
	// - nodeByJob[job] != nil && updatedNodeByJob == nil: job was preempted. 
	// - nodeByJob[job] == updatedNodeByJob: no change for job. 
	return updatedNodeByJob
}
```

Each scheduling cycle thus produces a mapping from jobs to nodes that is the desired state of the system. It is the responsibility of the rest of the system to reconcile any differences between the actual and desired state. Note that in actuality the scheduler does maintain state between iterations for efficiency and for certain features (e.g., rate-limiting).

Each scheduling cycle in turn consists of the following steps:

1. Eviction
2. Queue ordering
3. Job scheduling:
    1. Job selection
    2. Node selection

Which we express in pseudocode as (a more detailed version of the above snippet):

```go
func Schedule(queues map[Queue][]Job, nodes []Node, nodeByJob map[Job]Node) map[Job]Node {
	queues, nodeByJob := evict(queues, nodeByJob)
	queues = sortQueues(queues) 
	for {
		gang := selectNextQueuedGangToSchedule(queues)
		if gang == nil {
			// No more jobs to schedule.
			break
		}
		nodeByJobForGang := selectNodesForGang(gang, nodes)
		copy(nodeByJob, nodeByJobForGang)
	}
	return nodeByJob
}

func evict(queues map[Queue][]Job, nodeByJob map[Job]Node) (map[Queue][]Job, map[Job]Node) {
	updatedNodeByJob := make(map[Job]Node)
	for job, node := range nodeByJob {
		if isFairSharePreemptible(job) {
			queue := queueFromJob(job)
			queues[queue] = append(queues[queue], job)
		} else {
			updatedNodeByJob[job] = node
		}
	}
	return updatedNodeByJob
}

func sortQueues(queues map[Queue][]Job) map[Queue][]Job {
	updatedQueues := clone(queues)
	for queue, jobs := range queues {
		updatedQueues[queue] = sort(jobs, sortFunc)
	}
	return updatedQueues
}

func selectNextQueuedGangToSchedule(queues map[Queue][]Job) Gang {
	var Gang selectedGang
	var Queue selectedQueue
	for queue, jobs := range queues {
		// Consider jobs in the order they appear in the queue.
		gang := firstGangFromJobs(jobs)
		// Select the queue with smallest fraction of its fair share.
		if fractionOfFairShare(queue, gang) < fractionOfFairShare(selectedQueue, selectedGang) {
			selectedJob = job
			selectedQueue = queue
		}
	}
	// Remove the selected gang from its queue.
	popFirstGang(queues[selectedQueue])
	return gang
}

func selectNodesForGang(gang Gang, nodes []Node) map[Job]Node {
	nodes = clone(nodes)
	nodeByJob := make(map[Job]Node)
	for _, job := range jobsFromGang(gang) {
		node = selectNodeForJob(job, nodes)
		nodeByJob[job] = node
	}
	return nodeByJob
}

func selectNodeForJob(job Job, nodes []Node) Node {
	var Node selectedNode
	for _, node := range nodes {
		if jobFitsOnNode(job, node) {
			if fitScore(job, node) > fitScore(job, selectedNode) {
				selectedNode = node
			} 
		}
	}
	return selectedNode
}
```

Next, we explain eviction and job ordering in more detail.

### Eviction

Eviction is part of the preemption strategy used by Armada. It consists of, at the start of each cycle, moving all currently running preemptible jobs from the nodes to which they are assigned back to their respective queues. As a result, those jobs appear to Armada as if they had never been scheduled and are still queued. We refer to such jobs moved back to the queue as *evicted*.

Whether a job is evicted or not and whether it is assigned to a node in the job scheduling stage or not determines which jobs are scheduled, preempted, or neither. Specifically:

* not evicted and assigned a node: queued jobs that should be scheduled
* not evicted and not assigned a node: queued jobs that remain queued
* evicted and assigned a node: running jobs that should remain running
* evicted and not assigned a node: running jobs that should be preempted

Eviction and (re-)scheduling thus provides a unified mechanism for scheduling and preemption. This approach comes with several benefits:

* no need to maintain separate scheduling and preemption algorithms (improvements to scheduling also improves preemption)
* we are guaranteed there are no preemptions that do not help scheduling new jobs without needing to check specifically that is the case
* preemption and scheduling is consistent in the sense that a job that was preempted will if re-submitted not be scheduled
* many-to-many preemption, i.e., one preemption may facilitate scheduling several other jobs

There are two caveats for which some care needs to be taken:

* evicted jobs may only be rescheduled onto the node from which they were evicted
* we should avoid preventing rescheduling evicted jobs when scheduling new jobs

To address these issues, Armada maintains a record of which node each job was evicted from that is used when assigning jobs to nodes.

### Job scheduling order

Armada schedules one job at a time, and choosing the order in which jobs are attempted to be scheduled is the mechanism by which Armada ensures resources are divided fairly between queues. In particular, jobs within each queue are totally ordered, but there is no inherent ordering between jobs associated with different queues; the scheduler is responsible for establishing such a global ordering. To divide resources fairly, Armada establishes such a global ordering as follows:

1. Get the topmost gang (which may be a single job) in each queue.
2. For each queue, compute what fraction of its fair share the queue would have if the topmost gang were to be scheduled.
3. Select for scheduling the next gang from the queue for which this computation resulted in the smallest fraction of fair share.

Including the topmost gang in the computation in step 2. is important since it may request thousands of nodes.

This approach is sometimes referred to as progressive filling and is known to achieve max-min fairness, i.e., for an allocation computed in this way, an attempt to increase the allocation of one queue necessarily results in decreasing the allocation of some other queue with equal or smaller fraction of its fair share, under certain conditions, e.g., when the increments are sufficiently small.
