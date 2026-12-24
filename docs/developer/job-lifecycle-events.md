# Job lifecycle: states, transitions, and events

- [Job lifecycle: states, transitions, and events](#job-lifecycle-states-transitions-and-events)
  - [Terms](#terms)
  - [Architecture](#architecture)
    - [Components](#components)
    - [Executor API](#executor-api)
  - [The normal path: from submission to success](#the-normal-path-from-submission-to-success)
  - [States](#states)
    - [Job state](#job-state)
    - [Run state](#run-state)
    - [Run state in the executor](#run-state-in-the-executor)
  - [Event reference](#event-reference)
    - [Request events](#request-events)
    - [Run-level events](#run-level-events)
    - [Job-level events](#job-level-events)
    - [Error values](#error-values)
    - [Events that watchers receive](#events-that-watchers-receive)
  - [Job failed](#job-failed)
    - [The pod fails](#the-pod-fails)
    - [The issue handler finds a problem](#the-issue-handler-finds-a-problem)
    - [Other failure sources](#other-failure-sources)
  - [Retry and requeue](#retry-and-requeue)
  - [Lease expiry](#lease-expiry)
  - [Job preempted](#job-preempted)
    - [Preemption by the scheduler](#preemption-by-the-scheduler)
    - [Preemption on request](#preemption-on-request)
    - [Run reconciliation](#run-reconciliation)
  - [Job cancelled](#job-cancelled)
    - [Job-set and control-plane cancellation](#job-set-and-control-plane-cancellation)
  - [End after the pod stops](#end-after-the-pod-stops)
  - [Job reprioritised](#job-reprioritised)
  - [Job rejected](#job-rejected)
  - [Delivery, retries, and duplicates](#delivery-retries-and-duplicates)
    - [Executor reports](#executor-reports)
    - [Pulsar redelivery](#pulsar-redelivery)
    - [Events that the scheduler generates again](#events-that-the-scheduler-generates-again)
  - [Pod deletion and debug events](#pod-deletion-and-debug-events)

This document describes how a job moves through Armada. It shows the states of a job and of a run, the events that change them, and the flows that start, end, or requeue a job. Use it to find which component emits an event, what the event carries, and what Lookout and API watchers see.

For scheduling and preemption decisions, see [scheduling_and_preempting_jobs.md](../scheduling_and_preempting_jobs.md). For retry policies, see [retry_policies.md](../retry_policies.md).

## Terms

| Term          | Meaning                                                                                                     |
| ------------- | ----------------------------------------------------------------------------------------------------------- |
| job           | The unit of work that a user submits. It has one pod spec.                                                  |
| job set       | A group of jobs that a user submits together and can watch, cancel, or reprioritise together.               |
| run           | One attempt to run the pod of a job on an executor. A job has a maximum of one active run at a time.        |
| lease         | The assignment of a run to an executor and a node.                                                          |
| executor      | The Armada component in a worker Kubernetes cluster. It creates and watches the pods.                       |
| event         | A protobuf message in the `armadaevents` package. The components publish events to Pulsar.                  |
| watcher       | A client of the event-stream API (`GetJobSetEvents` or `Watch`), for example `armadactl watch`.             |
| Lookout       | The Armada web UI and its database. It shows the state of each job and each run.                            |
| cycle         | One pass of the scheduler loop. A cycle reads the database, generates events, and can run a scheduling round. |

## Architecture

Armada runs one control plane and one executor in each worker Kubernetes cluster.

```mermaid
flowchart LR
    subgraph CP["Control plane"]
        direction TB
        S[Server]
        Sc[Scheduler]
        P[(Pulsar)]
        SI[Scheduler ingester]
        LI[Lookout ingester]
        EI[Event ingester]
        SD[(Scheduler<br/>Postgres)]
        LD[(Lookout<br/>Postgres)]
        R[(Redis)]
        S --> P
        Sc --> P
        P --> SI
        P --> LI
        P --> EI
        SI --> SD
        SD <--> Sc
        LI --> LD
        EI --> R
        R --> S
    end
    subgraph Workers["Worker clusters"]
        direction TB
        E1[Executor + k8s]
        E2[Executor + k8s]
        E3[Executor + k8s]
    end
    Sc <-->|gRPC| E1
    Sc <-->|gRPC| E2
    Sc <-->|gRPC| E3
```

All state changes go through Pulsar. The server and the scheduler publish events, and three ingesters consume them. The scheduler reads its state from the scheduler database. It also writes executor heartbeats to that database.

### Components

- **Server.** Accepts submissions and requests through its gRPC API. It validates each request and publishes the related events. It also serves the event-stream API from Redis.
- **Scheduler.** Makes the scheduling decisions and publishes them as events. Only the leader instance makes decisions. It keeps an in-memory copy of the jobs (`jobdb`) and updates it from the scheduler database on each cycle.
- **Scheduler ingester.** Writes events to the scheduler database. This database is the source of truth for the scheduler.
- **Lookout ingester.** Writes events to the Lookout database.
- **Event ingester.** Writes events to Redis for watchers. It removes the events and fields that watchers do not use. See [Events that watchers receive](#events-that-watchers-receive).
- **Executor.** Creates pods from leases and reports what happens to them. The state reporter reports pod phases. The issue handler reports pods that fail to start, stay stuck, or disappear.

### Executor API

Executors connect to the scheduler through the `ExecutorApi` gRPC service:

- **`LeaseJobRuns`** is a bidirectional stream. The executor sends one `LeaseRequest` with its nodes, its capacity, and its runs. The scheduler sends the runs to cancel, the new leases, and an end marker, and then closes the stream. The executor opens a new stream on its next lease cycle.
- **`ReportEvents`** is a unary call. The executor sends batches of run-level events. The scheduler authorises the call and publishes the events to Pulsar.

Each `LeaseRequest` is also a heartbeat. The scheduler stores the time of the last heartbeat of each executor, and uses it to find [expired leases](#lease-expiry).

## The normal path: from submission to success

This flow shows a job that runs once and succeeds.

```mermaid
sequenceDiagram
    participant U as User
    participant S as Server
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant Sc as Scheduler
    participant E as Executor
    participant K as Kubernetes
    U->>S: SubmitJobs
    S->>P: SubmitJob
    P-->>Pg: ingester inserts the job (queued)
    Pg-->>Sc: cycle reads the new job
    Sc->>P: JobValidated (pools)
    Note over Sc: scheduling round picks a node
    Sc->>P: JobRunLeased
    P-->>Pg: ingester inserts the run, job not queued
    E->>Sc: LeaseRequest
    Sc->>E: lease (pod spec for the node)
    E->>K: creates the pod
    K-->>E: pod is Pending
    E->>Sc: ReportEvents (JobRunAssigned)
    Sc->>P: JobRunAssigned
    K-->>E: pod is Running
    E->>Sc: ReportEvents (JobRunRunning)
    Sc->>P: JobRunRunning
    K-->>E: pod is Succeeded
    E->>Sc: ReportEvents (JobRunSucceeded)
    Sc->>P: JobRunSucceeded
    P-->>Pg: ingester marks the run succeeded
    Pg-->>Sc: cycle sees the run succeeded
    Sc->>P: JobSucceeded
```

The steps are:

1. **Submit.** The server checks the permissions of the user and validates the request. If a job has the client ID of an earlier job in the same queue, the server returns the earlier job ID for that job and publishes no `SubmitJob` for it. For each other job, it publishes `SubmitJob`.
2. **Queue.** The scheduler ingester inserts the job with `queued=true`. Lookout shows the job as `Queued`, and watchers receive `JobSubmittedEvent` and `JobQueuedEvent`.
3. **Validate.** The scheduler checks that the job can run on a node in at least one pool. It emits `JobValidated` with the pools. The scheduler considers a job only in the pools of its `JobValidated` event. See [Job rejected](#job-rejected) for a job that fails this check.
4. **Lease.** A scheduling round assigns the job to an executor and a node, and emits `JobRunLeased`. The scheduler ingester inserts the run and sets `queued=false` on the job. The queued version on the event stops an old lease from overwriting a later requeue.
5. **Send the lease.** On the next `LeaseRequest` from that executor, the scheduler reads the new runs from the database. It sends each run with a pod spec that it changes for the lease:
   - a node selector for the node
   - the pool annotation
   - the tolerations, annotations, and resource changes of the run (for example, a memory increase from a retry policy)
   - the preemptible label
   - the priority class override, if it is configured
6. **Create the pod.** The executor stores the run as `Leased` and creates the pod. If pod creation fails, see [Other failure sources](#other-failure-sources).
7. **Report the pod phases.** The state reporter sees each pod phase through the Kubernetes informer. It sends `JobRunAssigned` for `Pending`, `JobRunRunning` for `Running`, and `JobRunSucceeded` for `Succeeded`. The scheduler publishes each event to Pulsar when it receives it. The scheduler ingester writes the pending, running, and succeeded times of the run.
8. **Conclude the job.** On a later cycle, the scheduler sees that the latest run succeeded and emits `JobSucceeded`. The scheduler ingester marks the job succeeded.

When `metric.exposeQueueUsageMetrics` is true and `task.utilisationEventReportingInterval` is set, the executor also emits `ResourceUtilisation` for each running pod at that interval. When the job asks for an ingress, the executor emits `StandaloneIngressInfo` with the addresses.

## States

Armada shows a state for each job and for each run. The state values in Lookout come from `internal/common/database/lookout/jobstates.go`. The diagrams use short names, for example `Queued` for `QUEUED` and `LeaseReturned` for `RUN_LEASE_RETURNED`.

### Job state

The scheduler does not store a single state. It stores boolean flags on the job. Lookout shows a state that it derives from the events:

| Scheduler flags                       | Lookout job state                   |
| ------------------------------------- | ----------------------------------- |
| `queued`                              | `Queued`                            |
| not `queued`, not terminal            | `Leased`, `Pending`, or `Running`   |
| `succeeded`                           | `Succeeded`                         |
| `failed`                              | `Failed`, `Preempted`, or `Rejected` |
| `cancelled`                           | `Cancelled`                         |

A job is terminal when `succeeded`, `failed`, or `cancelled` is true. Lookout shows `Preempted` when the `JobErrors` reason is `JobRunPreemptedError`, and `Rejected` when the reason is `JobRejected`.

```mermaid
stateDiagram-v2
    [*] --> Queued: SubmitJob
    Queued --> HasRun: JobRunLeased
    state "Has a run" as HasRun {
        [*] --> Leased
        Leased --> Pending: JobRunAssigned
        Leased --> Running: JobRunRunning
        Pending --> Running: JobRunRunning
    }
    HasRun --> Succeeded: JobSucceeded
    HasRun --> Failed: JobErrors
    HasRun --> Preempted: JobErrors (JobRunPreemptedError)
    HasRun --> Cancelled: CancelledJob
    Queued --> Cancelled: CancelledJob
    Queued --> Rejected: JobErrors (JobRejected)
    Succeeded --> Preempted: late JobErrors (JobRunPreemptedError)
    Failed --> Preempted: late JobErrors (JobRunPreemptedError)
    Cancelled --> Preempted: late JobErrors (JobRunPreemptedError)
    HasRun --> Queued: JobRequeued
```

Lookout ignores updates to a terminal job, with one exception: `Preempted` can replace `Succeeded`, `Failed`, or `Cancelled`. A `Cancelled` job still accepts the cancel user and the cancel reason when these columns are empty. A `Preempted` job still accepts the name of the user who requested the preemption when that column is empty.

The executor reports only the current phase of a pod, so a job or run can skip `Pending` or `Running`. For example, the job goes from `Leased` to `Running` when the pod is already running at the first report.

### Run state

```mermaid
stateDiagram-v2
    state "Not ended" as Live {
        [*] --> Leased: JobRunLeased
        Leased --> Pending: JobRunAssigned
        Leased --> Running: JobRunRunning
        Pending --> Running: JobRunRunning
    }
    Live --> Succeeded: JobRunSucceeded
    Live --> Failed: JobRunErrors
    Live --> LeaseReturned: JobRunErrors (PodLeaseReturned)
    Live --> LeaseExpired: JobRunErrors (LeaseExpired)
    Live --> Preempted: JobRunPreempted
    Live --> Cancelled: JobRunCancelled
    Preempted --> Succeeded: late JobRunSucceeded
    Preempted --> Failed: late JobRunErrors
    Succeeded --> Cancelled: late JobRunCancelled
    Failed --> Cancelled: late JobRunCancelled
    LeaseReturned --> Cancelled: late JobRunCancelled
    LeaseExpired --> Cancelled: late JobRunCancelled
```

Lookout does not guard run rows. Each event overwrites the columns that it sets, so a late event can change an ended run. There are two late transitions:

- A pod can end before the executor deletes it for a preemption. The executor then reports `JobRunSucceeded` or `JobRunErrors`, and the run shows that outcome under a `Preempted` job.
- `JobRunCancelled` names the latest run of the job, also when that run has ended. A cancel request for a job whose latest run ended, but whose job is not terminal, changes that run to `Cancelled`.

### Run state in the executor

The executor keeps its own state for each run that it has. This state controls pod creation and cleanup. The executor sends the IDs of all its runs in each `LeaseRequest`. The scheduler does not send these runs again as new leases.

| Executor phase         | Set when                                                                        |
| ---------------------- | ------------------------------------------------------------------------------- |
| `Leased`               | the executor receives the lease                                                 |
| `Invalid`              | the executor cannot build a pod from the lease, and reports `PodError`          |
| `SuccessfulSubmission` | the executor creates the pod through the Kubernetes API                         |
| `FailedSubmission`     | pod creation fails, and the executor reports the failure                        |
| `Active`               | the pod informer sees the pod, or the executor finds the pod at start-up        |

The executor removes a run from its state in these cases:

- The scheduler cancels the run. The scheduler cancels each listed run that is terminated in its database or unknown to it, for example after the executor reports a failure. The executor deletes the pod if it is still active. It removes the run when the pod is gone, or when the pod has ended and its phase is reported.
- The pod of a `SuccessfulSubmission` run does not appear within `deadlineForSubmittedPodConsideredMissing`. The executor emits no event. The run is no longer in the `LeaseRequest`, so the scheduler sends the same lease again.

When the pod of an `Active` run is missing for longer than `deadlineForActivePodConsideredMissing`, the executor reports `PodError`.

## Event reference

### Request events

Request events ask for a change. The server publishes them, the scheduler ingester writes them to the database, and the scheduler acts on them in a later cycle.

| Event                    | Emitted by          | Carries                 |
| ------------------------ | ------------------- | ----------------------- |
| `SubmitJob`              | server              | job spec                |
| `CancelJob`              | server or scheduler | job ID, optional reason |
| `CancelJobSet`           | server              | job states, reason      |
| `JobPreemptionRequested` | server              | job ID, reason          |
| `ReprioritiseJob`        | server              | job ID, priority        |
| `ReprioritiseJobSet`     | server              | priority                |

The scheduler emits `CancelJob` for each job of a [cancelled job set](#job-set-and-control-plane-cancellation).

### Run-level events

Run-level events describe what happened to one run.

| Event                       | Emitted by            | Carries                                                                  |
| --------------------------- | --------------------- | ------------------------------------------------------------------------ |
| `JobRunLeased`              | scheduler             | executor ID, node ID, pool, scheduling priority, pod spec changes, queued version |
| `JobRunAssigned`            | executor              | pod identity, pod number, pool                                           |
| `JobRunRunning`             | executor              | pod identity, node name, pod number, pool, start-up info                 |
| `JobRunSucceeded`           | executor              | pod identity, node name, pod number                                      |
| `JobRunErrors`              | executor or scheduler | one or more [`Error` values](#error-values)                              |
| `JobRunPreempted`           | scheduler             | preempted run ID, preempted job ID, preempting job ID, reason, requestor |
| `JobRunCancelled`           | scheduler             | run ID, job ID, cancel reason, requestor                                 |
| `JobRunStopRequested`       | scheduler             | run ID, job ID, cause, reason, requestor, preemption type, preempting job ID |
| `JobRunStopped`             | scheduler (lease API) | run ID, job ID                                                           |
| `JobRunTerminatedDebugInfo` | executor              | run ID, job ID, debug message                                            |
| `StandaloneIngressInfo`     | executor              | pod identity, ingress addresses                                          |
| `ResourceUtilisation`       | executor              | pod identity, resource usage                                             |

### Job-level events

Job-level events come from the scheduler. They give the outcome of the job. A job outcome usually comes one cycle after the run-level event reaches the database.

| Event              | Emitted by | Carries                                         |
| ------------------ | ---------- | ----------------------------------------------- |
| `JobValidated`     | scheduler  | job ID, pools                                   |
| `JobSucceeded`     | scheduler  | job ID                                          |
| `JobErrors`        | scheduler  | one or more [`Error` values](#error-values)     |
| `JobRequeued`      | scheduler  | job ID, updated scheduling info, queued version |
| `CancelledJob`     | scheduler  | job ID, cancel user                             |
| `ReprioritisedJob` | scheduler  | job ID, priority, requestor                     |

The scheduler publisher also emits `PartitionMarker`. When an instance becomes the leader, it sends one marker to each Pulsar partition, and waits until the scheduler ingester writes all of them. Then the database contains every event that was published before the markers. It is not part of the job lifecycle.

### Error values

`JobRunErrors` and `JobErrors` carry `Error` values with these fields:

- `terminal`: true when Armada stops work on the run or the job.
- `reason`: the components emit one of `PodError`, `PodLeaseReturned`, `LeaseExpired`, `MaxRunsExceeded`, `JobRunPreemptedError`, `JobRejected`, or `ReconciliationError`.
- `failure_category` and `failure_subcategory`: the classification of the failure.
- `retry_policy_name`: the retry policy that decided the retry or the terminal failure.

Preemption errors use the category `preemption`. The subcategory is the preemption type: `fairshare`, `urgency`, `optimiser`, `api`, `reconciler`, `fairshare-floating-resource`, `unknown`, or `unknown-gang`.

### Events that watchers receive

Watchers receive external API events. The event ingester writes a filtered copy of the internal events to Redis, and the server converts them when a watcher reads them. The event ingester removes these items:

- the `Groups` field of each event sequence
- `JobRunSucceeded`, `JobValidated`, `JobRunTerminatedDebugInfo`, `JobRunStopRequested`, and `JobRunStopped`
- `JobRunErrors`, except for the `LeaseExpired` and `PodLeaseReturned` reasons
- cancel reasons, start-up info, and debug messages

| Internal event              | External event                                    | Notes                                                                    |
| --------------------------- | ------------------------------------------------- | ------------------------------------------------------------------------ |
| `SubmitJob`                 | `JobSubmittedEvent` and `JobQueuedEvent`          |                                                                          |
| `JobRunLeased`              | `JobLeasedEvent`                                  |                                                                          |
| `JobRunAssigned`            | `JobPendingEvent`                                 |                                                                          |
| `JobRunRunning`             | `JobRunningEvent`                                 |                                                                          |
| `JobSucceeded`              | `JobSucceededEvent`                               |                                                                          |
| `JobErrors`                 | `JobFailedEvent`                                  | Carries the reason and the category. `Retryable` is true for a non-terminal error. A `JobRunPreemptedError` gives no event, unless the server setting `experimentalEmitJobFailedEventOnPreemption` is true. |
| `CancelJob`                 | `JobCancellingEvent`                              |                                                                          |
| `CancelledJob`              | `JobCancelledEvent`                               |                                                                          |
| `JobPreemptionRequested`    | `JobPreemptingEvent`                              |                                                                          |
| `JobRunPreempted`           | `JobPreemptedEvent`                               | The terminal event of a preempted job.                                   |
| `ReprioritiseJob`           | `JobReprioritizingEvent`                          |                                                                          |
| `ReprioritisedJob`          | `JobReprioritizedEvent`                           |                                                                          |
| `ResourceUtilisation`       | `JobUtilisationEvent`                             |                                                                          |
| `StandaloneIngressInfo`     | `JobIngressInfoEvent`                             |                                                                          |
| `JobRunErrors`              | `JobLeaseReturnedEvent` or `JobLeaseExpiredEvent` | For the `PodLeaseReturned` and `LeaseExpired` reasons only.              |
| `JobRunSucceeded`           | (none)                                            | Watchers use `JobSucceededEvent`.                                        |
| `JobRunCancelled`           | (none)                                            | Watchers use `JobCancelledEvent`.                                        |
| `JobRequeued`               | (none)                                            | Watchers see the next `JobLeasedEvent`.                                  |
| `CancelJobSet`              | (none)                                            | Watchers see one `JobCancellingEvent` for each job.                      |
| `JobRunTerminatedDebugInfo` | (none)                                            | Only Lookout stores this event.                                          |
| `JobValidated`              | (none)                                            |                                                                          |
| `JobRunStopRequested`       | (none)                                            |                                                                          |
| `JobRunStopped`             | (none)                                            |                                                                          |
| `ReprioritiseJobSet`        | (none)                                            |                                                                          |

Watchers see the outcome of a job only when the scheduler emits the job-level event. A preemption is the exception: `JobPreemptedEvent` comes from the run-level `JobRunPreempted`, which the scheduler emits together with `JobErrors`. Lookout updates the run state from the run-level events. It sets the job state to `Leased`, `Pending`, or `Running` from `JobRunLeased`, `JobRunAssigned`, and `JobRunRunning`, and sets `Queued` and the terminal job states from the job-level events.

## Job failed

A run can fail in three ways: the pod fails, the issue handler finds a problem with the pod, or the executor or the scheduler finds a problem without a pod. In each case, the scheduler then decides whether to [retry the job](#retry-and-requeue) or to fail it.

### The pod fails

The container exits with a non-zero code, or Kubernetes evicts the pod. The state reporter classifies the failed pod. If a failed-pod check matches, or the category has the `Delete` action, the state reporter gives the pod to the [issue handler](#the-issue-handler-finds-a-problem). Otherwise, it reports `JobRunErrors` with `PodError`.

```mermaid
sequenceDiagram
    participant K as Kubernetes
    participant E as Executor
    participant Sc as Scheduler
    participant P as Pulsar
    participant Pg as Scheduler DB
    K-->>E: pod is Failed
    Note over E: state reporter classifies the pod,<br/>no issue matches
    E->>Sc: ReportEvents (JobRunErrors with PodError)
    Sc->>P: JobRunErrors
    P-->>Pg: ingester marks the run failed, stores the error
    Pg-->>Sc: cycle sees the run failed
    alt the job gets a retry
        Sc->>P: JobErrors (Terminal=false), JobRequeued
    else the job fails
        Sc->>P: JobErrors (Terminal=true)
    end
```

- **Run state:** `Failed`. A pod that fails quickly can go from `Pending` to `Failed`.
- **Job state:** `Failed`, or `Queued` when the job gets a retry.
- **Watchers:** `JobFailedEvent`. For a retry, `Retryable` is true, and the next event is `JobLeasedEvent`.

The terminal `JobErrors` copies the error of the run. When a retry policy decides the failure, the reason is `MaxRunsExceeded`, and the message includes the run error.

### The issue handler finds a problem

The issue handler finds the pods that the state reporter cannot report alone. It registers an issue in memory, and a periodic tick processes the issue.

| Issue type                 | Detected when                                                                             |
| -------------------------- | ----------------------------------------------------------------------------------------- |
| `UnableToSchedule`         | a `Pending` pod has no node after a deadline                                              |
| `StuckStartingUp`          | a pod check returns a retry or fail action                                                |
| `StuckTerminating`         | a pod that the executor did not mark for deletion stays in deletion past `stuckTerminatingPodExpiry` |
| `ActiveDeadlineExceeded`   | a pod runs longer than its `activeDeadlineSeconds`, plus its termination grace period, plus `stuckTerminatingPodExpiry` |
| `ExternallyDeleted`        | a pod disappears, the executor did not mark it for deletion, and its terminal phase is not reported |
| `ErrorDuringIssueHandling` | a pod starts after the handler requested its deletion                                     |
| `FailedStartingUp`         | a failed pod matches a retryable failed-pod check                                         |
| `DeleteActionFailure`      | a failed pod matches a category with the `Delete` action                                  |

The issue type sets the order of the report and the deletion:

- **Non-retryable issue:** the handler reports `PodError`, and then deletes the pod.
- **Retryable issue:** the handler deletes the pod, and reports `PodLeaseReturned` when the pod is gone. See [Retry and requeue](#retry-and-requeue).
- **`DeleteActionFailure`:** the handler deletes the pod, and reports `PodError` when the pod is gone. If the pod is still present after `stuckTerminatingPodExpiry`, the handler reports an internal failure.

```mermaid
sequenceDiagram
    participant E as Executor
    participant Sc as Scheduler
    participant P as Pulsar
    participant K as Kubernetes
    Note over E: issue handler tick processes a non-retryable issue
    E->>Sc: ReportEvents (JobRunErrors with PodError)
    Sc->>P: JobRunErrors
    E->>K: marks the pod for deletion, deletes it
    K-->>E: pod ends after terminationGracePeriodSeconds
    Note over E: no phase report for a marked pod
```

After the report, the scheduler concludes the job as in [The pod fails](#the-pod-fails). The event carries the message and the category of the issue. For why the pod phase is not reported, see [Pod deletion and debug events](#pod-deletion-and-debug-events).

### Other failure sources

| Source                      | Trigger                                                                             | Event                                                     |
| --------------------------- | ----------------------------------------------------------------------------------- | --------------------------------------------------------- |
| executor job requester      | the executor cannot build a pod from the lease                                      | `JobRunErrors` with `PodError`                            |
| executor cluster allocation | pod creation fails with a recoverable error                                         | `JobRunErrors` with `PodLeaseReturned`                    |
| executor cluster allocation | pod creation fails with a fatal error                                               | `JobRunErrors` with `PodError`                            |
| executor issue handler      | the pod of an active run stays missing past `deadlineForActivePodConsideredMissing` | `JobRunErrors` with `PodError`                            |
| scheduler                   | [lease expiry](#lease-expiry)                                                       | `JobRunErrors` and `JobErrors` in one cycle               |
| scheduler                   | [run reconciliation](#run-reconciliation) of a non-preemptible job                  | `JobRunErrors` and `JobErrors` with `ReconciliationError` |
| scheduler                   | [job rejection](#job-rejected)                                                      | `JobErrors`                                               |

## Retry and requeue

When the latest run of a job fails, the scheduler decides on the next cycle whether to requeue the job. Two mechanisms can grant a retry:

- **Lease return.** The executor returns the lease when the pod cannot start, or when pod creation fails with a recoverable error. The run shows `LeaseReturned`.
- **Retry policy.** When `retryPolicy.enabled` is true, the retry policy of the queue (or the default policy) decides a categorised pod failure. With `scheduling.awaitPodTermination`, it also decides a preemption after the pod stops, see [End after the pod stops](#end-after-the-pod-stops). Retry policies do not decide lease returns, gang jobs, or jobs with the `armadaproject.io/failFast` annotation.

The scheduler applies these checks in order:

1. **Lease return.** The job gets a retry when the run returned its lease, the job does not have `failFast` set to `true`, and the attempt count is below `scheduling.maxRetries` plus 1. Runs count as attempts when `run_attempted` is true. A recoverable pod-creation failure counts as an attempt, and an `UnableToSchedule` issue does not count.
2. **Retry policy.** If a retry policy decides the failure, its decision replaces the result of the first check.
3. **Memory increase.** If the matching rule of the policy adds memory, the scheduler grows the job. If the larger job fits no node, the job fails.
4. **Node anti-affinity.** For an attempted run, the scheduler adds node anti-affinity for each node that the job failed on. A lease-return retry always gets it, and a policy retry gets it when the rule sets `avoidSameNode`. If no other node fits, the job fails.

```mermaid
sequenceDiagram
    participant E as Executor
    participant Sc as Scheduler
    participant P as Pulsar
    participant Pg as Scheduler DB
    E->>Sc: ReportEvents (JobRunErrors with PodError or PodLeaseReturned)
    Sc->>P: JobRunErrors
    P-->>Pg: ingester marks the run failed
    Pg-->>Sc: cycle sees the failed run
    Note over Sc: checks 1 to 4
    alt retry policy grants a retry
        Sc->>P: JobErrors (Terminal=false), JobRequeued
    else lease return grants a retry
        Sc->>P: JobRequeued
    else no retry
        Sc->>P: JobErrors (Terminal=true)
    end
```

The events depend on the result:

| Result                     | Events                                                   |
| -------------------------- | -------------------------------------------------------- |
| policy retry               | `JobErrors` (Terminal=false, policy name), `JobRequeued` |
| lease-return retry         | `JobRequeued`                                            |
| a check stops the retry    | `JobErrors` (`MaxRunsExceeded`, Terminal=true)           |
| no retry for a pod failure | `JobErrors` with the run error, Terminal=true            |

`JobRequeued` sets `queued=true` and carries the updated scheduling info. The next lease includes the memory change and the anti-affinity. Watchers receive `JobLeaseReturnedEvent` for a lease return, and then `JobLeasedEvent` for the next run or `JobFailedEvent`.

## Lease expiry

An executor is stale when its last heartbeat is older than `executorTimeout`. The scheduler checks for stale executors on every cycle. It acts on each job that is not queued and not terminal, and whose latest run is on a stale executor. It emits the run-level and job-level events in the same cycle.

- **Run state:** `LeaseExpired`, or `Failed` when a retry policy declines a retry.
- **Job state:** `Failed` by default.

| Case                  | Events                                                                       | Watchers receive                                                         |
| --------------------- | ---------------------------------------------------------------------------- | ------------------------------------------------------------------------ |
| default               | `JobRunErrors` and `JobErrors`, with `LeaseExpired`, Terminal=true           | `JobLeaseExpiredEvent`, `JobFailedEvent`                                 |
| retry policy retries  | `JobRunErrors` (`LeaseExpired`), `JobErrors` (Terminal=false), `JobRequeued` | `JobLeaseExpiredEvent`, `JobFailedEvent` (`Retryable`), `JobLeasedEvent` |
| retry policy declines | `JobRunErrors` and `JobErrors`, with `MaxRunsExceeded`, Terminal=true        | `JobFailedEvent`                                                         |

If the executor connects again, the scheduler tells it to cancel the run.

## Job preempted

Three mechanisms preempt a job: a scheduling round, a request through the API or the control plane, and run reconciliation. All three end the job with the same events through `createEventsForPreemptedJob`. When the scheduler setting `scheduling.awaitPodTermination` is true, the scheduler first requests the stop of the run, and emits these events after the pod stops. A retry policy can then queue the job again. See [End after the pod stops](#end-after-the-pod-stops).

| Event             | Payload                                                                  |
| ----------------- | ------------------------------------------------------------------------ |
| `JobRunPreempted` | preempted run ID, preempted job ID, preempting job ID, reason, requestor |
| `JobRunErrors`    | Terminal=true, `JobRunPreemptedError`, category, subcategory             |
| `JobErrors`       | Terminal=true, `JobRunPreemptedError`, category, subcategory             |

- **Run state:** `Preempted`.
- **Job state:** `Preempted`.
- **Watchers:** `JobPreemptedEvent`. When the server setting `experimentalEmitJobFailedEventOnPreemption` is true, a `JobFailedEvent` follows it, for clients that wait for `JobFailedEvent`. The setting is temporary.

### Preemption by the scheduler

A scheduling round decides to preempt a run, for example to give its resources to a job with a higher priority or a larger fair share. The scheduler emits the events in the same cycle.

```mermaid
sequenceDiagram
    participant Sc as Scheduler
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant E as Executor
    participant K as Kubernetes
    Note over Sc: scheduling round preempts a run
    Sc->>P: JobRunPreempted, JobRunErrors, JobErrors
    P-->>Pg: ingester marks the run failed and preempted
    E->>Sc: LeaseRequest (lists the run)
    Note over Sc: the run is terminated in the database
    Sc->>E: cancel the run
    E->>K: marks the pod for deletion, deletes it
    K-->>E: pod ends after terminationGracePeriodSeconds
    Note over E: no phase report for a marked pod
```

The scheduler ingester marks the run failed, so the database column `runs.terminated` becomes true. On the next `LeaseRequest`, the scheduler sends the runs that the executor has and that are terminated in the database. The executor then deletes the pods of those runs. See [Pod deletion and debug events](#pod-deletion-and-debug-events).

When `awaitPodTermination` is true, the scheduling round emits `JobRunStopRequested` with the cause `preemption` in place of the three events. The scheduler emits the three events in the cycle after the pod stops.

### Preemption on request

A user requests preemption through `PreemptJobs`. An operator requests it for all jobs on an executor, a node, or a queue through `PreemptOnExecutor`, `PreemptOnNode`, or `PreemptOnQueue`. `PreemptJobs` publishes `JobPreemptionRequested`. The operator calls publish control-plane events, which the scheduler ingester reads from a separate Pulsar topic. Each request sets `preempt_requested` on the runs of the job that are not terminated.

On the next cycle, the scheduler preempts each preemptible job with a requested preemption and an active run. It uses the preemption type `api`. The pod deletion then follows [Preemption by the scheduler](#preemption-by-the-scheduler). When `awaitPodTermination` is true, the scheduler emits `JobRunStopRequested` with the cause `preemption` and the type `api`, and ends the job after the pod stops.

```mermaid
sequenceDiagram
    participant U as User
    participant S as Server
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant Sc as Scheduler
    U->>S: PreemptJobs
    S->>P: JobPreemptionRequested
    P-->>Pg: ingester sets runs.preempt_requested
    Pg-->>Sc: cycle sees the request
    Note over Sc: the job is preemptible
    Sc->>P: JobRunPreempted, JobRunErrors, JobErrors
```

Watchers receive `JobPreemptingEvent` when the server publishes `JobPreemptionRequested`. Lookout stores the name of the user who requested the preemption.

### Run reconciliation

The per-pool `ExperimentalRunReconciliation` setting enables this mechanism. In a scheduling round, `RunNodeReconciler` marks a leased run as invalid in these cases:

- No executor reports the node of the run, and the job is in a gang.
- The node is in a pool that is not the pool of the run or one of its away pools.
- The job does not match the reservation of the node (`EnsureReservationMatch`).
- The job matches the reservation of the node (`EnsureReservationDoesNotMatch`).

For a preemptible job, the reconciler emits the preemption events with the type `reconciler`. It also preempts the other preemptible members of the gang. For a non-preemptible job, it emits `JobRunErrors` and `JobErrors` with the `ReconciliationError` reason.

When a node is deleted, the executor also finds the missing pod and emits `JobRunErrors` with `PodError` (`ExternallyDeleted`). The result depends on which event reaches the database first:

- If the executor error is first, the job is already terminal. The reconciler skips the job, and the run ends as `Failed`.
- If the scheduling round is first, two producers write to the same run. The later write sets the error and the end time of the run, in the scheduler database and in Lookout. Watchers receive one `JobPreemptedEvent`.

## Job cancelled

A user cancels a job through `CancelJobs`. The server publishes `CancelJob`, and the scheduler ingester sets `cancel_requested` on the job. On the next cycle, the scheduler emits the cancel events.

| Event             | Emitted by | Payload                                         |
| ----------------- | ---------- | ----------------------------------------------- |
| `CancelJob`       | server     | job ID, cancel reason                           |
| `JobRunCancelled` | scheduler  | latest run ID, job ID, cancel reason, requestor |
| `CancelledJob`    | scheduler  | job ID, cancel user                             |

- **Run state:** `Cancelled`.
- **Job state:** `Cancelled`.
- **Watchers:** `JobCancellingEvent` and `JobCancelledEvent`.

```mermaid
sequenceDiagram
    participant U as User
    participant S as Server
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant Sc as Scheduler
    participant E as Executor
    participant K as Kubernetes
    U->>S: CancelJobs
    S->>P: CancelJob
    P-->>Pg: ingester sets jobs.cancel_requested
    Pg-->>Sc: cycle sees the request
    opt the job has a run
        Sc->>P: JobRunCancelled
    end
    Sc->>P: CancelledJob
    P-->>Pg: ingester marks the job and its runs cancelled
    opt the executor has the run
        E->>Sc: LeaseRequest (lists the run)
        Sc->>E: cancel the run
        E->>K: marks the pod for deletion, deletes it
        K-->>E: pod ends
        Note over E: no phase report for a marked pod
    end
```

The scheduler checks cancel requests before run outcomes in the same cycle. A job with a succeeded run and a cancel request ends as `Cancelled`, and the scheduler emits no `JobSucceeded`.

`JobRunCancelled` names the latest run of the job, also when that run has ended. Lookout then shows that run as `Cancelled`. The scheduler ingester ignores `JobRunCancelled`. When it processes `CancelledJob`, it marks every run of the job cancelled, including earlier runs.

The cancel reason is on the `CancelJob` from the server, on `CancelJobSet`, and on `JobRunCancelled`. Lookout stores it on the run. The executor deletes the pod as described in [Pod deletion and debug events](#pod-deletion-and-debug-events).

When `awaitPodTermination` is true and the latest run of the job is active, the scheduler emits `JobRunStopRequested` with the cause `cancellation` in place of `JobRunCancelled` and `CancelledJob`. The scheduler emits `JobRunCancelled` and `CancelledJob` in the cycle after the pod stops. See [End after the pod stops](#end-after-the-pod-stops). A job without an active run, for example a queued job, ends at once.

### Job-set and control-plane cancellation

A user cancels a job set through `CancelJobSet`, optionally only for jobs in given states. The server publishes `CancelJobSet`, and the scheduler ingester sets `cancel_by_jobset_requested` on the matching jobs. For each job, the scheduler then emits `CancelJob`, `JobRunCancelled` if the job has a run, and `CancelledJob`. The `CancelJob` gives watchers a `JobCancellingEvent` for each job. When `awaitPodTermination` is true, `JobRunStopRequested` replaces `JobRunCancelled` and `CancelledJob` for a job with an active run, as for a single job.

An operator cancels all jobs on an executor, a node, or a queue through `CancelOnExecutor`, `CancelOnNode`, or `CancelOnQueue`. These control-plane events set `cancel_requested` on the matching jobs. The flow then continues as for a single job.

## End after the pod stops

When the scheduler setting `scheduling.awaitPodTermination` is true, a preempted or cancelled job with an active run ends only after its pod stops. A cancelled job holds its resources until the pod stops. A preempted job gives its resources to the preempting job at the decision. The terminal event comes after the `SIGTERM` handler of the pod ends. The flow has three steps: the stop request, the stop detection, and the end of the job.

```mermaid
sequenceDiagram
    participant U as User
    participant S as Server
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant Sc as Scheduler
    participant E as Executor
    participant K as Kubernetes
    U->>S: CancelJobs or PreemptJobs
    S->>P: CancelJob or JobPreemptionRequested
    P-->>Pg: ingester sets the request
    Pg-->>Sc: cycle sees the request
    Sc->>P: JobRunStopRequested
    P-->>Pg: ingester sets runs.stop_request
    E->>Sc: LeaseRequest (lists the run)
    Sc->>E: cancel the run
    E->>K: marks the pod for deletion, deletes it
    K-->>E: SIGTERM, then the pod stops
    Note over E: the executor removes the run
    E->>Sc: LeaseRequest (does not list the run)
    Sc->>P: JobRunStopped
    P-->>Pg: ingester sets runs.terminated_timestamp
    Pg-->>Sc: cycle sees the stop time
    Sc->>P: preemption or cancellation events
```

**Stop request.** The scheduler emits `JobRunStopRequested` on the latest run of the job. The event carries the cause (`preemption` or `cancellation`), the reason, the requestor, and for a preemption the preemption type and the preempting job ID. The scheduler ingester stores the event in `runs.stop_request`. The job is now in `Stopping`: it is not queued, not terminal, and its latest run has a stop request. The scheduler makes no other decision about a job in `Stopping`. It does not reprioritise, cancel, or preempt the job again. A job that stops for a cancellation holds its resources on the node at every priority until the pod stops. A job that stops for a preemption gives its resources to the preempting job at the decision.

**Stop detection.** On each `LeaseRequest`, the lease API tells the executor to cancel each listed run that has a stop request. The executor deletes the pod, and Kubernetes sends `SIGTERM` and waits for up to `terminationGracePeriodSeconds`. When the pod is gone, the executor removes the run from its state, so the next `LeaseRequest` does not list it. The lease API finds the runs of the executor that have a stop request, have no end time, and are not in the request. After it sends the response, it publishes `JobRunStopped` for each of these runs in the background. A publish error does not fail the request, and the next request publishes the run again. The scheduler ingester writes the `Created` time of `JobRunStopped` to `runs.terminated_timestamp` when the run has no end time yet.

**End.** On the next cycle, the scheduler ends each job in `Stopping` whose run has a stop time or is terminal. The job ends with the cause of the stop request, also when the executor reported a success or a failure of the run. For a preemption, the retry policy of the job then decides, as for a failure or a lease expiry. The preemption error has the category `preemption`, so a rule can match it, and the preempted run counts against the retry limits. A gang job, a fail-fast job, and a job without a policy end as preempted. A run that succeeded before its stop is not retried, because its work is done. A cancellation is never retried.

| Cause                          | Events                                                                     | Watchers receive                          |
| ------------------------------ | -------------------------------------------------------------------------- | ----------------------------------------- |
| `preemption`, policy retries   | `JobRunPreempted`, `JobRunErrors`, `JobErrors` (Terminal=false), `ReprioritisedJob` when the requested priority differs, `JobRequeued` | `JobPreemptedEvent` (`Retryable` is true) |
| `preemption`, no retry         | `JobRunPreempted`, `JobRunErrors`, `JobErrors`                             | `JobPreemptedEvent`                       |
| `cancellation`                 | `JobRunCancelled`, `CancelledJob`                                          | `JobCancelledEvent`                       |

When a policy decides, the preemption error of `JobErrors` names the policy in `retry_policy_name`. When the policy does not retry the job, the reason of the preemption error also gives the reason of the policy. When the policy retries the job, the scheduler also sets `retryable` on `JobRunPreempted`, because a job-level event of the same job can be in another message. A retried job is queued again, and its next run starts on a new lease.

The run-level events carry the stored end time of the run. The job-level events carry the time of the cycle.

When the executor of the run is stale, or has no row in the executors table, the scheduler ends the job at once with the cause of the stop request, and the retry policy decides about a preemption in the same way. As for a lease expiry, that path applies no retry mutations, because a lost executor can hold many stopping jobs and each mutation costs a check of the job against the cluster. A run without a stored end time ends at the time of the cycle.

Watchers receive no event for `JobRunStopRequested` and `JobRunStopped`. A request through the API gives `JobPreemptingEvent` or `JobCancellingEvent` when the server publishes the request. The terminal event comes after the pod stops. Lookout ignores both stop events, so the job keeps its state, for example `Running`, until the scheduler ends it.

The gauge `armada_scheduler_stopping_jobs`, with the labels `pool` and `cause`, counts the jobs in `Stopping`.

## Job reprioritised

A user changes the priority of jobs through `ReprioritizeJobs`. The request names jobs or a whole job set.

```mermaid
sequenceDiagram
    participant U as User
    participant S as Server
    participant P as Pulsar
    participant Pg as Scheduler DB
    participant Sc as Scheduler
    U->>S: ReprioritizeJobs
    S->>P: ReprioritiseJob (or ReprioritiseJobSet)
    P-->>Pg: ingester sets jobs.priority on jobs that are not terminated
    Pg-->>Sc: cycle sees the new priority
    Sc->>P: ReprioritisedJob
```

1. The server publishes `ReprioritiseJob` for each named job, or one `ReprioritiseJobSet` for a job set.
2. The scheduler ingester writes the new priority and the user on each job that is not terminated.
3. The scheduler sees that the priority in the database differs from the priority in `jobdb`. It applies the new priority and emits `ReprioritisedJob`.
4. Lookout updates the priority of the job from `ReprioritisedJob`. Watchers receive `JobReprioritizingEvent` for each `ReprioritiseJob`, and `JobReprioritizedEvent`.

In a queue, the scheduler orders jobs of the same priority class by this priority, and a lower number comes first. The order applies to queued jobs, and to running jobs that the scheduler evicts and schedules again.

## Job rejected

The scheduler checks each job that it has not validated, on every cycle. It does not check jobs in cordoned queues. It rejects a job in these cases:

- The submit check finds no node in any pool that can run the job.
- The resource requests of the job are not valid.
- The gang of the job is not valid.

For a rejected job, the scheduler emits `JobErrors` with the `JobRejected` reason and Terminal=true. The scheduler ingester marks the job failed.

- **Run state:** the job has no run.
- **Job state:** `Queued` to `Rejected`. Lookout stores the message.
- **Watchers:** `JobFailedEvent` with the `Rejected` cause.

## Delivery, retries, and duplicates

Events can arrive late or more than once. This section describes how each component handles a failure, and where a watcher can see a duplicate.

### Executor reports

The state reporter puts events in a buffer with 1,000,000 slots. It sends the buffer every two seconds, or earlier when a batch is full. The event sender compacts each batch and splits it by message size. The issue handler, the pod-creation code, and the run processors call `Report` directly.

Two mechanisms send a failed report again:

- **State reporter.** A reconciliation pass runs at the interval `task.missingJobEventReconciliationInterval`. It selects pods that are in their phase for at least 30 seconds, whose phase is not reported, and that have no queued events. It skips the `Pending` and `Unknown` phases, so a lost `JobRunAssigned` is not sent again.
- **Issue handler.** The handler sets a `Reported` marker in memory after a successful `Report` call. The next tick sends a failed report again. The executor loses this marker when it restarts.

### Pulsar redelivery

Pulsar can deliver an event more than once.

- **Scheduler database.** A second write has no effect. `MarkRunsSucceeded`, `MarkRunsFailed`, and `MarkRunsPreempted` take their times from the `Created` field of the event, and a redelivered event has the same value. The scheduler ingester upserts `job_run_errors` on `run_id`.
- **Redis.** The event ingester adds each event to the Redis stream with an automatic ID, so a redelivery adds a second entry. A watcher can see the same external event twice.

### Events that the scheduler generates again

The scheduler generates its events again in two cases:

- **Publish failure.** The scheduler does not advance its read position, so the next cycle generates the events again. The job-level events have a new `Created` value.
- **New leader.** In the first cycle after an instance becomes the leader, it generates events for all jobs, not only for the jobs that changed.

## Pod deletion and debug events

Before the executor deletes a pod, it adds the `deletion_requested` annotation (`domain.MarkedForDeletion`) to the pod. The state reporter does not report phase changes of a pod with this annotation. This stops a second terminal event for a pod that the executor deletes. Only the informer update path checks the annotation. The reconciliation pass does not check it.

The executor emits one `JobRunTerminatedDebugInfo` event in two cases:

- The executor cancels a run, and the main container of the pod never started. The cancel list includes preempted runs, so this case covers preemption too.
- A pod that the executor marked for deletion is still present `kubernetes.podKillTimeout` after its deletion timestamp.

The `debugMessage` is a JSON document. It describes the pod, its node, and their recent Kubernetes events. `PodError.debugMessage` and `PodLeaseReturned.debugMessage` use the same format. The `application.debugEvents.enabled` setting enables this capture. Only Lookout stores these events.
