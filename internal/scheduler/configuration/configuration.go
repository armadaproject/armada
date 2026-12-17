package configuration

import (
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	authconfig "github.com/armadaproject/armada/internal/common/auth/configuration"
	commonconfig "github.com/armadaproject/armada/internal/common/config"
	"github.com/armadaproject/armada/internal/common/database"
	grpcconfig "github.com/armadaproject/armada/internal/common/grpc/configuration"
	"github.com/armadaproject/armada/internal/common/observability"
	profilingconfig "github.com/armadaproject/armada/internal/common/profiling/configuration"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/leaderelection"
	"github.com/armadaproject/armada/internal/server/configuration"
	"github.com/armadaproject/armada/pkg/client"
)

const (
	// NodeIdLabel maps to a unique id associated with each node.
	// This label is automatically added to nodes within the NodeDb.
	NodeIdLabel = "armadaproject.io/nodeId"
)

type Configuration struct {
	// Database configuration
	Postgres configuration.PostgresConfig
	// Migration configuration controlling optional schema creation
	Migration database.MigrationConfig
	// Armada Api Connection.  Used to fetch queues.
	ArmadaApi client.ApiConnectionDetails
	// General Pulsar configuration
	Pulsar commonconfig.PulsarConfig
	// Configuration controlling leader election
	Leader leaderelection.Config
	// Configuration controlling metrics
	Metrics MetricsConfig
	// Configuration controlling OpenTelemetry observability
	Observability observability.ObservabilityConfig
	// Scheduler configuration (this is shared with the old scheduler)
	Scheduling  SchedulingConfig
	Auth        authconfig.AuthConfig
	Grpc        grpcconfig.GrpcConfig
	Http        HttpConfig
	SubmitCheck SubmitCheckConfig
	// If non-nil, configures pprof profiling
	Profiling *profilingconfig.ProfilingConfig
	// Maximum number of strings that should be cached at any one time
	InternedStringsCacheSize uint32 `validate:"required"`
	// How often the scheduling cycle should run
	CyclePeriod time.Duration `validate:"required"`
	// How often the job scheduling should run
	// This is expected to be a greater value than CyclePeriod as we don't need to schedule every cycle
	// This keeps the system more responsive as other operations happen in each cycle - such as state changes
	SchedulePeriod time.Duration `validate:"required"`
	// Deprecated - replaced by Scheduling.MaxNewJobSchedulingDuration
	// For now the scheduler will use this value if set and fall back to scheduling.MaxSchedulingDuration
	//
	// MaxSchedulingDuration is the hard timeout for a scheduling cycle.
	// When exceeded, the scheduler aborts immediately and returns an error,
	// discarding all uncommitted work from the current cycle.
	//
	// This is a safety limit to prevent runaway scheduling cycles from blocking
	// the system indefinitely.
	//
	// Must be greater than MaxNewJobSchedulingDuration.
	MaxSchedulingDuration time.Duration
	// Deprecated - replaced by Scheduling.MaxNewJobSchedulingDuration
	// For now the scheduler will use this value if set and fall back to scheduling.MaxNewJobSchedulingDuration
	//
	// NewJobsSchedulingTimeout is the soft timeout for scheduling new jobs.
	// When exceeded, the scheduler stops considering new jobs and only
	// attempts to reschedule evicted jobs for the remainder of the cycle.
	//
	// Evicted jobs are running jobs tentatively removed from their nodes; they
	// become preempted only if not rescheduled. This timeout lets them be
	// reconsidered before the cycle commits, while still bounding total cycle time.
	//
	// Set to 0 to disable (scheduler will schedule new jobs until hard timeout).
	// Must be less than MaxSchedulingDuration when non-zero.
	NewJobsSchedulingTimeout time.Duration
	// How long after a heartbeat an executor will be considered lost
	ExecutorTimeout time.Duration `validate:"required"`
	// Maximum number of rows to fetch in a given query
	DatabaseFetchSize int `validate:"required"`
	// Frequency at which queues will be fetched from the API
	QueueRefreshPeriod time.Duration `validate:"required"`
	// Allows queue priority overrides to be fetched from an external source.
	PriorityOverride PriorityOverrideConfig
	// Configuration for the pricing API
	// This is used to retrieve queue pricing information
	PricingApi PricingApiConfig
	// Whether to publish metrics To Pulsar.  This is currently experimental
	PublishMetricsToPulsar bool
}

type SubmitCheckConfig struct {
	// MaxDuration is the global time limit for the submit check phase
	// of a scheduler cycle. The submit check validates whether newly submitted
	// jobs can physically fit on any cluster. When this limit is exceeded,
	// the checker stops processing additional queues and returns partial results.
	// Unchecked jobs remain unvalidated and will be checked in the next cycle.
	//
	// Set to 0 to disable (no global time limit on submit check).
	MaxDuration time.Duration `validate:"omitempty,gt=0"`
	// MaxDurationPerQueue is the per-queue time limit for the submit
	// check phase. When exceeded for a given queue, the checker stops processing
	// additional jobs in that queue and moves on to the next. Unchecked jobs
	// remain unvalidated and will be checked in the next cycle.
	//
	// Set to 0 to disable (no per-queue time limit on submit check).
	MaxDurationPerQueue time.Duration `validate:"omitempty,gt=0"`
}

type FloatingResourceConfig struct {
	// Resource name, e.g. "storage-connections"
	Name string
	// Resolution with which Armada tracks this resource; larger values indicate lower resolution.
	Resolution resource.Quantity
	// Per-pool config.
	Pools []FloatingResourcePoolConfig
}

type FloatingResourcePoolConfig struct {
	// Name of the pool.
	Name string
	// Amount of this resource that can be allocated across all jobs in this pool.
	Quantity resource.Quantity
}
type HttpConfig struct {
	Port int `validate:"required"`
}

type MetricsConfig struct {
	Port                         uint16
	RefreshInterval              time.Duration
	QueuedJobPrimaryPoolOrder    []string
	JobStateMetricsResetInterval time.Duration
	// Used to calculate job seconds lost to preemption
	// Calculate as if the job checkpoints at these different intervals
	JobCheckpointIntervals []time.Duration
	// Metrics are exported for these resources.
	TrackedResourceNames []v1.ResourceName
	// Node label key used to identify which scalable unit it belongs to.
	// If empty, the scalableUnit label on metrics will be empty string.
	ScalableUnitLabel string
}

type HistogramConfig struct {
	Start  float64
	Factor float64
	Count  int
}

// AggregateDemandConfig controls the rollout of the JobDb demand aggregates.
// The Compare/Use pair is deliberately shared by all aggregate types (queued
// demand now, running demand to follow) rather than split per type. When both
// are off the JobDb skips aggregate maintenance entirely.
type AggregateDemandConfig struct {
	// Compare derives demand both from the aggregates and by scanning jobs,
	// and publishes any difference. The scan-derived value remains
	// authoritative.
	Compare bool
	// Use sources queued demand from the aggregate instead of scanning jobs.
	// Running jobs are still derived from the scan.
	Use bool
}

// SchedulingConfig contains config controlling the Armada scheduler.
//
// The Armada scheduler is in charge of assigning pods to cluster and nodes.
// The Armada scheduler is part of the Armada control plane.
//
// Features:
// 1. Queuing and fairly dividing resources between users.
// 2. Fair preemption, including between jobs of equal priority to balance resource allocation.
// 3. Gang scheduling, optional across clusters: a gang's jobs are scheduled all together or not at all.
//
// Note that Armada still relies on kube-scheduler for binding of pods to nodes.
// This is achieved by adding to each pod created by Armada a node selector that matches only the intended node.
type SchedulingConfig struct {
	// Set to true to disable scheduling
	DisableScheduling bool
	// Set to true to run scheduling on a background goroutine;
	// The purpose of this is to keep the main loop free allowing it to send job state updates in a timely manner
	// The main loop will consume and reconcile the scheduling result when it exists
	AsyncSchedulingEnabled bool
	// Set to true to make scheduling all or nothing
	// By default pools the scheduler will attempt fail scheduling independently, not causing other pools to also fail
	// This only applies to certain types of known failures
	//	- critical failures will still cause a total scheduling round failure
	DisableIndependentPoolFailures bool
	// MaxSchedulingDuration is the hard timeout for a scheduling cycle.
	// When exceeded, the scheduler aborts immediately and returns an error,
	// discarding all uncommitted work from the current cycle.
	//
	// This is a safety limit to prevent runaway scheduling cycles from blocking
	// the system indefinitely.
	//
	// Must be greater than MaxNewJobSchedulingDuration and MaxNewJobSchedulingDurationPerQueue.
	MaxSchedulingDuration time.Duration `validate:"required,gt=0"`
	// MaxNewJobSchedulingDuration is the soft timeout for scheduling new jobs.
	// When exceeded, the scheduler stops considering new jobs and only
	// attempts to reschedule evicted jobs for the remainder of the cycle.
	//
	// Evicted jobs are running jobs tentatively removed from their nodes; they
	// become preempted only if not rescheduled. This timeout lets them be
	// reconsidered before the cycle commits, while still bounding total cycle time.
	//
	// Set to 0 to disable (scheduler will schedule new jobs until hard timeout).
	// Must be less than MaxSchedulingDuration when non-zero.
	MaxNewJobSchedulingDuration time.Duration `validate:"omitempty,ltfield=MaxSchedulingDuration"`
	// MaxNewJobSchedulingDurationPerQueue is the soft timeout for scheduling new jobs for a queue.
	// When exceeded, the scheduler stops considering new jobs for that queue and only
	// attempts to reschedule evicted jobs for the remainder of the cycle.
	//
	// Evicted jobs are running jobs tentatively removed from their nodes; they
	// become preempted only if not rescheduled. This timeout lets them be
	// reconsidered before the cycle commits, while still bounding total cycle time.
	//
	// Set to 0 to disable (scheduler will schedule new jobs until hard timeout).
	// Must be less than MaxSchedulingDuration when non-zero.
	MaxNewJobSchedulingDurationPerQueue time.Duration `validate:"omitempty,ltfield=MaxSchedulingDuration"`
	// Set to true to enable scheduler assertions. This results in some performance loss.
	EnableAssertions bool
	// Experimental - controls the rollout of the JobDb demand aggregates.
	// When both flags are off the aggregates are neither maintained nor read.
	ExperimentalAggregateDemand AggregateDemandConfig
	// If true, the scheduler tracks per-node pod capacity and refuses to schedule
	// jobs onto nodes that have exhausted their pod limit.
	RespectNodePodLimits bool
	// Experimental
	// Set to true to enable larger job preferential ordering in the candidate gang iterator.
	// This will result in larger jobs being ordered earlier in the job scheduling order
	EnablePreferLargeJobOrdering bool
	// Experimental
	// This will cause urgency preemption to be ordered before fairshare preemption.
	// This is desirable as fairshare preemption is for kicking off jobs of the same priority as the scheduled job,
	//  and that should only happen after lower priority jobs have been preempted first.
	// It will additionally handle more complex cases more gracefully,
	//  such as where a job requires a fairshare and urgency preemption to fit
	EnableUrgencyBeforeFairSharePreemptionOrdering bool
	// ProtectedFractionOfFairShare sets the threshold for fair-share preemption.
	// Queues at or below this fraction of their adjusted fair share are protected.
	// Queues above the threshold can have jobs preempted.
	//
	//   1.0 = Protect queues at or below their adjusted fair share (the default in config/scheduler/config.yaml)
	//   0.5 = Protect queues at or below 50% of their adjusted fair share
	//   0.1 = Protect queues at or below 10% of their adjusted fair share
	//
	// This only affects fair-share preemption, not urgency preemption.
	// Can be overridden per-pool via Pools[].ProtectedFractionOfFairShare.
	ProtectedFractionOfFairShare float64 `validate:"gte=0"`
	// Armada adds a node selector term to every scheduled pod using this label with the node name as value.
	// This to force kube-scheduler to schedule pods on the node chosen by Armada.
	// For example, if NodeIdLabel is "kubernetes.io/hostname" and armada schedules a pod on node "myNode",
	// then Armada adds "kubernetes.io/hostname": "myNode" to the pod node selector before sending it to the executor.
	NodeIdLabel string `validate:"required"`
	// PriorityClasses defines Armada's own priority classes for scheduling and preemption.
	// These are separate from Kubernetes PriorityClass resources. Armada handles all preemption
	// in its scheduler before pods reach Kubernetes.
	//
	// Each class has two key fields:
	//   - priority: Higher values are scheduled first and can preempt lower-priority preemptible jobs
	//   - preemptible: If false, jobs are protected from preemption
	//
	// Example:
	//   priorityClasses:
	//     low:    { priority: 100,  preemptible: true }   # Can be preempted
	//     medium: { priority: 500,  preemptible: true }   # Can be preempted, preempts "low"
	//     high:   { priority: 1000, preemptible: false }  # Protected from preemption
	PriorityClasses map[string]types.PriorityClass `validate:"dive"`
	// DefaultPriorityClassName is assigned to jobs submitted without a priority class.
	// Must match a key in PriorityClasses.
	DefaultPriorityClassName string
	// PriorityClassNameOverride sets the Kubernetes PriorityClass name on pods sent to executors.
	// This controls what Kubernetes PriorityClass appears on the pod spec, not Armada's preemption behavior.
	//
	//   - "" (empty): Pods have no priorityClassName field
	//   - Any other value: All pods use this Kubernetes PriorityClass
	//
	// This is only relevant for clusters that require pods to have a Kubernetes PriorityClass set.
	// It does not affect how Armada schedules or preempts jobs.
	PriorityClassNameOverride *string
	// Number of jobs to load from the database at a time.
	MaxQueueLookback uint
	// In each invocation of the scheduler, no more jobs are scheduled once this limit has been exceeded.
	// Note that the total scheduled resources may be greater than this limit.
	MaximumResourceFractionToSchedule map[string]float64
	// Overrides MaximalClusterFractionToSchedule if set for the current pool.
	MaximumResourceFractionToScheduleByPool map[string]map[string]float64
	// The rate at which Armada schedules jobs is rate-limited using a token bucket approach.
	// Specifically, there is a token bucket that persists between scheduling rounds.
	// The bucket fills up at a rate of MaximumSchedulingRate tokens per second and has capacity MaximumSchedulingBurst.
	// A token is removed from the bucket when a scheduling a job and scheduling stops while the bucket is empty.
	//
	// Hence, MaximumSchedulingRate controls the maximum number of jobs scheduled per second in steady-state,
	// i.e., once the burst capacity has been exhausted.
	//
	// Rate-limiting is based on the number of tokens available at the start of each scheduling round,
	// i.e., tokens accumulated while scheduling become available at the start of the next scheduling round.
	//
	// For more information about the rate-limiter, see:
	// https://pkg.go.dev/golang.org/x/time/rate#Limiter
	MaximumSchedulingRate float64 `validate:"gt=0"`
	// MaximumSchedulingBurst controls the burst capacity of the rate-limiter.
	//
	// There are two important implications:
	// - Armada will never schedule more than MaximumSchedulingBurst jobs per scheduling round.
	// - Gang jobs with cardinality greater than MaximumSchedulingBurst can never be scheduled.
	MaximumSchedulingBurst int `validate:"gt=0"`
	// In addition to the global rate-limiter, there is a separate rate-limiter for each queue.
	// These work the same as the global rate-limiter, except they apply only to jobs scheduled from a specific queue.
	//
	// Per-queue version of MaximumSchedulingRate.
	MaximumPerQueueSchedulingRate float64 `validate:"gt=0"`
	// Per-queue version of MaximumSchedulingBurst.
	MaximumPerQueueSchedulingBurst int `validate:"gt=0"`
	// Maximum number of times a job is retried before considered failed.
	MaxRetries uint
	// RetryPolicy controls the policy-based retry engine (disabled by default).
	RetryPolicy RetryPolicyConfig
	// List of resource names, e.g., []string{"cpu", "memory"}, to consider when computing DominantResourceFairness costs.
	// Dominant resource fairness is the algorithm used to assign a cost to jobs and queues.
	DominantResourceFairnessResourcesToConsider []string
	// Experimental - subject to change
	// List of resource names, (e.g. "cpu" or "memory"), to consider when computing DominantResourceFairness costs.
	// Dominant resource fairness is the algorithm used to assign a cost to jobs and queues.
	ExperimentalDominantResourceFairnessResourcesToConsider []DominantResourceFairnessResource
	// FairnessResources
	// Resource types (e.g. memory or nvidia.com/gpu) that the scheduler keeps track of.
	// Resource types not on this list will be ignored if seen on a node, and any jobs requesting them will fail.
	SupportedResourceTypes []ResourceType
	// Resources, e.g., "cpu", "memory", and "nvidia.com/gpu", for which the scheduler creates indexes for efficient lookup.
	// This list must contain at least one resource. Adding more than one resource is not required, but may speed up scheduling.
	// Ideally, this list contains all resources that frequently constrain which nodes a job can be scheduled onto.
	//
	// In particular, the allocatable resources on each node are rounded to a multiple of the resolution.
	// Lower resolution speeds up scheduling by improving node lookup speed but may prevent scheduling jobs,
	// since the allocatable resources may be rounded down to be a multiple of the resolution.
	//
	// See NodeDb docs for more details.
	IndexedResources []ResourceType
	// Node labels that the scheduler creates indexes for efficient lookup of.
	// Should include node labels frequently used by node selectors on submitted jobs.
	//
	// If not set, no labels are indexed.
	IndexedNodeLabels []string
	// Taint keys that the scheduler creates indexes for efficient lookup of.
	// Should include keys of taints frequently used in tolerations on submitted jobs.
	//
	// If not set, all taints are indexed.
	IndexedTaints []string
	// Experimental - subject to change
	// Resources that are outside of k8s, and not tied to a given k8s node or cluster.
	// For example connections to an S3 server that sits outside of k8s could be rationed to limit load on the server.
	// These can be requested like a normal k8s resource. Note there is no mechanism in armada
	// to enforce actual usage, it relies on honesty. For example, there is nothing to stop a badly-behaved job
	// requesting 2 S3 server connections and then opening 10.
	FloatingResources []FloatingResourceConfig
	// WellKnownNodeTypes defines a set of well-known node types used to define "home" and "away" nodes for a given priority class.
	WellKnownNodeTypes []WellKnownNodeType `validate:"dive"`
	// Executors that haven't heartbeated in this time period are considered stale.
	// No new jobs are scheduled onto stale executors.
	ExecutorTimeout time.Duration
	// Maximum number of jobs that can be assigned to a executor but not yet acknowledged, before
	// the scheduler is excluded from consideration by the scheduler.
	MaxUnacknowledgedJobsPerExecutor uint
	// The frequency at which the scheduler updates the cluster state.
	ExecutorUpdateFrequency time.Duration
	// Default priority for pools that are not in the above list
	DefaultPoolSchedulePriority int
	Pools                       []PoolConfig
	ExperimentalIndicativeShare ExperimentalIndicativeShare
}

// RetryPolicyConfig controls the scheduler's retry policy behavior.
type RetryPolicyConfig struct {
	// Enabled controls whether the retry policy engine is active.
	Enabled bool
	// GlobalMaxRetries is the scheduler-wide cap on genuine-failure retries per
	// job, on top of every policy. It counts retries, not runs: the initial
	// failure consumes no budget, only subsequent retries do. Preempted and
	// lease-returned runs are never charged. A value of 0 is the kill switch:
	// no job is ever retried by the policy engine. There is no unlimited
	// setting for the global cap.
	GlobalMaxRetries uint
	// DefaultPolicyName is the retry policy applied to jobs whose queue has no
	// policy of its own. It lets an operator turn on retry policies fleet-wide
	// with a single named policy before per-queue attachment is configured.
	// Optional: when empty, only queues with an attached policy get engine
	// decisions and every other queue keeps the existing behaviour.
	DefaultPolicyName string
}

const (
	DuplicateWellKnownNodeTypeErrorMessage              = "duplicate well-known node type name"
	AwayNodeTypesWithoutPreemptionErrorMessage          = "priority class has away node types but is not preemptible"
	UnknownWellKnownNodeTypeErrorMessage                = "priority class refers to unknown well-known node type"
	WildCardWellKnownNodeTypeValue                      = "*"
	InvalidAwayNodeTypeConditionOperatorErrorMessage    = "away node type condition has invalid operator; must be one of >, <, =="
	PreemptionRateLimitWithMarketSchedulingErrorMessage = "preemption rate limit is not supported with market scheduling enabled on the same pool"
	AwayPoolsWithCrossPoolSchedulingErrorMessage        = "awayPools is deprecated and cannot be set together with crossPoolScheduling"
	CrossPoolSchedulingWithoutPoolsErrorMessage         = "crossPoolScheduling must list at least one pool"
	CrossPoolSchedulingInvalidPoolErrorMessage          = "crossPoolScheduling pool must be listed once, and be a pool listed before this pool in scheduling.pools, so it is scheduled first"
	CrossPoolSchedulingInvalidTolerationErrorMessage    = "crossPoolScheduling toleration must have a key, operator Exists (without a value) or Equal, effect NoSchedule, and no tolerationSeconds"
	CrossPoolSchedulingWithoutEligibilityErrorMessage   = "crossPoolScheduling must list at least one eligibility rule"
	CrossPoolSchedulingUnknownPriorityClassErrorMessage = "crossPoolScheduling eligibility rule refers to an unknown priority class"
)

// ResourceType represents a resource the scheduler indexes for efficient lookup.
type ResourceType struct {
	// Resource name, e.g., "cpu", "memory", or "nvidia.com/gpu".
	Name string
	// Resolution with which Armada tracks this resource; larger values indicate lower resolution.
	Resolution resource.Quantity
}

// DominantResourceFairnessResource - config for dominant resource fairness costs, the algorithm
// used to assign a cost to jobs and queues.
type DominantResourceFairnessResource struct {
	// Name of the resource type. For example, "cpu", "memory", or "nvidia.com/gpu".
	Name string
	// If set, Armada multiplies the cost for this resource by this number. If not set defaults to 1.
	Multiplier float64
}

// A WellKnownNodeType defines a set of nodes; see AwayNodeType.
type WellKnownNodeType struct {
	// Name is the unique identifier for this node type.
	Name string `validate:"required"`
	// Taints is the set of taints that characterizes this node type; a node is
	// part of this node type if and only if it has all of these taints.
	Taints []v1.Taint
}

type PoolConfig struct {
	Name string `validate:"required"`
	// Deprecated: use CrossPoolScheduling.
	// Jobs of this pool may be scheduled onto the nodes of these pools, with no eligibility rules and no added tolerations.
	AwayPools []AwayPoolConfig
	// If set, eligible jobs of this pool may be scheduled onto the nodes of other pools in this pool's scheduling round.
	// Unrelated to DisableAwayScheduling and priority class AwayNodeTypes, which control the separate "away" pass
	// onto well-known node types after home placement fails.
	CrossPoolScheduling          *CrossPoolSchedulingConfig
	ProtectedFractionOfFairShare *float64
	// Optional fair-share hierarchy for this pool.
	ExperimentalHierarchicalQueues *HierarchicalQueuesConfig
	// List of resource names, (e.g. "cpu" or "memory"), to consider when computing DominantResourceFairness costs.
	// Dominant resource fairness is the algorithm used to assign a cost to jobs and queues.
	DominantResourceFairnessResourcesToConsider  []DominantResourceFairnessResource
	ExperimentalProtectUncappedAdjustedFairShare bool
	ExperimentalOptimiser                        *OptimiserConfig
	// When calculating costs assume all jobs ran for at least this long.
	// This penalizes jobs that ran for less than this value,
	// since they are charged the same as a job that ran for this value.
	ShortJobPenaltyCutoff         time.Duration
	ExperimentalSubmissionGroup   string
	ExperimentalMarketScheduling  *MarketSchedulingConfig
	ExperimentalRunReconciliation *RunReconciliationConfig
	// This prevents jobs being scheduled on this pool if they request one of the listed resources
	// The list should be the name of the resource type. For example, "cpu", "memory", or "nvidia.com/gpu".
	ExperimentalUnscheduledResources []string
	DisableHomeScheduling            bool
	DisableAwayScheduling            bool
	DisableGangAwayScheduling        bool
	DisableFairshareScheduling       bool
	DisableUrgencyScheduling         bool
	FairsharePreemptionRateLimit     *RateLimit
	// Default (false) - This will cause cross-pool jobs to always be preempted before home-pool jobs,
	//  regardless of scheduled priority of the jobs
	// Set to true to fall back to the legacy behaviour
	//  where preemption ordering is determined purely by scheduled-at priority.
	DisablePreemptCrossPoolJobsFirst bool
	JobDefaults                      *JobDefaults
}

func (p PoolConfig) GetDefaultJobTolerations() []v1.Toleration {
	if p.JobDefaults == nil || p.JobDefaults.Tolerations == nil {
		return nil
	}
	return p.JobDefaults.Tolerations
}

type JobDefaults struct {
	Tolerations []v1.Toleration
}

// RateLimit The rate at which an action can happen using a token bucket approach
type RateLimit struct {
	// Sustained actions per second (tokens/sec).
	MaximumRate float64 `validate:"gte=0"`
	// Bucket capacity: the maximum number of actions that can bunch up in a single scheduling round.
	MaximumBurst int `validate:"gte=0"`
}

func (p PoolConfig) ShouldPreemptCrossPoolJobsFirst() bool {
	return !p.DisablePreemptCrossPoolJobsFirst
}

func (p PoolConfig) GetSubmissionGroup() string {
	if p.ExperimentalSubmissionGroup == "" {
		return p.Name
	}
	return p.ExperimentalSubmissionGroup
}

// UnmarshalConfigString allows an away pool to be specified in config as a plain
// string (e.g. "awayPools: [poolA, poolB]"), decoding it into AwayPoolConfig{Name: "poolA"}.
// This preserves backwards compatibility with the deprecated []string form.
// It opts AwayPoolConfig in to commonconfig.StringConfigUnmarshalerHook during config decode.
func (a *AwayPoolConfig) UnmarshalConfigString(text string) error {
	a.Name = text
	return nil
}

// GetCrossPoolSchedulingPools returns the pools whose nodes jobs of this pool may be scheduled onto,
// from CrossPoolScheduling or the deprecated AwayPools.
func (p PoolConfig) GetCrossPoolSchedulingPools() []string {
	if p.CrossPoolScheduling != nil {
		return p.CrossPoolScheduling.Pools
	}
	names := make([]string, len(p.AwayPools))
	for i, ap := range p.AwayPools {
		names[i] = ap.Name
	}
	return names
}

// GetNodePools returns the pools whose nodes a scheduling round of this pool considers: this pool and
// the pools its jobs may be scheduled onto, without duplicates.
func (p PoolConfig) GetNodePools() []string {
	pools := []string{p.Name}
	for _, pool := range p.GetCrossPoolSchedulingPools() {
		if !slices.Contains(pools, pool) {
			pools = append(pools, pool)
		}
	}
	return pools
}

// CrossPoolSchedulingConfig lets eligible jobs of a pool be scheduled onto the nodes of other pools.
// The other pools' nodes are considered alongside the pool's own nodes, in the same pass of the pool's scheduling round.
// The other pools are scheduled earlier in the round, and preempt these jobs ahead of their own jobs.
// Jobs that are not eligible are never placed on the other pools' nodes.
type CrossPoolSchedulingConfig struct {
	// Pools whose nodes eligible jobs of this pool may be scheduled onto.
	Pools []string
	// Tolerations added to eligible jobs, so they can be scheduled onto the NoSchedule-tainted nodes of the other pools.
	// They are added wherever the job is placed, including this pool's own nodes, and become part of the job's pod spec.
	Tolerations []v1.Toleration
	// A job is eligible if it matches at least one rule.
	Eligibility []CrossPoolSchedulingEligibilityRule
}

// CrossPoolSchedulingEligibilityRule matches jobs that may be scheduled onto the nodes of other pools.
// Non-preemptible jobs may be made eligible, but the other pools cannot preempt them to reclaim their nodes.
type CrossPoolSchedulingEligibilityRule struct {
	// Name of the priority class of the matching jobs.
	PriorityClass string
}

type AwayPoolConfig struct {
	// Name of the away pool.
	Name string `validate:"required"`
}

type HierarchicalQueuesConfig struct {
	Enabled bool
	// DefaultGroup receives queues not named anywhere in the hierarchy. DefaultGroup must reference a child of the
	// Hierarchy root.
	DefaultGroup string
	// Hierarchy is the root allocation group; its shares are fractions of the pool.
	Hierarchy QueueHierarchyGroup
}

// QueueHierarchyGroup defines a group and how it divides its allocation.
type QueueHierarchyGroup struct {
	// Shares assigns fractions of this group's allocation to named subgroups or exact queues.
	// All Groups must have an explicit share. Shares can be set for Queues, but this is optional.
	Shares map[string]float64
	// Queues lists every queue directly in this group, including those with an explicit share.
	// Queues without an explicit share split the remaining allocation in proportion to their weights.
	Queues []string
	// Groups define subtrees which are allocated a fraction of this group's allocation, according to the share
	// specified in Shares.
	// The ",remain" tag decodes each key other than "shares" and "queues" as a subgroup.
	// For example, a nested "team-a:" block becomes Groups["team-a"] without a "groups:" wrapper.
	Groups map[string]QueueHierarchyGroup `mapstructure:",remain"`
}

type MarketSchedulingConfig struct {
	Enabled bool
	// The percentage of the pool that needs to be allocated to determine the spot price
	SpotPriceCutoff              float64
	GangIndicativePricingTimeout time.Duration `validate:"required"`
	// Set of gang definitions that need to be priced. Price will be exposed via metrics.
	GangsToPrice map[string]GangDefinition
}

type GangDefinition struct {
	Size              int32
	PriorityClassName string
	NodeUniformity    string // metadata.gresearch.co.uk/armada-gang-boundary
	NodeSelector      map[string]string
	Tolerations       []v1.Toleration
	Resources         *armadaresource.ComputeResources
}

type RunReconciliationConfig struct {
	Enabled                       bool
	EnsureReservationMatch        bool
	EnsureReservationDoesNotMatch bool
}

type OptimiserConfig struct {
	Enabled bool
	// Allow gang preemption and retain preempted jobs where possible by moving the incoming gang.
	AllowGangPreemption bool
	// How often the optimiser should run, likely desirable to not run every scheduling round
	Interval time.Duration
	// How long the optimiser can run for before giving up
	// The optimiser is relatively inefficient,
	//  on large pools this protects against the optimiser causing very long scheduling rounds
	Timeout time.Duration `validate:"required"`
	// Maximum jobs the optimiser will scheduler per round
	MaximumJobsPerRound int
	// Maximum fraction of the pool the optimiser will scheduler per round
	MaximumResourceFractionToSchedule map[string]float64
	// MinimumJobSizeToSchedule - The optimiser will not scheduler jobs that aren't at least as big as this field
	MinimumJobSizeToSchedule *armadaresource.ComputeResources
	// MaximumJobSizeToPreempt - The optimiser won't preempt jobs that are bigger than this field
	MaximumJobSizeToPreempt *armadaresource.ComputeResources
	// The minimum fairness improvement (as a percentage) for the optimiser to take action
	// I.e, Optimiser tries to scheduler a 16 CPU job and has to preempt a 10 CPU jobs
	// - 16/10 = 160%, 60% improvement
	MinimumFairnessImprovementPercentage float64
}

func (sc *SchedulingConfig) GetProtectedFractionOfFairShare(poolName string) float64 {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName && poolConfig.ProtectedFractionOfFairShare != nil {
			return *poolConfig.ProtectedFractionOfFairShare
		}
	}
	return sc.ProtectedFractionOfFairShare
}

func (sc *SchedulingConfig) GetProtectUncappedAdjustedFairShare(poolName string) bool {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName {
			return poolConfig.ExperimentalProtectUncappedAdjustedFairShare
		}
	}
	return false
}

func (sc *SchedulingConfig) GetPreemptCrossPoolJobsFirst(poolName string) bool {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName {
			return !poolConfig.DisablePreemptCrossPoolJobsFirst
		}
	}
	// Default (including unknown pools): cross-pool preemption ordering is on.
	return true
}

func (sc *SchedulingConfig) GetOptimiserConfig(poolName string) *OptimiserConfig {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName {
			return poolConfig.ExperimentalOptimiser
		}
	}
	return nil
}

func (sc *SchedulingConfig) GetMarketConfig(poolName string) *MarketSchedulingConfig {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName {
			return poolConfig.ExperimentalMarketScheduling
		}
	}
	return nil
}

func (sc *SchedulingConfig) GetShortJobPenaltyCutoffs() map[string]time.Duration {
	result := make(map[string]time.Duration)
	for _, poolConfig := range sc.Pools {
		result[poolConfig.Name] = poolConfig.ShortJobPenaltyCutoff
	}
	return result
}

func (sc *SchedulingConfig) GetPoolConfig(poolName string) *PoolConfig {
	for _, poolConfig := range sc.Pools {
		if poolConfig.Name == poolName {
			return &poolConfig
		}
	}
	return nil
}

type ExperimentalIndicativeShare struct {
	BasePriorities []int
}

type PriorityOverrideConfig struct {
	Enabled         bool
	UpdateFrequency time.Duration
	ServiceUrl      string
	ForceNoTls      bool
}

type PricingApiConfig struct {
	Enabled         bool
	UpdateFrequency time.Duration
	ServiceUrl      string
	ForceNoTls      bool
	// This is for local testing only
	// It will stub the pricing api so it returns non-zero values but won't call and external service
	DevModeEnabled bool
}

// ApplyRespectNodePodLimits registers "pods" as a supported and indexed resource
// when RespectNodePodLimits is on. Must be called before constructing the
// ResourceListFactory / NodeDb so every downstream consumer sees "pods" as tracked.
// Returns true if config was modified.
func ApplyRespectNodePodLimits(config *SchedulingConfig) bool {
	if !config.RespectNodePodLimits {
		return false
	}
	config.SupportedResourceTypes = ensurePodsResourceType(config.SupportedResourceTypes)
	config.IndexedResources = ensurePodsResourceType(config.IndexedResources)
	return true
}

// ensurePodsResourceType ensures a "pods" entry with resolution 1 is present.
// If an entry already exists with a different resolution it is normalized.
// Resolution must be 1: jobdb injects a pods=1 quantity per job, so any other
// scale would break 1-to-1 pod accounting (e.g. resolution 10 would cause each
// job to consume 10 pod slots). Idempotent.
func ensurePodsResourceType(types []ResourceType) []ResourceType {
	podsEntry := ResourceType{
		Name:       armadaresource.PodsResourceName,
		Resolution: resource.MustParse("1"),
	}
	for i, t := range types {
		if t.Name == armadaresource.PodsResourceName {
			types[i] = podsEntry
			return types
		}
	}
	return append(types, podsEntry)
}
