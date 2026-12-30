package configuration

import (
	"time"

	"github.com/redis/go-redis/v9"
	v1 "k8s.io/api/core/v1"

	authconfig "github.com/armadaproject/armada/internal/common/auth/configuration"
	commonconfig "github.com/armadaproject/armada/internal/common/config"
	grpcconfig "github.com/armadaproject/armada/internal/common/grpc/configuration"
	"github.com/armadaproject/armada/internal/common/observability"
	profilingconfig "github.com/armadaproject/armada/internal/common/profiling/configuration"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/pkg/client"
)

type ArmadaConfig struct {
	Auth authconfig.AuthConfig

	GrpcPort      uint16
	HttpPort      uint16
	MetricsPort   uint16
	Profiling     *profilingconfig.ProfilingConfig
	Observability observability.ObservabilityConfig

	CorsAllowedOrigins []string
	GrpcGatewayPath    string

	Grpc grpcconfig.GrpcConfig

	SchedulerApiConnection client.ApiConnectionDetails

	EventsApiRedis redis.UniversalOptions
	Pulsar         commonconfig.PulsarConfig
	Postgres       PostgresConfig // Needs to point to the lookout db
	QueryApi       QueryApiConfig

	// Period At which the Queue cache will be refreshed
	QueueCacheRefreshPeriod time.Duration

	// Config relating to job submission.
	Submission SubmissionConfig

	// ExperimentalEmitJobFailedEventOnPreemption makes the event API send a JobFailedEvent
	// after the JobPreemptedEvent of a preempted job, for clients that wait for JobFailedEvent.
	// The message IDs do not depend on this value, so a client that resumes on a replica with
	// another value misses no event.
	ExperimentalEmitJobFailedEventOnPreemption bool
}

// SubmissionConfig contains config relating to job submission.
type SubmissionConfig struct {
	// The priorityClassName field on submitted pod must be either empty or in this list.
	// These names should correspond to priority classes defined in schedulingConfig.
	AllowedPriorityClassNames map[string]bool
	// Priority class name assigned to pods that do not specify one.
	// Must be an entry in PriorityClasses above.
	DefaultPriorityClassName string
	// Default job resource limits added to pods.
	DefaultJobLimits armadaresource.ComputeResources
	// Tolerations added to all submitted pods.
	DefaultJobTolerations []v1.Toleration
	// Tolerations added to all submitted pods of a given priority class.
	DefaultJobTolerationsByPriorityClass map[string][]v1.Toleration
	// Tolerations added to all submitted pods requesting a non-zero amount of some resource.
	DefaultJobTolerationsByResourceRequest map[string][]v1.Toleration
	// Tolerations that cannot be user-set.  Jobs submitted with these tolerations will be rejected
	RestrictedTolerationKeys []string
	// Pods of size greater than this are rejected at submission.
	MaxPodSpecSizeBytes uint
	// Jobs requesting less than this amount of resources are rejected at submission.
	MinJobResources v1.ResourceList
	// Default value of GangNodeUniformityLabelAnnotation if not set on submitted jobs.
	DefaultGangNodeUniformityLabel string
	// Minimum allowed termination grace period for pods submitted to Armada.
	// Should normally be set to a positive value, e.g., "10m".
	// Since a zero grace period causes Kubernetes to force delete pods, which may causes issues with container resource cleanup.
	//
	// The grace period of pods that either
	// - do not set a grace period, or
	// - explicitly set a grace period of 0 seconds,
	// is automatically set to MinTerminationGracePeriod.
	MinTerminationGracePeriod time.Duration
	// Max allowed grace period.
	// Should normally not be set greater than single-digit minutes,
	// since cancellation and preemption may need to wait for this amount of time.
	MaxTerminationGracePeriod time.Duration
	// Default activeDeadline for all pods that don't explicitly set activeDeadlineSeconds.
	// Is trumped by DefaultActiveDeadlineByResourceRequest.
	DefaultActiveDeadline time.Duration
	// Default activeDeadline for pods requesting a given resource.
	// For example, if
	// DefaultActiveDeadlineByResourceRequest: map[string]time.Duration{"gpu": time.Second},
	// then all pods requesting a non-zero amount of gpu and don't explicitly set activeDeadlineSeconds
	// will have activeDeadlineSeconds set to 1.
	// Trumps DefaultActiveDeadline.
	DefaultActiveDeadlineByResourceRequest map[string]time.Duration
	// Maximum ratio of limits:requests per resource. Jobs who have a higher limits:resource ratio than this will be rejected.
	// Any resource type missing from this map will default to 1.0.
	MaxOversubscriptionByResourceRequest map[string]float64
	// Enforce that an init containers requestion non-integer cpu. This is due to https://github.com/kubernetes/kubernetes/issues/112228
	AssertInitContainersRequestFractionalCpu bool
	// Controls whether we add the gang id annotation as a label.
	AddGangIdLabel bool
	// Controls whether custom service names are allowed
	AllowCustomServiceNames bool
	// ObjectNamePrefix is the prefix of the names of the pod, the services, the ingresses and the ingress hosts
	// of a job. The server writes it to the job, and the executor reads it from there for the pod name. The
	// default is armada. The server does not start when the prefix is empty or is not a DNS-1035 label of at
	// most 20 characters.
	ObjectNamePrefix string
	// RunScopedPodNames names the pod of each run <prefix>-<runId>. When false, all runs of a job use the pod name
	// <prefix>-<jobId>-0. The server writes the setting to each job, so all runs of a job use one name format.
	// The default is false.
	RunScopedPodNames bool
	// PodLevelResources enables Kubernetes pod-level resources (KEP-2837, podSpec.resources).
	// A container may then omit its resources when the pod-level block declares them.
	// Every executor cluster must have the PodLevelResources feature gate enabled.
	PodLevelResources bool
}

// TODO: we can probably just typedef this to map[string]string
type PostgresConfig struct {
	Connection map[string]string
}

type QueryApiConfig struct {
	// MaxQueryItems is the most items that a request may ask for: job ids, or jobs in a listing.
	MaxQueryItems int
	// ListJobsTimeout is how long a listing of jobs (ListJobs) may take, from the filters of a request, before its query
	// is stopped in the database. If zero it is 30 seconds.
	ListJobsTimeout time.Duration
	// Postgres optionally gives the Query API a connection pool of its own. Without connection settings the Query API
	// shares the pool of the server's Postgres setting, with queues, retry policies and job deduplication, so queries
	// that are slow can use up the connections those need. With them, the Query API cannot.
	//
	// It only reads, so it may point at a read replica of the database the server's Postgres setting points at. The size
	// of a pool is set in its connection settings, with pool_max_conns: the default is the greater of 4 and the number
	// of CPUs, for each of the two pools. Keep the sizes of the pools of all replicas of the server, and of the other
	// components that use the database, within the max_connections of Postgres.
	Postgres PostgresConfig
	// Mirror optionally duplicates each Query API database query against a
	// second database for performance evaluation under real query patterns.
	Mirror QueryApiMirrorConfig
}

// QueryApiMirrorConfig configures fire-and-forget server-side mirroring of
// Query API database queries to a second database, so it can be evaluated
// under real production query patterns without affecting the primary query
// path.
type QueryApiMirrorConfig struct {
	Enabled bool
	// Postgres connection pointed at the database to mirror queries to.
	Postgres PostgresConfig
	// MaxInFlight bounds the number of concurrently replayed mirror queries.
	// When the bound is reached, further mirror queries are dropped. If zero,
	// a sensible default is used.
	MaxInFlight int
}
