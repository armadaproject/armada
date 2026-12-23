package nodedb

import (
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

// A NodeRepository is not guaranteed safe for concurrent use. Use it from one goroutine and at most one transaction at a time
type NodeRepository interface {
	ReadTxn() ReadTxn
	WriteTxn() WriteTxn

	ConfigureScheduling(opts SchedulingOptions)

	NumNodes() int
	TotalKubernetesResources() internaltypes.ResourceList
	IndexedNodeLabelValues(label string) (map[string]struct{}, bool)
	CrossPoolPlacementAllowed(nodePool string, job *jobdb.Job) bool
	TolerationsForJob(job *jobdb.Job) []v1.Toleration
}

type ReadTxn interface {
	// GetNode returns the node with the given id, or nil if there is none.
	GetNode(id string) (*internaltypes.Node, error)
	// GetNodes returns all nodes, ordered by id.
	GetNodes() ([]*internaltypes.Node, error)
	// GetScheduledAtPriority returns the priority the job was last bound at (see BindJobToNode).
	GetScheduledAtPriority(jobId string) (int32, bool)
}

type WriteTxn interface {
	ReadTxn

	Upsert(node *internaltypes.Node) error
	UpsertMany(nodes []*internaltypes.Node) error
	CreateAndInsertWithJobDbJobs(jobs []*jobdb.Job, node *internaltypes.Node) error
	AddEvictedJobSchedulingContext(index int, jctx *context.JobSchedulingContext) error
	// ClearEvictedJobs removes all evicted jobs registered with AddEvictedJobSchedulingContext.
	ClearEvictedJobs() error

	// Job binding. These return a modified copy of node; callers must Upsert it (in this txn) for
	// the change to be stored.
	//
	// BindJobToNode also records the priority the job was bound at (see GetScheduledAtPriority).
	// Implementations should scope that record to the txn, so Abort discards it.
	// EvictJobsFromNode requires the record to exist.
	BindJobToNode(node *internaltypes.Node, job *jobdb.Job, priority int32) (*internaltypes.Node, error)
	EvictJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error)
	UnbindJobFromNode(job *jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error)
	UnbindJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error)

	ScheduleMany(gctx *context.GangSchedulingContext) (bool, []*JobPreemptionInfo, error)
	SelectNodeForJob(jctx *context.JobSchedulingContext) (*internaltypes.Node, []*JobPreemptionInfo, error)

	Commit()
	Abort()
}
