package nodedb

import (
	"fmt"
	"math"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/hashicorp/go-memdb"
	"github.com/pkg/errors"
	"golang.org/x/exp/maps"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/armadaerrors"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

const disallowedResourceRequested = "job requests disallowed resource and therefore cannot be scheduled"

const notEligibleForCrossPoolScheduling = "node belongs to another pool and job is not eligible for cross-pool scheduling"

// Names of the memdb tables and their indexes.
const (
	NodesTable       = "nodes"
	EvictedJobsTable = "evictedJobs"

	// IdIndex is the unique primary index of both tables.
	IdIndex = "id"
	// IndexIndex orders evicted jobs by the order in which they were evicted.
	IndexIndex = "index"
	// GangKeyIndex is a non-unique index of evicted gang members by (queue, gang id).
	GangKeyIndex = "gangKey"
)

var empty struct{}

func (nodeDb *NodeDb) addNodeToStats(node *internaltypes.Node) {
	nodeDb.numNodes += 1
	for key := range nodeDb.indexedNodeLabels {
		if value, ok := node.GetLabelValue(key); ok {
			nodeDb.indexedNodeLabelValues[key][value] = empty
		}
	}
	nodeType := node.GetNodeType()
	nodeDb.numNodesByNodeType[nodeType.GetId()]++
	nodeDb.totalAllocatableResources = nodeDb.totalAllocatableResources.Add(node.GetAllocatableResources())
	nodeDb.nodeTypes[node.GetNodeTypeId()] = nodeType
}

func (nodeDb *NodeDb) CreateAndInsertWithJobDbJobsWithTxn(txn *memdb.Txn, jobs []*jobdb.Job, entry *internaltypes.Node) error {
	nodeDb.addNodeToStats(entry)

	for _, job := range jobs {
		priority, ok := job.ScheduledAtPriority()
		if !ok {
			priorityClass := job.PriorityClass()
			priority = priorityClass.Priority
		}

		if err := nodeDb.bindJobToNodeInPlace(entry, job, priority); err != nil {
			return err
		}
	}
	if err := nodeDb.UpsertWithTxn(txn, entry); err != nil {
		return err
	}
	return nil
}

type JobPreemptionInfo struct {
	PreemptedJob      *context.JobSchedulingContext
	PreemptionDetails *context.PreemptionDetails
}

// EvictedJobSchedulingContext represents an evicted job.
// NodeDb may track these to ensure preemptions are fair.
type EvictedJobSchedulingContext struct {
	// Id of the evicted job.
	JobId string
	// Each evicted job is assigned a unique integer indicating the order in which it is re-scheduled.
	// I.e., index establishes a global order among all evicted jobs.
	//
	// When choosing on which node to schedule a job that would prevent re-scheduling evicted jobs,
	// nodeDb choses the node that would prevent re-scheduling jobs with as a large an index as possible.
	Index                int
	JobSchedulingContext *context.JobSchedulingContext
}

// NodeDb is the scheduler-internal system used to efficiently find nodes on which a pod could be scheduled.
type NodeDb struct {
	// In-memory database storing *Node.
	db *memdb.MemDB
	// Allowed priority classes.
	// Because the number of database indices scales linearly with the number of distinct priorities,
	// the efficiency of the NodeDb relies on the number of distinct priorities being small.
	priorityClasses map[string]types.PriorityClass
	// Priority class priorities and NodeDb-internal priority, in increasing order.
	nodeDbPriorities []int32
	// Resources, e.g., "cpu", "memory", and "nvidia.com/gpu",
	// for which indexes are created to enable efficient lookup.
	indexedResources []string
	// Like indexedResources, but stored as a map for efficient lookup.
	indexedResourcesSet map[string]bool
	// The resolution with which indexed resources are tracked.
	// In the same order as indexedResources above.
	// In the same units as the supportedResourceType.
	//
	// For example if
	// - there is one indexedResource called cpu, with resolution 1.
	// - supportedResourceType cpu has resolution 1m.
	// then indexedResourceResolution will be []int64{1000},
	// then nodes with, e.g., 2000, 2100, and 2900 mCPU allocatable will be all registered as having 2000 mCPU allocatable.
	//
	// Lower resolution makes scheduling faster, but may lead to jobs incorrectly being considered unschedulable.
	indexedResourceResolution []int64
	// Map from priority class priority to the database index tracking allocatable resources at that priority.
	indexNameByPriority map[int32]string
	// Map from priority class priority to the index of node.keys corresponding to that priority.
	keyIndexByPriority map[int32]int
	// Like indexNameByPriority, but for the sparse urgency-preemptible resource view.
	urgencyIndexNameByPriority map[int32]string
	// Like keyIndexByPriority, but for the sparse urgency-preemptible resource view.
	urgencyKeyIndexByPriority map[int32]int
	// Number of priorities in nodeDbPriorities; also the size of each key block in node.Keys.
	numPriorities int
	// Priority class priorities, ascending, excluding EvictedPriority.
	realPriorities []int32
	// Taint keys that to create indexes for.
	// Should include taints frequently used for scheduling.
	// Since the NodeDb can efficiently sort out nodes with taints not tolerated
	// by a pod when looking for a node a pod can be scheduled on.
	//
	// If not set, all taints are indexed.
	indexedTaints map[string]bool
	// Node labels to create indexes for.
	// Should include node labels frequently used for scheduling.
	// Since the NodeDb can efficiently sort out nodes for which these labels
	// do not match pod node selectors when looking for a node a pod can be scheduled on.
	//
	// If not set, no labels are indexed.
	indexedNodeLabels map[string]bool

	// Map from indexed label names to the set of values that label takes across all nodes in the NodeDb.
	indexedNodeLabelValues map[string]map[string]struct{}
	// Total number of nodes in the db.
	numNodes uint64
	// Number of nodes in the db by node type.
	numNodesByNodeType map[uint64]int
	// Total amount of allocatable resources, e.g., "cpu", "memory", "gpu", across all nodes in the db.
	totalAllocatableResources internaltypes.ResourceList
	// Set of node types. Populated automatically as nodes are inserted.
	// Node types are not cleaned up if all nodes of that type are removed from the NodeDb.
	nodeTypes map[uint64]*internaltypes.NodeType

	wellKnownNodeTypes map[string]*configuration.WellKnownNodeType

	// Map from podRequirementsNotMetReason Sum64() to the string representation of that reason.
	// Used to avoid allocs.
	podRequirementsNotMetReasonStringCache map[uint64]string

	// Map from job ID to the priority class priority at which the job was scheduled.
	//
	// As of 30/11/2023, we never remove anything from this map: entries need to
	// persist for the entire scheduling round (e.g., a job may be scheduled,
	// then evicted, and then scheduled again during a single scheduling round;
	// this means that the "evict job from node" method is not allowed to
	// delete entries from scheduledAtPriorityByJobId in general) and every
	// scheduling round uses a fresh NodeDb.
	scheduledAtPriorityByJobId map[string]int32

	resourceListFactory *internaltypes.ResourceListFactory

	// Resources that are not scheduled by this nodedb
	// If a job requests one of these resources
	// it will not be scheduled onto any node regardless of if the nodes have enough resource
	disallowedJobResources []string

	disableHomeScheduling      bool
	disableAwayScheduling      bool
	disableGangAwayScheduling  bool
	disableFairshareScheduling bool
	disableUrgencyScheduling   bool

	urgencyBeforeFairsharePreemption bool

	defaultTolerations []v1.Toleration

	crossPoolScheduling CrossPoolScheduling
}

func NewNodeDb(
	priorityClasses map[string]types.PriorityClass,
	indexedResources []configuration.ResourceType,
	indexedTaints []string,
	indexedNodeLabels []string,
	wellKnownNodeTypes []configuration.WellKnownNodeType,
	resourceListFactory *internaltypes.ResourceListFactory,
) (*NodeDb, error) {
	nodeDbPriorities := []int32{internaltypes.EvictedPriority, internaltypes.CrossPoolPriority}
	nodeDbPriorities = append(nodeDbPriorities, types.AllowedPriorities(priorityClasses)...)

	indexedResourceNames := slices.Map(indexedResources, func(v configuration.ResourceType) string { return v.Name })
	schema, indexNameByPriority, keyIndexByPriority, urgencyIndexNameByPriority, urgencyKeyIndexByPriority := nodeDbSchema(nodeDbPriorities, indexedResourceNames)
	db, err := memdb.NewMemDB(schema)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if len(priorityClasses) == 0 {
		return nil, errors.WithStack(&armadaerrors.ErrInvalidArgument{
			Name:    "priorityClasses",
			Value:   priorityClasses,
			Message: "there must be at least one supported priority class",
		})
	}
	priorityClasses = maps.Clone(priorityClasses)
	if len(indexedResources) == 0 {
		return nil, errors.WithStack(&armadaerrors.ErrInvalidArgument{
			Name:    "indexedResources",
			Value:   indexedResources,
			Message: "there must be at least one indexed resource",
		})
	}
	indexedNodeLabelValues := make(map[string]map[string]struct{}, len(indexedNodeLabels))
	for _, key := range indexedNodeLabels {
		indexedNodeLabelValues[key] = make(map[string]struct{})
	}

	indexedResourceResolution, err := makeIndexedResourceResolution(indexedResources, resourceListFactory)
	if err != nil {
		return nil, err
	}

	nodeDb := NodeDb{
		priorityClasses:            priorityClasses,
		nodeDbPriorities:           nodeDbPriorities,
		indexedResources:           indexedResourceNames,
		indexedResourcesSet:        util.StringListToSet(indexedResourceNames),
		indexedResourceResolution:  indexedResourceResolution,
		indexNameByPriority:        indexNameByPriority,
		keyIndexByPriority:         keyIndexByPriority,
		urgencyIndexNameByPriority: urgencyIndexNameByPriority,
		urgencyKeyIndexByPriority:  urgencyKeyIndexByPriority,
		numPriorities:              len(nodeDbPriorities),
		realPriorities:             types.AllowedPriorities(priorityClasses),
		indexedTaints:              util.StringListToSet(indexedTaints),
		indexedNodeLabels:          util.StringListToSet(indexedNodeLabels),
		indexedNodeLabelValues:     indexedNodeLabelValues,
		nodeTypes:                  make(map[uint64]*internaltypes.NodeType),
		wellKnownNodeTypes:         make(map[string]*configuration.WellKnownNodeType),
		numNodesByNodeType:         make(map[uint64]int),
		totalAllocatableResources:  resourceListFactory.MakeAllZero(),
		db:                         db,
		// Set the initial capacity (somewhat arbitrarily) to 128 reasons.
		podRequirementsNotMetReasonStringCache: make(map[uint64]string, 128),

		scheduledAtPriorityByJobId: make(map[string]int32),
		resourceListFactory:        resourceListFactory,
	}

	for _, wellKnownNodeType := range wellKnownNodeTypes {
		wellKnownNodeType := wellKnownNodeType
		nodeDb.wellKnownNodeTypes[wellKnownNodeType.Name] = &wellKnownNodeType
	}

	return &nodeDb, nil
}

func makeIndexedResourceResolution(indexedResourceTypes []configuration.ResourceType, resourceListFactory *internaltypes.ResourceListFactory) ([]int64, error) {
	if len(indexedResourceTypes) < 1 {
		return nil, errors.New("must specify at least one entry in indexedResources in config")
	}

	result := make([]int64, len(indexedResourceTypes))
	for i, indexedResourceType := range indexedResourceTypes {
		nativeScale, err := resourceListFactory.GetScale(indexedResourceType.Name)
		if err != nil {
			return nil, fmt.Errorf("config error: resource %q specified in indexedResources but not in supportedResourceTypes", indexedResourceType.Name)
		}
		result[i] = indexedResourceType.Resolution.ScaledValue(nativeScale)
		if result[i] <= 0 {
			return nil, fmt.Errorf("config error: invalid resolution specified in indexedResources for resource %q (possibly missing, zero, or negative)", indexedResourceType.Name)
		}
		if indexedResourceType.Resolution.Cmp(*resource.NewScaledQuantity(1, nativeScale)) == -1 {
			return nil, fmt.Errorf("config error: resolution specified in indexedResources for resource %q is smaller than the resolution specified in supportedResourceTypes", indexedResourceType.Name)
		}
	}

	return result, nil
}

// Reset clears out data specific to one scheduling round to prepare for a new scheduling round.
// Only necessary when nodeDb.enableNewPreemptionStrategy is true.
func (nodeDb *NodeDb) Reset() error {
	txn := nodeDb.Txn(true)
	defer txn.Abort()
	it, err := txn.LowerBound(EvictedJobsTable, IdIndex, "")
	if err != nil {
		return errors.WithStack(err)
	}
	for obj := it.Next(); obj != nil; obj = it.Next() {
		if err := txn.Delete(EvictedJobsTable, obj); err != nil {
			return errors.WithStack(err)
		}
	}
	txn.Commit()
	return nil
}

func (nodeDb *NodeDb) GetScheduledAtPriority(jobId string) (int32, bool) {
	priority, ok := nodeDb.scheduledAtPriorityByJobId[jobId]
	return priority, ok
}

func (nodeDb *NodeDb) String() string {
	var sb strings.Builder
	w := tabwriter.NewWriter(&sb, 1, 1, 1, ' ', 0)
	fmt.Fprintf(w, "Priorities:\t%v\n", nodeDb.nodeDbPriorities)
	fmt.Fprintf(w, "Indexed resources:\t%v\n", nodeDb.indexedResources)
	fmt.Fprintf(w, "Indexed taints:\t%v\n", maps.Keys(nodeDb.indexedTaints))
	fmt.Fprintf(w, "Indexed node labels:\t%v\n", maps.Keys(nodeDb.indexedNodeLabels))
	if len(nodeDb.nodeTypes) == 0 {
		fmt.Fprint(w, "Node types:\tnone\n")
	} else {
		fmt.Fprint(w, "Node types:\n")
		for _, nodeType := range nodeDb.nodeTypes {
			fmt.Fprintf(w, "  %d\n", nodeType.GetId())
		}
	}
	w.Flush()
	return sb.String()
}

// IndexedNodeLabelValues returns the set of possible values for a given indexed label across all nodes in the NodeDb.
func (nodeDb *NodeDb) IndexedNodeLabelValues(label string) (map[string]struct{}, bool) {
	values, ok := nodeDb.indexedNodeLabelValues[label]
	return values, ok
}

func (nodeDb *NodeDb) NumNodes() int {
	return int(nodeDb.numNodes)
}

func (nodeDb *NodeDb) TotalKubernetesResources() internaltypes.ResourceList {
	return nodeDb.totalAllocatableResources
}

func (nodeDb *NodeDb) Txn(write bool) *memdb.Txn {
	return nodeDb.db.Txn(write)
}

// GetNode returns a node in the db with given id.
func (nodeDb *NodeDb) GetNode(id string) (*internaltypes.Node, error) {
	return nodeDb.GetNodeWithTxn(nodeDb.Txn(false), id)
}

// GetNodeWithTxn returns a node in the db with given id,
// within the provided transactions.
func (nodeDb *NodeDb) GetNodeWithTxn(txn *memdb.Txn, id string) (*internaltypes.Node, error) {
	it, err := txn.Get(NodesTable, IdIndex, id)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	obj := it.Next()
	if obj == nil {
		return nil, nil
	}
	return obj.(*internaltypes.Node), nil
}

type SchedulingOptions struct {
	DisableHomeScheduling      bool
	DisableAwayScheduling      bool
	DisableGangAwayScheduling  bool
	DisableFairshareScheduling bool
	DisableUrgencyScheduling   bool
	DisallowedJobResources     []string
	DefaultTolerations         []v1.Toleration
	// UrgencyBeforeFairsharePreemption tries urgency-based preemption before fair-share preemption.
	// Must be set before nodes are inserted, as it decides whether they are added to the urgency index.
	UrgencyBeforeFairsharePreemption bool
	// CrossPoolScheduling must be set before nodes are inserted, as it decides the priority jobs are bound to nodes at.
	CrossPoolScheduling CrossPoolScheduling
}

// CrossPoolScheduling describes how a NodeDb treats the nodes and job runs of pools other than its own (cross-pool).
// The zero value has no cross-pool behaviour: any job may be placed on any node, and no job is bound at CrossPoolPriority.
type CrossPoolScheduling struct {
	// Pool is the pool this NodeDb is scheduling for; nodes and job runs of any other pool are cross-pool.
	Pool string
	// PreemptCrossPoolJobsFirst binds cross-pool jobs at CrossPoolPriority, so any home job can urgency-preempt them first.
	PreemptCrossPoolJobsFirst bool
	// Eligibility restricts which jobs may be placed on cross-pool nodes. If nil, any job may (deprecated awayPools).
	Eligibility *CrossPoolEligibility
}

// CrossPoolEligibility determines which jobs may be placed on cross-pool nodes.
type CrossPoolEligibility struct {
	// Rules match the eligible jobs; a job is eligible if it matches any rule.
	Rules []configuration.CrossPoolSchedulingEligibilityRule
	// Tolerations are added to eligible jobs, so they can be placed on (tainted) cross-pool nodes.
	Tolerations []v1.Toleration
}

// PlacementAllowed reports whether job may be placed on a node of nodePool.
func (c CrossPoolScheduling) PlacementAllowed(nodePool string, job *jobdb.Job) bool {
	return nodePool == c.Pool || c.Eligibility == nil || c.Eligibility.matches(job)
}

// TolerationsFor returns the tolerations to add to job.
func (c CrossPoolScheduling) TolerationsFor(job *jobdb.Job) []v1.Toleration {
	if c.Eligibility == nil || !c.Eligibility.matches(job) {
		return nil
	}
	return c.Eligibility.Tolerations
}

// BindsAtCrossPoolPriority reports whether job is a cross-pool job to be bound at CrossPoolPriority.
func (c CrossPoolScheduling) BindsAtCrossPoolPriority(job *jobdb.Job) bool {
	return c.PreemptCrossPoolJobsFirst && !context.IsHomeJob(job, c.Pool)
}

func (e *CrossPoolEligibility) matches(job *jobdb.Job) bool {
	for _, rule := range e.Rules {
		if rule.PriorityClass == job.PriorityClassName() {
			return true
		}
	}
	return false
}

func (nodeDb *NodeDb) ConfigureScheduling(opts SchedulingOptions) {
	nodeDb.disableHomeScheduling = opts.DisableHomeScheduling
	nodeDb.disableAwayScheduling = opts.DisableAwayScheduling
	nodeDb.disableGangAwayScheduling = opts.DisableGangAwayScheduling
	nodeDb.disableFairshareScheduling = opts.DisableFairshareScheduling
	nodeDb.disableUrgencyScheduling = opts.DisableUrgencyScheduling
	nodeDb.disallowedJobResources = opts.DisallowedJobResources
	nodeDb.defaultTolerations = opts.DefaultTolerations
	nodeDb.urgencyBeforeFairsharePreemption = opts.UrgencyBeforeFairsharePreemption
	nodeDb.crossPoolScheduling = opts.CrossPoolScheduling
}

func (nodeDb *NodeDb) GetNodes() ([]*internaltypes.Node, error) {
	return nodeDb.GetNodesWithTxn(nodeDb.Txn(false))
}

// GetNodesWithTxn returns all nodes in the nodeDb
func (nodeDb *NodeDb) GetNodesWithTxn(txn *memdb.Txn) ([]*internaltypes.Node, error) {
	it, err := txn.Get(NodesTable, IdIndex)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	nodes := make([]*internaltypes.Node, 0, nodeDb.numNodes)
	for obj := it.Next(); obj != nil; obj = it.Next() {
		node := obj.(*internaltypes.Node)
		if node == nil {
			break
		}
		nodes = append(nodes, node)
	}
	return nodes, nil
}

func (nodeDb *NodeDb) ScheduleManyWithTxn(txn *memdb.Txn, gctx *context.GangSchedulingContext) (bool, []*JobPreemptionInfo, error) {
	var preemptedJobs []*JobPreemptionInfo
	// Attempt to schedule pods one by one in a transaction.
	for _, jctx := range gctx.JobSchedulingContexts {
		// In general, we may attempt to schedule a gang multiple times (in
		// order to find the best fit for this gang); clear out any remnants of
		// previous attempts.
		jctx.UnschedulableReason = ""

		node, jobsPreempted, err := nodeDb.SelectNodeForJobWithTxn(txn, jctx)
		if err != nil {
			return false, nil, err
		}
		if node == nil {
			return false, nil, nil
		}

		// If we found a node for this job, bind the job to that node
		if node, err := nodeDb.BindJobToNode(node, jctx.Job, jctx.PodSchedulingContext.ScheduledAtPriority); err != nil {
			return false, nil, err
		} else {
			if err := nodeDb.UpsertWithTxn(txn, node); err != nil {
				return false, nil, err
			}
		}

		// Once a job is scheduled, it should no longer be considered for preemption.
		if err := deleteEvictedJobSchedulingContextIfExistsWithTxn(txn, jctx.JobId); err != nil {
			return false, nil, err
		}

		// Preempt other members of the gang, as gangs are preempted as a unit
		siblingsPreempted, err := nodeDb.preemptSiblingGangJobs(txn, jobsPreempted)
		if err != nil {
			return false, nil, err
		}

		preemptedJobs = append(preemptedJobs, jobsPreempted...)
		preemptedJobs = append(preemptedJobs, siblingsPreempted...)
	}

	// No job can be reported preempted twice: both SelectNodeForJobWithTxn and
	// preemptSiblingGangJobs remove jobs from the evicted set as they preempt them,
	// so a job can only ever be offered for preemption once.
	return true, preemptedJobs, nil
}

// preemptSiblingGangJobs preempts the still-evicted members of any gang that had a
// member preempted, as gangs are preempted as a unit. The returned details name the
// job that preempted the original member as the preemptor, and the original member as
// the sibling whose preemption pulled this one in.
func (nodeDb *NodeDb) preemptSiblingGangJobs(txn *memdb.Txn, preemptedJobs []*JobPreemptionInfo) ([]*JobPreemptionInfo, error) {
	var siblingsPreempted []*JobPreemptionInfo

	for _, originalPreemption := range preemptedJobs {
		job := originalPreemption.PreemptedJob.Job
		if job == nil || !job.IsInGang() {
			continue
		}

		// Get all other members of the gang that are still in the index
		it, err := txn.Get(EvictedJobsTable, GangKeyIndex, job.Queue(), job.GetGangInfo().Id())
		if err != nil {
			return nil, errors.WithStack(err)
		}

		var siblings []*EvictedJobSchedulingContext
		for obj := it.Next(); obj != nil; obj = it.Next() {
			siblings = append(siblings, obj.(*EvictedJobSchedulingContext))
		}

		for _, sibling := range siblings {
			siblingJctx := sibling.JobSchedulingContext

			nodeId := siblingJctx.GetAssignedNodeId()
			if nodeId == "" {
				return nil, errors.Errorf("evicted gang member %s does not have an assigned nodeId", siblingJctx.JobId)
			}
			node, err := nodeDb.GetNodeWithTxn(txn, nodeId)
			if err != nil {
				return nil, errors.WithStack(err)
			}
			if node == nil {
				return nil, errors.Errorf("node %s for evicted gang member %s not found", nodeId, siblingJctx.JobId)
			}

			node = node.DeepCopyNilKeys()
			if err := node.RemoveJob(siblingJctx.Job); err != nil {
				return nil, err
			}
			if err := nodeDb.UpsertWithTxn(txn, node); err != nil {
				return nil, err
			}
			if err := txn.Delete(EvictedJobsTable, sibling); err != nil {
				return nil, errors.WithStack(err)
			}

			siblingsPreempted = append(siblingsPreempted, &JobPreemptionInfo{
				PreemptedJob: siblingJctx,
				PreemptionDetails: &context.PreemptionDetails{
					PreemptingJob:       originalPreemption.PreemptionDetails.PreemptingJob,
					PreemptedSiblingJob: job,
				},
			})
		}
	}

	return siblingsPreempted, nil
}

func deleteEvictedJobSchedulingContextIfExistsWithTxn(txn *memdb.Txn, jobId string) error {
	if err := txn.Delete(EvictedJobsTable, &EvictedJobSchedulingContext{JobId: jobId}); err == memdb.ErrNotFound {
		return nil
	} else if err != nil {
		return errors.WithStack(err)
	} else {
		return nil
	}
}

// SelectNodeForJobWithTxn selects a node on which the job can be scheduled.
func (nodeDb *NodeDb) SelectNodeForJobWithTxn(txn *memdb.Txn, jctx *context.JobSchedulingContext) (*internaltypes.Node, []*JobPreemptionInfo, error) {
	// A job that has already been preempted should not be rescheduled
	// TODO This is a failsafe for now - in future either make it into an error OR just remove the check and rely on caller
	if jctx.GetPreemptingJob() != nil {
		log.Errorf("job %s was offered for scheduling despite having been preempted by job %s; refusing to schedule it", jctx.JobId, jctx.GetPreemptingJob().Id())
		return nil, nil, nil
	}

	priorityClass := jctx.Job.PriorityClass()

	// If the job has already been scheduled, get the priority at which it was scheduled.
	// Otherwise, get the original priority the job was submitted with.
	priority, ok := nodeDb.GetScheduledAtPriority(jctx.JobId)
	if !ok {
		priority = jctx.Job.PriorityClass().Priority
	}
	pctx := &context.PodSchedulingContext{
		Created:                  time.Now(),
		ScheduledAtPriority:      priority,
		PreemptedAtPriority:      internaltypes.MinPriority,
		NumNodes:                 int(nodeDb.numNodes),
		NumExcludedNodesByReason: make(map[string]int),
	}
	originalNumberOfTolerations := len(jctx.AdditionalTolerations)
	jctx.AdditionalTolerations = append(jctx.AdditionalTolerations, nodeDb.TolerationsForJob(jctx.Job)...)
	jctx.PodSchedulingContext = pctx

	// For pods that failed to schedule, add an exclusion reason for implicitly excluded nodes.
	defer func() {
		if pctx.NodeId != "" {
			return
		}
		// Remove added tolerations if not scheduled
		jctx.AdditionalTolerations = jctx.AdditionalTolerations[:originalNumberOfTolerations]
		numExplicitlyExcludedNodes := 0
		for _, count := range pctx.NumExcludedNodesByReason {
			numExplicitlyExcludedNodes += count
		}
		numImplicitlyExcludedNodes := pctx.NumNodes - numExplicitlyExcludedNodes
		if numImplicitlyExcludedNodes > 0 {
			pctx.NumExcludedNodesByReason[PodRequirementsNotMetReasonInsufficientResources] += numImplicitlyExcludedNodes
		}
	}()

	// If the nodeIdLabel selector is set, consider only that node.
	if nodeId := jctx.GetAssignedNodeId(); nodeId != "" {
		if it, err := txn.Get(NodesTable, IdIndex, nodeId); err != nil {
			return nil, nil, errors.WithStack(err)
		} else {
			if node, err := nodeDb.selectNodeForPodWithItAtPriority(it, jctx, priority, true, false); err != nil {
				return nil, nil, err
			} else {
				jctx.PodSchedulingContext.SchedulingMethod = context.Rescheduled
				return node, nil, nil
			}
		}
	}

	for _, resourceName := range nodeDb.disallowedJobResources {
		if jctx.KubernetesResourceRequirements.GetRawByNameZeroIfMissing(resourceName) > 0 {
			pctx.NumExcludedNodesByReason[disallowedResourceRequested] = int(nodeDb.numNodes)
			return nil, nil, nil
		}
	}

	if !nodeDb.disableHomeScheduling {
		node, preemptedJobs, err := nodeDb.selectNodeForJobWithTxnAtPriority(txn, jctx)
		if err != nil {
			return nil, nil, err
		}
		if node != nil {
			return node, preemptedJobs, nil
		}
	}

	awaySchedulingDisabled := nodeDb.disableAwayScheduling || (jctx.Job.IsInGang() && nodeDb.disableGangAwayScheduling)
	if !awaySchedulingDisabled {
		for _, awayNodeType := range priorityClass.AwayNodeTypes {
			node, preemptedJobs, err := nodeDb.selectNodeForJobWithTxnAndAwayNodeType(txn, jctx, awayNodeType)
			if err != nil {
				return nil, nil, err
			}
			if node != nil {
				pctx.WellKnownNodeTypeName = awayNodeType.WellKnownNodeTypeName
				pctx.ScheduledAway = true
				return node, preemptedJobs, nil
			}
		}
	}

	return nil, nil, nil
}

// CrossPoolPlacementAllowed reports whether job may be placed on a node of nodePool.
func (nodeDb *NodeDb) CrossPoolPlacementAllowed(nodePool string, job *jobdb.Job) bool {
	return nodeDb.crossPoolScheduling.PlacementAllowed(nodePool, job)
}

// TolerationsForJob returns, as a new slice, the tolerations NodeDb adds to job wherever it is placed:
// the default tolerations, then any cross-pool tolerations.
func (nodeDb *NodeDb) TolerationsForJob(job *jobdb.Job) []v1.Toleration {
	return slices.Concatenate(nodeDb.defaultTolerations, nodeDb.crossPoolScheduling.TolerationsFor(job))
}

func matchesCondition(conditions []types.AwayNodeTypeCondition, jobResources internaltypes.ResourceList) bool {
	for _, c := range conditions {
		jobVal := jobResources.GetByNameZeroIfMissing(c.Resource)
		jobResource := jobVal.Value()
		value := c.Value.Value()

		switch c.Operator {
		case types.AwayNodeTypeConditionOpGreaterThan:
			return jobResource > value
		case types.AwayNodeTypeConditionOpLessThan:
			return jobResource < value
		case types.AwayNodeTypeConditionOpEqual:
			return jobResource == value
		}
	}
	return true
}

func (nodeDb *NodeDb) getEffectiveAwayNodeTaints(awayNodeType types.AwayNodeType, job *jobdb.Job) ([]v1.Taint, error) {
	var taints []v1.Taint

	if awayNodeType.WellKnownNodeTypeName != "" {
		wellKnownNodeType, exists := nodeDb.wellKnownNodeTypes[awayNodeType.WellKnownNodeTypeName]
		if !exists {
			return nil, fmt.Errorf("unknown well-known node type %s; must be in %v", awayNodeType.WellKnownNodeTypeName, nodeDb.wellKnownNodeTypes)
		}

		taints = append(taints, wellKnownNodeType.Taints...)
	}

	for _, nodeTypes := range awayNodeType.NodeTypes {
		wellKnownNodeType, exists := nodeDb.wellKnownNodeTypes[nodeTypes.Name]
		if !exists {
			return nil, fmt.Errorf("unknown well-known node type %s; must be in %v", nodeTypes.Name, nodeDb.wellKnownNodeTypes)
		}
		if !matchesCondition(nodeTypes.Conditions, job.AllResourceRequirements()) {
			continue
		}

		taints = append(taints, wellKnownNodeType.Taints...)
	}

	return taints, nil
}

func (nodeDb *NodeDb) selectNodeForJobWithTxnAndAwayNodeType(
	txn *memdb.Txn,
	jctx *context.JobSchedulingContext,
	awayNodeType types.AwayNodeType,
) (*internaltypes.Node, []*JobPreemptionInfo, error) {
	var node *internaltypes.Node
	var preemptedJobs []*JobPreemptionInfo
	var err error
	// Save the number of additional tolerations that the job originally had; we
	// use this value to restore the slice of additional toleration at the end
	// of each loop iteration.
	numAdditionalTolerations := len(jctx.AdditionalTolerations)
	defer func() {
		// If we successfully scheduled the job on a node of this away node
		// type, keep the additional tolerations; the scheduler will add them to
		// the pod requirements overlay for the resulting run.
		if node != nil {
			return
		}
		jctx.AdditionalTolerations = jctx.AdditionalTolerations[:numAdditionalTolerations]
	}()

	awayNodeTaints, err := nodeDb.getEffectiveAwayNodeTaints(awayNodeType, jctx.Job)
	if err != nil {
		return nil, nil, err
	}
	if len(awayNodeTaints) == 0 {
		// No extra taints to tolerate will mean no extra scheduling capability
		return nil, nil, nil
	}

	if needed := len(awayNodeTaints); cap(jctx.AdditionalTolerations)-len(jctx.AdditionalTolerations) < needed {
		grown := make([]v1.Toleration, len(jctx.AdditionalTolerations), len(jctx.AdditionalTolerations)+needed)
		copy(grown, jctx.AdditionalTolerations)
		jctx.AdditionalTolerations = grown
	}
	for _, taint := range awayNodeTaints {
		toleration := v1.Toleration{Key: taint.Key, Effect: taint.Effect}
		if taint.Value == configuration.WildCardWellKnownNodeTypeValue {
			toleration.Operator = v1.TolerationOpExists
		} else {
			toleration.Value = taint.Value
		}

		jctx.AdditionalTolerations = append(jctx.AdditionalTolerations, toleration)
	}

	jctx.PodSchedulingContext.ScheduledAtPriority = awayNodeType.Priority
	node, preemptedJobs, err = nodeDb.selectNodeForJobWithTxnAtPriority(txn, jctx)
	return node, preemptedJobs, err
}

func (nodeDb *NodeDb) selectNodeForJobWithTxnAtPriority(
	txn *memdb.Txn,
	jctx *context.JobSchedulingContext,
) (*internaltypes.Node, []*JobPreemptionInfo, error) {
	pctx := jctx.PodSchedulingContext

	matchingNodeTypeIds, numExcludedNodesByReason, err := nodeDb.NodeTypesMatchingJob(jctx)
	if err != nil {
		return nil, nil, err
	}

	// Try scheduling at evictedPriority. If this succeeds, no preemption is necessary.
	pctx.NumExcludedNodesByReason = maps.Clone(numExcludedNodesByReason)
	if node, err := nodeDb.selectNodeForPodAtPriority(txn, jctx, matchingNodeTypeIds, internaltypes.EvictedPriority, false); err != nil {
		return nil, nil, err
	} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
		return nil, nil, err
	} else if node != nil {
		pctx.SchedulingMethod = context.ScheduledWithoutPreemption
		return node, nil, nil
	}

	// Try scheduling at the job priority. If this fails, scheduling is impossible and we return.
	// This is an optimisation to avoid looking for preemption targets for unschedulable jobs.
	pctx.NumExcludedNodesByReason = maps.Clone(numExcludedNodesByReason)
	if node, err := nodeDb.selectNodeForPodAtPriority(txn, jctx, matchingNodeTypeIds, pctx.ScheduledAtPriority, false); err != nil {
		return nil, nil, err
	} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
		return nil, nil, err
	} else if node == nil {
		return nil, nil, nil
	}
	pctx.NodeId = ""
	pctx.PreemptedAtPriority = internaltypes.MinPriority

	if nodeDb.urgencyBeforeFairsharePreemption {
		// Schedule by kicking off jobs currently bound to a node.
		// This method does not respect fairness when choosing on which node to schedule the job.
		if !nodeDb.disableUrgencyScheduling {
			if node, err := nodeDb.selectNodeForJobWithUrgencyPreemption(txn, jctx, matchingNodeTypeIds); err != nil {
				return nil, nil, err
			} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
				return nil, nil, err
			} else if node != nil {
				pctx.SchedulingMethod = context.ScheduledWithUrgencyBasedPreemption
				return node, nil, nil
			}
		}

		pctx.NodeId = ""
		pctx.PreemptedAtPriority = internaltypes.MinPriority

		// Schedule by preventing evicted jobs from being re-scheduled.
		// This method respect fairness by preventing from re-scheduling jobs that appear as far back in the total order as possible.
		if !nodeDb.disableFairshareScheduling {
			if node, schedulingType, preemptedJobs, err := nodeDb.selectNodeForJobWithFairPreemption(txn, jctx); err != nil {
				return nil, nil, err
			} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
				return nil, nil, err
			} else if node != nil {
				schedulingMethod := context.ScheduledWithFairSharePreemption
				if schedulingType != nil {
					schedulingMethod = *schedulingType
				}
				pctx.SchedulingMethod = schedulingMethod
				return node, preemptedJobs, nil
			}
		}
	} else {
		// Schedule by preventing evicted jobs from being re-scheduled.
		// This method respect fairness by preventing from re-scheduling jobs that appear as far back in the total order as possible.
		if !nodeDb.disableFairshareScheduling {
			if node, schedulingType, preemptedJobs, err := nodeDb.selectNodeForJobWithFairPreemption(txn, jctx); err != nil {
				return nil, nil, err
			} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
				return nil, nil, err
			} else if node != nil {
				schedulingMethod := context.ScheduledWithFairSharePreemption
				if schedulingType != nil {
					schedulingMethod = *schedulingType
				}
				pctx.SchedulingMethod = schedulingMethod
				return node, preemptedJobs, nil
			}
		}

		pctx.NodeId = ""
		pctx.PreemptedAtPriority = internaltypes.MinPriority

		// Schedule by kicking off jobs currently bound to a node.
		// This method does not respect fairness when choosing on which node to schedule the job.
		if !nodeDb.disableUrgencyScheduling {
			if node, err := nodeDb.selectNodeForJobWithUrgencyPreemption(txn, jctx, matchingNodeTypeIds); err != nil {
				return nil, nil, err
			} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
				return nil, nil, err
			} else if node != nil {
				pctx.SchedulingMethod = context.ScheduledWithUrgencyBasedPreemption
				return node, nil, nil
			}
		}
	}

	return nil, nil, nil
}

func assertPodSchedulingContextNode(pctx *context.PodSchedulingContext, node *internaltypes.Node) error {
	if node != nil {
		if pctx.NodeId == "" {
			return errors.New("pctx.NodeId not set")
		}
		if node.GetId() != pctx.NodeId {
			return errors.Errorf("pctx.NodeId %s does not match node.Id %s", pctx.NodeId, node.GetId())
		}
	} else if pctx.NodeId != "" {
		return errors.New("pctx.NodeId is set, but no node was returned")
	}
	return nil
}

func (nodeDb *NodeDb) selectNodeForJobWithUrgencyPreemption(
	txn *memdb.Txn,
	jctx *context.JobSchedulingContext,
	matchingNodeTypeIds []uint64,
) (*internaltypes.Node, error) {
	pctx := jctx.PodSchedulingContext
	numExcludedNodesByReason := pctx.NumExcludedNodesByReason
	for _, priority := range nodeDb.nodeDbPriorities {
		if priority == internaltypes.EvictedPriority {
			// We already tried scheduling at evictedPriority above.
			continue
		}

		// Using pctx.ScheduledAtPriority instead of jctx.PodRequirements.Priority,
		// since the pctx.ScheduledAtPriority may differ, e.g., in case of home-away scheduling.
		if priority > pctx.ScheduledAtPriority {
			break
		}

		// Reset NumExcludedNodesByReason to avoid double-counting nodes
		// (since we may consider all nodes at each priority).
		pctx.NumExcludedNodesByReason = maps.Clone(numExcludedNodesByReason)

		// Try to find a node at this priority.
		if node, err := nodeDb.selectNodeForPodAtPriority(txn, jctx, matchingNodeTypeIds, priority, nodeDb.urgencyBeforeFairsharePreemption); err != nil {
			return nil, err
		} else if err := assertPodSchedulingContextNode(pctx, node); err != nil {
			return nil, err
		} else if node != nil {
			return node, nil
		}
	}
	return nil, nil
}

func (nodeDb *NodeDb) selectNodeForPodAtPriority(
	txn *memdb.Txn,
	jctx *context.JobSchedulingContext,
	matchingNodeTypeIds []uint64,
	priority int32,
	urgency bool,
) (*internaltypes.Node, error) {
	indexResourceRequests := make([]int64, len(nodeDb.indexedResources))
	for i, t := range nodeDb.indexedResources {
		indexResourceRequests[i] = jctx.KubernetesResourceRequirements.GetRawByNameZeroIfMissing(t)
	}

	indexNameByPriority := nodeDb.indexNameByPriority
	keyIndexByPriority := nodeDb.keyIndexByPriority
	if urgency {
		indexNameByPriority = nodeDb.urgencyIndexNameByPriority
		keyIndexByPriority = nodeDb.urgencyKeyIndexByPriority
	}

	indexName, ok := indexNameByPriority[priority]
	if !ok {
		return nil, errors.Errorf("no index for priority %d; must be in %v", priority, indexNameByPriority)
	}
	keyIndex, ok := keyIndexByPriority[priority]
	if !ok {
		return nil, errors.Errorf("no key index for priority %d; must be in %v", priority, keyIndexByPriority)
	}
	it, err := NewNodeTypesIterator(
		txn,
		matchingNodeTypeIds,
		indexName,
		priority,
		keyIndex,
		nodeDb.indexedResources,
		indexResourceRequests,
		nodeDb.indexedResourceResolution,
		urgency,
	)
	if err != nil {
		return nil, err
	}

	if node, err := nodeDb.selectNodeForPodWithItAtPriority(it, jctx, priority, false, urgency); err != nil {
		return nil, err
	} else if node != nil {
		return node, nil
	}

	return nil, nil
}

func (nodeDb *NodeDb) selectNodeForPodWithItAtPriority(
	it memdb.ResultIterator,
	jctx *context.JobSchedulingContext,
	priority int32,
	onlyCheckDynamicRequirements bool,
	urgency bool,
) (*internaltypes.Node, error) {
	var selectedNode *internaltypes.Node
	for obj := it.Next(); obj != nil; obj = it.Next() {
		node := obj.(*internaltypes.Node)
		if node == nil {
			return nil, nil
		}

		// Node types already exclude other pools' nodes for non-eligible jobs; this covers the assigned-node path.
		if !nodeDb.CrossPoolPlacementAllowed(node.GetPool(), jctx.Job) {
			jctx.PodSchedulingContext.NumExcludedNodesByReason[notEligibleForCrossPoolScheduling] += 1
			continue
		}

		var matches bool
		var reason PodRequirementsNotMetReason
		var err error
		if onlyCheckDynamicRequirements {
			// Always reschedule jobs onto overallocated nodes
			// Otherwise we may preempt jobs because the resources have unexpectedly reduced momentarily
			//  which can happen for a variety of reasons with external resources (i.e gpu-operator restart blips the gpu count to 0)
			// It should be safe as the nodes are also unschedulable, so no new resource should get scheduled there
			if node.IsUnschedulable() && node.IsOverAllocated() {
				matches = true
			} else if urgency {
				matches, reason = DynamicJobRequirementsMet(node.AllocatableAtPriorityNoEviction(priority), jctx)
			} else {
				matches, reason = DynamicJobRequirementsMet(node.AllocatableAtPriority(priority), jctx)
			}
		} else if urgency {
			matches, reason, err = JobRequirementsMetForView(node, node.AllocatableAtPriorityNoEviction(priority), jctx)
		} else {
			matches, reason, err = JobRequirementsMet(node, priority, jctx)
		}
		if err != nil {
			return nil, err
		}

		if matches {
			selectedNode = node
			break
		} else {
			s := nodeDb.stringFromPodRequirementsNotMetReason(reason)
			jctx.PodSchedulingContext.NumExcludedNodesByReason[s] += 1
		}
	}

	if selectedNode != nil {
		jctx.PodSchedulingContext.NodeId = selectedNode.GetId()
		jctx.PodSchedulingContext.PreemptedAtPriority = priority
	}
	return selectedNode, nil
}

// selectNodeForJobWithFairPreemption returns a node onto which the provided job could be scheduled, or nil if none can be found.
// Specifically, it returns the node for which scheduling would result in the most "fair" preemptions.
//
// It does this by considering all evicted jobs in the reverse order they would be scheduled in and preventing
// from being re-scheduled the jobs that would be scheduled last.
func (nodeDb *NodeDb) selectNodeForJobWithFairPreemption(txn *memdb.Txn, jctx *context.JobSchedulingContext) (*internaltypes.Node, *context.SchedulingType, []*JobPreemptionInfo, error) {
	type consideredNode struct {
		node                     *internaltypes.Node
		availableResource        internaltypes.ResourceList
		evictedJobs              []*EvictedJobSchedulingContext
		staticRequirementsNotMet bool
	}

	pctx := jctx.PodSchedulingContext

	// Some jobs can only be scheduled using a mix of urgency and fairshare preemption,
	// however we may only use this mix if urgency preemption is enabled
	allowUrgencyPreemption := nodeDb.urgencyBeforeFairsharePreemption && !nodeDb.disableUrgencyScheduling

	var selectedNode *internaltypes.Node
	var schedulingType *context.SchedulingType
	var preemptedJobs []*JobPreemptionInfo
	nodesById := make(map[string]*consideredNode)
	it, err := txn.ReverseLowerBound(EvictedJobsTable, IndexIndex, math.MaxInt)
	if err != nil {
		return nil, nil, nil, errors.WithStack(err)
	}
	maxPriority := internaltypes.MinPriority
	for obj := it.Next(); obj != nil && selectedNode == nil; obj = it.Next() {
		evictedJobSchedulingContext := obj.(*EvictedJobSchedulingContext)
		evictedJctx := evictedJobSchedulingContext.JobSchedulingContext

		evictedJobSchedulingPriority, ok := nodeDb.GetScheduledAtPriority(evictedJctx.JobId)
		if !ok {
			return nil, nil, nil, errors.Errorf("evicted job %s does not have scheduled at priority set in nodedb", evictedJctx.JobId)
		}

		// Jobs should not preempt jobs with a higher priority, even via fairshare
		if evictedJobSchedulingPriority > jctx.PodSchedulingContext.ScheduledAtPriority {
			continue
		}

		nodeId := evictedJctx.GetAssignedNodeId()
		if nodeId == "" {
			return nil, nil, nil, errors.Errorf("evicted job %s does not have an assigned nodeId", evictedJctx.JobId)
		}

		node, ok := nodesById[nodeId]
		if !ok {
			nodeFromDb, err := nodeDb.GetNodeWithTxn(txn, nodeId)
			if err != nil {
				return nil, nil, nil, errors.WithStack(err)
			}
			availableResource := nodeFromDb.AllocatableAtPriority(internaltypes.EvictedPriority)
			if allowUrgencyPreemption {
				availableResource = nodeFromDb.AllocatableAtPriorityNoEviction(jctx.PodSchedulingContext.ScheduledAtPriority)
			}
			node = &consideredNode{
				node:                     nodeFromDb,
				availableResource:        availableResource,
				staticRequirementsNotMet: false,
				evictedJobs:              []*EvictedJobSchedulingContext{},
			}
			if !nodeDb.CrossPoolPlacementAllowed(nodeFromDb.GetPool(), jctx.Job) {
				node.staticRequirementsNotMet = true
				pctx.NumExcludedNodesByReason[notEligibleForCrossPoolScheduling] += 1
			}

			nodesById[nodeId] = node
		}

		if node.staticRequirementsNotMet {
			continue
		}

		// Evict job, update available resource
		if allowUrgencyPreemption {
			// Jobs with a lower priority will already have their resource accounted for above
			// We should only add extra capacity from jobs will not have been accounted for due to urgency preemption
			if evictedJobSchedulingPriority >= jctx.PodSchedulingContext.ScheduledAtPriority {
				node.availableResource = node.availableResource.Add(evictedJctx.KubernetesResourceRequirements)
			}
		} else {
			node.availableResource = node.availableResource.Add(evictedJctx.KubernetesResourceRequirements)
		}
		node.evictedJobs = append(node.evictedJobs, evictedJobSchedulingContext)

		dynamicRequirementsMet, _ := DynamicJobRequirementsMet(node.availableResource, jctx)
		if !dynamicRequirementsMet {
			continue
		}

		staticRequirementsMet, reason, err := StaticJobRequirementsMet(node.node, jctx)
		if err != nil {
			return nil, nil, nil, err
		}
		if !staticRequirementsMet {
			node.staticRequirementsNotMet = true
			s := nodeDb.stringFromPodRequirementsNotMetReason(reason)
			pctx.NumExcludedNodesByReason[s] += 1
			continue
		}

		nodeCopy := node.node.DeepCopyNilKeys()
		fairShareResourcePreempted := node.node.AllocatableAtPriority(internaltypes.EvictedPriority)
		for _, job := range node.evictedJobs {
			jobId := job.JobSchedulingContext.JobId
			priority, ok := nodeDb.GetScheduledAtPriority(jobId)
			if !ok {
				priority = job.JobSchedulingContext.Job.PriorityClass().Priority
			}

			// Remove preempted job from node
			if err = nodeCopy.RemoveJob(job.JobSchedulingContext.Job); err != nil {
				return nil, nil, nil, err
			}
			// Remove preempted job from list of evicted jobs
			if err := txn.Delete(EvictedJobsTable, job); err != nil {
				return nil, nil, nil, errors.WithStack(err)
			}

			if priority > maxPriority {
				maxPriority = priority
			}
			preemptedJobs = append(preemptedJobs, &JobPreemptionInfo{
				PreemptedJob:      job.JobSchedulingContext,
				PreemptionDetails: &context.PreemptionDetails{PreemptingJob: jctx.Job},
			})
			fairShareResourcePreempted = fairShareResourcePreempted.Add(job.JobSchedulingContext.KubernetesResourceRequirements)
		}

		selectedNode = nodeCopy
		pctx.NodeId = selectedNode.GetId()
		pctx.PreemptedAtPriority = maxPriority

		fairShareOnly, _ := DynamicJobRequirementsMet(fairShareResourcePreempted, jctx)

		if fairShareOnly {
			schedulingType = new(context.ScheduledWithFairSharePreemption)
		} else {
			schedulingType = new(context.ScheduledWithFairShareAndUrgencyPreemption)
		}
	}

	return selectedNode, schedulingType, preemptedJobs, nil
}

// BindJobToNode returns a copy of node with job bound to it.
func (nodeDb *NodeDb) BindJobToNode(node *internaltypes.Node, job *jobdb.Job, priority int32) (*internaltypes.Node, error) {
	node = node.DeepCopyNilKeys()
	if err := nodeDb.bindJobToNodeInPlace(node, job, priority); err != nil {
		return nil, err
	}
	return node, nil
}

// BindJobToNode returns a copy of node with job bound to it.
func (nodeDb *NodeDb) bindJobToNodeInPlace(node *internaltypes.Node, job *jobdb.Job, priority int32) error {
	if nodeDb.crossPoolScheduling.BindsAtCrossPoolPriority(job) {
		// Cross-pool jobs are accounted at CrossPoolPriority so any home job can
		// urgency-preempt them first, regardless of their configured away priority.
		priority = internaltypes.CrossPoolPriority
	}
	err := node.AddJob(job, priorityCutoffFor(job, priority))
	if err != nil {
		return err
	}
	nodeDb.scheduledAtPriorityByJobId[job.Id()] = priority
	return nil
}

// EvictJobsFromNode returns a copy of node with all elements of jobs for which jobFilter returns
// true evicted from it, together with a slice containing exactly those jobs.
//
// Specifically:
//
//   - The jobs that jobFilter returns true for are marked as evicted on the node.
//   - Within AllocatableByPriorityAndResource, the resources allocated to these jobs are moved from
//     the jobs' priorities to evictedPriority; they are not subtracted from AllocatedByJobId and
//     AllocatedByQueue.
func (nodeDb *NodeDb) EvictJobsFromNode(
	jobs []*jobdb.Job,
	node *internaltypes.Node,
) (*internaltypes.Node, error) {
	node = node.DeepCopyNilKeys()
	for _, job := range jobs {
		_, ok := nodeDb.GetScheduledAtPriority(job.Id())
		if !ok {
			return nil, errors.Errorf("job %s not mapped to a priority", job.Id())
		}
		if err := node.EvictJob(job); err != nil {
			return nil, err
		}
	}
	return node, nil
}

// UnbindJobsFromNode returns a node with all elements of jobs unbound from it.
func (nodeDb *NodeDb) UnbindJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	node = node.DeepCopyNilKeys()
	for _, job := range jobs {
		if err := node.RemoveJob(job); err != nil {
			return nil, err
		}
	}
	return node, nil
}

// UnbindJobFromNode returns a copy of node with job unbound from it.
func (nodeDb *NodeDb) UnbindJobFromNode(job *jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	node = node.DeepCopyNilKeys()
	if err := node.RemoveJob(job); err != nil {
		return nil, err
	}
	return node, nil
}

// NodeTypesMatchingJob returns a slice with all node types a pod could be scheduled on.
// It also returns the number of nodes excluded by reason for exclusion.
func (nodeDb *NodeDb) NodeTypesMatchingJob(jctx *context.JobSchedulingContext) ([]uint64, map[string]int, error) {
	matchingNodeTypeIds := make([]uint64, 0, len(nodeDb.nodeTypes))
	numExcludedNodesByReason := make(map[string]int)
	for _, nodeType := range nodeDb.nodeTypes {
		if !nodeDb.CrossPoolPlacementAllowed(nodeType.GetPool(), jctx.Job) {
			numExcludedNodesByReason[notEligibleForCrossPoolScheduling] += nodeDb.numNodesByNodeType[nodeType.GetId()]
			continue
		}
		matches, reason := NodeTypeJobRequirementsMet(nodeType, jctx)
		if matches {
			matchingNodeTypeIds = append(matchingNodeTypeIds, nodeType.GetId())
		} else if reason != nil {
			s := nodeDb.stringFromPodRequirementsNotMetReason(reason)
			numExcludedNodesByReason[s] += nodeDb.numNodesByNodeType[nodeType.GetId()]
		} else {
			numExcludedNodesByReason[PodRequirementsNotMetReasonUnknown] += nodeDb.numNodesByNodeType[nodeType.GetId()]
		}
	}
	return matchingNodeTypeIds, numExcludedNodesByReason, nil
}

func (nodeDb *NodeDb) UpsertMany(nodes []*internaltypes.Node) error {
	txn := nodeDb.db.Txn(true)
	defer txn.Abort()
	if err := nodeDb.UpsertManyWithTxn(txn, nodes); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

func (nodeDb *NodeDb) UpsertManyWithTxn(txn *memdb.Txn, nodes []*internaltypes.Node) error {
	for _, node := range nodes {
		if err := nodeDb.UpsertWithTxn(txn, node); err != nil {
			return err
		}
	}
	return nil
}

func (nodeDb *NodeDb) Upsert(node *internaltypes.Node) error {
	txn := nodeDb.Txn(true)
	defer txn.Abort()
	if err := nodeDb.UpsertWithTxn(txn, node); err != nil {
		return err
	}
	txn.Commit()
	return nil
}

func (nodeDb *NodeDb) UpsertWithTxn(txn *memdb.Txn, node *internaltypes.Node) error {
	keys := make([][]byte, 2*nodeDb.numPriorities)
	for i, p := range nodeDb.nodeDbPriorities {
		keys[i] = nodeDb.nodeDbKey(keys[i], node.GetNodeTypeId(), node.AllocatableAtPriority(p), node.GetIndex())
		if !nodeDb.urgencyBeforeFairsharePreemption {
			// Nothing reads the urgency indexes, so leave their keys nil and let
			// NodeIndex.FromObject omit this node from them entirely.
			continue
		}
		urgencyKeyIndex := nodeDb.numPriorities + i
		keys[urgencyKeyIndex] = nodeDb.nodeDbKey(keys[urgencyKeyIndex], node.GetNodeTypeId(), node.AllocatableAtPriorityNoEviction(p), node.GetIndex())
	}
	node.Keys = keys

	if err := txn.Insert(NodesTable, node); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func (nodeDb *NodeDb) AddEvictedJobSchedulingContextWithTxn(txn *memdb.Txn, index int, jctx *context.JobSchedulingContext) error {
	if it, err := txn.Get(EvictedJobsTable, IdIndex, jctx.JobId); err != nil {
		return errors.WithStack(err)
	} else if obj := it.Next(); obj != nil {
		return errors.Errorf("tried to insert evicted job %s with duplicate index %d", jctx.JobId, index)
	}
	if err := txn.Insert(EvictedJobsTable, &EvictedJobSchedulingContext{JobId: jctx.JobId, Index: index, JobSchedulingContext: jctx}); err != nil {
		return errors.WithStack(err)
	}
	return nil
}

func nodeDbSchema(priorities []int32, resources []string) (*memdb.DBSchema, map[int32]string, map[int32]int, map[int32]string, map[int32]int) {
	nodesTable, indexNameByPriority, keyIndexByPriority, urgencyIndexNameByPriority, urgencyKeyIndexByPriority := nodesTableSchema(priorities)
	evictionsTable := evictionsTableSchema()
	return &memdb.DBSchema{
		Tables: map[string]*memdb.TableSchema{
			nodesTable.Name:     nodesTable,
			evictionsTable.Name: evictionsTable,
		},
	}, indexNameByPriority, keyIndexByPriority, urgencyIndexNameByPriority, urgencyKeyIndexByPriority
}

func nodesTableSchema(priorities []int32) (*memdb.TableSchema, map[int32]string, map[int32]int, map[int32]string, map[int32]int) {
	n := len(priorities)
	indexes := make(map[string]*memdb.IndexSchema, 2*n+1)
	indexes[IdIndex] = &memdb.IndexSchema{
		Name:    IdIndex,
		Unique:  true,
		Indexer: createNodeIdIndex(),
	}

	indexNameByPriority := make(map[int32]string, n)
	keyIndexByPriority := make(map[int32]int, n)
	urgencyIndexNameByPriority := make(map[int32]string, n)
	urgencyKeyIndexByPriority := make(map[int32]int, n)

	for i, priority := range priorities {
		name := nodeIndexName(i)
		indexNameByPriority[priority] = name
		keyIndexByPriority[priority] = i
		indexes[name] = &memdb.IndexSchema{
			Name:    name,
			Unique:  true,
			Indexer: &NodeIndex{KeyIndex: i},
		}

		urgencyKeyIndex := n + i
		urgencyName := nodeIndexName(urgencyKeyIndex)
		urgencyIndexNameByPriority[priority] = urgencyName
		urgencyKeyIndexByPriority[priority] = urgencyKeyIndex
		indexes[urgencyName] = &memdb.IndexSchema{
			Name:         urgencyName,
			Unique:       true,
			AllowMissing: true,
			Indexer:      &NodeIndex{KeyIndex: urgencyKeyIndex, Urgency: true},
		}
	}
	return &memdb.TableSchema{
		Name:    NodesTable,
		Indexes: indexes,
	}, indexNameByPriority, keyIndexByPriority, urgencyIndexNameByPriority, urgencyKeyIndexByPriority
}

func evictionsTableSchema() *memdb.TableSchema {
	return &memdb.TableSchema{
		Name: EvictedJobsTable,
		Indexes: map[string]*memdb.IndexSchema{
			IdIndex: {
				Name:    IdIndex,
				Unique:  true,
				Indexer: &memdb.StringFieldIndex{Field: "JobId"},
			},
			IndexIndex: {
				Name:    IndexIndex,
				Unique:  true,
				Indexer: &memdb.IntFieldIndex{Field: "Index"},
			},
			// Non-unique index of gang members by gang key (queue, gang id).
			// Used to find active members of a gang
			GangKeyIndex: {
				Name:         GangKeyIndex,
				Unique:       false,
				AllowMissing: true,
				Indexer:      createGangKeyIndex(),
			},
		},
	}
}

func nodeIndexName(keyIndex int) string {
	return fmt.Sprintf("%d", keyIndex)
}

// stringFromPodRequirementsNotMetReason returns the string representation of reason,
// using a cache to avoid allocating new strings when possible.
func (nodeDb *NodeDb) stringFromPodRequirementsNotMetReason(reason PodRequirementsNotMetReason) string {
	h := reason.Sum64()
	if s, ok := nodeDb.podRequirementsNotMetReasonStringCache[h]; ok {
		return s
	} else {
		s := reason.String()
		nodeDb.podRequirementsNotMetReasonStringCache[h] = s
		return s
	}
}

// nodeDbKey returns the index key for a particular node.
// Allocatable resources are rounded down to the closest multiple of nodeDb.indexedResourceResolution.
// This improves efficiency by reducing the number of distinct values in the index.
func (nodeDb *NodeDb) nodeDbKey(out []byte, nodeTypeId uint64, allocatable internaltypes.ResourceList, nodeIndex uint64) []byte {
	return RoundedNodeIndexKeyFromResourceList(
		out,
		nodeTypeId,
		nodeDb.indexedResources,
		nodeDb.indexedResourceResolution,
		allocatable,
		nodeIndex,
	)
}

// cutoffJob is the subset of a job needed to determine its priority cutoff.
type cutoffJob interface {
	PriorityClass() types.PriorityClass
	Stopping() bool
}

// nonPreemptibleCutoff is a sentinel value (not a real priority) passed to the
// Node's accounting methods to deduct at every priority bucket.
const nonPreemptibleCutoff = math.MaxInt32

// priorityCutoffFor returns the cutoff to use when updating a node's
// AllocatableByPriority for a job. Preemptible jobs use their scheduled priority;
// non-preemptible jobs use nonPreemptibleCutoff so their resources are deducted at
// every real priority. Without this, a higher-priority job could over-pack a node
// already saturated by non-preemptible incumbents, since both the rebalance and
// oversubscribed evictors refuse to evict non-preemptible jobs.
func priorityCutoffFor(job cutoffJob, scheduledPriority int32) int32 {
	// The scheduler does not preempt a job again while it waits for its pod to stop. The job holds
	// its resources at every priority until the pod stops.
	if job.PriorityClass().Preemptible && !job.Stopping() {
		return scheduledPriority
	}
	return nonPreemptibleCutoff
}
