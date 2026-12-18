package nodedb

import (
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

// nodeDbTxn is NodeDb's ReadTxn and WriteTxn: a store txn bound to the NodeDb that created it.
//
// Note: the scheduled-at priority record (BindJobToNode/GetScheduledAtPriority) is held on
// NodeDb, not in the store, so it is not scoped to the txn: it is visible before Commit and
// survives Abort.
type nodeDbTxn struct {
	nodeDb *NodeDb
	txn    storeTxn
}

func (nodeDb *NodeDb) ReadTxn() ReadTxn {
	return &nodeDbTxn{nodeDb: nodeDb, txn: nodeDb.store.readTxn()}
}

func (nodeDb *NodeDb) WriteTxn() WriteTxn {
	return &nodeDbTxn{nodeDb: nodeDb, txn: nodeDb.store.writeTxn()}
}

func (t *nodeDbTxn) Commit() { t.txn.Commit() }
func (t *nodeDbTxn) Abort()  { t.txn.Abort() }

func (t *nodeDbTxn) GetNode(id string) (*internaltypes.Node, error) {
	return t.nodeDb.getNode(t.txn, id)
}

func (t *nodeDbTxn) GetNodes() ([]*internaltypes.Node, error) {
	return t.nodeDb.getNodes(t.txn)
}

func (t *nodeDbTxn) GetScheduledAtPriority(jobId string) (int32, bool) {
	return t.nodeDb.getScheduledAtPriority(jobId)
}

func (t *nodeDbTxn) Upsert(node *internaltypes.Node) error {
	return t.nodeDb.upsert(t.txn, node)
}

func (t *nodeDbTxn) UpsertMany(nodes []*internaltypes.Node) error {
	return t.nodeDb.upsertMany(t.txn, nodes)
}

func (t *nodeDbTxn) CreateAndInsertWithJobDbJobs(jobs []*jobdb.Job, node *internaltypes.Node) error {
	return t.nodeDb.createAndInsertWithJobDbJobs(t.txn, jobs, node)
}

func (t *nodeDbTxn) AddEvictedJobSchedulingContext(index int, jctx *context.JobSchedulingContext) error {
	return t.nodeDb.addEvictedJobSchedulingContext(t.txn, index, jctx)
}

func (t *nodeDbTxn) ClearEvictedJobs() error {
	return t.nodeDb.clearEvictedJobs(t.txn)
}

func (t *nodeDbTxn) BindJobToNode(node *internaltypes.Node, job *jobdb.Job, priority int32) (*internaltypes.Node, error) {
	return t.nodeDb.bindJobToNode(node, job, priority)
}

func (t *nodeDbTxn) EvictJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.evictJobsFromNode(jobs, node)
}

func (t *nodeDbTxn) UnbindJobFromNode(job *jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.unbindJobFromNode(job, node)
}

func (t *nodeDbTxn) UnbindJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.unbindJobsFromNode(jobs, node)
}

func (t *nodeDbTxn) ScheduleMany(gctx *context.GangSchedulingContext) (bool, []*JobPreemptionInfo, error) {
	return t.nodeDb.scheduleMany(t.txn, gctx)
}

func (t *nodeDbTxn) SelectNodeForJob(jctx *context.JobSchedulingContext) (*internaltypes.Node, []*JobPreemptionInfo, error) {
	return t.nodeDb.selectNodeForJob(t.txn, jctx)
}
