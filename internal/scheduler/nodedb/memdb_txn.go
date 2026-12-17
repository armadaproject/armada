package nodedb

import (
	"github.com/hashicorp/go-memdb"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

// memdbTxn is MemDbNodeDb's ReadTxn and WriteTxn: a go-memdb txn bound to the NodeDb that created it.
type memdbTxn struct {
	nodeDb *MemDbNodeDb
	txn    *memdb.Txn
}

func (nodeDb *MemDbNodeDb) ReadTxn() ReadTxn {
	return &memdbTxn{nodeDb: nodeDb, txn: nodeDb.db.Txn(false)}
}

func (nodeDb *MemDbNodeDb) WriteTxn() WriteTxn {
	return &memdbTxn{nodeDb: nodeDb, txn: nodeDb.db.Txn(true)}
}

func (t *memdbTxn) Commit() { t.txn.Commit() }
func (t *memdbTxn) Abort()  { t.txn.Abort() }

func (t *memdbTxn) GetNode(id string) (*internaltypes.Node, error) {
	return t.nodeDb.getNode(t.txn, id)
}

func (t *memdbTxn) GetNodes() ([]*internaltypes.Node, error) {
	return t.nodeDb.getNodes(t.txn)
}

func (t *memdbTxn) GetScheduledAtPriority(jobId string) (int32, bool) {
	return t.nodeDb.getScheduledAtPriority(jobId)
}

func (t *memdbTxn) Upsert(node *internaltypes.Node) error {
	return t.nodeDb.upsert(t.txn, node)
}

func (t *memdbTxn) UpsertMany(nodes []*internaltypes.Node) error {
	return t.nodeDb.upsertMany(t.txn, nodes)
}

func (t *memdbTxn) CreateAndInsertWithJobDbJobs(jobs []*jobdb.Job, node *internaltypes.Node) error {
	return t.nodeDb.createAndInsertWithJobDbJobs(t.txn, jobs, node)
}

func (t *memdbTxn) AddEvictedJobSchedulingContext(index int, jctx *context.JobSchedulingContext) error {
	return t.nodeDb.addEvictedJobSchedulingContext(t.txn, index, jctx)
}

func (t *memdbTxn) ClearEvictedJobs() error {
	return t.nodeDb.clearEvictedJobs(t.txn)
}

func (t *memdbTxn) BindJobToNode(node *internaltypes.Node, job *jobdb.Job, priority int32) (*internaltypes.Node, error) {
	return t.nodeDb.bindJobToNode(node, job, priority)
}

func (t *memdbTxn) EvictJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.evictJobsFromNode(jobs, node)
}

func (t *memdbTxn) UnbindJobFromNode(job *jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.unbindJobFromNode(job, node)
}

func (t *memdbTxn) UnbindJobsFromNode(jobs []*jobdb.Job, node *internaltypes.Node) (*internaltypes.Node, error) {
	return t.nodeDb.unbindJobsFromNode(jobs, node)
}

func (t *memdbTxn) ScheduleMany(gctx *context.GangSchedulingContext) (bool, []*JobPreemptionInfo, error) {
	return t.nodeDb.scheduleMany(t.txn, gctx)
}

func (t *memdbTxn) SelectNodeForJob(jctx *context.JobSchedulingContext) (*internaltypes.Node, []*JobPreemptionInfo, error) {
	return t.nodeDb.selectNodeForJob(t.txn, jctx)
}
