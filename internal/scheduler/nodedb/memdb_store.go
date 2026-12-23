package nodedb

import (
	"fmt"
	"math"

	"github.com/hashicorp/go-memdb"
	"github.com/pkg/errors"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
)

// This file holds the go-memdb implementation of nodeStore (see interface.go): the store, its txn and cursor, and
// the memdb schema and indexes.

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

// memdbStore is the go-memdb backed nodeStore.
type memdbStore struct {
	db *memdb.MemDB
}

func newMemdbStore(numKeyIndexes int) (*memdbStore, error) {
	db, err := memdb.NewMemDB(nodeDbSchema(numKeyIndexes))
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return &memdbStore{db: db}, nil
}

func (s *memdbStore) readTxn() storeTxn {
	return &memdbStoreTxn{Txn: s.db.Txn(false)}
}

func (s *memdbStore) writeTxn() storeTxn {
	return &memdbStoreTxn{Txn: s.db.Txn(true)}
}

// memdbStoreTxn is memdbStore's storeTxn. It embeds the memdb txn, which provides Commit and Abort.
type memdbStoreTxn struct {
	*memdb.Txn
}

func (t *memdbStoreTxn) GetNode(id string) (*internaltypes.Node, error) {
	obj, err := t.First(NodesTable, IdIndex, id)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if obj == nil {
		return nil, nil
	}
	return obj.(*internaltypes.Node), nil
}

func (t *memdbStoreTxn) GetNodes() ([]*internaltypes.Node, error) {
	it, err := t.Get(NodesTable, IdIndex)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var nodes []*internaltypes.Node
	for obj := it.Next(); obj != nil; obj = it.Next() {
		nodes = append(nodes, obj.(*internaltypes.Node))
	}
	return nodes, nil
}

func (t *memdbStoreTxn) LowerBoundNodes(keyIndex int, key []byte) (nodeCursor, error) {
	it, err := t.LowerBound(NodesTable, nodeIndexName(keyIndex), key)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return memdbNodeCursor{it: it}, nil
}

func (t *memdbStoreTxn) UpsertNode(node *internaltypes.Node) error {
	return errors.WithStack(t.Insert(NodesTable, node))
}

func (t *memdbStoreTxn) GetEvicted(jobId string) (*EvictedJobSchedulingContext, error) {
	obj, err := t.First(EvictedJobsTable, IdIndex, jobId)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	if obj == nil {
		return nil, nil
	}
	return obj.(*EvictedJobSchedulingContext), nil
}

func (t *memdbStoreTxn) InsertEvicted(evicted *EvictedJobSchedulingContext) error {
	return errors.WithStack(t.Insert(EvictedJobsTable, evicted))
}

func (t *memdbStoreTxn) DeleteEvicted(jobId string) error {
	err := t.Delete(EvictedJobsTable, &EvictedJobSchedulingContext{JobId: jobId})
	if err == memdb.ErrNotFound {
		return nil
	}
	return errors.WithStack(err)
}

func (t *memdbStoreTxn) ClearEvicted() error {
	_, err := t.DeleteAll(EvictedJobsTable, IdIndex)
	return errors.WithStack(err)
}

func (t *memdbStoreTxn) DescendEvicted(fn func(*EvictedJobSchedulingContext) bool) error {
	it, err := t.ReverseLowerBound(EvictedJobsTable, IndexIndex, math.MaxInt)
	if err != nil {
		return errors.WithStack(err)
	}
	for obj := it.Next(); obj != nil; obj = it.Next() {
		if !fn(obj.(*EvictedJobSchedulingContext)) {
			return nil
		}
	}
	return nil
}

func (t *memdbStoreTxn) EvictedByIndex() ([]*EvictedJobSchedulingContext, error) {
	it, err := t.Get(EvictedJobsTable, IndexIndex)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var evicted []*EvictedJobSchedulingContext
	for obj := it.Next(); obj != nil; obj = it.Next() {
		evicted = append(evicted, obj.(*EvictedJobSchedulingContext))
	}
	return evicted, nil
}

func (t *memdbStoreTxn) EvictedGangMembers(queue, gangId string) ([]*EvictedJobSchedulingContext, error) {
	it, err := t.Get(EvictedJobsTable, GangKeyIndex, queue, gangId)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	var members []*EvictedJobSchedulingContext
	for obj := it.Next(); obj != nil; obj = it.Next() {
		members = append(members, obj.(*EvictedJobSchedulingContext))
	}
	return members, nil
}

type memdbNodeCursor struct {
	it memdb.ResultIterator
}

func (c memdbNodeCursor) Next() *internaltypes.Node {
	obj := c.it.Next()
	if obj == nil {
		return nil
	}
	return obj.(*internaltypes.Node)
}

// NodeIndex is a memdb index for internaltypes.Node that returns node.Keys[KeyIndex].
type NodeIndex struct {
	KeyIndex int
}

// FromArgs computes the index key from a set of arguments.
// Takes a single argument resourceAmount of type []byte.
func (index *NodeIndex) FromArgs(args ...interface{}) ([]byte, error) {
	if len(args) != 1 {
		return nil, errors.New("must provide exactly one argument")
	}
	return args[0].([]byte), nil
}

// FromObject extracts the index key from a *Node. A nil key leaves the node out of the index.
func (index *NodeIndex) FromObject(raw interface{}) (bool, []byte, error) {
	node := raw.(*internaltypes.Node)
	key := node.Keys[index.KeyIndex]
	if key == nil {
		return false, nil, nil
	}
	return true, key, nil
}

func nodeDbSchema(numKeyIndexes int) *memdb.DBSchema {
	nodesTable := nodesTableSchema(numKeyIndexes)
	evictionsTable := evictionsTableSchema()
	return &memdb.DBSchema{
		Tables: map[string]*memdb.TableSchema{
			nodesTable.Name:     nodesTable,
			evictionsTable.Name: evictionsTable,
		},
	}
}

func nodesTableSchema(numKeyIndexes int) *memdb.TableSchema {
	indexes := make(map[string]*memdb.IndexSchema, numKeyIndexes+1)
	indexes[IdIndex] = &memdb.IndexSchema{
		Name:    IdIndex,
		Unique:  true,
		Indexer: createNodeIdIndex(),
	}
	for i := 0; i < numKeyIndexes; i++ {
		name := nodeIndexName(i)
		indexes[name] = &memdb.IndexSchema{
			Name:         name,
			Unique:       true,
			AllowMissing: true,
			Indexer:      &NodeIndex{KeyIndex: i},
		}
	}
	return &memdb.TableSchema{
		Name:    NodesTable,
		Indexes: indexes,
	}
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
