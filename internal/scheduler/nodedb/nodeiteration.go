package nodedb

import (
	"bytes"
	"container/heap"

	"github.com/pkg/errors"

	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
)

// candidateIterator yields the nodes to consider for a job, in the order they should be considered.
type candidateIterator interface {
	// NextNode returns the next node, or nil once there are none left.
	NextNode() (*internaltypes.Node, error)
}

// singleNodeIterator is a candidateIterator yielding just node, or nothing if node is nil.
type singleNodeIterator struct {
	node *internaltypes.Node
}

func (it *singleNodeIterator) NextNode() (*internaltypes.Node, error) {
	node := it.node
	it.node = nil
	return node, nil
}

// allocatableAtPriority returns the resource view the node's index keys were built from. The urgency
// indexes are keyed on the no-eviction view, so an iterator over them must read quantities from that
// same view: mixing the two makes the iterator's lower-bound seeks disagree with the key ordering,
// which can skip nodes that would have fit.
func allocatableAtPriority(node *internaltypes.Node, priority int32, urgency bool) internaltypes.ResourceList {
	if urgency {
		return node.AllocatableAtPriorityNoEviction(priority)
	}
	return node.AllocatableAtPriority(priority)
}

// NodeTypesIterator is an iterator over all nodes of the given nodeTypes
// with at least some specified amount of resources allocatable at a given priority.
// For example, all nodes of nodeType "foo" and "bar" with at least 2 cores and 1Gi memory allocatable at priority 2.
// Nodes are returned in sorted order, from least to most of the specified resource available.
type NodeTypesIterator struct {
	pq *nodeTypesIteratorPQ
}

func NewNodeTypesIterator(
	txn storeTxn,
	nodeTypeIds []uint64,
	priority int32,
	keyIndex int,
	indexedResources []string,
	indexedResourceRequests []int64,
	indexedResourceResolution []int64,
	urgency bool,
) (*NodeTypesIterator, error) {
	pq := &nodeTypesIteratorPQ{
		priority:         priority,
		urgency:          urgency,
		indexedResources: indexedResources,
		items:            make([]*nodeTypesIteratorPQItem, 0, len(nodeTypeIds)),
	}
	for _, nodeTypeId := range nodeTypeIds {
		it, err := NewNodeTypeIterator(
			txn,
			nodeTypeId,
			priority,
			keyIndex,
			indexedResources,
			indexedResourceRequests,
			indexedResourceResolution,
			urgency,
		)
		if err != nil {
			return nil, err
		}
		node, err := it.NextNode()
		if err != nil {
			return nil, err
		}
		if node == nil {
			continue
		}
		heap.Push(pq, &nodeTypesIteratorPQItem{
			node: node,
			it:   it,
		})
	}
	return &NodeTypesIterator{pq: pq}, nil
}

func (it *NodeTypesIterator) NextNode() (*internaltypes.Node, error) {
	if it.pq.Len() == 0 {
		return nil, nil
	}
	pqItem := heap.Pop(it.pq).(*nodeTypesIteratorPQItem)
	node := pqItem.node
	nextNode, err := pqItem.it.NextNode()
	if err != nil {
		return nil, err
	}
	if nextNode != nil {
		pqItem.node = nextNode
		heap.Push(it.pq, pqItem)
	}
	return node, nil
}

type nodeTypesIteratorPQ struct {
	priority         int32
	urgency          bool
	indexedResources []string
	items            []*nodeTypesIteratorPQItem
}

type nodeTypesIteratorPQItem struct {
	node *internaltypes.Node
	it   *NodeTypeIterator
	// The index of the item in the heap. Maintained by the heap.Interface methods.
	index int
}

func (pq *nodeTypesIteratorPQ) Len() int { return len(pq.items) }

func (pq *nodeTypesIteratorPQ) Less(i, j int) bool {
	return pq.less(pq.items[i].node, pq.items[j].node)
}

func (it *nodeTypesIteratorPQ) less(a, b *internaltypes.Node) bool {
	allocatableByPriorityA := allocatableAtPriority(a, it.priority, it.urgency)
	allocatableByPriorityB := allocatableAtPriority(b, it.priority, it.urgency)
	for _, t := range it.indexedResources {
		qa := allocatableByPriorityA.GetRawByNameZeroIfMissing(t)
		qb := allocatableByPriorityB.GetRawByNameZeroIfMissing(t)

		if qa < qb {
			return true
		} else if qa > qb {
			return false
		}
	}
	// Tie-break by id.
	return a.GetId() < b.GetId()
}

func (pq *nodeTypesIteratorPQ) Swap(i, j int) {
	pq.items[i], pq.items[j] = pq.items[j], pq.items[i]
	pq.items[i].index = i
	pq.items[j].index = j
}

func (pq *nodeTypesIteratorPQ) Push(x any) {
	n := len(pq.items)
	item := x.(*nodeTypesIteratorPQItem)
	item.index = n
	pq.items = append(pq.items, item)
}

func (pq *nodeTypesIteratorPQ) Pop() any {
	old := pq.items
	n := len(old)
	item := old[n-1]
	old[n-1] = nil  // avoid memory leak
	item.index = -1 // for safety
	pq.items = old[0 : n-1]
	return item
}

// NodeTypeIterator is an iterator over all nodes of a given nodeType
// with at least some specified amount of resources allocatable at a given priority.
// For example, all nodes of nodeType "foo" with at least 2 cores and 1Gi memory allocatable at priority 2.
// Nodes are returned in sorted order, from least to most of the specified resource available.
type NodeTypeIterator struct {
	txn storeTxn
	// Only yield nodes of this nodeType.
	nodeTypeId uint64
	// Priority at which to consider allocatable resources on the node.
	priority int32
	// The store index to iterate over, which is also the index into node.Keys of its key.
	// Should correspond to the priority set for this iterator.
	keyIndex int
	// NodeDb indexed resources.
	indexedResources []string
	// Pod requests for indexed resources in the same order as indexedResources.
	indexedResourceRequests []int64
	// The resolution with which indexed resources are tracked.
	// In the same order as indexedResources/indexedResourceRequests above.
	// In the same units as indexedResourceRequests above.
	indexedResourceResolution []int64
	// Current lower bound on node allocatable resources looked for.
	// Updated in-place as the iterator makes progress.
	lowerBound []int64
	// Tentative lower-bound.
	newLowerBound []int64
	// Store key computed from nodeTypeId and lowerBound.
	// Stored here to avoid dynamic allocs.
	key []byte
	// Key for newLowerBound.
	newKey []byte
	// Current cursor into the store.
	// Updated in-place whenever lowerBound changes.
	cursor nodeCursor
	// Used to detect if the iterator gets stuck in a loop.
	previousKey  []byte
	previousNode *internaltypes.Node
	// Whether indexName refers to an urgency index, and so which resource view to read.
	urgency bool
}

func NewNodeTypeIterator(
	txn storeTxn,
	nodeTypeId uint64,
	priority int32,
	keyIndex int,
	indexedResources []string,
	indexedResourceRequests []int64,
	indexedResourceResolution []int64,
	urgency bool,
) (*NodeTypeIterator, error) {
	if len(indexedResources) != len(indexedResourceRequests) {
		return nil, errors.Errorf("indexedResources and resourceRequirements are not of equal length")
	}
	if len(indexedResources) != len(indexedResourceResolution) {
		return nil, errors.Errorf("indexedResources and indexedResourceResolution are not of equal length")
	}
	if keyIndex < 0 {
		return nil, errors.Errorf("keyIndex is negative: %d", keyIndex)
	}
	bounds := make([]int64, 2*len(indexedResourceRequests))
	copy(bounds[:len(indexedResourceRequests)], indexedResourceRequests)
	copy(bounds[len(indexedResourceRequests):], indexedResourceRequests)
	it := &NodeTypeIterator{
		txn:                       txn,
		nodeTypeId:                nodeTypeId,
		priority:                  priority,
		keyIndex:                  keyIndex,
		indexedResources:          indexedResources,
		indexedResourceRequests:   indexedResourceRequests,
		indexedResourceResolution: indexedResourceResolution,
		lowerBound:                bounds[:len(indexedResourceRequests)],
		newLowerBound:             bounds[len(indexedResourceRequests):],
		urgency:                   urgency,
	}
	cursor, err := it.newCursor()
	if err != nil {
		return nil, err
	}
	it.cursor = cursor
	return it, nil
}

func (it *NodeTypeIterator) newCursor() (nodeCursor, error) {
	// TODO(albin): We're re-computing the key unnecessarily here.
	it.key = NodeIndexKey(it.key[0:0], it.nodeTypeId, it.lowerBound)
	return it.txn.LowerBoundNodes(it.keyIndex, it.key)
}

func (it *NodeTypeIterator) NextNode() (*internaltypes.Node, error) {
	for {
		node := it.cursor.Next()
		if node == nil {
			return nil, nil
		}
		if it.keyIndex >= len(node.Keys) {
			return nil, errors.Errorf("keyIndex is %d, but node %s has only %d keys", it.keyIndex, node.GetId(), len(node.Keys))
		}
		nodeKey := node.Keys[it.keyIndex]
		if it.previousKey != nil && bytes.Compare(it.previousKey, nodeKey) != -1 {
			return nil, errors.Errorf(
				"iteration loop detected: key %x of node %#v is not greater than key %x of node %#v",
				nodeKey, node, it.previousKey, it.previousNode,
			)
		}
		it.previousKey = nodeKey
		it.previousNode = node
		if node.GetNodeTypeId() != it.nodeTypeId {
			// There are no more nodes of this nodeType.
			return nil, nil
		}
		allocatableByPriority := allocatableAtPriority(node, it.priority, it.urgency)
		if allocatableByPriority.IsEmpty() {
			return nil, errors.Errorf("node %s has no resources registered at priority %d: %v", node.GetId(), it.priority, node.AllocatableByPriority())
		}
		for i, t := range it.indexedResources {
			nodeQuantity := allocatableByPriority.GetRawByNameZeroIfMissing(t)
			requestQuantity := it.indexedResourceRequests[i]
			it.newLowerBound[i] = roundQuantityToResolution(nodeQuantity, it.indexedResourceResolution[i])

			// If nodeQuantity < requestQuantity, replace the iterator using the lowerBound.
			// If nodeQuantity >= requestQuantity for all resources, return the node.
			if nodeQuantity < requestQuantity {
				for j := i; j < len(it.indexedResources); j++ {
					it.newLowerBound[j] = it.indexedResourceRequests[j]
				}

				it.newKey = NodeIndexKey(it.newKey[0:0], it.nodeTypeId, it.newLowerBound)
				if bytes.Compare(it.key, it.newKey) == -1 {
					// TODO(albin): Temporary workaround. Shouldn't be necessary.
					lowerBound := it.lowerBound
					it.lowerBound = it.newLowerBound
					it.newLowerBound = lowerBound
				} else {
					log.Warnf(
						"new lower-bound %x is not greater than current bound %x",
						it.newKey, it.key,
					)
					break
				}

				cursor, err := it.newCursor()
				if err != nil {
					return nil, err
				}
				it.cursor = cursor
				break
			} else if i == len(it.indexedResources)-1 {
				return node, nil
			}
		}
	}
}
