package context

import (
	"math"
	"slices"
	"strings"

	"github.com/armadaproject/armada/internal/scheduler/configuration"
)

// fairShareInfo contains fair share fields common to multiple allocation types.
type fairShareInfo struct {
	// This object's demand by numeric priority class level, capped by constraints, as a fraction of total available resource.
	constrainedDemandShareByPriorityClassLevel map[int32]float64
	// Plain fair share, fraction of total share allocated to this object.
	fairShare float64
	// Fair share including this object's proportion of any share unused by other objects, capped at this object's constrainedDemandShare.
	// This Fair Share value is stored per numeric priority class level.
	demandCappedAdjustedFairShareByPriorityClassLevel map[int32]float64
	// Fair share including this object's proportion of any share unused by other objects, uncapped it's effectively the share this
	// object would get if it had infinite demand.
	uncappedAdjustedFairShare float64
	// Has this object got all the demand it wants at the specified priority class level.
	achievedDemandByPriorityClassLevel map[int32]bool
	// Any share the object isn't using because it's demanding less than it can get.
	spareShare float64
}

// queueHierarchyNode stores the hierarchy information for the scheduling context
type queueHierarchyNode struct {
	// name is the queue if isQueue, otherwise it's the name of the node in the hierarchy.
	name string
	// isQueue if this object is a queue (leaf node), false if this object is a group (sub-tree) in the hierarchy.
	isQueue bool
	// defaultNode if all other queues should go under the node. These are queues not defined in the original
	// hierarchy, but who have contexts for the pool.
	defaultNode bool
	// shareOverrides stores children who have an explicit fraction of this node's share.
	shareOverrides map[string]float64
	// children stores child nodes by name.
	children map[string]*queueHierarchyNode
}

// distinctQueues returns all distinct queues under the tree defined by queueHierarchyNode.
func (n *queueHierarchyNode) distinctQueues() map[string]bool {
	queues := make(map[string]bool)

	var distinctQueues func(*queueHierarchyNode)
	distinctQueues = func(node *queueHierarchyNode) {
		if node.isQueue {
			queues[node.name] = true
			return
		}

		for _, child := range node.children {
			distinctQueues(child)
		}
	}

	distinctQueues(n)

	return queues
}

func queueHierarchyNodeFromPoolHierarchy(
	hierarchy configuration.QueueHierarchyGroup,
	groupName string,
	defaultGroup string,
) *queueHierarchyNode {
	node := &queueHierarchyNode{
		name:           groupName,
		defaultNode:    groupName == defaultGroup,
		shareOverrides: make(map[string]float64),
		children:       make(map[string]*queueHierarchyNode),
	}

	// Move queues into node
	for _, queue := range hierarchy.Queues {
		child := &queueHierarchyNode{
			name:    queue,
			isQueue: true,
		}

		node.children[queue] = child
		if override, ok := hierarchy.Shares[queue]; ok {
			node.shareOverrides[queue] = override
		}
	}

	// Move groups into node
	for childGroupName, childGroup := range hierarchy.Groups {
		node.children[childGroupName] = queueHierarchyNodeFromPoolHierarchy(childGroup, childGroupName, defaultGroup)
		if override, ok := hierarchy.Shares[childGroupName]; ok {
			node.shareOverrides[childGroupName] = override
		}
	}

	return node
}

// QueueHierarchyShare records how much of a group's fair share one of its descendant queues is entitled to.
type QueueHierarchyShare struct {
	// Group is the name of a group in the hierarchy. The top-level group is named after the pool.
	Group string
	// Queue is a descendant queue, at any depth.
	Queue string
	// PathRootToGroup is the path from the top-level group to Group, both included, e.g. "/pool/team".
	PathRootToGroup string
	// PathGroupToQueue is the path down from Group to Queue, both included, e.g. "/team/a".
	PathGroupToQueue string
	// Share is Queue's fair share as a fraction of Group's fair share. This is the plain share, before any
	// demand-based adjustment.
	Share float64
}

// toQueueHierarchyShares flattens the hierarchy into one QueueHierarchyShare per (group, queue) pair, where the
// queue is any descendant of the group.
func (h *queueInfoWithHierarchy) toQueueHierarchyShares() []QueueHierarchyShare {
	// Walk once from the pool down to each queue, carrying the node names on the way (pathFromPool) and each node's
	// share of its parent group. At a queue, emit one row for every group above it.
	var flattenHierarchy func(*queueInfoWithHierarchy, []string, []float64) []QueueHierarchyShare
	flattenHierarchy = func(
		hierarchy *queueInfoWithHierarchy,
		pathFromPool []string,
		sharesFromPool []float64,
	) []QueueHierarchyShare {
		qhs := []QueueHierarchyShare{}

		if hierarchy.isQueue {
			// Loop backwards from the queue up to the pool, multiplying in each group's share as we go.
			shareOfGroup := 1.0
			for groupIndex, share := range slices.Backward(sharesFromPool) {
				shareOfGroup *= share
				qhs = append(qhs, QueueHierarchyShare{
					Group:            pathFromPool[groupIndex],
					Queue:            hierarchy.name,
					PathRootToGroup:  "/" + strings.Join(pathFromPool[:groupIndex+1], "/"),
					PathGroupToQueue: "/" + strings.Join(pathFromPool[groupIndex:], "/"),
					Share:            shareOfGroup,
				})
			}
			return qhs
		}

		for child, share := range hierarchy.children {
			// defaultQueueInfoWithHierarchy stores a zero share as math.SmallestNonzeroFloat64, so that unused share can
			// still be redistributed to it. Report it as the 0 it really is.
			if share == math.SmallestNonzeroFloat64 {
				share = 0
			}
			pathToChild := append(pathFromPool, child.name)
			sharesToChild := append(sharesFromPool, share)
			qhs = append(qhs, flattenHierarchy(child, pathToChild, sharesToChild)...)
		}

		return qhs
	}

	return flattenHierarchy(h, []string{h.name}, nil)
}

// queueInfoWithHierarchy augments queueHierarchyNode with additional information required to compute fair shares.
type queueInfoWithHierarchy struct {
	*queueHierarchyNode
	*fairShareInfo
	// Children is a map from child to fraction of parent allocated to that child. Map values/allocations sum to 1.
	children map[*queueInfoWithHierarchy]float64
}

// toQueueInfos converts the hierarchy to distinct queueInfo objects. This is primarily for compatibility with existing
// fair share code in SchedulingContext.
func (h *queueInfoWithHierarchy) toQueueInfos(qctxs map[string]*QueueSchedulingContext) []*queueInfo {
	infos := []*queueInfo{}

	var queueInfos func(info *queueInfoWithHierarchy)
	queueInfos = func(node *queueInfoWithHierarchy) {
		if node.isQueue {
			qctx := qctxs[node.name]

			infos = append(infos, &queueInfo{
				queueName: node.name,
				weight:    qctx.Weight, // Queue weight makes less sense under hierarchical allocation
				//Use the queue's share of the hierarchy as its weight, so that weighted costs (and therefore
				//scheduling order and preemption) respect the hierarchy rather than just the queue's priority factor.
				//weight: node.fairShare,
				fairShareInfo: &fairShareInfo{
					fairShare: node.fairShare,
					constrainedDemandShareByPriorityClassLevel:        node.constrainedDemandShareByPriorityClassLevel,
					demandCappedAdjustedFairShareByPriorityClassLevel: node.demandCappedAdjustedFairShareByPriorityClassLevel,
					uncappedAdjustedFairShare:                         node.uncappedAdjustedFairShare,
					achievedDemandByPriorityClassLevel:                node.achievedDemandByPriorityClassLevel,
					spareShare:                                        node.spareShare,
				},
			})
			return
		}

		for child := range node.children {
			queueInfos(child)
		}
	}
	queueInfos(h)

	return infos
}

// updateFairShares updates the fair share fields across all nodes under the queueInfoWithHierarchy tree.
func (h *queueInfoWithHierarchy) updateFairShares(priorityClassLevelsByPriorityDescending []int32) {
	highestPriorityClassLevel := priorityClassLevelsByPriorityDescending[0]
	unallocated := 1.0 // this is the proportion of the cluster that we can share each time
	h.uncappedAdjustedFairShare = 1.0

	// We want to distribute share by numeric priority level, descending
	for _, priorityClassLevel := range priorityClassLevelsByPriorityDescending {
		// Root node's share at priorityClassLevel is everything not allocated at higher priority class levels
		h.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] = unallocated
		h.updateFairSharesAtPriorityClassLevel(priorityClassLevel, highestPriorityClassLevel)
		unallocated -= h.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel]
	}
}

// updateFairSharesAtPriorityClassLevel redistributes share to direct children of the queueInfoWithHierarchy node. It
// then recurses into the children in order to resolve fair shares across the entire tree. The logic here is almost
// identical to SchedulingContext.updateFairShares.
func (h *queueInfoWithHierarchy) updateFairSharesAtPriorityClassLevel(priorityClassLevel int32, highestPriorityClassLevel int32) {
	const maxIterations = 10
	unallocated := h.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel]
	if priorityClassLevel == highestPriorityClassLevel {
		unallocated = h.uncappedAdjustedFairShare
	}

	// We will reshare unused capacity until we have 0.1% unallocated or we've completed 10 iterations. We always do a
	// single resharing pass, since there's a risk that unallocated < 0.001 at some node in this hierarchy.
	for i := 0; (i == 0) || (i < maxIterations && unallocated > 0.001); i++ {
		totalWeight := 0.0
		for q, weight := range h.children {
			if q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
				continue
			}
			totalWeight += weight
		}

		// When computing uncappedAdjustedFairShare, we assume infinite demand at the highest (by numeric priority)
		//  priority class. There are limitations to this approach, but this most closely aligns to the existing
		//  definition.
		if priorityClassLevel == highestPriorityClassLevel {
			for q, weight := range h.children {
				// Add this queue's share to uncappedAdjustedFairShare.
				// UncappedAdjustedFairShare means "the share of the pool this queue would get it if had infinite demand"
				// This measure is designed to not punish queues for being undemanding.
				totalWeightInclThisQueue := totalWeight
				if q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
					// this queue was not added when calculating totalWeight above so add now
					totalWeightInclThisQueue += weight
				}

				// Subtract spareShare here as it makes no sense to give this queue's spareShare back to this queue,
				// it would not have a spareShare if it really had infinite demand.
				q.uncappedAdjustedFairShare += (weight / totalWeightInclThisQueue) * (unallocated - q.spareShare)
			}
		}

		if totalWeight <= 0.0 {
			break
		}

		for q, weight := range h.children {
			// Add this queue's share to demandCappedAdjustedFairShare.
			// DemandCappedAdjustedFairShare means "the share of the pool this queue should get with current demand"
			if !q.achievedDemandByPriorityClassLevel[priorityClassLevel] {
				q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] += (weight / totalWeight) * unallocated
			}
		}

		unallocated = 0.0
		for q := range h.children {
			spareShare := q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] - q.constrainedDemandShareByPriorityClassLevel[priorityClassLevel]
			if spareShare > 0 {
				q.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] = q.constrainedDemandShareByPriorityClassLevel[priorityClassLevel]
				q.achievedDemandByPriorityClassLevel[priorityClassLevel] = true
				q.spareShare = spareShare
				unallocated += spareShare
			} else {
				q.spareShare = 0
			}
		}
	}

	// Redistribute share amongst children
	for child := range h.children {
		if !child.isQueue {
			child.updateFairSharesAtPriorityClassLevel(priorityClassLevel, highestPriorityClassLevel)
		}
	}

	// Ensure node properties are consistent with children
	if !h.isQueue {
		h.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] = 0.0
		h.achievedDemandByPriorityClassLevel[priorityClassLevel] = true
		for child := range h.children {
			h.achievedDemandByPriorityClassLevel[priorityClassLevel] = h.achievedDemandByPriorityClassLevel[priorityClassLevel] && child.achievedDemandByPriorityClassLevel[priorityClassLevel]
			h.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel] += child.demandCappedAdjustedFairShareByPriorityClassLevel[priorityClassLevel]
		}
	}
}
