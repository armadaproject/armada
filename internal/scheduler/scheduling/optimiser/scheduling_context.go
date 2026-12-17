package optimiser

import (
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/nodedb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
)

type SchedulingContext struct {
	Sctx      *context.SchedulingContext
	Queues    map[string]*QueueContext
	NodeDbTxn nodedb.ReadTxn
}

func FromSchedulingContext(sctx *context.SchedulingContext) *SchedulingContext {
	schedulingContext := &SchedulingContext{
		Sctx:   sctx,
		Queues: make(map[string]*QueueContext, len(sctx.QueueSchedulingContexts)),
	}

	for _, qctx := range sctx.QueueSchedulingContexts {
		queueContext := &QueueContext{
			Name:                          qctx.Queue,
			CurrentCost:                   sctx.FairnessCostProvider.UnweightedCostFromAllocation(qctx.GetAllocationInclShortJobPenalty()),
			Fairshare:                     qctx.DemandCappedAdjustedFairShare,
			Weight:                        qctx.Weight,
			AllocationInclShortJobPenalty: qctx.GetAllocationInclShortJobPenalty(),
		}
		schedulingContext.Queues[queueContext.Name] = queueContext
	}

	return schedulingContext
}

type QueueContext struct {
	Name                          string
	CurrentCost                   float64
	Fairshare                     float64
	Weight                        float64
	AllocationInclShortJobPenalty internaltypes.ResourceList
}
