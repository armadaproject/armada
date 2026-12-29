package executorapi

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
)

func TestComputeResourceFromProtoResources(t *testing.T) {
	oneCpu := resource.MustParse("1")
	oneGi := resource.MustParse("1Gi")

	input := map[string]resource.Quantity{
		"cpu":    resource.MustParse("1"),
		"memory": resource.MustParse("1Gi"),
	}

	expected := &ComputeResource{
		Resources: map[string]*resource.Quantity{
			"cpu":    &oneCpu,
			"memory": &oneGi,
		},
	}
	actual := ComputeResourceFromProtoResources(input)
	assert.Equal(t, actual, expected)
}

func TestResourceListFromProtoResources(t *testing.T) {
	oneCpu := resource.MustParse("1")
	oneGi := resource.MustParse("1Gi")

	input := map[string]*resource.Quantity{
		"cpu":    &oneCpu,
		"memory": &oneGi,
	}
	expected := schedulerobjects.ResourceList{
		Resources: map[string]*resource.Quantity{
			"cpu":    &oneCpu,
			"memory": &oneGi,
		},
	}

	actual := ResourceListFromProtoResources(input)
	assert.Equal(t, actual.Resources, expected.Resources)
}

func TestNewNodeFromNodeInfoCopiesNodeTaints(t *testing.T) {
	taint := &v1.Taint{Key: "example.com/dedicated", Value: "gpu", Effect: v1.TaintEffectNoSchedule}
	reservation := &v1.Taint{Key: constants.ReservationTaintKey, Value: "reservation-1", Effect: v1.TaintEffectNoSchedule}
	nodeInfo := &NodeInfo{
		Name: "node-1",
		NodeTaints: []*NodeTaint{
			{Taint: taint, Category: "platform", UserFacing: false},
			{Taint: reservation, UserFacing: true},
		},
	}

	node, err := NewNodeFromNodeInfo(nodeInfo, "executor-1", nil, time.Now())
	require.NoError(t, err)
	assert.Equal(t, []*v1.Taint{taint, reservation}, node.Taints)
	assert.Equal(t, []*schedulerobjects.NodeTaint{
		{Taint: taint, Category: "platform", UserFacing: false},
		{Taint: reservation, UserFacing: true},
	}, node.NodeTaints)
	assert.Equal(t, "reservation-1", node.Reservation)
}

func TestNewNodeFromNodeInfoRejectsMalformedTaints(t *testing.T) {
	valid := &NodeTaint{Taint: &v1.Taint{Key: "example.com/dedicated"}}
	for name, malformed := range map[string]*NodeTaint{
		"missing entry": nil,
		"missing taint": {},
	} {
		t.Run(name, func(t *testing.T) {
			nodeInfo := &NodeInfo{Name: "node-1", NodeTaints: []*NodeTaint{valid, malformed}}
			node, err := NewNodeFromNodeInfo(nodeInfo, "executor-1", nil, time.Now())
			require.Error(t, err)
			var invalid *armadaerrors.ErrInvalidArgument
			require.ErrorAs(t, err, &invalid)
			assert.Equal(t, "nodeInfo.NodeTaints[1]", invalid.Name)
			assert.Equal(t, "nil", invalid.Value)
			assert.Nil(t, node)
		})
	}
}
