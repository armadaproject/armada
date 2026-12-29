package node

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/executor/configuration"
	fakeContext "github.com/armadaproject/armada/internal/executor/fake/context"
)

var (
	testAppConfig          = configuration.ApplicationConfiguration{ClusterId: "test", Pool: "pool"}
	nodeTypeLabel          = "node-type"
	nodePoolLabel          = "node-pool"
	reservedNodePoolSuffix = "-reserved"
)

func TestGetPool_WhenNodeHasNodePoolLabel(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1")
	node.Labels = map[string]string{nodePoolLabel: "example-node-pool"}

	result := nodeInfoService.GetPool(node)
	assert.Equal(t, result, "example-node-pool")
}

func TestGetPool_WhenNodeDoesNotHaveNodePoolLabel(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1")

	result := nodeInfoService.GetPool(node)
	// Should default to cluster configured pool
	assert.Equal(t, result, testAppConfig.Pool)
}

func TestGetPool_WhenReservedNodeHasNodePoolLabel(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1", constants.ReservationTaintKey)
	node.Labels = map[string]string{nodePoolLabel: "example-node-pool"}

	result := nodeInfoService.GetPool(node)
	assert.Equal(t, result, "example-node-pool-reserved")
}

func TestGetPool_WhenReservedNodeHasNodePoolLabel_SuffixDisabled(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		"",
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1", constants.ReservationTaintKey)
	node.Labels = map[string]string{nodePoolLabel: "example-node-pool"}

	result := nodeInfoService.GetPool(node)
	assert.Equal(t, result, "example-node-pool")
}

func TestGetType_WhenNodeHasNoTaint(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1")

	result := nodeInfoService.GetType(node)
	assert.Equal(t, result, defaultNodeType)
}

func TestGetType_WhenNodeHasNodeTypeLabel(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))

	node := createNodeWithTaints("node1", "recognized1")
	node.Labels = map[string]string{nodeTypeLabel: "example-node-type"}

	result := nodeInfoService.GetType(node)
	assert.Equal(t, result, "example-node-type")
}

func TestGetType_WhenNodeHasUnknownTaint(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))
	node := createNodeWithTaints("node1", "unknown")

	result := nodeInfoService.GetType(node)
	assert.Equal(t, result, defaultNodeType)
}

func TestGetType_WhenNodeHasOneOrMoreWellKnownTaints(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))

	node := createNodeWithTaints("node1", "recognized1")
	result := nodeInfoService.GetType(node)
	assert.Equal(t, result, "recognized1")

	node = createNodeWithTaints("node1", "recognized1", "recognized2")
	result = nodeInfoService.GetType(node)
	assert.Equal(t, result, "recognized1,recognized2")
}

func TestGetType_WhenSomeNodeTaintsAreWellKnown(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))

	node := createNodeWithTaints("node1", "recognized1", "unknown")
	result := nodeInfoService.GetType(node)
	assert.Equal(t, result, "recognized1")
}

func TestGroupNodesByType(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"recognized1", "recognized2"}}))

	node1 := createNodeWithTaints("node1")
	node2 := createNodeWithTaints("node2", "unknown")
	node3 := createNodeWithTaints("node3", "recognized1")
	node4 := createNodeWithTaints("node4", "recognized1", "unknown")
	node5 := createNodeWithTaints("node5", "recognized1", "recognized2")

	groupedNodes := nodeInfoService.GroupNodesByType([]*v1.Node{node1, node2, node3, node4, node5})
	assert.Equal(t, len(groupedNodes), 3)

	expected := map[string][]*v1.Node{
		defaultNodeType:           {node1, node2},
		"recognized1":             {node3, node4},
		"recognized1,recognized2": {node5},
	}

	for _, nodeGroup := range groupedNodes {
		expectedGroup, present := expected[nodeGroup.NodeType]
		assert.True(t, present)
		assert.Equal(t, expectedGroup, nodeGroup.Nodes)
	}
}

func TestFilterAvailableProcessingNodes(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{}))

	node := v1.Node{
		Spec: v1.NodeSpec{
			Unschedulable: false,
			Taints:        nil,
		},
	}

	result := nodeInfoService.IsAvailableProcessingNode(&node)
	assert.True(t, result, 1)
}

func TestIsAvailableProcessingNode_IsFalse_UnschedulableNode(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{}))

	node := v1.Node{
		Spec: v1.NodeSpec{
			Unschedulable: true,
			Taints:        nil,
		},
	}

	result := nodeInfoService.IsAvailableProcessingNode(&node)
	assert.False(t, result)
}

func TestFilterAvailableProcessingNodes_IsFalse_NodeWithNoScheduleTaint(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{}))

	taint := v1.Taint{
		Key:    "taint",
		Effect: v1.TaintEffectNoSchedule,
	}
	node := v1.Node{
		Spec: v1.NodeSpec{
			Unschedulable: false,
			Taints:        []v1.Taint{taint},
		},
	}

	result := nodeInfoService.IsAvailableProcessingNode(&node)
	assert.False(t, result)
}

func TestFilterAvailableProcessingNodes_IsTrue_NodeWithWellKnownTaint(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"taint"}}))

	node := v1.Node{Spec: v1.NodeSpec{Taints: []v1.Taint{{Key: "taint", Effect: v1.TaintEffectNoSchedule}}}}
	assert.True(t, nodeInfoService.IsAvailableProcessingNode(&node))
}

func TestNewWellKnownTaints_RejectsInvalidTaintPattern(t *testing.T) {
	config := configuration.KubernetesConfiguration{
		TaintCategorisation: configuration.TaintCategorisationConfiguration{
			WellKnownTaints: configuration.WellKnownTaintsConfiguration{Keys: []string{"["}},
		},
	}
	_, err := config.NewWellKnownTaints()
	require.Error(t, err)
}

func TestFilterAvailableProcessingNodes_WellKnownTaintsAreLiteral(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{Keys: []string{"example.com/dedicated"}}))

	for key, tc := range map[string]struct {
		available bool
	}{
		"example.com/dedicated":                   {available: true},
		"exampleXcom/dedicated":                   {},
		"prefix-example.com/dedicated":            {},
		"example.com/dedicated-extra":             {},
		constants.ReservationTaintKey:             {available: true},
		"prefix-" + constants.ReservationTaintKey: {},
		constants.ReservationTaintKey + "-extra":  {},
	} {
		t.Run(key, func(t *testing.T) {
			node := v1.Node{Spec: v1.NodeSpec{Taints: []v1.Taint{{Key: key, Effect: v1.TaintEffectNoSchedule}}}}
			assert.Equal(t, tc.available, nodeInfoService.IsAvailableProcessingNode(&node))
		})
	}
}

func TestGetType_WhenNodeMatchesAdminWellKnownTaintPattern(t *testing.T) {
	context := fakeContext.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", nil)
	nodeInfoService := NewKubernetesNodeInfoService(context,
		nodeTypeLabel,
		nodePoolLabel,
		reservedNodePoolSuffix,
		mustWellKnownTaints(t, configuration.WellKnownTaintsConfiguration{
			Admin: []configuration.WellKnownTaintAdminConfiguration{
				{
					Category: "platform",
					Keys:     []string{`example\.com/.*`},
				},
			},
		}))

	node := createNodeWithTaints("node1", "example.com/dedicated")
	assert.Equal(t, "example.com/dedicated", nodeInfoService.GetType(node))
}

func createNodeWithTaints(nodeName string, taintNames ...string) *v1.Node {
	taints := []v1.Taint{}
	for _, taintName := range taintNames {
		taints = append(taints, v1.Taint{
			Key:    taintName,
			Value:  "true",
			Effect: v1.TaintEffectNoSchedule,
		})
	}
	return &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: nodeName,
		},
		Spec: v1.NodeSpec{
			Taints: taints,
		},
	}
}

func mustWellKnownTaints(t *testing.T, wellKnownTaints configuration.WellKnownTaintsConfiguration) *configuration.WellKnownTaints {
	t.Helper()
	config := configuration.KubernetesConfiguration{
		TaintCategorisation: configuration.TaintCategorisationConfiguration{WellKnownTaints: wellKnownTaints},
	}
	matcher, err := config.NewWellKnownTaints()
	require.NoError(t, err)
	return matcher
}
