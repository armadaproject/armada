package nodedb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/maps"
	"golang.org/x/exp/slices"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/util"

	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestNodesIterator(t *testing.T) {
	tests := map[string]struct {
		Nodes []*internaltypes.Node
	}{
		"1 node": {
			Nodes: testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
		},
		"0 nodes": {
			Nodes: testfixtures.N32CpuNodes(0, testfixtures.TestPriorities),
		},
		"3 nodes": {
			Nodes: testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			indexById := make(map[string]int)
			for i, node := range tc.Nodes {
				indexById[node.GetId()] = i
			}
			nodeDb, err := newNodeDbWithNodes(tc.Nodes)
			if !assert.NoError(t, err) {
				return
			}
			it, err := NewNodesIterator(nodeDb.db.Txn(false))
			if !assert.NoError(t, err) {
				return
			}

			sortedNodes := slices.Clone(tc.Nodes)
			slices.SortFunc(sortedNodes, func(a, b *internaltypes.Node) int {
				if a.GetId() < b.GetId() {
					return -1
				} else if a.GetId() > b.GetId() {
					return 1
				} else {
					return 0
				}
			})
			expected := make([]int, len(sortedNodes))
			for i, node := range sortedNodes {
				expected[i] = indexById[node.GetId()]
			}

			actual := make([]int, 0)
			for node := it.NextNode(); node != nil; node = it.NextNode() {
				actual = append(actual, indexById[node.GetId()])
			}

			assert.Equal(t, expected, actual)
		})
	}
}

func TestNodeTypeIterator(t *testing.T) {
	nodeTypeA := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "a"})
	nodeTypeB := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "b"})

	tests := map[string]struct {
		nodes            []*internaltypes.Node
		nodeTypeId       uint64
		priority         int32
		resourceRequests internaltypes.ResourceList
		expected         []int
	}{
		"only yield nodes of the right nodeType": {
			nodes: armadaslices.Concatenate(
				testfixtures.WithNodeTypeNodes(
					nodeTypeA,
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeB,
					testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeA,
					testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
				),
			),
			nodeTypeId:       nodeTypeA.GetId(),
			priority:         0,
			resourceRequests: testfixtures.TestResourceListFactory.MakeAllZero(),
			expected: armadaslices.Concatenate(
				testfixtures.IntRange(0, 0),
				testfixtures.IntRange(3, 5),
			),
		},
		"filter nodes with insufficient resources and return in increasing order": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeId:       nodeTypeA.GetId(),
			priority:         0,
			resourceRequests: testfixtures.Cpu("16"),
			expected:         []int{1, 0},
		},
		"filter nodes with insufficient resources at priority and return in increasing order": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeId:       nodeTypeA.GetId(),
			priority:         1,
			resourceRequests: testfixtures.Cpu("16"),
			expected:         []int{4, 7, 3, 6, 0, 1, 2},
		},
		"nested ordering": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "1Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "2Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "129Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "130Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "131Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "130Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "128Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "129Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeId:       nodeTypeA.GetId(),
			priority:         0,
			resourceRequests: testfixtures.CpuMem("16", "128Gi"),
			expected:         []int{6, 1, 0},
		},
		"double-nested ordering": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("31", "1Gi"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMemGpu("31", "1Gi", "1"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMemGpu("31", "1Gi", "2"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMemGpu("31", "1Gi", "5"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("31", "2Gi"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMemGpu("31", "2Gi", "1"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("32", "514Gi"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("32", "512Gi"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("32", "513Gi"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("33"),
						testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeId:       nodeTypeA.GetId(),
			priority:         0,
			resourceRequests: testfixtures.CpuMemGpu("32", "512Gi", "4"),
			expected:         []int{7, 5, 4, 2, 1, 0},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)

			entries := make([]*internaltypes.Node, len(tc.nodes))
			txn := nodeDb.db.Txn(true)
			for i, node := range tc.nodes {
				// Set monotonically increasing node IDs to ensure nodes appear in predictable order.
				newNodeId := fmt.Sprintf("%d", i)
				entry := testfixtures.WithIdNodes(newNodeId, []*internaltypes.Node{node})[0]
				require.NoError(t, nodeDb.createAndInsertWithJobDbJobs(txn, nil, entry))
				entries[i] = entry
			}
			txn.Commit()

			indexedResourceRequests := make([]int64, len(testfixtures.TestResources))

			assert.Nil(t, err)
			for i, resourceName := range nodeDb.indexedResources {
				indexedResourceRequests[i], err = tc.resourceRequests.GetRawByName(resourceName)
				assert.Nil(t, err)
			}
			keyIndex := -1
			for i, p := range nodeDb.nodeDbPriorities {
				if p == tc.priority {
					keyIndex = i
				}
			}
			require.NotEqual(t, -1, keyIndex)
			it, err := NewNodeTypeIterator(
				nodeDb.db.Txn(false),
				tc.nodeTypeId,
				nodeIndexName(keyIndex),
				tc.priority,
				keyIndex,
				nodeDb.indexedResources,
				indexedResourceRequests,
				nodeDb.indexedResourceResolution,
				false,
			)
			require.NoError(t, err)

			expected := make([]string, len(tc.expected))
			for i, nodeId := range tc.expected {
				expected[i] = fmt.Sprintf("%d", nodeId)
			}
			actual := make([]string, 0)
			for {
				node, err := it.NextNode()
				require.NoError(t, err)
				if node == nil {
					break
				}
				actual = append(actual, node.GetId())
			}
			assert.Equal(t, expected, actual)

			// Calling next should always return nil from now on.
			for i := 0; i < 100; i++ {
				node, err := it.NextNode()
				require.NoError(t, err)
				require.Nil(t, node)
			}
		})
	}
}

func TestNodeTypesIterator(t *testing.T) {
	nodeTypeA := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "a"})
	nodeTypeB := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "b"})
	nodeTypeC := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "c"})
	nodeTypeD := labelsToNodeType(map[string]string{testfixtures.NodeTypeLabel: "d"})

	tests := map[string]struct {
		nodes            []*internaltypes.Node
		nodeTypeIds      []uint64
		priority         int32
		resourceRequests internaltypes.ResourceList
		expected         []int
	}{
		"only yield nodes of the right nodeType": {
			nodes: armadaslices.Concatenate(
				testfixtures.WithNodeTypeNodes(
					nodeTypeA,
					testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeB,
					testfixtures.N32CpuNodes(2, testfixtures.TestPriorities),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeC,
					testfixtures.N32CpuNodes(3, testfixtures.TestPriorities),
				),
			),
			nodeTypeIds:      []uint64{nodeTypeA.GetId(), nodeTypeC.GetId()},
			priority:         0,
			resourceRequests: testfixtures.TestResourceListFactory.MakeAllZero(),
			expected: armadaslices.Concatenate(
				testfixtures.IntRange(0, 0),
				testfixtures.IntRange(3, 5),
			),
		},
		"filter nodes with insufficient resources and return in increasing order": {
			nodes: armadaslices.Concatenate(
				testfixtures.WithNodeTypeNodes(
					nodeTypeA,
					testfixtures.WithUsedResourcesNodes(0,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeB,
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeC,
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeD,
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("14"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeIds:      []uint64{nodeTypeA.GetId(), nodeTypeB.GetId(), nodeTypeC.GetId()},
			priority:         0,
			resourceRequests: testfixtures.Cpu("16"),
			expected:         []int{1, 0},
		},
		"filter nodes with insufficient resources at priority and return in increasing order": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						1,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("15"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("16"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						2,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeIds:      []uint64{nodeTypeA.GetId()},
			priority:         1,
			resourceRequests: testfixtures.Cpu("16"),
			expected:         []int{4, 7, 3, 6, 0, 1, 2},
		},
		"nested ordering": {
			nodes: testfixtures.WithNodeTypeNodes(
				nodeTypeA,
				armadaslices.Concatenate(
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "1Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "2Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "129Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "130Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("15", "131Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "130Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "128Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.CpuMem("16", "129Gi"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
					testfixtures.WithUsedResourcesNodes(
						0,
						testfixtures.Cpu("17"),
						testfixtures.N32CpuNodes(1, testfixtures.TestPriorities),
					),
				),
			),
			nodeTypeIds:      []uint64{nodeTypeA.GetId()},
			priority:         0,
			resourceRequests: testfixtures.CpuMem("16", "128Gi"),
			expected:         []int{6, 1, 0},
		},
		"double-nested ordering": {
			nodes: armadaslices.Concatenate(
				testfixtures.WithNodeTypeNodes(
					nodeTypeA,
					armadaslices.Concatenate(
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMem("31", "1Gi"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMemGpu("31", "1Gi", "1"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMemGpu("31", "1Gi", "2"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMemGpu("31", "1Gi", "5"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
					),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeB,
					armadaslices.Concatenate(
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMem("31", "2Gi"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMemGpu("31", "2Gi", "1"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMem("32", "514Gi"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMem("32", "512Gi"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
					),
				),
				testfixtures.WithNodeTypeNodes(
					nodeTypeC,
					armadaslices.Concatenate(
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.CpuMem("32", "513Gi"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
						testfixtures.WithUsedResourcesNodes(
							0,
							testfixtures.Cpu("33"),
							testfixtures.N8GpuNodes(1, testfixtures.TestPriorities),
						),
					),
				),
			),
			nodeTypeIds:      []uint64{nodeTypeA.GetId(), nodeTypeB.GetId(), nodeTypeC.GetId()},
			priority:         0,
			resourceRequests: testfixtures.CpuMemGpu("32", "512Gi", "4"),
			expected:         []int{7, 5, 4, 2, 1, 0},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			nodeDb, err := newNodeDbWithNodes(nil)
			require.NoError(t, err)

			txn := nodeDb.db.Txn(true)
			entries := make([]*internaltypes.Node, len(tc.nodes))
			for i, node := range tc.nodes {
				// Set monotonically increasing node IDs to ensure nodes appear in predictable order.
				nodeId := fmt.Sprintf("%d", i)
				entry := testfixtures.WithIdNodes(nodeId, []*internaltypes.Node{node})[0]
				entry = testfixtures.WithIndexNode(uint64(i), entry)
				require.NoError(t, err)
				require.NoError(t, nodeDb.createAndInsertWithJobDbJobs(txn, nil, entry))
				entries[i] = entry
			}
			txn.Commit()

			rr := tc.resourceRequests

			indexedResourceRequests := make([]int64, len(testfixtures.TestResources))
			for i, resourceName := range testfixtures.TestResourceNames {
				indexedResourceRequests[i], err = rr.GetRawByName(resourceName)
				assert.Nil(t, err)
			}
			it, err := NewNodeTypesIterator(
				nodeDb.db.Txn(false),
				tc.nodeTypeIds,
				nodeDb.indexNameByPriority[tc.priority],
				tc.priority,
				nodeDb.keyIndexByPriority[tc.priority],
				nodeDb.indexedResources,
				indexedResourceRequests,
				nodeDb.indexedResourceResolution,
				false,
			)
			require.NoError(t, err)

			expected := make([]string, len(tc.expected))
			for i, nodeId := range tc.expected {
				expected[i] = fmt.Sprintf("%d", nodeId)
			}
			actual := make([]string, 0)
			for {
				node, err := it.NextNode()
				require.NoError(t, err)
				if node == nil {
					break
				}
				actual = append(actual, node.GetId())
			}
			assert.Equal(t, expected, actual)

			// Calling next again should still return nil.
			node, err := it.NextNode()
			require.NoError(t, err)
			require.Nil(t, node)
		})
	}
}

func BenchmarkNodeTypeIterator(b *testing.B) {
	// Create nodes with varying amounts of CPU available.
	numNodes := 1000
	allocatedMilliCpus := []int64{
		1, 1100, 1200, 1300, 1400, 1500, 1600, 1700, 1800, 1900,
		2, 2100, 2200, 2300, 2400, 2500, 2600, 2700, 2800, 2900,
		3, 4, 5, 6, 7, 8, 9,
	}
	nodes := testfixtures.N32CpuNodes(numNodes, testfixtures.TestPriorities)
	for i, node := range nodes {
		var q resource.Quantity
		q.SetMilli(allocatedMilliCpus[i%len(allocatedMilliCpus)])
		nodes[i] = node.WithResourcesUsedAtPriority(
			testfixtures.TestPriorities[len(testfixtures.TestPriorities)-1],
			testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(map[string]resource.Quantity{"cpu": q}),
		)
	}
	nodeDb, err := newNodeDbWithNodes(nodes)
	require.NoError(b, err)

	// Create iterator for 0 CPU required and an unfeasible memory request,
	// such that the iterator has to consider all nodes.
	indexedResourceRequests := make([]int64, len(nodeDb.indexedResources))
	oneTiB := resource.MustParse("1Ti")
	indexedResourceRequests[1] = oneTiB.ScaledValue(0)
	nodeTypeId := maps.Keys(nodeDb.nodeTypes)[0]
	var priority int32
	txn := nodeDb.db.Txn(false)
	defer txn.Abort()

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		it, err := NewNodeTypeIterator(
			txn,
			nodeTypeId,
			nodeDb.indexNameByPriority[priority],
			priority,
			nodeDb.keyIndexByPriority[priority],
			nodeDb.indexedResources,
			indexedResourceRequests,
			nodeDb.indexedResourceResolution,
			false,
		)
		require.NoError(b, err)
		for {
			node, err := it.NextNode()
			require.NoError(b, err)
			if node == nil {
				break
			}
		}
	}
}

func labelsToNodeType(labels map[string]string) *internaltypes.NodeType {
	nodeType := internaltypes.NewNodeType(
		testfixtures.TestPool,
		[]v1.Taint{},
		labels,
		util.StringListToSet(testfixtures.TestIndexedTaints),
		util.StringListToSet(testfixtures.TestIndexedNodeLabels),
	)
	return nodeType
}

// The urgency indexes are keyed on the no-eviction view, so an iterator over them must also order
// nodes by that view. Ordering by the eviction-aware view instead returns a worse-fitting node
// first, because eviction hands resources back in that view but not in the no-eviction one.
func TestNodeTypesIterator_UrgencyOrdersByNoEvictionView(t *testing.T) {
	nodeDb, err := newNodeDbWithNodes(nil, withUrgencyBeforeFairsharePreemption)
	require.NoError(t, err)
	priority := testfixtures.TestPriorityClasses[testfixtures.PriorityClass1].Priority

	// Two distinct node types, so the merging priority queue has to order across them rather than
	// relying on each index's own key order.
	withLabel := func(node *internaltypes.Node, value string) *internaltypes.Node {
		labels := node.GetLabels()
		labels["largeJobsOnly"] = value
		return node.WithLabels(labels)
	}

	// node-a keeps its jobs bound, so both views agree: 28 CPU free at priority.
	nodeA := withLabel(testfixtures.Test32CpuNode(testfixtures.TestPriorities), "a")
	nodeA = testfixtures.WithIndexNode(0, testfixtures.WithIdNodes("node-a", []*internaltypes.Node{nodeA})[0])
	// node-b has its jobs evicted, so the eviction-aware view reads 32 CPU free while the
	// no-eviction view still reads 20.
	nodeB := withLabel(testfixtures.Test32CpuNode(testfixtures.TestPriorities), "b")
	nodeB = testfixtures.WithIndexNode(1, testfixtures.WithIdNodes("node-b", []*internaltypes.Node{nodeB})[0])

	txn := nodeDb.db.Txn(true)
	require.NoError(t, nodeDb.createAndInsertWithJobDbJobs(txn, testfixtures.N1Cpu4GiJobs("A", testfixtures.PriorityClass1, 4), nodeA))
	evictable := testfixtures.N1Cpu4GiJobs("B", testfixtures.PriorityClass1, 12)
	require.NoError(t, nodeDb.createAndInsertWithJobDbJobs(txn, evictable, nodeB))
	txn.Commit()

	storedB, err := nodeDb.ReadTxn().GetNode(nodeB.GetId())
	require.NoError(t, err)
	evictedB, err := nodeDb.evictJobsFromNode(evictable, storedB)
	require.NoError(t, err)
	txn = nodeDb.db.Txn(true)
	require.NoError(t, nodeDb.upsert(txn, evictedB))
	txn.Commit()

	storedA, err := nodeDb.ReadTxn().GetNode(nodeA.GetId())
	require.NoError(t, err)
	// Preconditions. node-a's views agree; node-b's do not, because eviction gave its resources
	// back in the eviction-aware view only. That inverts which node looks like the tighter fit:
	// by the no-eviction view node-b has less free, by the eviction-aware view it has more.
	require.Equal(t, storedA.AllocatableAtPriority(priority), storedA.AllocatableAtPriorityNoEviction(priority))
	require.NotEqual(t, evictedB.AllocatableAtPriority(priority), evictedB.AllocatableAtPriorityNoEviction(priority))
	cpu := func(rl internaltypes.ResourceList) int64 { return rl.GetRawByNameZeroIfMissing("cpu") }
	require.Less(t, cpu(evictedB.AllocatableAtPriorityNoEviction(priority)), cpu(storedA.AllocatableAtPriorityNoEviction(priority)))
	require.Greater(t, cpu(evictedB.AllocatableAtPriority(priority)), cpu(storedA.AllocatableAtPriority(priority)))

	indexedResourceRequests := make([]int64, len(testfixtures.TestResourceNames))
	for i, name := range testfixtures.TestResourceNames {
		indexedResourceRequests[i], err = testfixtures.CpuMem("1", "1Gi").GetRawByName(name)
		require.NoError(t, err)
	}

	it, err := NewNodeTypesIterator(
		nodeDb.db.Txn(false),
		[]uint64{storedA.GetNodeTypeId(), evictedB.GetNodeTypeId()},
		nodeDb.urgencyIndexNameByPriority[priority],
		priority,
		nodeDb.urgencyKeyIndexByPriority[priority],
		nodeDb.indexedResources,
		indexedResourceRequests,
		nodeDb.indexedResourceResolution,
		true,
	)
	require.NoError(t, err)

	actual := []string{}
	for {
		node, err := it.NextNode()
		require.NoError(t, err)
		if node == nil {
			break
		}
		actual = append(actual, node.GetId())
	}
	// Ascending no-eviction capacity: node-b (20 CPU) before node-a (28 CPU).
	assert.Equal(t, []string{"node-b", "node-a"}, actual)
}
