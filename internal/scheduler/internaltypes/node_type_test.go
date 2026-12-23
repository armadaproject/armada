package internaltypes

import (
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
)

func TestNodeType_GetId(t *testing.T) {
	nodeType := makeSut()

	assert.True(t, nodeType.GetId() != 0)
}

func TestNodeType_IdDiffersByPool(t *testing.T) {
	taints := []v1.Taint{{Key: "taint1", Value: "value1", Effect: v1.TaintEffectNoSchedule}}
	indexedTaints := map[string]bool{"taint1": true}

	cpuNodeType := NewNodeType("cpu", taints, nil, indexedTaints, nil)
	l4NodeType := NewNodeType("l4", taints, nil, indexedTaints, nil)

	assert.NotEqual(t, cpuNodeType.GetId(), l4NodeType.GetId())
	assert.Equal(t, "cpu", cpuNodeType.GetPool())
	assert.Equal(t, cpuNodeType.GetId(), NewNodeType("cpu", taints, nil, indexedTaints, nil).GetId())
}

func TestNodeType_GetTaints(t *testing.T) {
	nodeType := makeSut()

	assert.Equal(t,
		[]v1.Taint{
			{Key: "taint1", Value: "value1", Effect: v1.TaintEffectNoSchedule},
			{Key: "taint2", Value: "value2", Effect: v1.TaintEffectNoSchedule},
		},
		nodeType.GetTaints(),
	)
}

func TestNodeType_FindMatchingUntoleratedTaint(t *testing.T) {
	nodeType := makeSut()
	taint, ok := nodeType.FindMatchingUntoleratedTaint([]v1.Toleration{{Key: "taint1", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}})

	assert.True(t, ok)
	assert.Equal(t,
		v1.Taint{Key: "taint2", Value: "value2", Effect: v1.TaintEffectNoSchedule},
		taint)
}

func TestNodeTypeLabels(t *testing.T) {
	nodeType := makeSut()

	assert.Equal(t,
		map[string]string{
			"label1": "value1",
			"label2": "value2",
		},
		nodeType.GetLabels(),
	)

	val1, ok1 := nodeType.GetLabelValue("label1")
	assert.Equal(t, val1, "value1")
	assert.True(t, ok1)

	val2, ok2 := nodeType.GetLabelValue("not-there")
	assert.Equal(t, val2, "")
	assert.False(t, ok2)

	assert.Equal(t,
		map[string]string{
			"label3": "",
		},
		nodeType.GetUnsetIndexedLabels(),
	)

	val3, ok3 := nodeType.GetUnsetIndexedLabelValue("label3")
	assert.Equal(t, val3, "")
	assert.True(t, ok3)

	val4, ok4 := nodeType.GetUnsetIndexedLabelValue("not-there")
	assert.Equal(t, val4, "")
	assert.False(t, ok4)
}

func makeSut() *NodeType {
	taints := []v1.Taint{
		{Key: "taint1", Value: "value1", Effect: v1.TaintEffectNoSchedule},
		{Key: "not-indexed-taint", Value: "not-indexed-taint-value", Effect: v1.TaintEffectNoSchedule},
		{Key: "taint2", Value: "value2", Effect: v1.TaintEffectNoSchedule},
	}

	labels := map[string]string{
		"label1":             "value1",
		"label2":             "value2",
		"not-indexed-label;": "not-indexed-label-value",
	}

	return NewNodeType(
		"pool",
		taints,
		labels,
		map[string]bool{"taint1": true, "taint2": true, "taint3": true},
		map[string]bool{"label1": true, "label2": true, "label3": true},
	)
}

func TestNodeType_GetName(t *testing.T) {
	gpuTaint := v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule}
	gpuExecuteTaint := v1.Taint{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoExecute}
	spotTaint := v1.Taint{Key: "spot", Value: "", Effect: v1.TaintEffectNoSchedule}
	labels := map[string]string{"zone": "a", "accelerator": "a100", "not-indexed": "x"}
	indexedLabels := map[string]bool{"zone": true, "accelerator": true, "unset": true}

	tests := map[string]struct {
		nodeType *NodeType
		expected string
	}{
		"no taints or labels": {
			nodeType: NewNodeType("cpu", nil, nil, nil, nil),
			expected: "pool=cpu;taints=;labels=",
		},
		"only indexed taints and labels are included, sorted": {
			nodeType: makeSut(),
			expected: "pool=pool;taints=taint1=value1:NoSchedule,taint2=value2:NoSchedule;labels=label1=value1,label2=value2",
		},
		"taints with the same key are sorted by effect": {
			nodeType: NewNodeType("gpu", []v1.Taint{gpuTaint, spotTaint, gpuExecuteTaint}, labels, nil, indexedLabels),
			expected: "pool=gpu;taints=gpu=true:NoExecute,gpu=true:NoSchedule,spot=:NoSchedule;labels=accelerator=a100,zone=a",
		},
		"taint order does not change the name": {
			nodeType: NewNodeType("gpu", []v1.Taint{gpuExecuteTaint, spotTaint, gpuTaint}, labels, nil, indexedLabels),
			expected: "pool=gpu;taints=gpu=true:NoExecute,gpu=true:NoSchedule,spot=:NoSchedule;labels=accelerator=a100,zone=a",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, tc.nodeType.GetName())
		})
	}
}
