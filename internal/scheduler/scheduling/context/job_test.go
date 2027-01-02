package context

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestJobSchedulingContext_SetAssignedNode(t *testing.T) {
	jctx := &JobSchedulingContext{}

	assert.Nil(t, jctx.GetAssignedNode())
	assert.Empty(t, jctx.GetAssignedNodeId())
	assert.Empty(t, jctx.AdditionalNodeSelectors)

	// Will not add a node selector if input is nil
	jctx.SetAssignedNode(nil)
	assert.Nil(t, jctx.GetAssignedNode())
	assert.Empty(t, jctx.GetAssignedNodeId())
	assert.Empty(t, jctx.AdditionalNodeSelectors)

	n := testfixtures.TestSimpleNode("node1")
	jctx.SetAssignedNode(n)
	assert.Equal(t, n, jctx.GetAssignedNode())
	assert.Equal(t, "node1", jctx.GetAssignedNodeId())
	assert.Len(t, jctx.AdditionalNodeSelectors, 1)
	assert.Equal(t, map[string]string{configuration.NodeIdLabel: "node1"}, jctx.AdditionalNodeSelectors)
}

func TestJobSchedulingContext_IsHomePool(t *testing.T) {
	job := testfixtures.Test1Cpu4GiJob("queue", testfixtures.PriorityClass1)
	jctx := &JobSchedulingContext{Job: job}

	assert.True(t, jctx.IsHomeJob(testfixtures.TestPool))

	// Add run for the current pool
	job = job.WithNewRun("executor", "node-id", "node", testfixtures.TestPool, 1)
	jctx = &JobSchedulingContext{Job: job}
	assert.True(t, jctx.IsHomeJob(testfixtures.TestPool))

	// Add run for a different pool
	job = job.WithNewRun("executor", "node-id", "node", "other", 1)
	jctx = &JobSchedulingContext{Job: job}
	assert.False(t, jctx.IsHomeJob(testfixtures.TestPool))

	// Add returned run for a different pool
	job = job.WithNewRun("executor", "node-id", "node", "other", 1).WithQueued(true)
	jctx = &JobSchedulingContext{Job: job}
	assert.True(t, jctx.IsHomeJob(testfixtures.TestPool))
}

func TestJobSchedulingContext_RequiredNodeAffinity(t *testing.T) {
	nodeWithLabel := func(value string) *v1.Node {
		return &v1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"key": value}}}
	}
	requiring := func(operator v1.NodeSelectorOperator) *internaltypes.PodRequirements {
		return &internaltypes.PodRequirements{
			Affinity: &v1.Affinity{
				NodeAffinity: &v1.NodeAffinity{
					RequiredDuringSchedulingIgnoredDuringExecution: &v1.NodeSelector{
						NodeSelectorTerms: []v1.NodeSelectorTerm{{
							MatchExpressions: []v1.NodeSelectorRequirement{{Key: "key", Operator: operator, Values: []string{"value"}}},
						}},
					},
				},
			},
		}
	}

	jctx := &JobSchedulingContext{PodRequirements: &internaltypes.PodRequirements{}}
	nodeSelector, parsed := jctx.RequiredNodeAffinity()
	assert.Nil(t, nodeSelector)
	assert.Nil(t, parsed)

	jctx.PodRequirements = requiring(v1.NodeSelectorOpIn)
	nodeSelector, parsed = jctx.RequiredNodeAffinity()
	assert.Same(t, jctx.PodRequirements.GetAffinityNodeSelector(), nodeSelector)
	matches, err := parsed.Match(nodeWithLabel("value"))
	require.NoError(t, err)
	assert.True(t, matches)
	matches, err = parsed.Match(nodeWithLabel("other"))
	require.NoError(t, err)
	assert.False(t, matches)

	// The selector is parsed once for all the nodes it is matched against.
	_, again := jctx.RequiredNodeAffinity()
	assert.Same(t, parsed, again)

	// New requirements are parsed again.
	jctx.PodRequirements = requiring(v1.NodeSelectorOpNotIn)
	nodeSelector, parsed = jctx.RequiredNodeAffinity()
	assert.Same(t, jctx.PodRequirements.GetAffinityNodeSelector(), nodeSelector)
	matches, err = parsed.Match(nodeWithLabel("value"))
	require.NoError(t, err)
	assert.False(t, matches)
}
