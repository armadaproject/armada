package configuration

import (
	"bytes"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	commonconfig "github.com/armadaproject/armada/internal/common/config"
	armadaresource "github.com/armadaproject/armada/internal/common/resource"
)

func TestIncompleteGangTimeoutConfig(t *testing.T) {
	tests := map[string]struct {
		yaml     string
		expected time.Duration
		invalid  bool
	}{
		"omitted":  {yaml: "submitCheck: {}"},
		"disabled": {yaml: "submitCheck:\n  incompleteGangTimeout: 0s"},
		"enabled":  {yaml: "submitCheck:\n  incompleteGangTimeout: 10m", expected: 10 * time.Minute},
		"negative": {yaml: "submitCheck:\n  incompleteGangTimeout: -1s", invalid: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			v := viper.NewWithOptions(viper.KeyDelimiter("::"))
			v.SetConfigType("yaml")
			require.NoError(t, v.ReadConfig(bytes.NewBufferString(tc.yaml)))
			c := createValidMinimalConfig()
			require.NoError(t, v.UnmarshalExact(&c, commonconfig.CustomHooks...))
			if tc.invalid {
				require.ErrorContains(t, c.Validate(), "IncompleteGangTimeout")
				return
			}
			require.NoError(t, c.Validate())
			require.Equal(t, tc.expected, c.SubmitCheck.IncompleteGangTimeout)
		})
	}
}

func TestGetProtectedFractionOfFairShare(t *testing.T) {
	zero := 0.0
	half := 0.5
	sc := SchedulingConfig{
		ProtectedFractionOfFairShare: 0.1,
		Pools: []PoolConfig{
			{
				Name:                         "overrides-pool",
				ProtectedFractionOfFairShare: &half,
			},
			{
				Name:                         "overrides-zero-pool",
				ProtectedFractionOfFairShare: &zero,
			},
			{
				Name: "not-set-pool",
			},
		},
	}

	assert.Equal(t, 0.5, sc.GetProtectedFractionOfFairShare("overrides-pool"))
	assert.Equal(t, 0.0, sc.GetProtectedFractionOfFairShare("overrides-zero-pool"))
	assert.Equal(t, 0.1, sc.GetProtectedFractionOfFairShare("not-set-pool"))
	assert.Equal(t, 0.1, sc.GetProtectedFractionOfFairShare("missing-pool"))
}

func TestHierarchicalQueuesDecoding(t *testing.T) {
	const yamlConfig = `
pools:
  - name: flat-pool
  - name: hierarchical-pool
    experimentalHierarchicalQueues:
      enabled: true
      defaultGroup: Other
      hierarchy:
        shares: {Other: 0.4, Parent: 0.6}
        Other: {}
        Parent:
          shares: {Child: 0.75}
          queues: [Queue-A, queue-b]
          Child:
            shares: {Queue-C: 0.2}
            queues: [Queue-C, queue-d]
  - name: disabled-pool
    experimentalHierarchicalQueues: {enabled: false}
`
	v := viper.NewWithOptions(viper.KeyDelimiter("::"))
	v.SetConfigType("yaml")
	require.NoError(t, v.ReadConfig(bytes.NewBufferString(yamlConfig)))
	c := createValidMinimalConfig()
	sc := &c.Scheduling
	require.NoError(t, v.UnmarshalExact(sc, commonconfig.CustomHooks...))
	_, err := c.Mutate()
	require.NoError(t, err)
	require.NoError(t, c.Validate())

	require.Len(t, sc.Pools, 3)
	assert.Nil(t, sc.Pools[0].ExperimentalHierarchicalQueues)
	policy := sc.Pools[1].ExperimentalHierarchicalQueues
	require.NotNil(t, policy)
	assert.True(t, policy.Enabled)
	assert.Equal(t, "other", policy.DefaultGroup)
	assert.Equal(t, map[string]float64{"other": 0.4, "parent": 0.6}, policy.Hierarchy.Shares)
	require.Contains(t, policy.Hierarchy.Groups, "other")
	parent := policy.Hierarchy.Groups["parent"]
	assert.Equal(t, []string{"queue-a", "queue-b"}, parent.Queues)
	assert.Equal(t, map[string]float64{"child": 0.75}, parent.Shares)
	assert.Equal(t, QueueHierarchyGroup{
		Shares: map[string]float64{"queue-c": 0.2},
		Queues: []string{"queue-c", "queue-d"},
	}, parent.Groups["child"])
	assert.Equal(t, &HierarchicalQueuesConfig{Enabled: false}, sc.Pools[2].ExperimentalHierarchicalQueues)
}

func TestGetPreemptCrossPoolJobsFirst(t *testing.T) {
	sc := SchedulingConfig{
		Pools: []PoolConfig{
			{
				Name:                             "disabled-pool",
				DisablePreemptCrossPoolJobsFirst: true,
			},
			{
				Name: "default-pool",
			},
		},
	}

	// On by default; explicit disable turns it off; unknown pools default on.
	assert.False(t, sc.GetPreemptCrossPoolJobsFirst("disabled-pool"))
	assert.True(t, sc.GetPreemptCrossPoolJobsFirst("default-pool"))
	assert.True(t, sc.GetPreemptCrossPoolJobsFirst("missing-pool"))
}

func TestApplyRespectNodePodLimits(t *testing.T) {
	cpu := ResourceType{Name: "cpu", Resolution: resource.MustParse("1m")}
	mem := ResourceType{Name: "memory", Resolution: resource.MustParse("1")}
	podsDefault := ResourceType{Name: armadaresource.PodsResourceName, Resolution: resource.MustParse("1")}
	podsCustom := ResourceType{Name: armadaresource.PodsResourceName, Resolution: resource.MustParse("2")}

	tests := map[string]struct {
		initial         SchedulingConfig
		applyTimes      int
		expectApplied   bool
		expectSupported []ResourceType
		expectIndexed   []ResourceType
	}{
		"flag off leaves config untouched": {
			initial: SchedulingConfig{
				SupportedResourceTypes: []ResourceType{cpu, mem},
				IndexedResources:       []ResourceType{cpu, mem},
			},
			applyTimes:      1,
			expectApplied:   false,
			expectSupported: []ResourceType{cpu, mem},
			expectIndexed:   []ResourceType{cpu, mem},
		},
		"flag on appends pods to both slices with default resolution": {
			initial: SchedulingConfig{
				RespectNodePodLimits:   true,
				SupportedResourceTypes: []ResourceType{cpu, mem},
				IndexedResources:       []ResourceType{cpu},
			},
			applyTimes:      1,
			expectApplied:   true,
			expectSupported: []ResourceType{cpu, mem, podsDefault},
			expectIndexed:   []ResourceType{cpu, podsDefault},
		},
		"flag on normalizes caller-supplied pods resolution to 1": {
			// jobdb injects pods=1 per job; any resolution other than 1 would break
			// 1-to-1 pod accounting, so ensurePodsResourceType rewrites the entry.
			initial: SchedulingConfig{
				RespectNodePodLimits:   true,
				SupportedResourceTypes: []ResourceType{cpu, podsCustom},
				IndexedResources:       []ResourceType{cpu, podsCustom},
			},
			applyTimes:      1,
			expectApplied:   true,
			expectSupported: []ResourceType{cpu, podsDefault},
			expectIndexed:   []ResourceType{cpu, podsDefault},
		},
		"idempotent on repeated calls": {
			initial: SchedulingConfig{
				RespectNodePodLimits:   true,
				SupportedResourceTypes: []ResourceType{cpu},
				IndexedResources:       []ResourceType{cpu},
			},
			applyTimes:      3,
			expectApplied:   true,
			expectSupported: []ResourceType{cpu, podsDefault},
			expectIndexed:   []ResourceType{cpu, podsDefault},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sc := tc.initial
			var applied bool
			for i := 0; i < tc.applyTimes; i++ {
				applied = ApplyRespectNodePodLimits(&sc)
			}
			assert.Equal(t, tc.expectApplied, applied)
			assertResourceTypesEqual(t, tc.expectSupported, sc.SupportedResourceTypes)
			assertResourceTypesEqual(t, tc.expectIndexed, sc.IndexedResources)
		})
	}
}

func assertResourceTypesEqual(t *testing.T, expected, actual []ResourceType) {
	t.Helper()
	require.Len(t, actual, len(expected))
	for i := range expected {
		assert.Equal(t, expected[i].Name, actual[i].Name, "index %d name", i)
		assert.True(t, expected[i].Resolution.Equal(actual[i].Resolution),
			"index %d (%s): expected resolution %s, got %s",
			i, expected[i].Name, expected[i].Resolution.String(), actual[i].Resolution.String())
	}
}

// TestAwayPoolsDecoding verifies AwayPools decodes from both the deprecated
// list-of-strings form and the new list-of-structs form. Decoding goes through
// viper + commonconfig.CustomHooks, mirroring how the scheduler and simulator
// actually load config (see internal/scheduler/simulator/runner.go).
func TestAwayPoolsDecoding(t *testing.T) {
	expected := []AwayPoolConfig{{Name: "poolA"}, {Name: "poolB"}}

	tests := map[string]string{
		"deprecated list of strings": `
pools:
  - name: home
    awayPools:
      - poolA
      - poolB
`,
		"list of structs": `
pools:
  - name: home
    awayPools:
      - name: poolA
      - name: poolB
`,
	}

	for name, yamlConfig := range tests {
		t.Run(name, func(t *testing.T) {
			v := viper.NewWithOptions(viper.KeyDelimiter("::"))
			v.SetConfigType("yaml")
			require.NoError(t, v.ReadConfig(bytes.NewBufferString(yamlConfig)))

			var sc SchedulingConfig
			require.NoError(t, v.Unmarshal(&sc, commonconfig.CustomHooks...))

			require.Len(t, sc.Pools, 1)
			assert.Equal(t, "home", sc.Pools[0].Name)
			assert.Equal(t, expected, sc.Pools[0].AwayPools)
			assert.Equal(t, []string{"poolA", "poolB"}, sc.Pools[0].GetCrossPoolSchedulingPools())
		})
	}
}

func TestCrossPoolSchedulingDecoding(t *testing.T) {
	yamlConfig := `
pools:
  - name: cpu
    crossPoolScheduling:
      pools:
        - l4
        - gpu
      tolerations:
        - key: example.com/l4
          operator: Exists
          effect: NoSchedule
      eligibility:
        - priorityClass: armada-preemptible
        - priorityClass: armada-resilient
`
	v := viper.NewWithOptions(viper.KeyDelimiter("::"))
	v.SetConfigType("yaml")
	require.NoError(t, v.ReadConfig(bytes.NewBufferString(yamlConfig)))

	var sc SchedulingConfig
	require.NoError(t, v.Unmarshal(&sc, commonconfig.CustomHooks...))

	require.Len(t, sc.Pools, 1)
	pool := sc.Pools[0]
	assert.Equal(t, []string{"l4", "gpu"}, pool.GetCrossPoolSchedulingPools())
	assert.Equal(t, &CrossPoolSchedulingConfig{
		Pools:       []string{"l4", "gpu"},
		Tolerations: []v1.Toleration{{Key: "example.com/l4", Operator: v1.TolerationOpExists, Effect: v1.TaintEffectNoSchedule}},
		Eligibility: []CrossPoolSchedulingEligibilityRule{{PriorityClass: "armada-preemptible"}, {PriorityClass: "armada-resilient"}},
	}, pool.CrossPoolScheduling)
}
