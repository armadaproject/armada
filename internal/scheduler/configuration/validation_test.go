package configuration

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	commonconfig "github.com/armadaproject/armada/internal/common/config"
	"github.com/armadaproject/armada/internal/common/observability"
	"github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/leaderelection"
)

func TestMutate(t *testing.T) {
	tests := map[string]struct {
		input    *Configuration
		expected *Configuration
	}{
		"MaxSchedulingDuration": {
			input: &Configuration{
				MaxSchedulingDuration: time.Second * 10,
			},
			expected: &Configuration{
				MaxSchedulingDuration: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxSchedulingDuration: time.Second * 10,
				},
			},
		},
		"MaxSchedulingDuration - overwrites scheduling.MaxSchedulingDuration": {
			input: &Configuration{
				MaxSchedulingDuration: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxSchedulingDuration: time.Second * 5,
				},
			},
			expected: &Configuration{
				MaxSchedulingDuration: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxSchedulingDuration: time.Second * 10,
				},
			},
		},
		"MaxNewJobSchedulingDuration": {
			input: &Configuration{
				NewJobsSchedulingTimeout: time.Second * 10,
			},
			expected: &Configuration{
				NewJobsSchedulingTimeout: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxNewJobSchedulingDuration: time.Second * 10,
				},
			},
		},
		"MaxNewJobSchedulingDuration - overwrites scheduling.MaxNewJobSchedulingDuration": {
			input: &Configuration{
				NewJobsSchedulingTimeout: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxNewJobSchedulingDuration: time.Second * 7,
				},
			},
			expected: &Configuration{
				NewJobsSchedulingTimeout: time.Second * 10,
				Scheduling: SchedulingConfig{
					MaxNewJobSchedulingDuration: time.Second * 10,
				},
			},
		},
		"Observability - preserves configured value": {
			input: &Configuration{
				Observability: observability.ObservabilityConfig{
					Enabled: true,
					Exporter: observability.OTLPExporterConfig{
						Endpoint: "http://otel-collector:4318",
						Protocol: "http/protobuf",
					},
					Traces: observability.TracesConfig{
						Sampler:    "parent_based_trace_id_ratio",
						SamplerArg: 0.25,
					},
					Resource: observability.ResourceAttributes{
						ServiceName:     "scheduler",
						ServiceVersion:  "configured-version",
						ServiceInstance: "configured-instance",
					},
				},
			},
			expected: &Configuration{
				Observability: observability.ObservabilityConfig{
					Enabled: true,
					Exporter: observability.OTLPExporterConfig{
						Endpoint: "http://otel-collector:4318",
						Protocol: "http/protobuf",
					},
					Traces: observability.TracesConfig{
						Sampler:    "parent_based_trace_id_ratio",
						SamplerArg: 0.25,
					},
					Resource: observability.ResourceAttributes{
						ServiceName:     "scheduler",
						ServiceVersion:  "configured-version",
						ServiceInstance: "configured-instance",
					},
				},
			},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			result, err := tc.input.Mutate()
			assert.NoError(t, err)

			assert.Equal(t, tc.expected, result)
		})
	}
}

func TestMutateAppliesObservabilityResourceDefaults(t *testing.T) {
	config := &Configuration{
		Observability: observability.ObservabilityConfig{Enabled: true},
	}

	result, err := config.Mutate()
	assert.NoError(t, err)

	mutated := result.(*Configuration)
	assert.Equal(t, "armada-scheduler", mutated.Observability.Resource.ServiceName)
	assert.NotEmpty(t, mutated.Observability.Resource.ServiceVersion)
	assert.NotEmpty(t, mutated.Observability.Resource.ServiceInstance)
}

func TestValidate_SchedulingTimeoutConfig(t *testing.T) {
	tests := map[string]struct {
		config        func(c Configuration) Configuration
		expectSuccess bool
	}{
		"valid - empty": {
			config:        func(c Configuration) Configuration { return c },
			expectSuccess: true,
		},
		"valid - all set": {
			config: func(c Configuration) Configuration {
				c.Scheduling.MaxSchedulingDuration = time.Second * 10
				c.Scheduling.MaxNewJobSchedulingDuration = time.Second * 5
				c.Scheduling.MaxNewJobSchedulingDurationPerQueue = time.Second
				return c
			},
			expectSuccess: true,
		},
		"valid - no max new job duration config": {
			config: func(c Configuration) Configuration {
				c.Scheduling.MaxSchedulingDuration = time.Second * 10
				return c
			},
			expectSuccess: true,
		},
		"invalid - MaxNewJobSchedulingDuration greater than MaxSchedulingDuration": {
			config: func(c Configuration) Configuration {
				c.Scheduling.MaxSchedulingDuration = time.Second * 10
				c.Scheduling.MaxNewJobSchedulingDuration = time.Second * 11
				return c
			},
			expectSuccess: false,
		},
		"invalid - MaxNewJobSchedulingDurationPerQueue greater than MaxSchedulingDuration": {
			config: func(c Configuration) Configuration {
				c.Scheduling.MaxSchedulingDuration = time.Second * 10
				c.Scheduling.MaxNewJobSchedulingDurationPerQueue = time.Second * 11
				return c
			},
			expectSuccess: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			config := createValidMinimalConfig()
			config = tc.config(config)
			err := config.Validate()

			if tc.expectSuccess {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

func createValidMinimalConfig() Configuration {
	return Configuration{
		ExecutorTimeout:          time.Second,
		CyclePeriod:              time.Second,
		SchedulePeriod:           time.Second,
		DatabaseFetchSize:        1,
		QueueRefreshPeriod:       time.Second,
		InternedStringsCacheSize: 1,
		Http: HttpConfig{
			Port: 1,
		},
		Scheduling: SchedulingConfig{
			NodeIdLabel:                    "nodeid",
			MaximumSchedulingRate:          1,
			MaximumSchedulingBurst:         1,
			MaximumPerQueueSchedulingRate:  1,
			MaximumPerQueueSchedulingBurst: 1,
			MaxSchedulingDuration:          time.Second,
		},
		Leader: leaderelection.Config{
			Mode: "local",
		},
		Pulsar: commonconfig.PulsarConfig{
			URL: "pulsar",
		},
	}
}

func TestValidate_PreemptionRateLimitWithMarketScheduling(t *testing.T) {
	rateLimit := &RateLimit{MaximumRate: 10, MaximumBurst: 20}

	tests := map[string]struct {
		pool      PoolConfig
		expectErr bool
	}{
		"rate limit without market scheduling is allowed": {
			pool: PoolConfig{
				Name:                         "cpu",
				FairsharePreemptionRateLimit: rateLimit,
			},
			expectErr: false,
		},
		"market scheduling without rate limit is allowed": {
			pool: PoolConfig{
				Name:                         "cpu",
				ExperimentalMarketScheduling: &MarketSchedulingConfig{Enabled: true, GangIndicativePricingTimeout: time.Second},
			},
			expectErr: false,
		},
		"rate limit with market scheduling disabled is allowed": {
			pool: PoolConfig{
				Name:                         "cpu",
				FairsharePreemptionRateLimit: rateLimit,
				ExperimentalMarketScheduling: &MarketSchedulingConfig{Enabled: false, GangIndicativePricingTimeout: time.Second},
			},
			expectErr: false,
		},
		"rate limit with market scheduling enabled is rejected": {
			pool: PoolConfig{
				Name:                         "cpu",
				FairsharePreemptionRateLimit: rateLimit,
				ExperimentalMarketScheduling: &MarketSchedulingConfig{Enabled: true, GangIndicativePricingTimeout: time.Second},
			},
			expectErr: true,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			c := createValidMinimalConfig()
			c.Scheduling.Pools = []PoolConfig{tc.pool}

			err := c.Validate()

			if tc.expectErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), PreemptionRateLimitWithMarketSchedulingErrorMessage)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestValidate_RetryPolicyWithoutIndexedNodeIdLabel(t *testing.T) {
	c := createValidMinimalConfig()
	c.Scheduling.RetryPolicy.Enabled = true
	c.Scheduling.IndexedNodeLabels = []string{"zone"}

	assert.NoError(t, c.Validate())
}

func TestValidate_QueueHierarchy(t *testing.T) {
	newHierarchy := func() *HierarchicalQueuesConfig {
		return &HierarchicalQueuesConfig{
			Enabled:      true,
			DefaultGroup: "other",
			Hierarchy: QueueHierarchyGroup{
				Queues: []string{"root-queue"},
				Shares: map[string]float64{"other": 0.2, "team": 0.6},
				Groups: map[string]QueueHierarchyGroup{
					"other": {},
					"team": {
						Queues: []string{"queue-a", "queue-b"},
						Shares: map[string]float64{"child": 0.5, "queue-a": 0.2},
						Groups: map[string]QueueHierarchyGroup{"child": {}},
					},
				},
			},
		}
	}

	tests := map[string]struct {
		change  func(*HierarchicalQueuesConfig)
		wantErr string
	}{
		"valid group shares and optional queue overrides": {},
		"disabled without a hierarchy": {
			change: func(h *HierarchicalQueuesConfig) { *h = HierarchicalQueuesConfig{} },
		},
		"queue and group have the same name in different branches": {
			change: func(h *HierarchicalQueuesConfig) {
				h.Hierarchy.Groups["other"] = QueueHierarchyGroup{Queues: []string{"child"}}
			},
			wantErr: duplicateChildName,
		},
		"group name repeated in different branches": {
			change: func(h *HierarchicalQueuesConfig) {
				h.Hierarchy.Groups["other"] = QueueHierarchyGroup{
					Shares: map[string]float64{"child": 1},
					Groups: map[string]QueueHierarchyGroup{"child": {}},
				}
			},
			wantErr: duplicateChildName,
		},
		"queue repeated in different branches": {
			change: func(h *HierarchicalQueuesConfig) {
				h.Hierarchy.Groups["other"] = QueueHierarchyGroup{Queues: []string{"queue-a"}}
			},
			wantErr: duplicateChildName,
		},
		"share without a queue or group declaration": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["unknown"] = 0.1 },
			wantErr: unknownShareName,
		},
		"share assigned to a grandchild group": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["child"] = 0.1 },
			wantErr: unknownShareName,
		},
		"share assigned to another group's queue": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["queue-a"] = 0.1 },
			wantErr: unknownShareName,
		},
		"child group without a share": {
			change:  func(h *HierarchicalQueuesConfig) { delete(h.Hierarchy.Shares, "team") },
			wantErr: missingGroupShare,
		},
		"default group must not be a grandchild": {
			change:  func(h *HierarchicalQueuesConfig) { h.DefaultGroup = "child" },
			wantErr: invalidDefaultGroup,
		},
		"default group must not be a queue": {
			change:  func(h *HierarchicalQueuesConfig) { h.DefaultGroup = "root-queue" },
			wantErr: invalidDefaultGroup,
		},
		"negative share": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["team"] = -0.1 },
			wantErr: invalidHierarchyShare,
		},
		"not a number": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["team"] = math.NaN() },
			wantErr: invalidHierarchyShare,
		},
		"overallocated group": {
			change:  func(h *HierarchicalQueuesConfig) { h.Hierarchy.Shares["team"] = 0.9 },
			wantErr: excessHierarchyShare,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			hierarchy := newHierarchy()
			if tc.change != nil {
				tc.change(hierarchy)
			}
			c := createValidMinimalConfig()
			// Names may be reused across pools.
			c.Scheduling.Pools = []PoolConfig{
				{Name: "pool-a", ExperimentalHierarchicalQueues: &HierarchicalQueuesConfig{
					Enabled:      true,
					DefaultGroup: "other",
					Hierarchy: QueueHierarchyGroup{
						Shares: map[string]float64{"other": 1},
						Groups: map[string]QueueHierarchyGroup{"other": {Queues: []string{"queue-a"}}},
					},
				}},
				{Name: "pool-b", ExperimentalHierarchicalQueues: hierarchy},
			}
			err := c.Validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				message := commonconfig.FormatValidationErrors(err).Error()
				assert.Contains(t, message, "Pools[1].ExperimentalHierarchicalQueues.")
				assert.Contains(t, message, tc.wantErr)
			}
		})
	}
}

func TestSchedulingConfigValidate(t *testing.T) {
	c := Configuration{
		Scheduling: SchedulingConfig{
			WellKnownNodeTypes: []WellKnownNodeType{
				{
					Name:   "gpu",
					Taints: []v1.Taint{{Key: "gpu", Value: "true", Effect: v1.TaintEffectNoSchedule}},
				},
				{
					Name:   "gpu",
					Taints: []v1.Taint{{Key: "other-key", Value: "true", Effect: v1.TaintEffectNoSchedule}},
				},
			},
			PriorityClasses: map[string]types.PriorityClass{
				"armada-preemptible-away": {
					Priority: 100,

					AwayNodeTypes: []types.AwayNodeType{
						{
							Priority:              50,
							WellKnownNodeTypeName: "not-gpu",
						},
					},
				},
			},
		},
	}
	expected := []string{
		DuplicateWellKnownNodeTypeErrorMessage,
		AwayNodeTypesWithoutPreemptionErrorMessage,
		UnknownWellKnownNodeTypeErrorMessage,
	}

	err := c.Validate()

	assert.Error(t, err)
	s := err.Error()
	for _, expected := range expected {
		assert.Contains(t, s, expected)
	}
}
