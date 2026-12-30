package context

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/internal/scheduler/testfixtures"
)

func TestNewGangSchedulingContext(t *testing.T) {
	jctxs := testNSmallCpuJobSchedulingContext("A", testfixtures.TestDefaultPriorityClass, 2)
	gctx := NewGangSchedulingContext(jctxs)
	assert.Equal(t, jctxs, gctx.JobSchedulingContexts)
	assert.Equal(t, "A", gctx.Queue)
	assert.Equal(t, testfixtures.TestDefaultPriorityClass, gctx.PriorityClassName())
	assert.True(
		t,
		testfixtures.TestResourceListFactory.FromJobResourceListIgnoreUnknown(
			map[string]resource.Quantity{
				"cpu":    resource.MustParse("2"),
				"memory": resource.MustParse("8Gi"),
			},
		).Equal(
			gctx.TotalResourceRequests,
		),
	)
}

func TestGangSchedulingContext_SchedulingType(t *testing.T) {
	gang := func(schedulingTypes ...SchedulingType) *GangSchedulingContext {
		gctx := &GangSchedulingContext{}
		for _, schedulingType := range schedulingTypes {
			gctx.JobSchedulingContexts = append(gctx.JobSchedulingContexts, &JobSchedulingContext{
				PodSchedulingContext: &PodSchedulingContext{SchedulingMethod: schedulingType},
			})
		}
		return gctx
	}
	tests := map[string]struct {
		gctx     *GangSchedulingContext
		expected SchedulingType
	}{
		"single job": {
			gctx:     gang(ScheduledWithoutPreemption),
			expected: ScheduledWithoutPreemption,
		},
		"most disruptive type in the gang": {
			gctx:     gang(ScheduledWithoutPreemption, ScheduledWithUrgencyBasedPreemption, ScheduledWithFairSharePreemption),
			expected: ScheduledWithUrgencyBasedPreemption,
		},
		"jobs that were not scheduled are ignored": {
			gctx:     gang(None, ScheduledWithFairSharePreemption),
			expected: ScheduledWithFairSharePreemption,
		},
		"jobs without a pod scheduling context are ignored": {
			gctx: &GangSchedulingContext{JobSchedulingContexts: []*JobSchedulingContext{
				{},
				{PodSchedulingContext: &PodSchedulingContext{SchedulingMethod: ScheduledWithoutPreemption}},
			}},
			expected: ScheduledWithoutPreemption,
		},
		"gang that was not scheduled": {
			gctx:     gang(None, None),
			expected: None,
		},
		"no jobs": {
			gctx:     gang(),
			expected: None,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, tc.gctx.SchedulingType())
		})
	}
}
