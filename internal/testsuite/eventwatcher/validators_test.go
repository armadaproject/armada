package eventwatcher

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/pkg/api"
)

func TestAssertEvent_Preempted(t *testing.T) {
	preempted := func(retryable bool) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{JobId: "1", Retryable: retryable}}}
	}
	tests := map[string]struct {
		expected    *api.EventMessage
		actual      *api.EventMessage
		expectedErr string
	}{
		"a terminal preemption matches a terminal preemption": {
			expected: preempted(false),
			actual:   preempted(false),
		},
		"a retryable preemption matches a retryable preemption": {
			expected: preempted(true),
			actual:   preempted(true),
		},
		"an expected terminal preemption rejects a retryable preemption": {
			expected:    preempted(false),
			actual:      preempted(true),
			expectedErr: "expected retryable=false but got retryable=true",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := assertEvent(tc.expected, tc.actual)
			if tc.expectedErr == "" {
				assert.NoError(t, err)
			} else {
				assert.EqualError(t, err, tc.expectedErr)
			}
		})
	}
}
