package executorstate

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExecutorHealth_String(t *testing.T) {
	tests := map[string]struct {
		health   ExecutorHealth
		expected string
	}{
		"healthy": {
			health:   ExecutorHealth{ExecutorId: "executor"},
			expected: "executor: healthy",
		},
		"unhealthy lists every problem": {
			health: ExecutorHealth{ExecutorId: "executor", Problems: []ExecutorProblem{
				{Reason: ExecutorStale, Detail: "no heartbeat since 2026-01-01T00:00:00Z"},
				{Reason: ExecutorCordoned, Detail: "reason: maintenance"},
			}},
			expected: "executor: stale (no heartbeat since 2026-01-01T00:00:00Z), cordoned (reason: maintenance)",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.expected, tc.health.String())
		})
	}
}
