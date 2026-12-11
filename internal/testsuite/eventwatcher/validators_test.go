package eventwatcher

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
)

func TestAssertMinSecondsAfterPrevious(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cancelling := &api.EventMessage{Events: &api.EventMessage_Cancelling{Cancelling: &api.JobCancellingEvent{
		JobId:   "job-1",
		Created: protoutil.ToTimestamp(baseTime),
	}}}
	cancelledAfter := func(gap time.Duration) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Cancelled{Cancelled: &api.JobCancelledEvent{
			JobId:   "job-1",
			Created: protoutil.ToTimestamp(baseTime.Add(gap)),
		}}}
	}

	tests := map[string]struct {
		minSeconds  uint32
		previous    *api.EventMessage
		actual      *api.EventMessage
		expectError bool
	}{
		"An event with no minimum passes when it has no previous event": {
			minSeconds: 0,
			previous:   nil,
			actual:     cancelledAfter(0),
		},
		"An event created exactly the minimum after the previous event passes": {
			minSeconds: 15,
			previous:   cancelling,
			actual:     cancelledAfter(15 * time.Second),
		},
		"An event created more than the minimum after the previous event passes": {
			minSeconds: 15,
			previous:   cancelling,
			actual:     cancelledAfter(20 * time.Second),
		},
		"An event created less than the minimum after the previous event fails": {
			minSeconds:  15,
			previous:    cancelling,
			actual:      cancelledAfter(14 * time.Second),
			expectError: true,
		},
		"An event created more than the minimum before the previous event fails": {
			minSeconds:  15,
			previous:    cancelling,
			actual:      cancelledAfter(-20 * time.Second),
			expectError: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := assertMinSecondsAfterPrevious(tc.minSeconds, tc.previous, tc.actual)

			if tc.expectError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
