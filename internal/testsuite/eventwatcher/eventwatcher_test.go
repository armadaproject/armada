package eventwatcher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/pkg/api"
)

func TestIsTerminalEvent(t *testing.T) {
	tests := map[string]struct {
		retryable bool
		expected  bool
	}{
		"a preemption that ends the job is terminal":               {retryable: false, expected: true},
		"a preemption that a retry policy retries is not terminal": {retryable: true, expected: false},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			msg := &api.EventMessage{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{JobId: "1", Retryable: tc.retryable}}}
			assert.Equal(t, tc.expected, isTerminalEvent(msg))
		})
	}
}

func TestErrorOnNoActiveJobs(t *testing.T) {
	submitted := func(jobId string) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Submitted{Submitted: &api.JobSubmittedEvent{JobId: jobId}}}
	}
	preempted := func(jobId string) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{JobId: jobId}}}
	}
	failed := func(jobId string) *api.EventMessage {
		return &api.EventMessage{Events: &api.EventMessage_Failed{Failed: &api.JobFailedEvent{JobId: jobId}}}
	}

	tests := map[string]struct {
		jobIds         map[string]bool
		events         []*api.EventMessage
		expectNoActive bool
	}{
		"Preempted job exits": {
			jobIds:         map[string]bool{"1": true},
			events:         []*api.EventMessage{submitted("1"), preempted("1")},
			expectNoActive: true,
		},
		"Preempted then failed job counts as one exit": {
			jobIds:         map[string]bool{"1": true, "2": true},
			events:         []*api.EventMessage{submitted("1"), submitted("2"), preempted("1"), failed("1")},
			expectNoActive: false,
		},
		"Retryable preempted job stays active": {
			jobIds: map[string]bool{"1": true},
			events: []*api.EventMessage{
				submitted("1"),
				{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{JobId: "1", Retryable: true}}},
			},
			expectNoActive: false,
		},
		"A retried job exits once at its terminal preemption": {
			jobIds: map[string]bool{"1": true},
			events: []*api.EventMessage{
				submitted("1"),
				{Events: &api.EventMessage_Preempted{Preempted: &api.JobPreemptedEvent{JobId: "1", Retryable: true}}},
				preempted("1"),
			},
			expectNoActive: true,
		},
		"Duplicate preempted event counts as one exit": {
			jobIds:         map[string]bool{"1": true, "2": true},
			events:         []*api.EventMessage{submitted("1"), submitted("2"), preempted("1"), preempted("1")},
			expectNoActive: false,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			t.Cleanup(cancel)
			c := make(chan *api.EventMessage, len(tc.events))
			for _, event := range tc.events {
				c <- event
			}

			err := ErrorOnNoActiveJobs(ctx, c, tc.jobIds)

			if tc.expectNoActive {
				assert.EqualError(t, err, "no jobs active")
			} else {
				assert.NoError(t, err)
			}
		})
	}
}
