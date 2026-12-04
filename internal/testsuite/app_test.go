package testsuite

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/pkg/api"
)

func TestUnmarshalTestCase_MinSecondsAfterPrevious(t *testing.T) {
	tests := map[string]struct {
		yaml                                   string
		expectedMinSecondsAfterPreviousByIndex map[uint32]uint32
		expectedEvents                         []*api.EventMessage
		expectedError                          string
	}{
		"A test case without the key has no minimum": {
			yaml: `
queue: e2e-test-queue
---
expectedEvents:
  - submitted:
  - cancelled:
`,
			expectedEvents: []*api.EventMessage{
				{Events: &api.EventMessage_Submitted{Submitted: nil}},
				{Events: &api.EventMessage_Cancelled{Cancelled: nil}},
			},
		},
		"The key on an expected event gives the minimum for the index of that event": {
			yaml: `
queue: e2e-test-queue
---
expectedEvents:
  - submitted:
  - cancelling:
  - cancelled:
    minSecondsAfterPrevious: 15
`,
			expectedMinSecondsAfterPreviousByIndex: map[uint32]uint32{2: 15},
			expectedEvents: []*api.EventMessage{
				{Events: &api.EventMessage_Submitted{Submitted: nil}},
				{Events: &api.EventMessage_Cancelling{Cancelling: nil}},
				{Events: &api.EventMessage_Cancelled{Cancelled: nil}},
			},
		},
		"The key on the first expected event is an error": {
			yaml: `
queue: e2e-test-queue
---
expectedEvents:
  - submitted:
    minSecondsAfterPrevious: 15
  - cancelled:
`,
			expectedError: "minSecondsAfterPrevious is set on the first expected event, which has no previous expected event",
		},
		"A misspelled key is an error": {
			yaml: `
queue: e2e-test-queue
---
expectedEvents:
  - submitted:
  - cancelled:
    minSecondsAfterPrev: 15
`,
			expectedError: "expected event 1 has a key that is not an event or minSecondsAfterPrevious",
		},
		"The key inside an expected event is an error": {
			yaml: `
queue: e2e-test-queue
---
expectedEvents:
  - submitted:
  - cancelled:
      minSecondsAfterPrevious: 15
`,
			expectedError: "expected event 1 has minSecondsAfterPrevious inside cancelled, but the key belongs next to it",
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			testSpec := &api.TestSpec{}

			err := UnmarshalTestCase([]byte(tc.yaml), testSpec)

			if tc.expectedError != "" {
				assert.EqualError(t, err, tc.expectedError)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.expectedMinSecondsAfterPreviousByIndex, testSpec.MinSecondsAfterPreviousByIndex)
			assert.Equal(t, tc.expectedEvents, testSpec.ExpectedEvents)
		})
	}
}

func TestTestCaseReport_Collect_CountsAFailedTimingCheckAsAFailure(t *testing.T) {
	tests := map[string]struct {
		failureReason    string
		assertionFailure bool
		expectedFailure  float64
		expectedTimeout  float64
	}{
		"a failed timing check is a failure": {
			failureReason:    "expected cancelled to be created at least 15s after cancelling, but the gap is 2s",
			assertionFailure: true,
			expectedFailure:  1,
		},
		"another error is a timeout": {
			failureReason:   "context deadline exceeded",
			expectedTimeout: 1,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			report := NewTestCaseReport(&api.TestSpec{Name: "test"})
			report.FailureReason = tc.failureReason
			report.AssertionFailure = tc.assertionFailure

			values := map[string]float64{}
			metrics := make(chan prometheus.Metric, 10)
			report.Collect(metrics)
			close(metrics)
			for metric := range metrics {
				out := &dto.Metric{}
				require.NoError(t, metric.Write(out))
				values[metric.Desc().String()] = out.GetGauge().GetValue()
			}
			assert.Equal(t, tc.expectedFailure, values[report.testFailurePrometheusDesc.String()])
			assert.Equal(t, tc.expectedTimeout, values[report.testTimeoutPrometheusDesc.String()])
		})
	}
}
