package testsuite

import (
	"testing"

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
