package testsuite

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/armadaproject/armada/internal/testsuite/eventwatcher"
)

func TestWithGroupError(t *testing.T) {
	assertionErr := &eventwatcher.ErrEventTooEarly{}
	tests := map[string]struct {
		groupErr        error
		expectedMessage string
	}{
		"no group error returns the assertion error":   {expectedMessage: assertionErr.Error()},
		"a group error keeps the assertion error type": {groupErr: context.Canceled, expectedMessage: assertionErr.Error() + ": context canceled"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := withGroupError(assertionErr, tc.groupErr)

			assert.EqualError(t, err, tc.expectedMessage)
			var tooEarly *eventwatcher.ErrEventTooEarly
			assert.ErrorAs(t, err, &tooEarly)
		})
	}
}
