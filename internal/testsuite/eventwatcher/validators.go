package eventwatcher

import (
	"fmt"
	"regexp"
	"time"

	"github.com/pkg/errors"

	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/pkg/api"
)

func assertEvent(expected *api.EventMessage, actual *api.EventMessage) error {
	switch e := expected.Events.(type) {
	case *api.EventMessage_Failed:
		v := actual.Events.(*api.EventMessage_Failed)
		return assertEventFailed(e, v)
	default:
		return nil
	}
}

func assertEventFailed(expected *api.EventMessage_Failed, actual *api.EventMessage_Failed) error {
	if actual == nil {
		return errors.Errorf("unexpected nil event 'actual'")
	}

	if reason := expected.Failed.GetReason(); reason != "" {
		re, err := regexp.Compile(reason)
		if err != nil {
			return errors.Errorf("failed to compile regex %q: %v", reason, err)
		}
		if !re.MatchString(actual.Failed.GetReason()) {
			return errors.Errorf(
				"error asserting failure reason: expected %s, got %s",
				reason, actual.Failed.GetReason(),
			)
		}
	}

	if cat := expected.Failed.GetFailureCategory(); cat != "" && cat != actual.Failed.GetFailureCategory() {
		return errors.Errorf("expected failure_category %q but got %q", cat, actual.Failed.GetFailureCategory())
	}

	if sub := expected.Failed.GetFailureSubcategory(); sub != "" && sub != actual.Failed.GetFailureSubcategory() {
		return errors.Errorf("expected failure_subcategory %q but got %q", sub, actual.Failed.GetFailureSubcategory())
	}

	// retryable is compared unconditionally, unlike the category fields above:
	// a testcase expecting a terminal failure (the zero value, retryable=false)
	// must reject a retryable, non-terminal failure rather than pass silently.
	if expected.Failed.GetRetryable() != actual.Failed.GetRetryable() {
		return errors.Errorf("expected retryable=%t but got retryable=%t",
			expected.Failed.GetRetryable(), actual.Failed.GetRetryable())
	}

	return nil
}

// assertMinSecondsAfterPrevious returns an error when actual was created less than minSeconds after previous.
// previous is the event that matched the previous expected event of the same job.
// It is nil only for the first expected event, which has no minimum.
func assertMinSecondsAfterPrevious(minSeconds uint32, previous *api.EventMessage, actual *api.EventMessage) error {
	if minSeconds == 0 {
		return nil
	}
	previousEvent, err := api.UnwrapEvent(previous)
	if err != nil {
		return err
	}
	actualEvent, err := api.UnwrapEvent(actual)
	if err != nil {
		return err
	}
	gap := protoutil.ToStdTime(actualEvent.GetCreated()).Sub(protoutil.ToStdTime(previousEvent.GetCreated()))
	if gap < time.Duration(minSeconds)*time.Second {
		return &ErrEventTooEarly{message: fmt.Sprintf(
			"expected %s to be created at least %ds after %s, but the gap is %s",
			actual.ShortString(), minSeconds, previous.ShortString(), gap,
		)}
	}
	return nil
}

// ErrEventTooEarly indicates that an expected event was created less than its minimum time after the previous
// expected event. The test-suite report counts it as a test failure and not as a timeout.
type ErrEventTooEarly struct {
	message string
}

func (err *ErrEventTooEarly) Error() string {
	return err.message
}
