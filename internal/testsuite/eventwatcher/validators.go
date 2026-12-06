package eventwatcher

import (
	"regexp"

	"github.com/pkg/errors"

	"github.com/armadaproject/armada/pkg/api"
)

func assertEvent(expected *api.EventMessage, actual *api.EventMessage) error {
	switch e := expected.Events.(type) {
	case *api.EventMessage_Failed:
		v := actual.Events.(*api.EventMessage_Failed)
		return assertEventFailed(e, v)
	case *api.EventMessage_Preempted:
		v := actual.Events.(*api.EventMessage_Preempted)
		return assertEventPreempted(e, v)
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

func assertEventPreempted(expected *api.EventMessage_Preempted, actual *api.EventMessage_Preempted) error {
	if actual == nil {
		return errors.Errorf("unexpected nil event 'actual'")
	}
	// The check compares retryable in every case, so a testcase that expects the preemption to end the job rejects a
	// preemption that a retry policy retries.
	if expected.Preempted.GetRetryable() != actual.Preempted.GetRetryable() {
		return errors.Errorf("expected retryable=%t but got retryable=%t",
			expected.Preempted.GetRetryable(), actual.Preempted.GetRetryable())
	}
	return nil
}
