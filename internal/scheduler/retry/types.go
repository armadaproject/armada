package retry

import (
	"fmt"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/armadaproject/armada/pkg/api"
)

// Policy is the internal representation used by the engine.
// Converted from the api.RetryPolicy proto at cache refresh time.
type Policy struct {
	Name          string
	RetryLimit    uint32
	DefaultAction api.RetryAction
	Rules         []Rule
}

// Rule defines a single matching rule within a policy.
// OnSubcategory narrows a category match. Empty matches any subcategory.
type Rule struct {
	Action        api.RetryAction
	OnCategory    string
	OnSubcategory string
	// Mutation describes changes applied to the job when this rule retries it.
	Mutation Mutation
}

// Mutation groups the changes applied to a job on a policy-driven retry.
// Fields are additive. The zero value applies no changes.
type Mutation struct {
	// Affinity changes where the retry is allowed to run.
	Affinity AffinityMutation
	// Resources bumps the retried job's resource requirements.
	Resources ResourceMutation
}

// AffinityMutation groups placement changes applied to a retried job.
type AffinityMutation struct {
	// AvoidSameNode steers the retry away from every node a previous run
	// attempted. This matches the lease-return retry behaviour.
	AvoidSameNode bool
}

// ResourceMutation groups per-resource bumps applied to a retried job.
type ResourceMutation struct {
	Memory ResourceBump
}

// ResourceBump grows one resource on retry. The semantics live on
// api.RetryResourceBump; write-time validation enforces them. The zero value
// applies no bump.
type ResourceBump struct {
	// Static adds a fixed amount.
	Static *resource.Quantity
	// Factor multiplies the current amount.
	Factor float64
}

// IsZero reports whether the bump applies no change.
func (b ResourceBump) IsZero() bool {
	return b.Static == nil && b.Factor == 0
}

// Decision identifies which gate produced an engine verdict. It is used as
// a prometheus label value, so it must stay low-cardinality.
type Decision string

const (
	DecisionRetry           Decision = "retry"
	DecisionFailRule        Decision = "fail_rule"
	DecisionFailPolicyLimit Decision = "fail_policy_limit"
	DecisionFailGlobalLimit Decision = "fail_global_limit"
	DecisionFailDefault     Decision = "fail_default"
	// DecisionNoError is returned when there is no run error to evaluate. It
	// gives the nil-error path a non-empty metrics label instead of a gap.
	DecisionNoError Decision = "no_error"
	// DecisionRetryUnschedulable records a granted retry the scheduler
	// abandoned because the mutated job fits no node. The engine never
	// returns it. The scheduler records it in place of DecisionRetry.
	DecisionRetryUnschedulable Decision = "retry_unschedulable"
)

// Result is the output of the retry engine evaluation.
type Result struct {
	ShouldRetry bool
	Reason      string
	// Decision is the typed counterpart of Reason, suitable for metrics. It is
	// always set.
	Decision Decision
	// Mutation is the mutation of the rule that decided the retry. It is the
	// zero value unless a rule matched and its action was Retry.
	Mutation Mutation
}

// ValidatePolicy checks that a policy has valid fields.
func ValidatePolicy(p Policy) error {
	if p.Name == "" {
		return fmt.Errorf("policy name must not be empty")
	}
	if !isValidAction(p.DefaultAction) {
		return fmt.Errorf("unknown action %s for DefaultAction", p.DefaultAction)
	}
	for i := range p.Rules {
		if err := validateRule(i, p.Rules[i]); err != nil {
			return err
		}
	}
	return nil
}

func validateRule(index int, rule Rule) error {
	if !isValidAction(rule.Action) {
		return fmt.Errorf("rule %d: unknown action %s", index, rule.Action)
	}
	if rule.OnCategory == "" {
		return fmt.Errorf("rule %d: OnCategory must be set", index)
	}
	return nil
}

// isValidAction reports whether an action is fail or retry. RETRY_ACTION_UNSPECIFIED and any unknown
// value are invalid, because a silent default could turn a truncated proto into a policy that retries
// everything.
func isValidAction(action api.RetryAction) bool {
	return action == api.RetryAction_RETRY_ACTION_FAIL || action == api.RetryAction_RETRY_ACTION_RETRY
}
