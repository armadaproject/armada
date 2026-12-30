package job

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"github.com/pkg/errors"

	"github.com/armadaproject/armada/pkg/api"
)

// ListArgs is a request for a listing of jobs. A job must satisfy every filter.
type ListArgs struct {
	Filters []*Filter
	Order   Order
	// ActiveJobSets restricts the jobs to those in job sets that are still active.
	ActiveJobSets bool
	// Skip jobs before returning up to Take of them.
	Skip int
	Take int
}

// Filter is a condition that a job must meet. Its JSON is what the Lookout UI sends for a filter.
type Filter struct {
	// Field is the field of the job to compare, such as queue, state or cpu. For an annotation it is the name of the
	// annotation, with IsAnnotation set.
	Field string `json:"field"`
	// Match is how the value is compared: one of exact, anyOf, startsWith, contains, greaterThan, lessThan,
	// greaterThanOrEqualTo, lessThanOrEqualTo and exists.
	Match string `json:"match"`
	// Value is a string, a whole number, or for anyOf a list of strings. It is not needed for exists.
	Value        any  `json:"value,omitempty"`
	IsAnnotation bool `json:"isAnnotation,omitempty"`
}

// Order is what the jobs are ordered by, and in which direction.
type Order struct {
	Field string `json:"field"`
	// Direction is ASC or DESC.
	Direction string `json:"direction"`
}

var matches = map[string]api.JobMatch{
	"exact":                api.JobMatch_JOB_MATCH_EXACT,
	"anyOf":                api.JobMatch_JOB_MATCH_ANY_OF,
	"startsWith":           api.JobMatch_JOB_MATCH_STARTS_WITH,
	"contains":             api.JobMatch_JOB_MATCH_CONTAINS,
	"greaterThan":          api.JobMatch_JOB_MATCH_GREATER_THAN,
	"lessThan":             api.JobMatch_JOB_MATCH_LESS_THAN,
	"greaterThanOrEqualTo": api.JobMatch_JOB_MATCH_GREATER_THAN_OR_EQUAL_TO,
	"lessThanOrEqualTo":    api.JobMatch_JOB_MATCH_LESS_THAN_OR_EQUAL_TO,
	"exists":               api.JobMatch_JOB_MATCH_EXISTS,
}

// Validate checks what can be checked without the server, so a mistake is reported before anything is sent, and before
// any login, which may be interactive. The server checks the rest, such as which fields there are and which matches a
// field supports, and says so when a request is not valid.
func (a ListArgs) Validate() error {
	_, err := a.request()
	return err
}

// request is the request to the server for the arguments.
func (a ListArgs) request() (*api.ListJobsRequest, error) {
	filters := make([]*api.JobFilter, len(a.Filters))
	for i, f := range a.Filters {
		filter, err := f.toApi()
		if err != nil {
			return nil, fmt.Errorf("filter %d: %s", i+1, err)
		}
		filters[i] = filter
	}
	order, err := a.Order.toApi()
	if err != nil {
		return nil, err
	}
	// The request has them as 32 bit numbers. A larger one would not be refused but wrapped, so that skipping
	// 4294967296 jobs would skip none and give the first page.
	if int64(a.Skip) < 0 || int64(a.Skip) > math.MaxInt32 {
		return nil, fmt.Errorf("skip %d is out of range: it must be from 0 to %d", a.Skip, math.MaxInt32)
	}
	if int64(a.Take) < 1 || int64(a.Take) > math.MaxInt32 {
		return nil, fmt.Errorf("take %d is out of range: it must be from 1 to %d", a.Take, math.MaxInt32)
	}
	return &api.ListJobsRequest{
		Filters:       filters,
		Order:         order,
		Skip:          int32(a.Skip),
		Take:          int32(a.Take),
		ActiveJobSets: a.ActiveJobSets,
	}, nil
}

func (f *Filter) toApi() (*api.JobFilter, error) {
	if f == nil {
		return nil, errors.New("is null")
	}
	if f.Field == "" {
		return nil, errors.New("has no field")
	}
	match, ok := matches[f.Match]
	if !ok {
		return nil, fmt.Errorf("match %q is not one of %s", f.Match, strings.Join(matchNames(), ", "))
	}
	filter := &api.JobFilter{Field: f.Field, Match: match, IsAnnotation: f.IsAnnotation}
	if match == api.JobMatch_JOB_MATCH_EXISTS {
		return filter, nil // only the field is looked at
	}

	switch v := f.Value.(type) {
	case nil:
		return nil, fmt.Errorf("match %s needs a value", f.Match)
	case string:
		if match == api.JobMatch_JOB_MATCH_ANY_OF {
			return nil, errors.New("match anyOf needs a list of values")
		}
		filter.Value = &api.JobFilter_StringValue{StringValue: v}
	case json.Number, float64, int, int64:
		if match == api.JobMatch_JOB_MATCH_ANY_OF {
			return nil, errors.New("match anyOf needs a list of values")
		}
		n, err := wholeNumber(v)
		if err != nil {
			return nil, err
		}
		filter.Value = &api.JobFilter_NumberValue{NumberValue: n}
	case []any:
		list, err := stringList(v)
		if err != nil {
			return nil, err
		}
		if match != api.JobMatch_JOB_MATCH_ANY_OF {
			return nil, fmt.Errorf("match %s needs one value, not a list", f.Match)
		}
		filter.Value = &api.JobFilter_StringListValue{StringListValue: &api.StringList{Values: list}}
	case []string:
		if match != api.JobMatch_JOB_MATCH_ANY_OF {
			return nil, fmt.Errorf("match %s needs one value, not a list", f.Match)
		}
		if len(v) == 0 {
			return nil, errors.New("match anyOf needs at least one value")
		}
		filter.Value = &api.JobFilter_StringListValue{StringListValue: &api.StringList{Values: v}}
	default:
		return nil, fmt.Errorf("a value must be a string, a number, or for anyOf a list of strings, not %T", f.Value)
	}
	return filter, nil
}

func (o Order) toApi() (*api.JobOrder, error) {
	if o.Field == "" {
		return nil, errors.New("order has no field")
	}
	switch strings.ToUpper(o.Direction) {
	case "ASC":
		return &api.JobOrder{Field: o.Field, Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC}, nil
	case "DESC":
		return &api.JobOrder{Field: o.Field, Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_DESC}, nil
	}
	return nil, fmt.Errorf("order direction %q is not ASC or DESC", o.Direction)
}

// wholeNumber is a number of a filter as a whole number, which is what the numeric fields of a job are.
func wholeNumber(v any) (int64, error) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		if err != nil {
			return 0, fmt.Errorf("the number %s is not a whole number", n)
		}
		return i, nil
	case float64:
		// math.MaxInt64 is not a float64: it is rounded up to 2^63, which is not an int64, and would become a negative
		// number, so the number must be below it, not up to it.
		if n != math.Trunc(n) || n >= math.MaxInt64 || n < math.MinInt64 {
			return 0, fmt.Errorf("the number %s is not a whole number", strconv.FormatFloat(n, 'g', -1, 64))
		}
		return int64(n), nil
	case int:
		return int64(n), nil
	case int64:
		return n, nil
	}
	return 0, fmt.Errorf("%v is not a number", v)
}

func stringList(values []any) ([]string, error) {
	if len(values) == 0 {
		return nil, errors.New("match anyOf needs at least one value")
	}
	list := make([]string, len(values))
	for i, v := range values {
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("the values of a list must be strings, and %v is not", v)
		}
		list[i] = s
	}
	return list, nil
}

func matchNames() []string {
	names := make([]string, 0, len(matches))
	for name := range matches {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
