package job

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/pkg/api"
)

func str(s string) *api.JobFilter_StringValue { return &api.JobFilter_StringValue{StringValue: s} }

func TestFilter_IsSentAsTheValueThatItHas(t *testing.T) {
	tests := map[string]struct {
		filter   Filter
		expected *api.JobFilter
	}{
		"text": {
			Filter{Field: "queue", Match: "exact", Value: "q1"},
			&api.JobFilter{Field: "queue", Match: api.JobMatch_JOB_MATCH_EXACT, Value: str("q1")},
		},
		"a number as it was written": {
			Filter{Field: "cpu", Match: "greaterThan", Value: json.Number("2500")},
			&api.JobFilter{Field: "cpu", Match: api.JobMatch_JOB_MATCH_GREATER_THAN, Value: &api.JobFilter_NumberValue{NumberValue: 2500}},
		},
		"a large number is not rounded": {
			Filter{Field: "memory", Match: "lessThanOrEqualTo", Value: json.Number("9007199254740993")},
			&api.JobFilter{Field: "memory", Match: api.JobMatch_JOB_MATCH_LESS_THAN_OR_EQUAL_TO, Value: &api.JobFilter_NumberValue{NumberValue: 9007199254740993}},
		},
		"a whole number that was decoded as a float": {
			Filter{Field: "priority", Match: "greaterThanOrEqualTo", Value: float64(3)},
			&api.JobFilter{Field: "priority", Match: api.JobMatch_JOB_MATCH_GREATER_THAN_OR_EQUAL_TO, Value: &api.JobFilter_NumberValue{NumberValue: 3}},
		},
		"a list of text": {
			Filter{Field: "state", Match: "anyOf", Value: []any{"RUNNING", "QUEUED"}},
			&api.JobFilter{Field: "state", Match: api.JobMatch_JOB_MATCH_ANY_OF, Value: &api.JobFilter_StringListValue{
				StringListValue: &api.StringList{Values: []string{"RUNNING", "QUEUED"}},
			}},
		},
		"an annotation": {
			Filter{Field: "team", Match: "startsWith", Value: "da", IsAnnotation: true},
			&api.JobFilter{Field: "team", Match: api.JobMatch_JOB_MATCH_STARTS_WITH, Value: str("da"), IsAnnotation: true},
		},
		"exists needs no value": {
			Filter{Field: "team", Match: "exists", IsAnnotation: true},
			&api.JobFilter{Field: "team", Match: api.JobMatch_JOB_MATCH_EXISTS, IsAnnotation: true},
		},
		"exists ignores a value it is given": {
			Filter{Field: "team", Match: "exists", Value: "whatever"},
			&api.JobFilter{Field: "team", Match: api.JobMatch_JOB_MATCH_EXISTS},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := tc.filter.toApi()

			require.NoError(t, err)
			assert.Equal(t, tc.expected, got)
		})
	}
}

func TestEveryMatchHasAnApiMatch(t *testing.T) {
	for name, match := range matches {
		assert.NotEqual(t, api.JobMatch_JOB_MATCH_UNSPECIFIED, match, name)
	}
	// Every match of the API can be asked for, so a match that is added to it is not forgotten here.
	for value, name := range api.JobMatch_name {
		if value == int32(api.JobMatch_JOB_MATCH_UNSPECIFIED) {
			continue
		}
		found := false
		for _, m := range matches {
			found = found || int32(m) == value
		}
		assert.True(t, found, "the match %s of the API has no name for the command line", name)
	}
}

func TestFilter_ThatCannotBeSentIsReported(t *testing.T) {
	tests := map[string]struct {
		filter  *Filter
		message string
	}{
		"null":                {nil, "is null"},
		"no field":            {&Filter{Match: "exact", Value: "x"}, "has no field"},
		"no match":            {&Filter{Field: "queue", Value: "x"}, `match "" is not one of`},
		"a match that is not": {&Filter{Field: "queue", Match: "equals", Value: "x"}, `match "equals" is not one of anyOf, contains, exact`},
		"no value":            {&Filter{Field: "queue", Match: "exact"}, "match exact needs a value"},
		"any of a text":       {&Filter{Field: "state", Match: "anyOf", Value: "RUNNING"}, "anyOf needs a list"},
		"any of a number":     {&Filter{Field: "cpu", Match: "anyOf", Value: json.Number("3")}, "anyOf needs a list"},
		"any of none":         {&Filter{Field: "state", Match: "anyOf", Value: []any{}}, "at least one value"},
		"any of numbers":      {&Filter{Field: "cpu", Match: "anyOf", Value: []any{json.Number("1")}}, "must be strings"},
		"a list for exact":    {&Filter{Field: "queue", Match: "exact", Value: []any{"a"}}, "needs one value, not a list"},
		"a fraction":          {&Filter{Field: "cpu", Match: "greaterThan", Value: json.Number("2.5")}, "not a whole number"},
		"a float fraction":    {&Filter{Field: "cpu", Match: "greaterThan", Value: 2.5}, "not a whole number"},
		"a yes or no":         {&Filter{Field: "queue", Match: "exact", Value: true}, "must be a string, a number"},
		"an object":           {&Filter{Field: "queue", Match: "exact", Value: map[string]any{"a": 1}}, "must be a string, a number"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := tc.filter.toApi()

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.message)
		})
	}
}

func TestOrder(t *testing.T) {
	asc, err := Order{Field: "submitted", Direction: "ASC"}.toApi()
	require.NoError(t, err)
	assert.Equal(t, &api.JobOrder{Field: "submitted", Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_ASC}, asc)

	desc, err := Order{Field: "jobId", Direction: "desc"}.toApi()
	require.NoError(t, err, "the direction is not case sensitive")
	assert.Equal(t, api.JobOrderDirection_JOB_ORDER_DIRECTION_DESC, desc.Direction)

	_, err = Order{Direction: "ASC"}.toApi()
	assert.ErrorContains(t, err, "order has no field")

	_, err = Order{Field: "queue", Direction: "UP"}.toApi()
	assert.ErrorContains(t, err, `direction "UP" is not ASC or DESC`)

	_, err = Order{Field: "queue"}.toApi()
	assert.ErrorContains(t, err, "is not ASC or DESC")
}

func TestListArgs_BuildTheRequest(t *testing.T) {
	args := ListArgs{
		Filters:       []*Filter{{Field: "queue", Match: "exact", Value: "q1"}},
		Order:         Order{Field: "jobId", Direction: "DESC"},
		ActiveJobSets: true,
		Skip:          5,
		Take:          20,
	}

	request, err := args.request()

	require.NoError(t, err)
	assert.Equal(t, &api.ListJobsRequest{
		Filters:       []*api.JobFilter{{Field: "queue", Match: api.JobMatch_JOB_MATCH_EXACT, Value: str("q1")}},
		Order:         &api.JobOrder{Field: "jobId", Direction: api.JobOrderDirection_JOB_ORDER_DIRECTION_DESC},
		Skip:          5,
		Take:          20,
		ActiveJobSets: true,
	}, request)
	assert.NoError(t, args.Validate())
}

func TestListArgs_SayWhichFilterIsNotValid(t *testing.T) {
	args := ListArgs{
		Filters: []*Filter{
			{Field: "queue", Match: "exact", Value: "q1"},
			{Field: "state", Match: "anyOf", Value: "RUNNING"},
		},
		Order: Order{Field: "jobId", Direction: "DESC"},
		Take:  10,
	}

	err := args.Validate()

	require.Error(t, err)
	assert.Equal(t, "filter 2: match anyOf needs a list of values", err.Error())
}

func TestListArgs_NoFiltersIsEveryJob(t *testing.T) {
	request, err := ListArgs{Order: Order{Field: "jobId", Direction: "ASC"}, Take: 1}.request()

	require.NoError(t, err)
	assert.Empty(t, request.Filters)
}
