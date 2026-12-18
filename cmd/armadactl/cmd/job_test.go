package cmd

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/armadaproject/armada/internal/lookout/repository"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/armadaproject/armada/pkg/client/job"
)

func TestJobCommands_HaveOutputFlag(t *testing.T) {
	for name, cmd := range map[string]*cobra.Command{"get job": jobGetCmd(), "get jobs": jobsGetCmd()} {
		f := cmd.Flags().Lookup("output")
		require.NotNil(t, f, name)
		assert.Equal(t, "o", f.Shorthand, name)
	}
}

func TestGetJobCmd_NeedsExactlyOneJobId(t *testing.T) {
	cmd := jobGetCmd()

	assert.Error(t, cmd.Args(cmd, nil))
	assert.NoError(t, cmd.Args(cmd, []string{"a"}))
	assert.Error(t, cmd.Args(cmd, []string{"a", "b"}))
}

func TestGetJobsCmd_TakesNoArguments(t *testing.T) {
	cmd := jobsGetCmd()

	assert.NoError(t, cmd.Args(cmd, nil))
	assert.Error(t, cmd.Args(cmd, []string{"a"}))
}

func TestGetCmd_HasTheJobCommands(t *testing.T) {
	names := map[string]bool{}
	for _, c := range getCmd().Commands() {
		names[c.Name()] = true
	}
	assert.True(t, names["job"])
	assert.True(t, names["jobs"])
	assert.True(t, names["job-report"], "the report of the scheduler for a job is still there")
}

func listArgsFor(t *testing.T, flags map[string]string) (job.ListArgs, error) {
	t.Helper()
	cmd := jobsGetCmd()
	for name, value := range flags {
		require.NoError(t, cmd.Flags().Set(name, value), name)
	}
	return jobListArgs(cmd)
}

func writeFile(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "flag.json")
	require.NoError(t, os.WriteFile(path, []byte(contents), 0o600))
	return path
}

func TestJobListArgs_Defaults(t *testing.T) {
	args, err := listArgsFor(t, nil)

	require.NoError(t, err)
	assert.Empty(t, args.Filters)
	assert.Equal(t, job.Order{Field: "jobId", Direction: "DESC"}, args.Order)
	assert.False(t, args.ActiveJobSets)
	assert.Equal(t, 0, args.Skip)
	assert.Equal(t, 100, args.Take)
}

func TestJobListArgs_ReadsTheFlags(t *testing.T) {
	args, err := listArgsFor(t, map[string]string{
		"filters": `[
			{"field": "queue", "match": "anyOf", "value": ["a", "b"]},
			{"field": "team", "match": "exact", "value": "data", "isAnnotation": true},
			{"field": "team", "match": "exists", "isAnnotation": true},
			{"field": "cpu", "match": "greaterThan", "value": 2500}]`,
		"order":           `{"field": "queue", "direction": "ASC"}`,
		"active-job-sets": "true",
		"skip":            "5",
		"take":            "20",
	})

	require.NoError(t, err)
	assert.Equal(t, []*job.Filter{
		{Field: "queue", Match: "anyOf", Value: []any{"a", "b"}},
		{Field: "team", Match: "exact", Value: "data", IsAnnotation: true},
		{Field: "team", Match: "exists", IsAnnotation: true},
		{Field: "cpu", Match: "greaterThan", Value: json.Number("2500")},
	}, args.Filters)
	assert.Equal(t, job.Order{Field: "queue", Direction: "ASC"}, args.Order)
	assert.True(t, args.ActiveJobSets)
	assert.Equal(t, 5, args.Skip)
	assert.Equal(t, 20, args.Take)
}

// A float cannot hold every whole number, and the numbers of a job, such as its memory in bytes, can be large.
func TestJobListArgs_KeepsANumberAsItWasWritten(t *testing.T) {
	args, err := listArgsFor(t, map[string]string{
		"filters": `[{"field": "memory", "match": "greaterThan", "value": 9007199254740993}]`,
	})

	require.NoError(t, err)
	assert.Equal(t, json.Number("9007199254740993"), args.Filters[0].Value)
}

func TestJobListArgs_ReadsFilesWhenTheValueStartsWithAtSign(t *testing.T) {
	args, err := listArgsFor(t, map[string]string{
		"filters": "@" + writeFile(t, `[{"field": "queue", "match": "exact", "value": "a"}]`),
		"order":   "@" + writeFile(t, `{"field": "jobId", "direction": "DESC"}`),
	})

	require.NoError(t, err)
	assert.Equal(t, []*job.Filter{{Field: "queue", Match: "exact", Value: "a"}}, args.Filters)
	assert.Equal(t, job.Order{Field: "jobId", Direction: "DESC"}, args.Order)
}

func TestJobListArgs_Rejects(t *testing.T) {
	tests := map[string]struct {
		flags   map[string]string
		wantErr string
	}{
		"filters that are not json":               {map[string]string{"filters": "not-json"}, "invalid --filters"},
		"filters that are not a list":             {map[string]string{"filters": `{"field": "queue"}`}, "invalid --filters"},
		"filters with data after the list":        {map[string]string{"filters": `[] []`}, "unexpected data"},
		"filters with a closing bracket after":    {map[string]string{"filters": `[] ]`}, "unexpected data"},
		"filters with a closing brace after":      {map[string]string{"filters": `[] }`}, "unexpected data"},
		"an order with a closing brace after":     {map[string]string{"order": `{"field": "queue", "direction": "ASC"} }`}, "unexpected data"},
		"an order with a closing bracket after":   {map[string]string{"order": `{"field": "queue", "direction": "ASC"} ]`}, "unexpected data"},
		"a filter with a mistyped key":            {map[string]string{"filters": `[{"feild": "queue", "match": "exact"}]`}, `unknown field "feild"`},
		"a filter without a field":                {map[string]string{"filters": `[{"match": "exact", "value": "a"}]`}, "invalid request: filter 1: has no field"},
		"a filter without a match":                {map[string]string{"filters": `[{"field": "queue", "value": "a"}]`}, `invalid request: filter 1: match "" is not one of`},
		"a filter without a value":                {map[string]string{"filters": `[{"field": "queue", "match": "exact"}]`}, "invalid request: filter 1: match exact needs a value"},
		"a filter with an unknown match":          {map[string]string{"filters": `[{"field": "queue", "match": "exacct", "value": "a"}]`}, `match "exacct" is not one of anyOf`},
		"the second filter being invalid":         {map[string]string{"filters": `[{"field": "a", "match": "exact", "value": "x"}, {"field": "b", "match": "exact"}]`}, "filter 2: match exact needs a value"},
		"a null filter":                           {map[string]string{"filters": `[null]`}, "filter 1: is null"},
		"a fraction for a number":                 {map[string]string{"filters": `[{"field": "cpu", "match": "greaterThan", "value": 2.5}]`}, "not a whole number"},
		"any of a single value":                   {map[string]string{"filters": `[{"field": "state", "match": "anyOf", "value": "RUNNING"}]`}, "anyOf needs a list"},
		"filters from a file that is not there":   {map[string]string{"filters": "@/no/such/file.json"}, "invalid --filters"},
		"an order that is not json":               {map[string]string{"order": "queue"}, "invalid --order"},
		"an order with a mistyped key":            {map[string]string{"order": `{"feild": "queue", "direction": "ASC"}`}, `unknown field "feild"`},
		"an order without a direction":            {map[string]string{"order": `{"field": "queue"}`}, `invalid request: order direction "" is not ASC or DESC`},
		"an order without a field":                {map[string]string{"order": `{"direction": "ASC"}`}, "invalid request: order has no field"},
		"an order with an unknown direction":      {map[string]string{"order": `{"field": "queue", "direction": "UP"}`}, `direction "UP" is not ASC or DESC`},
		"a take of zero":                          {map[string]string{"take": "0"}, "invalid take"},
		"a negative skip":                         {map[string]string{"skip": "-1"}, "invalid skip"},
		"an order from a file that is not there":  {map[string]string{"order": "@/no/such/file.json"}, "invalid --order"},
		"an order from a file that is not json":   {map[string]string{"order": "@" + writeFile(t, "{")}, "invalid --order"},
		"filters from a file that are not a list": {map[string]string{"filters": "@" + writeFile(t, "{}")}, "invalid --filters"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := listArgsFor(t, tc.flags)

			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// The help names the fields that a listing can be filtered and ordered by. A name that the server rejects would send a
// reader of the help to an error, so each is checked against the rules of the server, which this is the only place to
// notice a change of in a test of the command.
func TestGetJobsHelp_NamesOnlyFieldsTheServerAccepts(t *testing.T) {
	tables := repository.NewTables()
	names := func(list string) []string {
		return strings.Split(strings.Replace(list, " and ", ", ", 1), ", ")
	}

	for _, field := range names(jobFilterFields) {
		col, err := tables.ColumnFromField(field)
		require.NoError(t, err, field)
		assert.True(t, tables.IsFilterable(col), "the help says that %s can be filtered on", field)
	}
	for _, field := range names(jobOrderFields) {
		col, err := tables.ColumnFromField(field)
		require.NoError(t, err, field)
		assert.True(t, tables.IsOrderable(col), "the help says that %s can be ordered by", field)
	}

	help := jobsGetCmd().Long
	assert.Contains(t, help, jobFilterFields)
	assert.Contains(t, help, jobOrderFields)
}

// Pages are found with skip and take, which cannot promise that no job is repeated or missed: not for jobs that have the
// same value of what they are ordered by, which are in no fixed order, and not for jobs that are added, removed or
// changed between two requests. The help must not say that it can, and must say what to do about the first.
func TestGetJobsHelp_DoesNotPromiseThatPagesNeverChange(t *testing.T) {
	help := jobsGetCmd().Long

	assert.NotContains(t, help, "without repeating or missing")
	assert.NotContains(t, help, "is the same in every request")
	assert.Contains(t, help, "are in no fixed order")
	assert.Contains(t, help, "order by jobId")
	assert.Contains(t, help, "can still move jobs from one page to another")
}
