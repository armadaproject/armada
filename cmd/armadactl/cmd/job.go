package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/armadaproject/armada/internal/armadactl"
	"github.com/armadaproject/armada/pkg/client/job"
)

// The fields that a listing of jobs can be filtered and ordered by, as the help of get jobs says. A test checks them
// against the server, so that the help cannot name a field that it rejects.
const (
	jobFilterFields = "jobId, runId, queue, jobSet, owner, namespace, state, cpu, memory, ephemeralStorage, gpu, " +
		"priority, priorityClass, submitted, cluster, node and pool"
	jobOrderFields = "jobId, jobSet, queue, state, submitted and lastTransitionTime"
)

func jobGetCmd() *cobra.Command {
	a := armadactl.New()
	return withOutputFlag(&cobra.Command{
		Use:   "job <job-id>",
		Short: "Get information about a job",
		Long: "Get the full details of a job, given by its id: its state, resources and runs, why its runs did not " +
			"succeed or why it was rejected, and its job spec. The details are printed as yaml, or as json with " +
			"--output json.",
		Args: cobra.ExactArgs(1),
		PreRunE: func(cmd *cobra.Command, args []string) error {
			return initParams(cmd, a.Params)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return a.GetJob(args[0])
		},
	}, a)
}

func jobsGetCmd() *cobra.Command {
	a := armadactl.New()
	cmd := &cobra.Command{
		Use:   "jobs",
		Short: "List jobs",
		Long: "List the jobs that meet the filters, in an order, a page at a time. The details of each job are printed " +
			"as yaml, or as json with --output json, without the job specs or why runs did not succeed: use get job " +
			"for those.\n\n" +
			"--filters is a JSON list of filters, and a job must satisfy all of them. A filter has a field, a match, " +
			"a value and, for annotations, isAnnotation set to true with the annotation's name as the field:\n" +
			`  {"field": "queue", "match": "exact", "value": "my-queue"}` + "\n" +
			"match is one of exact, anyOf, startsWith, contains, greaterThan, lessThan, greaterThanOrEqualTo, " +
			"lessThanOrEqualTo and exists. The value of anyOf is a list of strings, and that of a number such as cpu " +
			"or memory is a whole number. Which matches a field supports is up to the server, which says so when a " +
			"filter is not valid. States are in upper case, for example RUNNING. The fields that can be filtered on are " +
			jobFilterFields + ".\n\n" +
			"--order is a JSON object with the field to order by, one of " + jobOrderFields + ", and a direction, ASC or " +
			"DESC. Jobs that have the same value of that field, such as the time they were submitted, are in no fixed " +
			"order, so --skip and --take can repeat a job or miss one between pages: order by jobId, which no two jobs " +
			"share, to avoid that. --skip and --take count the jobs that meet the filters when the request is made, so " +
			"jobs that are added, removed or changed between two requests can still move jobs from one page to another. " +
			"The job id starts with the time the job was created, so the default, newest first, is by job id.\n\n" +
			"For --filters and --order, a value starting with @ is the path of a file to read the JSON from.",
		Example: `  # Running or queued jobs in a queue
  armadactl get jobs --filters '[
    {"field": "queue", "match": "exact", "value": "my-queue"},
    {"field": "state", "match": "anyOf", "value": ["RUNNING", "QUEUED"]}]'

  # Jobs with an annotation, oldest first, ten at a time
  armadactl get jobs --filters '[{"field": "team", "match": "exact", "value": "data", "isAnnotation": true}]' \
    --order '{"field": "jobId", "direction": "ASC"}' --take 10

  # Filters from a file, as yaml
  armadactl get jobs --filters @filters.json -o yaml`,
		Args: cobra.NoArgs,
		PreRunE: func(cmd *cobra.Command, args []string) error {
			return initParams(cmd, a.Params)
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			listArgs, err := jobListArgs(cmd)
			if err != nil {
				return err
			}
			return a.ListJobs(listArgs)
		},
	}
	cmd.Flags().String("filters", "[]", "Filters, as a JSON list, or @file to read it from a file.")
	cmd.Flags().String("order", `{"field": "jobId", "direction": "DESC"}`, "How to order the jobs, as a JSON object, or @file to read it from a file.")
	cmd.Flags().Bool("active-job-sets", false, "Only jobs in job sets that are still active.")
	cmd.Flags().Int("skip", 0, "How many jobs to skip, for paging.")
	cmd.Flags().Int("take", 100, "The most jobs to return.")
	return withOutputFlag(cmd, a)
}

// jobListArgs builds the request for a listing from the flags of the get jobs command.
func jobListArgs(cmd *cobra.Command) (job.ListArgs, error) {
	var args job.ListArgs
	f := cmd.Flags()

	filters, err := jsonFlag(cmd, "filters")
	if err != nil {
		return args, err
	}
	if err := decodeStrict(filters, &args.Filters); err != nil {
		return args, fmt.Errorf("invalid --filters: %s", err)
	}

	order, err := jsonFlag(cmd, "order")
	if err != nil {
		return args, err
	}
	if err := decodeStrict(order, &args.Order); err != nil {
		return args, fmt.Errorf("invalid --order: %s", err)
	}

	if args.ActiveJobSets, err = f.GetBool("active-job-sets"); err != nil {
		return args, err
	}
	if args.Skip, err = f.GetInt("skip"); err != nil {
		return args, err
	}
	if args.Skip < 0 {
		return args, fmt.Errorf("invalid skip %d: must not be negative", args.Skip)
	}
	if args.Take, err = f.GetInt("take"); err != nil {
		return args, err
	}
	if args.Take < 1 {
		return args, fmt.Errorf("invalid take %d: must be at least 1", args.Take)
	}

	// What can be checked without the server is checked here, before anything is sent, and before any login, which may
	// be interactive.
	if err := args.Validate(); err != nil {
		return args, fmt.Errorf("invalid request: %s", err)
	}
	return args, nil
}

// jsonFlag returns the JSON given as the value of a flag, which is the contents of a file when it starts with @.
func jsonFlag(cmd *cobra.Command, name string) ([]byte, error) {
	value, err := cmd.Flags().GetString(name)
	if err != nil {
		return nil, err
	}
	if path, ok := strings.CutPrefix(value, "@"); ok {
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("invalid --%s: %s", name, err)
		}
		return b, nil
	}
	return []byte(value), nil
}

// decodeStrict decodes JSON into v, failing on fields v does not have, which would be mistyped names. Numbers are kept
// as they were written, so that a large whole number is not rounded on the way.
func decodeStrict(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	d.UseNumber()
	if err := d.Decode(v); err != nil {
		return err
	}
	// d.More() is not enough, as it reports false at a closing delimiter, so "[] ]" would pass. Anything but the end of
	// the input after the value is a mistake, whether another value or a syntax error.
	if err := d.Decode(&json.RawMessage{}); err != io.EOF {
		return fmt.Errorf("unexpected data after the JSON value")
	}
	return nil
}
