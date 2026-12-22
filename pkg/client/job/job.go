package job

import (
	"bytes"
	"encoding/json"
	"regexp"
	"strings"
	"time"

	"github.com/gogo/protobuf/types"

	"github.com/armadaproject/armada/pkg/api"
)

// Job is a job as armadactl prints it: its state, queue, resources and runs, and, when it is the one job that was asked
// for, its job spec and why it did not succeed. The names of what is printed are the ones that the Lookout UI and its
// API use.
type Job struct {
	Annotations        map[string]string `json:"annotations,omitempty"`
	Cancelled          *time.Time        `json:"cancelled,omitempty"`
	CancelReason       string            `json:"cancelReason,omitempty"`
	CancelUser         string            `json:"cancelUser,omitempty"`
	Cluster            string            `json:"cluster,omitempty"`
	Cpu                int64             `json:"cpu"`
	Duplicate          bool              `json:"duplicate,omitempty"`
	EphemeralStorage   int64             `json:"ephemeralStorage"`
	ExitCode           *int32            `json:"exitCode,omitempty"`
	Gpu                int64             `json:"gpu"`
	JobId              string            `json:"jobId"`
	JobSet             string            `json:"jobSet"`
	LastActiveRunId    string            `json:"lastActiveRunId,omitempty"`
	LastTransitionTime time.Time         `json:"lastTransitionTime"`
	Memory             int64             `json:"memory"`
	Namespace          string            `json:"namespace,omitempty"`
	Node               string            `json:"node,omitempty"`
	Owner              string            `json:"owner"`
	Pool               string            `json:"pool,omitempty"`
	PreemptUser        string            `json:"preemptUser,omitempty"`
	Priority           int64             `json:"priority"`
	PriorityClass      string            `json:"priorityClass,omitempty"`
	Queue              string            `json:"queue"`
	ReprioritizeUser   string            `json:"reprioritizeUser,omitempty"`
	Runs               []*Run            `json:"runs"`
	RuntimeSeconds     int32             `json:"runtimeSeconds"`
	State              string            `json:"state"`
	Submitted          time.Time         `json:"submitted"`

	// JobSpec is the job as it was submitted. It is only there for one job, not for the jobs of a listing.
	JobSpec json.RawMessage `json:"jobSpec,omitempty"`
	// Error is why the job was rejected, which is the only error that is recorded for a job itself. Any other failure
	// is on the runs.
	Error string `json:"error,omitempty"`
}

// Run is a run of a job.
type Run struct {
	Cluster            string           `json:"cluster"`
	ExitCode           *int32           `json:"exitCode,omitempty"`
	FailureCategory    string           `json:"failureCategory,omitempty"`
	FailureSubcategory string           `json:"failureSubcategory,omitempty"`
	Finished           *time.Time       `json:"finished,omitempty"`
	IngressAddresses   map[int32]string `json:"ingressAddresses,omitempty"`
	JobRunState        string           `json:"jobRunState"`
	Leased             *time.Time       `json:"leased,omitempty"`
	Node               string           `json:"node,omitempty"`
	Pending            *time.Time       `json:"pending,omitempty"`
	PodName            string           `json:"podName,omitempty"`
	Pool               string           `json:"pool,omitempty"`
	RunId              string           `json:"runId"`
	Started            *time.Time       `json:"started,omitempty"`

	// RunDetails is why the run did not succeed, as far as is recorded. It is only there for the runs of one job.
	RunDetails *RunDetails `json:"runDetails,omitempty"`
}

// RunDetails is what is recorded about a run beyond its state: why it failed, what the executor reported about it
// when it ended, and why the scheduler ended it. What there is nothing for is left out.
type RunDetails struct {
	Error        string `json:"error,omitempty"`
	DebugMessage string `json:"debugMessage,omitempty"`
	// SchedulerTerminationReason is the JSON object that the scheduler records, which has a reason and the arguments
	// that it is made of, such as who cancelled the job. It is printed as that object, and not as the text of it.
	SchedulerTerminationReason json.RawMessage `json:"schedulerTerminationReason,omitempty"`
}

func (d RunDetails) empty() bool {
	return d.Error == "" && d.DebugMessage == "" && len(d.SchedulerTerminationReason) == 0
}

// newRunDetails makes the details of a run of what the API says of it. The text that the executor and the scheduler
// wrote has the whitespace that they end it with taken off, and the error is left out when it only says what the
// reason of the scheduler says.
func newRunDetails(d *api.JobRunDetails) RunDetails {
	details := RunDetails{
		Error:        strings.TrimSpace(d.Error),
		DebugMessage: strings.TrimSpace(d.DebugMessage),
	}
	reason := strings.TrimSpace(d.SchedulerTerminationReason)
	if reason == "" {
		return details
	}
	var parsed struct {
		Reason string `json:"reason"`
	}
	var object map[string]json.RawMessage
	if err := json.Unmarshal([]byte(reason), &object); err == nil && object != nil {
		// Kept as it was written, so that numbers in the arguments are not rounded.
		var compact bytes.Buffer
		if err := json.Compact(&compact, []byte(reason)); err == nil {
			details.SchedulerTerminationReason = compact.Bytes()
		}
		_ = json.Unmarshal([]byte(reason), &parsed)
		if parsed.Reason != "" && strings.TrimSpace(parsed.Reason) == details.Error {
			details.Error = ""
		}
	} else {
		// Not JSON, such as the text that an older scheduler wrote: printed as the text.
		details.SchedulerTerminationReason, _ = json.Marshal(reason)
	}
	return details
}

// poolHeading is the line that the scheduler starts the message about a pool with.
var poolHeading = regexp.MustCompile(`(?m)^(pool [^\n:]*):\n`)

// cleanRejectionReason makes the reason that the scheduler gives for rejecting a job fit to read. The scheduler writes
// a message per pool, each ending in a line of dashes, which would be printed as "\n\n---\n" at the end of the text.
// Those are taken off, and the heading of a pool goes on the line of its message.
func cleanRejectionReason(reason string) string {
	var messages []string
	for _, m := range strings.Split(reason, "\n---\n") {
		if m = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(m), "---")); m != "" {
			messages = append(messages, strings.TrimSpace(poolHeading.ReplaceAllString(m+"\n", "$1: ")))
		}
	}
	return strings.TrimSpace(strings.Join(messages, "\n"))
}

// runStateNames are the names of the states of a run that are printed, which are the ones of the Lookout UI.
var runStateNames = map[api.JobRunState]string{
	api.JobRunState_RUN_STATE_UNKNOWN:            "RUN_UNKNOWN",
	api.JobRunState_RUN_STATE_LEASED:             "RUN_LEASED",
	api.JobRunState_RUN_STATE_PENDING:            "RUN_PENDING",
	api.JobRunState_RUN_STATE_RUNNING:            "RUN_RUNNING",
	api.JobRunState_RUN_STATE_SUCCEEDED:          "RUN_SUCCEEDED",
	api.JobRunState_RUN_STATE_FAILED:             "RUN_FAILED",
	api.JobRunState_RUN_STATE_PREEMPTED:          "RUN_PREEMPTED",
	api.JobRunState_RUN_STATE_CANCELLED:          "RUN_CANCELLED",
	api.JobRunState_RUN_STATE_LEASE_EXPIRED:      "RUN_LEASE_EXPIRED",
	api.JobRunState_RUNS_STATE_LEASE_RETURNED:    "RUN_LEASE_RETURNED",
	api.JobRunState_RUN_STATE_TERMINATED:         "RUN_TERMINATED",
	api.JobRunState_RUN_STATE_UNABLE_TO_SCHEDULE: "RUN_UNABLE_TO_SCHEDULE",
	api.JobRunState_RUN_STATE_MAX_RUNS_EXCEEDED:  "RUN_MAX_RUNS_EXCEEDED",
}

// runStateName is the name of a state of a run. A state that this does not know, which is one that a newer server has,
// is printed as the name the API gives it, so that it is not lost.
func runStateName(state api.JobRunState) string {
	if name, ok := runStateNames[state]; ok {
		return name
	}
	return strings.TrimPrefix(state.String(), "RUNS_STATE_")
}

// newJob makes a Job of a job as the API lists it.
func newJob(s *api.JobSummary) *Job {
	job := &Job{
		Annotations:        s.Annotations,
		Cancelled:          timePtr(s.CancelTs),
		CancelReason:       s.CancelReason,
		CancelUser:         s.CancelUser,
		Cluster:            s.Cluster,
		Cpu:                s.Cpu,
		Duplicate:          s.Duplicate,
		EphemeralStorage:   s.EphemeralStorage,
		ExitCode:           int32Ptr(s.ExitCode),
		Gpu:                s.Gpu,
		JobId:              s.JobId,
		JobSet:             s.Jobset,
		LastActiveRunId:    s.LatestRunId,
		LastTransitionTime: timeOf(s.LastTransitionTs),
		Memory:             s.Memory,
		Namespace:          s.Namespace,
		Node:               s.Node,
		Owner:              s.Owner,
		Pool:               s.Pool,
		PreemptUser:        s.PreemptUser,
		Priority:           s.Priority,
		PriorityClass:      s.PriorityClass,
		Queue:              s.Queue,
		ReprioritizeUser:   s.ReprioritizeUser,
		Runs:               make([]*Run, len(s.Runs)),
		RuntimeSeconds:     s.RuntimeSeconds,
		State:              s.State.String(),
		Submitted:          timeOf(s.SubmittedTs),
	}
	for i, r := range s.Runs {
		job.Runs[i] = newRun(r)
	}
	return job
}

// newRun makes a Run of a run as the API lists it.
func newRun(r *api.JobRunSummary) *Run {
	return &Run{
		Cluster:            r.Cluster,
		ExitCode:           int32Ptr(r.ExitCode),
		FailureCategory:    r.FailureCategory,
		FailureSubcategory: r.FailureSubcategory,
		Finished:           timePtr(r.FinishedTs),
		IngressAddresses:   r.IngressAddresses,
		JobRunState:        runStateName(r.State),
		Leased:             timePtr(r.LeasedTs),
		Node:               r.Node,
		Pending:            timePtr(r.PendingTs),
		PodName:            r.PodName,
		Pool:               r.Pool,
		RunId:              r.RunId,
		Started:            timePtr(r.StartedTs),
	}
}

// addDetails adds to a job what the API says of it beyond what it lists: its job spec, why it was rejected, and why
// each of its runs did not succeed.
func (j *Job) addDetails(d *api.JobDetails) error {
	if d.JobSpec != nil {
		// Not jsonpb, which cannot write the pod spec, whose Kubernetes types are not messages that it knows. These
		// have the JSON names that the Lookout UI shows.
		spec, err := json.Marshal(d.JobSpec)
		if err != nil {
			return err
		}
		j.JobSpec = spec
	}
	j.Error = cleanRejectionReason(d.RejectionReason)

	byRun := make(map[string]*api.JobRunDetails, len(d.JobRuns))
	for _, r := range d.JobRuns {
		byRun[r.RunId] = r
	}
	for _, run := range j.Runs {
		r, ok := byRun[run.RunId]
		if !ok {
			continue
		}
		details := newRunDetails(r)
		if !details.empty() {
			run.RunDetails = &details
		}
	}
	return nil
}

// timeOf is a time of the API, which is the zero time when it is not set.
func timeOf(ts *types.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	t, err := types.TimestampFromProto(ts)
	if err != nil {
		return time.Time{}
	}
	return t.UTC()
}

// timePtr is a time of the API, which is nil when it is not set.
func timePtr(ts *types.Timestamp) *time.Time {
	if ts == nil {
		return nil
	}
	t := timeOf(ts)
	if t.IsZero() {
		return nil
	}
	return &t
}

func int32Ptr(v *types.Int32Value) *int32 {
	if v == nil {
		return nil
	}
	return &v.Value
}
