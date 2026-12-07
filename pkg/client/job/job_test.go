package job

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/pkg/api"
)

var (
	submitted = time.Date(2026, 12, 1, 20, 55, 21, 426_000_000, time.UTC)
	finished  = submitted.Add(8 * time.Second)
)

func ts(t time.Time) *types.Timestamp {
	p, err := types.TimestampProto(t)
	if err != nil {
		panic(err)
	}
	return p
}

func failedSummary() *api.JobSummary {
	return &api.JobSummary{
		JobId:            "job-1",
		Queue:            "demo",
		Jobset:           "set-1",
		Namespace:        "default",
		Owner:            "admin",
		State:            api.JobState_FAILED,
		SubmittedTs:      ts(submitted),
		LastTransitionTs: ts(finished),
		Priority:         3,
		PriorityClass:    "armada-default",
		Cpu:              100,
		Memory:           67108864,
		EphemeralStorage: 8589934592,
		Annotations:      map[string]string{"team": "data"},
		LatestRunId:      "run-1",
		Cluster:          "local-cluster",
		Node:             "worker",
		ExitCode:         &types.Int32Value{Value: 3},
		RuntimeSeconds:   5,
		Runs: []*api.JobRunSummary{{
			RunId:              "run-1",
			State:              api.JobRunState_RUN_STATE_FAILED,
			Cluster:            "local-cluster",
			Node:               "worker",
			Pool:               "default",
			LeasedTs:           ts(submitted.Add(time.Second)),
			StartedTs:          ts(submitted.Add(2 * time.Second)),
			FinishedTs:         ts(finished),
			ExitCode:           &types.Int32Value{Value: 3},
			PodName:            "armada-job-1-0",
			FailureCategory:    "application",
			FailureSubcategory: "exit_code",
		}},
	}
}

func TestNewJob_HasWhatTheApiListsOfIt(t *testing.T) {
	job := newJob(failedSummary())

	assert.Equal(t, "job-1", job.JobId)
	assert.Equal(t, "set-1", job.JobSet)
	assert.Equal(t, "FAILED", job.State)
	assert.Equal(t, submitted, job.Submitted)
	assert.Equal(t, finished, job.LastTransitionTime)
	assert.Nil(t, job.Cancelled, "a time that is not set is not the zero time")
	assert.Equal(t, int32(3), *job.ExitCode)
	assert.EqualValues(t, 67108864, job.Memory)
	assert.Equal(t, map[string]string{"team": "data"}, job.Annotations)
	require.Len(t, job.Runs, 1)
	run := job.Runs[0]
	assert.Equal(t, "RUN_FAILED", run.JobRunState)
	assert.Equal(t, finished, *run.Finished)
	assert.Nil(t, run.Pending)
	assert.Equal(t, "application", run.FailureCategory)
	assert.Nil(t, run.RunDetails, "a listing has no details of its runs")
	assert.Empty(t, job.JobSpec)
	assert.Empty(t, job.Error)
}

// What is printed has the names that the Lookout UI uses, which people have in their scripts and in their heads.
func TestJob_IsPrintedWithTheNamesOfTheLookoutUi(t *testing.T) {
	b, err := json.Marshal(newJob(failedSummary()))
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(b, &got))
	for _, key := range []string{
		"jobId", "jobSet", "queue", "owner", "namespace", "state", "submitted", "lastTransitionTime", "priority",
		"priorityClass", "cpu", "memory", "ephemeralStorage", "gpu", "annotations", "lastActiveRunId", "cluster", "node",
		"exitCode", "runtimeSeconds", "runs",
	} {
		assert.Contains(t, got, key)
	}
	for _, key := range []string{"jobSpec", "error", "cancelled", "cancelReason", "preemptUser"} {
		assert.NotContains(t, got, key, "what a job has nothing for is left out")
	}
	run := got["runs"].([]any)[0].(map[string]any)
	for _, key := range []string{"runId", "jobRunState", "cluster", "node", "pool", "leased", "started", "finished", "exitCode", "podName", "failureCategory", "failureSubcategory"} {
		assert.Contains(t, run, key)
	}
	assert.Equal(t, "2026-12-01T20:55:21.426Z", got["submitted"], "times are in UTC, as the Lookout UI has them")
	assert.NotContains(t, run, "pending")
	assert.NotContains(t, run, "runDetails")
}

func TestEveryStateOfARunHasAName(t *testing.T) {
	for value, apiName := range api.JobRunState_name {
		name := runStateName(api.JobRunState(value))
		assert.True(t, strings.HasPrefix(name, "RUN_"), "%s is printed as %s", apiName, name)
		assert.NotContains(t, name, "STATE", "%s is printed as %s", apiName, name)
	}
	assert.Equal(t, "RUN_LEASE_RETURNED", runStateName(api.JobRunState_RUNS_STATE_LEASE_RETURNED))
	assert.Equal(t, "RUN_CANCELLED", runStateName(api.JobRunState_RUN_STATE_CANCELLED))
	assert.Equal(t, "RUN_TERMINATED", runStateName(api.JobRunState_RUN_STATE_TERMINATED))
}

// A server that is newer than this armadactl may have a state that it does not know. It is shown, not hidden.
func TestAStateOfARunThatIsNotKnownIsShownAsTheApiNamesIt(t *testing.T) {
	assert.Equal(t, "99", runStateName(api.JobRunState(99)))
}

func TestAddDetails_AddsTheSpecAndWhyTheRunsFailed(t *testing.T) {
	job := newJob(failedSummary())
	job.Runs = append(job.Runs, &Run{RunId: "run-0", JobRunState: "RUN_LEASE_RETURNED"})

	err := job.addDetails(&api.JobDetails{
		JobId: "job-1",
		// With a pod spec, which is most of a job spec, and which a marshaller of messages cannot write.
		JobSpec: &api.Job{
			Id: "job-1", JobSetId: "set-1", Queue: "demo", Namespace: "default",
			PodSpec: &v1.PodSpec{Containers: []v1.Container{{Name: "boom", Image: "alpine:latest", Command: []string{"sh", "-c", "exit 3"}}}},
		},
		JobRuns: []*api.JobRunDetails{
			{
				RunId:                      "run-1",
				Error:                      "Container boom failed with exit code 3",
				DebugMessage:               `{"trigger":"podFailed"}`,
				SchedulerTerminationReason: `{"reason":"cancelled by user"}`,
			},
			{RunId: "run-0"}, // nothing recorded
		},
	})

	require.NoError(t, err)
	assert.Equal(t, &RunDetails{
		Error:                      "Container boom failed with exit code 3",
		DebugMessage:               `{"trigger":"podFailed"}`,
		SchedulerTerminationReason: json.RawMessage(`{"reason":"cancelled by user"}`),
	}, job.Runs[0].RunDetails)
	assert.Nil(t, job.Runs[1].RunDetails, "a run with nothing recorded has no details")
	assert.Empty(t, job.Error)

	var spec map[string]any
	require.NoError(t, json.Unmarshal(job.JobSpec, &spec))
	assert.Equal(t, "set-1", spec["jobSetId"], "the job spec is in camel case, as it is everywhere else")
	assert.Equal(t, "demo", spec["queue"])
	containers := spec["podSpec"].(map[string]any)["containers"].([]any)
	assert.Equal(t, "alpine:latest", containers[0].(map[string]any)["image"])
}

func TestAddDetails_SaysWhyAJobWasRejected(t *testing.T) {
	job := newJob(&api.JobSummary{JobId: "job-2", State: api.JobState_REJECTED})

	require.NoError(t, job.addDetails(&api.JobDetails{JobId: "job-2", RejectionReason: "requests more than any node has"}))

	assert.Equal(t, "requests more than any node has", job.Error)
	assert.Empty(t, job.JobSpec, "no spec to add when the server sent none")
}

func TestNewRunDetails(t *testing.T) {
	for name, tc := range map[string]struct {
		in   *api.JobRunDetails
		want RunDetails
	}{
		"the reason of the scheduler is printed as the object that it is": {
			in: &api.JobRunDetails{SchedulerTerminationReason: `{"args": {"requestor": "anonymous"}, "reason": "cancelled by user"}`},
			want: RunDetails{
				SchedulerTerminationReason: json.RawMessage(`{"args":{"requestor":"anonymous"},"reason":"cancelled by user"}`),
			},
		},
		"the numbers of the arguments are not rounded": {
			in:   &api.JobRunDetails{SchedulerTerminationReason: `{"args": {"id": 12345678901234567890}, "reason": "r"}`},
			want: RunDetails{SchedulerTerminationReason: json.RawMessage(`{"args":{"id":12345678901234567890},"reason":"r"}`)},
		},
		"an error that only repeats the reason is left out": {
			in: &api.JobRunDetails{
				Error:                      "Preempted by anonymous - on request",
				SchedulerTerminationReason: `{"args": {"requestor": "anonymous"}, "reason": "Preempted by anonymous - on request"}`,
			},
			want: RunDetails{
				SchedulerTerminationReason: json.RawMessage(`{"args":{"requestor":"anonymous"},"reason":"Preempted by anonymous - on request"}`),
			},
		},
		"an error that says more than the reason is kept": {
			in: &api.JobRunDetails{Error: "the pod was deleted", SchedulerTerminationReason: `{"reason": "preempted"}`},
			want: RunDetails{
				Error:                      "the pod was deleted",
				SchedulerTerminationReason: json.RawMessage(`{"reason":"preempted"}`),
			},
		},
		"a reason that is not JSON is printed as text": {
			in:   &api.JobRunDetails{SchedulerTerminationReason: "lease expired\n"},
			want: RunDetails{SchedulerTerminationReason: json.RawMessage(`"lease expired"`)},
		},
		"the whitespace that the text ends in is taken off": {
			in:   &api.JobRunDetails{Error: "Container main failed with exit code 1 because Error: \n", DebugMessage: " debug\n"},
			want: RunDetails{Error: "Container main failed with exit code 1 because Error:", DebugMessage: "debug"},
		},
		"nothing recorded": {in: &api.JobRunDetails{}, want: RunDetails{}},
	} {
		t.Run(name, func(t *testing.T) {
			got := newRunDetails(tc.in)
			assert.Equal(t, tc.want.Error, got.Error)
			assert.Equal(t, tc.want.DebugMessage, got.DebugMessage)
			if len(tc.want.SchedulerTerminationReason) == 0 {
				assert.Empty(t, got.SchedulerTerminationReason)
			} else {
				assert.JSONEq(t, string(tc.want.SchedulerTerminationReason), string(got.SchedulerTerminationReason))
			}
			assert.Equal(t, tc.want.empty(), got.empty())
		})
	}
}

func TestCleanRejectionReason(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"one pool: the separator and the heading's line break are gone": {
			in:   "pool default:\njob/gang requests resources (cpu=1k) which exceeds the total limit\n\n---\n",
			want: "pool default: job/gang requests resources (cpu=1k) which exceeds the total limit",
		},
		"two pools: a line each": {
			in:   "pool a:\nno node fits\n\n---\npool b:\nover the limit\n\n---\n",
			want: "pool a: no node fits\npool b: over the limit",
		},
		"text that is not in that form is only trimmed":   {in: "  requests more than any node has\n", want: "requests more than any node has"},
		"a message of more than one line keeps its lines": {in: "pool p:\nline 1\nline 2\n---\n", want: "pool p: line 1\nline 2"},
		"nothing": {in: "", want: ""},
	} {
		t.Run(name, func(t *testing.T) { assert.Equal(t, tc.want, cleanRejectionReason(tc.in)) })
	}
}
