package scheduleringester

import (
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/exp/constraints"
	"golang.org/x/exp/maps"
	"k8s.io/utils/strings/slices"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/ingest/metrics"
	"github.com/armadaproject/armada/internal/common/ingest/testfixtures"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	armadaslices "github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/common/util"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

const testQueueName = "test"

func TestWriteOps(t *testing.T) {
	jobIds := make([]string, 10)
	for i := range jobIds {
		jobIds[i] = util.NewULID()
	}
	runIds := make([]string, 10)
	for i := range runIds {
		runIds[i] = uuid.NewString()
	}
	scheduledAtPriorities := []int32{5, 10}
	tests := map[string]struct {
		Ops             []DbOperation
		ExpectNoUpdates bool
	}{
		"InsertJobs": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
			},
			InsertJobs{
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
		}},
		"Submit Check": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
			},
			MarkJobsValidated{
				jobIds[0]: []string{"cpu"},
				jobIds[1]: []string{"gpu", "cpu"},
			},
		}},
		"InsertRuns": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
			},
			InsertRuns{
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2], ScheduledAtPriority: &scheduledAtPriorities[0]}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3], ScheduledAtPriority: &scheduledAtPriorities[1]}},
			},
			UpdateJobQueuedState{
				jobIds[0]: &JobQueuedStateUpdate{Queued: false, QueuedStateVersion: 1},
				jobIds[1]: &JobQueuedStateUpdate{Queued: false, QueuedStateVersion: 1},
				jobIds[2]: &JobQueuedStateUpdate{Queued: false, QueuedStateVersion: 1},
				jobIds[3]: &JobQueuedStateUpdate{Queued: false, QueuedStateVersion: 1},
			},
		}},
		"UpdateJobSetPriorities": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
				jobIds[4]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[4], Queue: "queue-2", JobSet: "set1"}},
			},
			UpdateJobSetPriorities{jobSets: map[JobSetKey]int64{{queue: testQueueName, jobSet: "set1"}: 1}, Requestor: testfixtures.UserId},
		}},
		"UpdateJobPriorities": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
			},
			&UpdateJobPriorities{
				key: JobReprioritiseKey{
					JobSetKey: JobSetKey{
						queue:  testQueueName,
						jobSet: "set1",
					},
					Priority: 3,
				},
				jobIds:    []string{jobIds[0], jobIds[2]},
				Requestor: testfixtures.UserId,
			},
		}},
		"MarkRunsForJobPreemptRequested": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set2"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: "queue-2", JobSet: "set1"}},
				jobIds[4]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[4], Queue: "queue-2", JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0], Queue: testQueueName, JobSet: "set1"}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1], Queue: testQueueName, JobSet: "set1"}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2], Queue: testQueueName, JobSet: "set2"}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3], Queue: "queue-2", JobSet: "set1"}},
				runIds[4]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[4], RunID: runIds[4], Queue: "queue-2", JobSet: "set2"}},
			},
			MarkRunsForJobPreemptRequested{
				preemptUser: "test-user",
				jobSets:     map[JobSetKey]map[string]string{{queue: testQueueName, jobSet: "set1"}: {jobIds[0]: "test-reason", jobIds[1]: "test-reason"}},
			},
		}},
		"PreemptNode": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: "queue-2", JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0], Queue: testQueueName, JobSet: "set1", Executor: "executor-1", Node: "node-1"}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1], Queue: testQueueName, JobSet: "set1", Executor: "executor-2", Node: "node-1"}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2], Queue: "queue-2", JobSet: "set1", Executor: "executor-1", Node: "node-1"}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3], Queue: testQueueName, JobSet: "set2", Executor: "executor-1", Node: "node-2"}},
			},
			PreemptNode{
				NodeOnExecutor{Node: "node-1", Executor: "executor-1"}: &PreemptOnNode{Name: "node-1", Executor: "executor-1", Queues: []string{testQueueName}},
			},
		}},
		"PreemptNode - PriorityClass": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1", SchedulingInfo: mustMarshalSchedulingInfo(t, "pc-1")}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1", SchedulingInfo: mustMarshalSchedulingInfo(t, "pc-2")}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0], Queue: testQueueName, JobSet: "set1", Executor: "executor-1", Node: "node-1"}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1], Queue: testQueueName, JobSet: "set1", Executor: "executor-1", Node: "node-1"}},
			},
			PreemptNode{
				NodeOnExecutor{Node: "node-1", Executor: "executor-1"}: &PreemptOnNode{
					Name:            "node-1",
					Executor:        "executor-1",
					Queues:          []string{testQueueName},
					PriorityClasses: []string{"pc-1"},
				},
			},
		}},
		"MarkJobSetsCancelRequested": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
				jobIds[4]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[4], Queue: "queue-2", JobSet: "set1"}},
			},
			MarkJobSetsCancelRequested{
				cancelUser: testfixtures.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set1"}: {cancelLeased: true, cancelQueued: true},
				},
			},
		}},
		"MarkJobSetsCancelRequested - Queued only": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1", Queued: true}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2", Queued: true}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1", Queued: false}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2", Queued: false}},
			},
			MarkJobSetsCancelRequested{
				cancelUser: testfixtures.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set1"}: {cancelLeased: false, cancelQueued: true},
				},
			},
		}},
		"MarkJobSetsCancelRequested - Leased only": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1", Queued: true}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2", Queued: true}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1", Queued: false}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2", Queued: false}},
			},
			MarkJobSetsCancelRequested{
				cancelUser: testfixtures.CancelUser,
				jobSets: map[JobSetKey]*JobSetCancelAction{
					{queue: testQueueName, jobSet: "set1"}: {cancelLeased: true, cancelQueued: false},
				},
			},
		}},
		"MarkJobsCancelRequested": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], Queue: testQueueName, JobSet: "set2"}},
			},
			MarkJobsCancelRequested{
				cancelUser: testfixtures.CancelUser,
				jobIds: map[JobSetKey][]string{
					{queue: testQueueName, jobSet: "set1"}: {jobIds[0]},
					{queue: testQueueName, jobSet: "set2"}: {jobIds[1]},
				},
			},
		}},
		"MarkJobsCancelled": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2]}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3]}},
			},
			MarkJobsCancelled{
				jobIds[0]: testfixtures.BaseTime,
				jobIds[1]: testfixtures.BaseTime.Add(time.Hour),
			},
		}},
		"MarkJobsSucceeded": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			MarkJobsSucceeded{
				jobIds[0]: true,
				jobIds[1]: true,
			},
		}},
		"MarkRunsPending": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
			},
			MarkRunsPending{
				runIds[0]: testfixtures.BaseTime,
				runIds[1]: testfixtures.BaseTime.Add(time.Hour),
			},
		}},
		"MarkRunsPreempted": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0]}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1]}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
			},
			MarkRunsPreempted{
				runIds[0]: testfixtures.BaseTime,
			},
		}},
		"MarkJobsFailed": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			MarkJobsFailed{
				jobIds[0]: true,
				jobIds[1]: true,
			},
		}},
		"MarkRunsSucceeded": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2]}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3]}},
			},
			MarkRunsSucceeded{
				runIds[0]: {JobId: jobIds[0], Time: testfixtures.BaseTime},
				runIds[1]: {JobId: jobIds[1], Time: testfixtures.BaseTime.Add(time.Hour)},
			},
		}},
		"UpdateJobSchedulingInfo": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
			},
			UpdateJobSchedulingInfo{
				jobIds[0]: &JobSchedulingInfoUpdate{
					JobSchedulingInfo:        []byte("job-0 info update"),
					JobSchedulingInfoVersion: 1,
				},
				jobIds[1]: &JobSchedulingInfoUpdate{
					JobSchedulingInfo:        []byte("job-1 info update"),
					JobSchedulingInfoVersion: 2,
				},
			},
		}},
		"Insert JobRunErrors": {Ops: []DbOperation{
			InsertJobRunErrors{
				runIds[0]: &schedulerdb.JobRunError{
					RunID: runIds[0],
					JobID: jobIds[0],
					Error: []byte{0x1},
				},
				runIds[1]: &schedulerdb.JobRunError{
					RunID: runIds[1],
					JobID: jobIds[1],
					Error: []byte{0x2},
				},
			},
		}},
		"MarkRunsFailed": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2]}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3]}},
			},
			MarkRunsFailed{
				runIds[0]: &JobRunFailed{LeaseReturned: true, FailureTime: testfixtures.BaseTime},
				runIds[1]: &JobRunFailed{LeaseReturned: true, RunAttempted: true, FailureTime: testfixtures.BaseTime.Add(time.Hour)},
				runIds[2]: &JobRunFailed{LeaseReturned: false, FailureTime: testfixtures.BaseTime},
			},
		}},
		"MarkRunsRunning": {Ops: []DbOperation{
			InsertJobs{
				jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], JobSet: "set1"}},
				jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], JobSet: "set2"}},
				jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], JobSet: "set1"}},
				jobIds[3]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[3], JobSet: "set2"}},
			},
			InsertRuns{
				runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0]}},
				runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1]}},
				runIds[2]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[2], RunID: runIds[2]}},
				runIds[3]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[3], RunID: runIds[3]}},
			},
			MarkRunsRunning{
				runIds[0]: testfixtures.BaseTime,
				runIds[1]: testfixtures.BaseTime.Add(time.Hour),
			},
		}},
		"Insert PositionMarkers": {Ops: []DbOperation{
			&InsertPartitionMarker{
				markers: []*schedulerdb.Marker{
					{
						GroupID:     uuid.New(),
						PartitionID: 1,
					},
					{
						GroupID:     uuid.New(),
						PartitionID: 3,
					},
					{
						GroupID:     uuid.New(),
						PartitionID: 2,
					},
				},
			},
		}},
		"Upsert Single Executor Setting": {Ops: []DbOperation{
			UpsertExecutorSettings{
				"executor-1": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-1",
					Cordoned:     true,
					CordonReason: "Bad Executor",
				},
			},
		}},
		"Upsert Multiple Executor Settings": {Ops: []DbOperation{
			UpsertExecutorSettings{
				"executor-1": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-1",
					Cordoned:     true,
					CordonReason: "Bad Executor",
				},
				"executor-2": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-2",
					Cordoned:     true,
					CordonReason: "Bad Executor",
				},
				"executor-3": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-3",
					Cordoned:     false,
					CordonReason: "",
				},
			},
		}},
		"Delete Single Executor Setting": {Ops: []DbOperation{
			DeleteExecutorSettings{
				"executor-1": &ExecutorSettingsDelete{
					ExecutorID: "executor-1",
				},
			},
		}},
		"Delete Multiple Executor Settings": {Ops: []DbOperation{
			UpsertExecutorSettings{
				"executor-1": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-1",
					Cordoned:     true,
					CordonReason: "Bad Executor",
				},
				"executor-2": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-2",
					Cordoned:     true,
					CordonReason: "Bad Executor",
				},
				"executor-3": &ExecutorSettingsUpsert{
					ExecutorID:   "executor-3",
					Cordoned:     false,
					CordonReason: "",
				},
			},
			DeleteExecutorSettings{
				"executor-1": &ExecutorSettingsDelete{
					ExecutorID: "executor-1",
				},
				"executor-2": &ExecutorSettingsDelete{
					ExecutorID: "executor-2",
				},
				"executor-3": &ExecutorSettingsDelete{
					ExecutorID: "executor-3",
				},
			},
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := schedulerdb.WithTestDb(func(_ *schedulerdb.Queries, db *pgxpool.Pool) error {
				schedulerDb := &SchedulerDb{db: db}
				serials := make(map[string]int64)
				for _, op := range tc.Ops {
					err := assertOpSuccess(t, schedulerDb, serials, addDefaultValues(op))
					if err != nil {
						return err
					}
				}
				return nil
			})
			assert.NoError(t, err)
		})
	}
}

func TestScoping(t *testing.T) {
	jobIds := make([]string, 10)
	for i := range jobIds {
		jobIds[i] = util.NewULID()
	}
	executorIds := []string{testfixtures.ExecutorId, testfixtures.ExecutorId2, testfixtures.ExecutorId3}
	tests := map[string]struct {
		Ops   []DbOperation
		Scope int
		Error bool
	}{
		"Single DbOp jobSet scope": {
			Ops: []DbOperation{
				InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},
			},
			Scope: JobSetEventsLockKey,
			Error: false,
		},
		"Multiple DbOp jobSet scope": {
			Ops: []DbOperation{
				InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}}, // 1
				MarkJobSetsCancelRequested{
					cancelUser: testfixtures.CancelUser,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: testQueueName, jobSet: "set1"}: {cancelQueued: true, cancelLeased: true},
					},
				}, // 2
				InsertJobs{jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}}}, // 3
				MarkJobSetsCancelRequested{
					cancelUser: testfixtures.CancelUser,
					jobSets: map[JobSetKey]*JobSetCancelAction{
						{queue: testQueueName, jobSet: "set2"}: {cancelQueued: true, cancelLeased: true},
					}, // 3
				},
				InsertJobs{jobIds[2]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[2], Queue: testQueueName, JobSet: "set1"}}}, // 3
			},
			Scope: JobSetEventsLockKey,
			Error: false,
		},
		"Single dBop no scope required": {
			Ops: []DbOperation{
				UpsertExecutorSettings{executorIds[0]: &ExecutorSettingsUpsert{
					ExecutorID:   testfixtures.ExecutorId,
					Cordoned:     true,
					CordonReason: testfixtures.ExecutorCordonReason,
				}},
			},
			Scope: InvalidLockKey,
			Error: true,
		},
		"Multiple dBop no scope required": {
			Ops: []DbOperation{
				UpsertExecutorSettings{executorIds[0]: &ExecutorSettingsUpsert{
					ExecutorID:   testfixtures.ExecutorId,
					Cordoned:     true,
					CordonReason: testfixtures.ExecutorCordonReason,
				}},
				DeleteExecutorSettings{executorIds[0]: &ExecutorSettingsDelete{
					ExecutorID: testfixtures.ExecutorId,
				}},
			},
			Scope: InvalidLockKey,
			Error: true,
		},
		// We shouldn't see this in practice
		"Mixed events dBop no scope required": {
			Ops: []DbOperation{
				UpsertExecutorSettings{executorIds[0]: &ExecutorSettingsUpsert{
					ExecutorID:   testfixtures.ExecutorId,
					Cordoned:     true,
					CordonReason: testfixtures.ExecutorCordonReason,
				}},
				DeleteExecutorSettings{executorIds[0]: &ExecutorSettingsDelete{
					ExecutorID: testfixtures.ExecutorId,
				}},
				InsertJobs{jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}}},
			},
			Scope: JobSetEventsLockKey,
			Error: false,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			actualScope, actualErr := getLockKey(tc.Ops)

			assert.Equal(t, tc.Scope, actualScope)
			assert.Equal(t, tc.Error, actualErr != nil)
		})
	}
}

func addDefaultValues(op DbOperation) DbOperation {
	switch o := op.(type) {
	case InsertJobs:
		for _, job := range o {
			if job.Metadata.Groups == nil {
				job.Metadata.Groups = make([]byte, 0)
			}
			if job.Metadata.SubmitMessage == nil {
				job.Metadata.SubmitMessage = make([]byte, 0)
			}
			if job.Job.SchedulingInfo == nil {
				job.Job.SchedulingInfo = make([]byte, 0)
			}
		}
	case InsertRuns:
	case UpdateJobSetPriorities:
	case MarkJobSetsCancelRequested:
	case MarkJobsCancelRequested:
	case MarkJobsSucceeded:
	case MarkJobsFailed:
	case *UpdateJobPriorities:
	case MarkRunsSucceeded:
	case MarkRunsFailed:
	case MarkRunsRunning:
	}
	return op
}

func assertOpSuccess(t *testing.T, schedulerDb *SchedulerDb, serials map[string]int64, op DbOperation) error {
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()

	// Apply the op to the database.
	err := pgx.BeginTxFunc(ctx, schedulerDb.db, pgx.TxOptions{
		IsoLevel:       pgx.ReadCommitted,
		AccessMode:     pgx.ReadWrite,
		DeferrableMode: pgx.Deferrable,
	}, func(tx pgx.Tx) error {
		return schedulerDb.WriteDbOp(ctx, tx, op)
	})
	if err != nil {
		return err
	}

	// Read back the state from the db to compare.
	queries := schedulerdb.New(schedulerDb.db)
	selectNewJobs := func(ctx *armadacontext.Context, serial int64) ([]schedulerdb.Job, error) {
		return queries.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: serial, Limit: 1000})
	}
	switch expected := op.(type) {
	case InsertJobs:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		actual := make(InsertJobs)
		for _, job := range jobs {
			job := job
			actual[job.JobID] = &JobInsertion{Job: &job}
			serials["jobs"] = max(serials["jobs"], job.Serial)
			if v, ok := expected[job.JobID]; ok {
				v.Job.Serial = job.Serial
				v.Job.LastModified = job.LastModified
			}
		}
		for k, v := range expected {
			// Compute Terminated field to match database GENERATED column: terminated = cancelled OR succeeded OR failed
			terminated := v.Job.Cancelled || v.Job.Succeeded || v.Job.Failed
			v.Job.Terminated = &terminated
			v.Metadata.SubmitMessage = nil
			v.Metadata.Groups = nil
			assert.Equal(t, v, actual[k])
		}
	case InsertRuns:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		actual := make(InsertRuns)
		for _, run := range runs {
			run := run
			actual[run.RunID] = &JobRunDetails{Queue: testQueueName, DbRun: &run}
			serials["runs"] = max(serials["runs"], run.Serial)
			if v, ok := expected[run.RunID]; ok {
				v.DbRun.Serial = run.Serial
				v.DbRun.LastModified = run.LastModified
				v.DbRun.Terminated = run.Terminated
			}
		}
		assert.Equal(t, expected, actual)
	case UpdateJobQueuedState:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			if e, ok := expected[job.JobID]; ok {
				assert.Equal(t, e.Queued, job.Queued)
				assert.Equal(t, e.QueuedStateVersion, job.QueuedVersion)
				numChanged++
			}
		}
		assert.Greater(t, numChanged, 0)
	case UpdateJobSchedulingInfo:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			if e, ok := expected[job.JobID]; ok {
				assert.Equal(t, e.JobSchedulingInfoVersion, job.SchedulingInfoVersion)
				assert.Equal(t, e.JobSchedulingInfo, job.SchedulingInfo)
				numChanged++
			}
		}
		assert.Greater(t, numChanged, 0)
	case UpdateJobSetPriorities:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			if e, ok := expected.jobSets[JobSetKey{queue: job.Queue, jobSet: job.JobSet}]; ok {
				assert.Equal(t, e, job.Priority)
				numChanged++
			}
		}
		assert.Greater(t, numChanged, 0)
	case MarkJobSetsCancelRequested:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		jobIds := make([]string, 0)
		for _, job := range jobs {
			if _, ok := expected.jobSets[JobSetKey{queue: job.Queue, jobSet: job.JobSet}]; ok {
				assert.True(t, job.CancelByJobsetRequested)
				numChanged++
				jobIds = append(jobIds, job.JobID)
			}
		}
		assert.Greater(t, numChanged, 0)
	case MarkJobsCancelRequested:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		expectedChanged := 0
		for _, ids := range expected.jobIds {
			expectedChanged += len(ids)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			if _, ok := expected.jobIds[JobSetKey{queue: job.Queue, jobSet: job.JobSet}]; ok {
				assert.True(t, job.CancelRequested)
				numChanged++
				jobIds = append(jobIds, job.JobID)
			}
		}
		assert.Equal(t, expectedChanged, numChanged)
	case MarkRunsForJobPreemptRequested:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}

		runsChanged := 0
		for _, job := range jobs {
			if req, ok := expected.jobSets[JobSetKey{queue: job.Queue, jobSet: job.JobSet}]; ok {
				runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
					Serial: serials["runs"],
					JobIds: []string{job.JobID},
				})
				if err != nil {
					return errors.WithStack(err)
				}
				for _, run := range runs {
					if _, ok := req[run.JobID]; ok {
						assert.True(t, run.PreemptRequested)
						runsChanged++
					}
				}
			}
		}

		assert.Greater(t, runsChanged, 0)
	case MarkJobsCancelled:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		jobIds := make([]string, 0)
		for _, job := range jobs {
			if _, ok := expected[job.JobID]; ok {
				assert.True(t, job.Cancelled)
				numChanged++
				jobIds = append(jobIds, job.JobID)
			}
		}
		assert.Equal(t, len(expected), numChanged)

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		runsChanged := 0
		for _, run := range runs {
			if _, ok := expected[run.JobID]; ok {
				assert.True(t, run.Cancelled)
				assert.Equal(t, expected[run.JobID], run.TerminatedTimestamp.UTC())
				runsChanged++
			}
		}
		assert.Equal(t, len(expected), runsChanged)
	case MarkJobsSucceeded:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			if _, ok := expected[job.JobID]; ok {
				assert.True(t, job.Succeeded)
				numChanged++
			}
		}
		assert.Equal(t, len(expected), numChanged)
	case MarkJobsFailed:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			if _, ok := expected[job.JobID]; ok {
				assert.True(t, job.Failed)
				numChanged++
			}
		}
		assert.Equal(t, len(expected), numChanged)
	case *UpdateJobPriorities:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, job := range jobs {
			jobSetKey := JobSetKey{queue: job.Queue, jobSet: job.JobSet}
			if expected.key.JobSetKey == jobSetKey {
				assert.Equal(t, expected.key.Priority, job.Priority)
				numChanged++
			}
		}
		assert.Equal(t, len(expected.jobIds), numChanged)
	case MarkRunsSucceeded:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, run := range runs {
			if _, ok := expected[run.RunID]; ok {
				assert.True(t, run.Succeeded)
				assert.Equal(t, expected[run.RunID].Time, run.TerminatedTimestamp.UTC())
				numChanged++
			}
		}
		assert.Equal(t, len(expected), len(runs))
	case MarkRunsFailed:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, run := range runs {
			if expectedRun, ok := expected[run.RunID]; ok {
				assert.True(t, run.Failed)
				assert.Equal(t, expectedRun.LeaseReturned, run.Returned)
				assert.Equal(t, expectedRun.RunAttempted, run.RunAttempted)
				assert.Equal(t, expectedRun.FailureTime, run.TerminatedTimestamp.UTC())
				numChanged++
			}
		}
		assert.Equal(t, len(expected), len(runs))
	case MarkRunsRunning:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, run := range runs {
			if _, ok := expected[run.RunID]; ok {
				assert.True(t, run.Running)
				assert.Equal(t, expected[run.RunID], run.RunningTimestamp.UTC())
				numChanged++
			}
		}
		assert.Equal(t, len(expected), len(runs))
	case MarkRunsPending:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}
		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, run := range runs {
			if _, ok := expected[run.RunID]; ok {
				assert.True(t, run.Pending)
				assert.Equal(t, expected[run.RunID], run.PendingTimestamp.UTC())
				numChanged++
			}
		}
		assert.Equal(t, numChanged, 2)
		assert.Equal(t, len(expected), len(runs))
	case MarkRunsPreempted:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobIds := make([]string, 0)
		for _, job := range jobs {
			jobIds = append(jobIds, job.JobID)
		}
		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{
			Serial: serials["runs"],
			JobIds: jobIds,
		})
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		for _, run := range runs {
			if _, ok := expected[run.RunID]; ok {
				assert.True(t, run.Preempted)
				assert.Equal(t, expected[run.RunID], run.PreemptedTimestamp.UTC())
				numChanged++
			}
		}
		assert.Equal(t, numChanged, 1)
		assert.Equal(t, len(expected), len(runs))
	case InsertJobRunErrors:
		expectedIds := maps.Keys(expected)
		as, err := queries.SelectRunErrorsById(ctx, expectedIds)
		if err != nil {
			return errors.WithStack(err)
		}
		actual := make(InsertJobRunErrors, len(as))
		for _, a := range as {
			actual[a.RunID] = &schedulerdb.JobRunError{
				RunID: a.RunID,
				JobID: a.JobID,
				Error: a.Error,
			}
		}
		assert.Equal(t, expected, actual)
	case *InsertPartitionMarker:
		actual, err := queries.SelectAllMarkers(ctx)
		require.NoError(t, err)
		require.Equal(t, len(expected.markers), len(actual))
		for i, expectedMarker := range actual {
			actualMarker := actual[i]
			assert.Equal(t, expectedMarker.GroupID, actualMarker.GroupID)
			assert.Equal(t, expectedMarker.PartitionID, actualMarker.PartitionID)
			assert.Equal(t, expectedMarker.Created, actualMarker.Created)
		}
	case MarkJobsValidated:
		jobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		numChanged := 0
		jobIds := make([]string, 0)
		for _, job := range jobs {
			if _, ok := expected[job.JobID]; ok {
				assert.True(t, job.Validated)
				numChanged++
				jobIds = append(jobIds, job.JobID)
			}
		}
		assert.Equal(t, len(expected), numChanged)
	case PreemptNode:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobById := make(map[string]schedulerdb.Job, len(jobs))
		jobIds := make([]string, 0, len(jobs))
		for _, job := range jobs {
			jobById[job.JobID] = job
			jobIds = append(jobIds, job.JobID)
		}
		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{Serial: 0, JobIds: jobIds})
		if err != nil {
			return errors.WithStack(err)
		}

		expectedRunIds := map[string]bool{}
		for nodeOnExecutor, req := range expected {
			inPriorityClasses := jobInPriorityClasses(req.PriorityClasses)
			for _, run := range runs {
				if run.Node != nodeOnExecutor.Node || run.Executor != nodeOnExecutor.Executor {
					continue
				}
				job, ok := jobById[run.JobID]
				if !ok {
					continue
				}
				if !slices.Contains(req.Queues, job.Queue) {
					continue
				}
				if len(req.PriorityClasses) > 0 {
					ok, err := inPriorityClasses(job)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
				expectedRunIds[run.RunID] = true
			}
		}

		updatedRuns, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{Serial: serials["runs"], JobIds: jobIds})
		if err != nil {
			return errors.WithStack(err)
		}
		assert.Equal(t, len(expectedRunIds), len(updatedRuns))
		for _, run := range updatedRuns {
			assert.True(t, expectedRunIds[run.RunID])
			assert.True(t, run.PreemptRequested)
		}
	case CancelNode:
		jobs, err := selectNewJobs(ctx, 0)
		if err != nil {
			return errors.WithStack(err)
		}
		jobById := make(map[string]schedulerdb.Job, len(jobs))
		jobIds := make([]string, 0, len(jobs))
		for _, job := range jobs {
			jobById[job.JobID] = job
			jobIds = append(jobIds, job.JobID)
		}
		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{Serial: 0, JobIds: jobIds})
		if err != nil {
			return errors.WithStack(err)
		}

		expectedJobIds := map[string]bool{}
		for nodeOnExecutor, req := range expected {
			inPriorityClasses := jobInPriorityClasses(req.PriorityClasses)
			for _, run := range runs {
				if run.Node != nodeOnExecutor.Node || run.Executor != nodeOnExecutor.Executor {
					continue
				}
				job, ok := jobById[run.JobID]
				if !ok {
					continue
				}
				if !slices.Contains(req.Queues, job.Queue) {
					continue
				}
				if len(req.PriorityClasses) > 0 {
					ok, err := inPriorityClasses(job)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
				expectedJobIds[job.JobID] = true
			}
		}

		updatedJobs, err := selectNewJobs(ctx, serials["jobs"])
		if err != nil {
			return errors.WithStack(err)
		}
		assert.Equal(t, len(expectedJobIds), len(updatedJobs))
		for _, job := range updatedJobs {
			assert.True(t, expectedJobIds[job.JobID])
			assert.True(t, job.CancelRequested)
		}
	case UpsertExecutorSettings:
		allSettings, err := queries.SelectAllExecutorSettings(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
		filtered := armadaslices.Filter(allSettings, func(e schedulerdb.ExecutorSetting) bool {
			_, ok := expected[e.ExecutorID]
			return ok
		})

		actual := UpsertExecutorSettings{}
		for _, a := range filtered {
			actual[a.ExecutorID] = &ExecutorSettingsUpsert{
				ExecutorID:   a.ExecutorID,
				Cordoned:     a.Cordoned,
				CordonReason: a.CordonReason,
			}
		}
		assert.Equal(t, expected, actual)
	case DeleteExecutorSettings:
		allSettings, err := queries.SelectAllExecutorSettings(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
		filtered := armadaslices.Filter(allSettings, func(e schedulerdb.ExecutorSetting) bool {
			_, ok := expected[e.ExecutorID]
			return ok
		})
		assert.Equal(t, 0, len(filtered))
	case DeleteExecutor:
		allExecutors, err := queries.SelectAllExecutors(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
		filtered := armadaslices.Filter(allExecutors, func(e schedulerdb.Executor) bool {
			_, ok := expected[e.ExecutorID]
			return ok
		})
		assert.Equal(t, 0, len(filtered))
	default:
		return errors.Errorf("received unexpected op %+v", op)
	}
	return nil
}

func TestDeleteExecutor(t *testing.T) {
	err := schedulerdb.WithTestDb(func(_ *schedulerdb.Queries, db *pgxpool.Pool) error {
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		// Seed an executor row.
		queries := schedulerdb.New(db)
		executorId := "executor-to-delete"
		err := queries.UpsertExecutor(ctx, schedulerdb.UpsertExecutorParams{
			ExecutorID:  executorId,
			LastRequest: []byte{},
			UpdateTime:  testfixtures.BaseTime,
		})
		if err != nil {
			return errors.WithStack(err)
		}

		// Apply the delete operation.
		schedulerDb := &SchedulerDb{db: db}
		err = pgx.BeginTxFunc(ctx, db, pgx.TxOptions{
			IsoLevel:       pgx.ReadCommitted,
			AccessMode:     pgx.ReadWrite,
			DeferrableMode: pgx.Deferrable,
		}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, DeleteExecutor{executorId: &ExecutorDelete{ExecutorID: executorId}})
		})
		if err != nil {
			return err
		}

		// Verify the row is gone.
		executors, err := queries.SelectAllExecutors(ctx)
		if err != nil {
			return errors.WithStack(err)
		}
		for _, e := range executors {
			assert.NotEqual(t, executorId, e.ExecutorID)
		}
		return nil
	})
	assert.NoError(t, err)
}

func TestStore(t *testing.T) {
	jobId := util.ULID().String()
	runId := uuid.NewString()
	groups := []byte("groups")
	submitMessage := []byte("submit-message")
	ops := []DbOperation{
		InsertJobs{
			jobId: &JobInsertion{
				Job: &schedulerdb.Job{
					JobID:          jobId,
					Queue:          testQueueName,
					JobSet:         "set1",
					SchedulingInfo: make([]byte, 0),
				},
				Metadata: JobInsertionMetadata{
					Groups:        groups,
					SubmitMessage: submitMessage,
				},
			},
		},
		InsertRuns{
			runId: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobId, RunID: runId, Executor: "executor", Pool: "pool"}},
		},
	}
	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 5*time.Second)
	defer cancel()
	err := schedulerdb.WithTestDb(func(q *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := NewSchedulerDb(db, metrics.NewMetrics("test"), time.Second, time.Second, 10*time.Second)
		err := schedulerDb.Store(ctx, &DbOperationsWithMessageIds{Ops: ops})
		require.NoError(t, err)

		jobIds, err := q.SelectAllJobIds(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{jobId}, jobIds)

		runIds, err := q.SelectAllRunIds(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{runId}, runIds)

		metadata, err := q.SelectJobMetadata(ctx, []string{jobId})
		require.NoError(t, err)
		require.Equal(t, []schedulerdb.JobMetadatum{{JobID: jobId, SubmitMessage: submitMessage, Groups: groups}}, metadata)

		return nil
	})
	require.NoError(t, err)
}

func max[E constraints.Ordered](a, b E) E {
	if a > b {
		return a
	}
	return b
}

func mustMarshalSchedulingInfo(t *testing.T, priorityClassName string) []byte {
	t.Helper()
	b, err := proto.Marshal(&schedulerobjects.JobSchedulingInfo{PriorityClassName: priorityClassName})
	require.NoError(t, err)
	return b
}

// TestCancelActorFirstWriteWins verifies that cancel_user is immutable after first non-empty write
func TestCancelActorFirstWriteWins(t *testing.T) {
	jobIds := []string{util.NewULID(), util.NewULID()}
	const alice = "alice"
	const bob = "bob"

	err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		// Insert jobs
		insertOp := InsertJobs{
			jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
			jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}},
		}
		err := assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertOp))
		require.NoError(t, err)

		// Alice cancels both jobs (first write)
		aliceCancelOp := MarkJobsCancelRequested{
			cancelUser: alice,
			jobIds: map[JobSetKey][]string{
				{queue: testQueueName, jobSet: "set1"}: {jobIds[0], jobIds[1]},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, aliceCancelOp)
		require.NoError(t, err)

		// Bob tries to cancel the same jobs (second write should NOT overwrite)
		bobCancelOp := MarkJobsCancelRequested{
			cancelUser: bob,
			jobIds: map[JobSetKey][]string{
				{queue: testQueueName, jobSet: "set1"}: {jobIds[0], jobIds[1]},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, bobCancelOp)
		require.NoError(t, err)

		// Verify that alice's cancel_user persists (first-write-wins)
		jobs, err := queries.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 100})
		require.NoError(t, err)
		require.Len(t, jobs, 2)

		for _, job := range jobs {
			assert.True(t, job.CancelRequested, "job should be marked as cancel requested")
			if assert.NotNil(t, job.CancelUser, "cancel_user should be present") {
				assert.Equal(t, alice, *job.CancelUser, "cancel_user should be alice (first writer), not bob")
			}
		}

		return nil
	})
	assert.NoError(t, err)
}

// TestPreemptRequestUpdatesRunsOnly verifies preemption is tracked on runs only.
func TestPreemptRequestUpdatesRunsOnly(t *testing.T) {
	jobIds := []string{util.NewULID(), util.NewULID()}
	runIds := []string{uuid.NewString(), uuid.NewString()}
	const alice = "alice"
	const bob = "bob"

	err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		// Insert jobs and runs
		insertJobOp := InsertJobs{
			jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1"}},
			jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1"}},
		}
		err := assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertJobOp))
		require.NoError(t, err)

		insertRunOp := InsertRuns{
			runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0], Queue: testQueueName, JobSet: "set1"}},
			runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1], Queue: testQueueName, JobSet: "set1"}},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertRunOp))
		require.NoError(t, err)

		// Alice preempts both jobs (first write)
		alicePreemptOp := MarkRunsForJobPreemptRequested{
			preemptUser: alice,
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {
					jobIds[0]: "Preempted by alice",
					jobIds[1]: "Preempted by alice",
				},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, alicePreemptOp)
		require.NoError(t, err)

		// Bob preempts the same jobs again.
		bobPreemptOp := MarkRunsForJobPreemptRequested{
			preemptUser: bob,
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {
					jobIds[0]: "Preempted by bob",
					jobIds[1]: "Preempted by bob",
				},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, bobPreemptOp)
		require.NoError(t, err)

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{Serial: 0, JobIds: jobIds})
		require.NoError(t, err)
		require.Len(t, runs, 2)

		for _, run := range runs {
			assert.True(t, run.PreemptRequested, "run should be marked as preempt requested")
			if assert.NotNil(t, run.PreemptReason, "preempt reason should be present") {
				assert.Equal(t, "Preempted by bob", *run.PreemptReason, "latest preempt reason should be persisted on runs")
			}
		}

		return nil
	})
	assert.NoError(t, err)
}

// TestReprioritiseActorLastWriteWins verifies that reprioritize_user is overwritten by latest actor
func TestReprioritiseActorLastWriteWins(t *testing.T) {
	jobIds := []string{util.NewULID(), util.NewULID()}
	const alice = "alice"
	const bob = "bob"
	const charlie = "charlie"

	err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		// Insert jobs
		insertOp := InsertJobs{
			jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1", Priority: 0}},
			jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1", Priority: 0}},
		}
		err := assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertOp))
		require.NoError(t, err)

		// Alice reprioritizes (first write)
		aliceReprioritiseOp := &UpdateJobPriorities{
			key: JobReprioritiseKey{
				JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"},
				Priority:  10,
			},
			jobIds:    []string{jobIds[0], jobIds[1]},
			Requestor: alice,
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, aliceReprioritiseOp)
		require.NoError(t, err)

		// Bob reprioritizes (second write should overwrite alice)
		bobReprioritiseOp := &UpdateJobPriorities{
			key: JobReprioritiseKey{
				JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"},
				Priority:  20,
			},
			jobIds:    []string{jobIds[0], jobIds[1]},
			Requestor: bob,
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, bobReprioritiseOp)
		require.NoError(t, err)

		// Charlie reprioritizes (third write should overwrite bob)
		charlieReprioritiseOp := &UpdateJobPriorities{
			key: JobReprioritiseKey{
				JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"},
				Priority:  30,
			},
			jobIds:    []string{jobIds[0], jobIds[1]},
			Requestor: charlie,
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, charlieReprioritiseOp)
		require.NoError(t, err)

		// Verify that charlie's reprioritize_user is stored (last-write-wins)
		jobs, err := queries.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 100})
		require.NoError(t, err)
		require.Len(t, jobs, 2)

		for _, job := range jobs {
			assert.Equal(t, int64(30), job.Priority, "priority should be 30 (charlie's value)")
			if assert.NotNil(t, job.ReprioritiseUser, "reprioritize_user should be present") {
				assert.Equal(t, charlie, *job.ReprioritiseUser, "reprioritize_user should be charlie (last writer), not alice or bob")
			}
		}

		return nil
	})
	assert.NoError(t, err)
}

// TestActorEmptyValueHandling verifies that empty/whitespace actors do not overwrite existing values
func TestActorEmptyValueHandling(t *testing.T) {
	jobIds := []string{util.NewULID(), util.NewULID()}
	runIds := []string{uuid.NewString(), uuid.NewString()}
	const alice = "alice"

	err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		// Insert jobs and runs
		insertJobOp := InsertJobs{
			jobIds[0]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[0], Queue: testQueueName, JobSet: "set1", Priority: 0}},
			jobIds[1]: &JobInsertion{Job: &schedulerdb.Job{JobID: jobIds[1], Queue: testQueueName, JobSet: "set1", Priority: 0}},
		}
		err := assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertJobOp))
		require.NoError(t, err)

		insertRunOp := InsertRuns{
			runIds[0]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[0], RunID: runIds[0], Queue: testQueueName, JobSet: "set1"}},
			runIds[1]: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobIds[1], RunID: runIds[1], Queue: testQueueName, JobSet: "set1"}},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertRunOp))
		require.NoError(t, err)

		// Alice sets cancel_user and reprioritize_user.
		aliceCancelOp := MarkJobsCancelRequested{
			cancelUser: alice,
			jobIds: map[JobSetKey][]string{
				{queue: testQueueName, jobSet: "set1"}: {jobIds[0], jobIds[1]},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, aliceCancelOp)
		require.NoError(t, err)

		alicePreemptOp := MarkRunsForJobPreemptRequested{
			preemptUser: alice,
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {
					jobIds[0]: "Preempted by alice",
					jobIds[1]: "Preempted by alice",
				},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, alicePreemptOp)
		require.NoError(t, err)

		aliceReprioritiseOp := &UpdateJobPriorities{
			key: JobReprioritiseKey{
				JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"},
				Priority:  10,
			},
			jobIds:    []string{jobIds[0], jobIds[1]},
			Requestor: alice,
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, aliceReprioritiseOp)
		require.NoError(t, err)

		// Try to overwrite with empty string for cancel (should NOT overwrite)
		emptyCancelOp := MarkJobsCancelRequested{
			cancelUser: "",
			jobIds: map[JobSetKey][]string{
				{queue: testQueueName, jobSet: "set1"}: {jobIds[0], jobIds[1]},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, emptyCancelOp)
		require.NoError(t, err)

		// Try to overwrite with whitespace for preempt (should NOT overwrite)
		whitespacePreemptOp := MarkRunsForJobPreemptRequested{
			preemptUser: "  ",
			jobSets: map[JobSetKey]map[string]string{
				{queue: testQueueName, jobSet: "set1"}: {
					jobIds[0]: "Empty preempt",
					jobIds[1]: "Empty preempt",
				},
			},
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, whitespacePreemptOp)
		require.NoError(t, err)

		// Try to overwrite with empty string for reprioritize (should overwrite with NULL - last-write-wins)
		emptyReprioritiseOp := &UpdateJobPriorities{
			key: JobReprioritiseKey{
				JobSetKey: JobSetKey{queue: testQueueName, jobSet: "set1"},
				Priority:  20,
			},
			jobIds:    []string{jobIds[0], jobIds[1]},
			Requestor: "",
		}
		err = assertOpSuccess(t, schedulerDb, map[string]int64{}, emptyReprioritiseOp)
		require.NoError(t, err)

		// Verify that cancel_user persists for first-write field and reprioritize_user is NULL.
		jobs, err := queries.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 100})
		require.NoError(t, err)
		require.Len(t, jobs, 2)

		for _, job := range jobs {
			if assert.NotNil(t, job.CancelUser, "cancel_user should be present") {
				assert.Equal(t, alice, *job.CancelUser, "cancel_user should still be alice (empty string should not overwrite)")
			}
			assert.Nil(t, job.ReprioritiseUser, "reprioritize_user should be nil (last-write-wins with empty requestor)")
			assert.Equal(t, int64(20), job.Priority, "priority should be updated to 20")
		}

		return nil
	})
	assert.NoError(t, err)
}

func TestPoolFiltering(t *testing.T) {
	const (
		exec  = "exec"
		q     = "queue"
		js    = "jobset"
		pc    = "pc"
		poolA = "pool-a"
		poolB = "pool-b"
	)

	info, _ := proto.Marshal(&schedulerobjects.JobSchedulingInfo{PriorityClassName: pc})

	job := func(id string, queued bool, pools []string) *schedulerdb.Job {
		return &schedulerdb.Job{
			JobID: id, Queue: q, JobSet: js, Queued: queued, Pools: pools,
			SchedulingInfo: info,
		}
	}
	run := func(id, jobID, pool string) *schedulerdb.Run {
		return &schedulerdb.Run{RunID: id, JobID: jobID, Executor: exec, Queue: q, JobSet: js, Pool: pool}
	}

	tests := map[string]struct {
		jobs          []*schedulerdb.Job
		runs          []*schedulerdb.Run
		op            DbOperation
		wantPreempted []string
		wantCancelled []string
	}{
		"executor preempt filters by pool": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: PreemptExecutor{exec: &PreemptOnExecutor{
				Name: exec, Queues: []string{q}, PriorityClasses: []string{pc}, Pools: []string{poolA}, Requestor: "preempt-user",
			}},
			wantPreempted: []string{"r1"},
		},
		"executor preempt empty pools matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: PreemptExecutor{exec: &PreemptOnExecutor{
				Name: exec, Queues: []string{q}, PriorityClasses: []string{pc}, Pools: []string{}, Requestor: "preempt-user",
			}},
			wantPreempted: []string{"r1", "r2"},
		},
		"queue preempt filters leased by pool": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: PreemptQueue{q: &PreemptOnQueue{
				Name: q, PriorityClasses: []string{pc}, Pools: []string{poolA}, Requestor: "preempt-user",
			}},
			wantPreempted: []string{"r1"},
		},
		"queue cancel filters queued by pool overlap": {
			jobs: []*schedulerdb.Job{
				job("j1", true, []string{poolA}),
				job("j2", true, []string{poolB}),
				job("j3", true, []string{poolA, poolB}),
			},
			op: CancelQueue{q: &CancelOnQueue{
				Name: q, PriorityClasses: []string{pc}, Pools: []string{poolA},
				JobStates: []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_QUEUED},
			}},
			wantCancelled: []string{"j1", "j3"},
		},
		"executor cancel empty priority classes matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: CancelExecutor{exec: &CancelOnExecutor{
				Name: exec, Queues: []string{q}, PriorityClasses: []string{}, Pools: []string{},
			}},
			wantCancelled: []string{"j1", "j2"},
		},
		"executor preempt empty priority classes matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: PreemptExecutor{exec: &PreemptOnExecutor{
				Name: exec, Queues: []string{q}, PriorityClasses: []string{}, Pools: []string{}, Requestor: "preempt-user",
			}},
			wantPreempted: []string{"r1", "r2"},
		},
		"node cancel empty priority classes matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{
				{RunID: "r1", JobID: "j1", Executor: exec, Queue: q, JobSet: js, Pool: poolA, Node: "node-1"},
				{RunID: "r2", JobID: "j2", Executor: exec, Queue: q, JobSet: js, Pool: poolB, Node: "node-1"},
			},
			op: CancelNode{
				NodeOnExecutor{Node: "node-1", Executor: exec}: &CancelOnNode{
					Name: "node-1", Executor: exec, Queues: []string{q}, PriorityClasses: []string{},
				},
			},
			wantCancelled: []string{"j1", "j2"},
		},
		"node preempt empty priority classes matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{
				{RunID: "r1", JobID: "j1", Executor: exec, Queue: q, JobSet: js, Pool: poolA, Node: "node-1"},
				{RunID: "r2", JobID: "j2", Executor: exec, Queue: q, JobSet: js, Pool: poolB, Node: "node-1"},
			},
			op: PreemptNode{
				NodeOnExecutor{Node: "node-1", Executor: exec}: &PreemptOnNode{
					Name: "node-1", Executor: exec, Queues: []string{q}, PriorityClasses: []string{}, Requestor: "preempt-user",
				},
			},
			wantPreempted: []string{"r1", "r2"},
		},
		"queue cancel empty priority classes matches all": {
			jobs: []*schedulerdb.Job{
				job("j1", true, []string{poolA}),
				job("j2", true, []string{poolB}),
			},
			op: CancelQueue{q: &CancelOnQueue{
				Name: q, PriorityClasses: []string{}, Pools: []string{},
				JobStates: []controlplaneevents.ActiveJobState{controlplaneevents.ActiveJobState_QUEUED},
			}},
			wantCancelled: []string{"j1", "j2"},
		},
		"queue preempt empty priority classes matches all": {
			jobs: []*schedulerdb.Job{job("j1", false, nil), job("j2", false, nil)},
			runs: []*schedulerdb.Run{run("r1", "j1", poolA), run("r2", "j2", poolB)},
			op: PreemptQueue{q: &PreemptOnQueue{
				Name: q, PriorityClasses: []string{}, Pools: []string{}, Requestor: "preempt-user",
			}},
			wantPreempted: []string{"r1", "r2"},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 30*time.Second)
				defer cancel()
				sdb := &SchedulerDb{db: db}

				execTx := func(op DbOperation) {
					require.NoError(t, pgx.BeginTxFunc(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
						return sdb.WriteDbOp(ctx, tx, op)
					}))
				}

				insertJobs := InsertJobs{}
				for _, j := range tc.jobs {
					insertJobs[j.JobID] = &JobInsertion{Job: j, Metadata: JobInsertionMetadata{SubmitMessage: []byte{}, Groups: []byte{}}}
				}
				execTx(insertJobs)

				if len(tc.runs) > 0 {
					insertRuns := InsertRuns{}
					for _, r := range tc.runs {
						insertRuns[r.RunID] = &JobRunDetails{Queue: q, DbRun: r}
					}
					execTx(insertRuns)
				}

				execTx(tc.op)

				if len(tc.wantPreempted) > 0 {
					jobIds := make([]string, len(tc.jobs))
					for i, j := range tc.jobs {
						jobIds[i] = j.JobID
					}
					runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{Serial: 0, JobIds: jobIds})
					require.NoError(t, err)

					var got []string
					for _, r := range runs {
						if r.PreemptRequested {
							got = append(got, r.RunID)
						}
					}
					assert.ElementsMatch(t, tc.wantPreempted, got)
				}

				if len(tc.wantCancelled) > 0 {
					jobs, err := queries.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 1000})
					require.NoError(t, err)

					var got []string
					for _, j := range jobs {
						if j.CancelRequested {
							got = append(got, j.JobID)
						}
					}
					assert.ElementsMatch(t, tc.wantCancelled, got)
				}

				return nil
			})
			assert.NoError(t, err)
		})
	}
}

// TestMarkJobsCancelRequestedById_FirstWriterWins verifies that MarkJobsCancelRequestedById
// preserves the first cancel_user/cancel_reason pair via coalesce; a later control plane cancel
// should not overwrite an earlier user cancel.
func TestMarkJobsCancelRequestedById_FirstWriterWins(t *testing.T) {
	jobId := util.NewULID()
	userReason := testfixtures.CancelReason
	cancelUser := testfixtures.CancelUser

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()

	err := schedulerdb.WithTestDb(func(q *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}

		// Insert a job with cancel_user and cancel_reason already set (user-cancel path).
		job := &schedulerdb.Job{
			JobID:           jobId,
			JobSet:          "set1",
			Queue:           testQueueName,
			CancelRequested: true,
			CancelUser:      &cancelUser,
			CancelReason:    &userReason,
		}
		insertOp := addDefaultValues(InsertJobs{jobId: &JobInsertion{Job: job}}).(InsertJobs)
		err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, insertOp)
		})
		if err != nil {
			return err
		}

		// Control plane cancel via the real helper carries an origin reason, no requestor.
		for _, params := range createMarkJobsCancelRequestedByIdParams([]schedulerdb.Job{*job}, "", cancelReasonCancelOnQueue) {
			if err := q.MarkJobsCancelRequestedById(ctx, *params); err != nil {
				return err
			}
		}

		// Earlier cancel_user/cancel_reason should be preserved, not overwritten by the control plane cancel.
		jobs, err := q.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 10})
		if err != nil {
			return err
		}
		require.Len(t, jobs, 1)
		require.NotNil(t, jobs[0].CancelReason, "cancel_reason should still be set after control plane cancel")
		assert.Equal(t, userReason, *jobs[0].CancelReason)
		require.NotNil(t, jobs[0].CancelUser)
		assert.Equal(t, cancelUser, *jobs[0].CancelUser)
		return nil
	})
	require.NoError(t, err)
}

// TestMarkJobsCancelRequestedById_ControlPlaneReasonStamped verifies that a control plane cancel
// on a job with no prior cancel metadata records the originating path as the cancel_reason and
// leaves cancel_user nil (no requestor for system-initiated cancels).
func TestMarkJobsCancelRequestedById_ControlPlaneReasonStamped(t *testing.T) {
	jobId := util.NewULID()

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()

	err := schedulerdb.WithTestDb(func(q *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}

		job := &schedulerdb.Job{JobID: jobId, JobSet: "set1", Queue: testQueueName}
		insertOp := addDefaultValues(InsertJobs{jobId: &JobInsertion{Job: job}}).(InsertJobs)
		err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, insertOp)
		})
		if err != nil {
			return err
		}

		for _, params := range createMarkJobsCancelRequestedByIdParams([]schedulerdb.Job{*job}, "", cancelReasonCancelOnExecutor) {
			if err := q.MarkJobsCancelRequestedById(ctx, *params); err != nil {
				return err
			}
		}

		jobs, err := q.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 10})
		if err != nil {
			return err
		}
		require.Len(t, jobs, 1)
		require.NotNil(t, jobs[0].CancelReason)
		assert.Equal(t, cancelReasonCancelOnExecutor, *jobs[0].CancelReason)
		assert.Nil(t, jobs[0].CancelUser, "control-plane cancels have no requestor")
		return nil
	})
	require.NoError(t, err)
}

// TestMarkJobsCancelRequested_EmptyReasonThenReal verifies that an empty cancel reason is stored
// as null rather than an empty string that would block a later genuine reason from being recorded by the coalesce.
func TestMarkJobsCancelRequested_EmptyReasonThenReal(t *testing.T) {
	jobId := util.NewULID()

	ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
	defer cancel()

	err := schedulerdb.WithTestDb(func(q *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}

		job := &schedulerdb.Job{JobID: jobId, JobSet: "set1", Queue: testQueueName}
		insertOp := addDefaultValues(InsertJobs{jobId: &JobInsertion{Job: job}}).(InsertJobs)
		if err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, insertOp)
		}); err != nil {
			return err
		}

		key := JobSetKey{queue: testQueueName, jobSet: "set1"}

		// First cancel with an empty reason/user stored as null and not an empty string.
		emptyOp := MarkJobsCancelRequested{cancelUser: "", cancelReason: "", jobIds: map[JobSetKey][]string{key: {jobId}}}
		if err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, emptyOp)
		}); err != nil {
			return err
		}

		// Second cancel with a genuine reason must be recorded (nothing blocking the coalesce).
		realOp := MarkJobsCancelRequested{cancelUser: testfixtures.CancelUser, cancelReason: testfixtures.CancelReason, jobIds: map[JobSetKey][]string{key: {jobId}}}
		if err := pgx.BeginTxFunc(ctx, db, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadWrite}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, realOp)
		}); err != nil {
			return err
		}

		jobs, err := q.SelectNewJobs(ctx, schedulerdb.SelectNewJobsParams{Serial: 0, Limit: 10})
		if err != nil {
			return err
		}
		require.Len(t, jobs, 1)
		require.NotNil(t, jobs[0].CancelReason, "genuine reason should be recorded after an empty one")
		assert.Equal(t, testfixtures.CancelReason, *jobs[0].CancelReason)
		require.NotNil(t, jobs[0].CancelUser)
		assert.Equal(t, testfixtures.CancelUser, *jobs[0].CancelUser)
		return nil
	})
	require.NoError(t, err)
}

func TestInsertRuns_ReplayKeepsStopRequest(t *testing.T) {
	jobId := util.NewULID()
	runId := uuid.NewString()
	stopRequest := []byte("stop-request")

	err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
		schedulerDb := &SchedulerDb{db: db}
		ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
		defer cancel()

		insertJob := InsertJobs{jobId: &JobInsertion{Job: &schedulerdb.Job{JobID: jobId, Queue: testQueueName, JobSet: "set1"}}}
		require.NoError(t, assertOpSuccess(t, schedulerDb, map[string]int64{}, addDefaultValues(insertJob)))
		insertRun := InsertRuns{runId: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobId, RunID: runId, JobSet: "set1"}}}
		require.NoError(t, assertOpSuccess(t, schedulerDb, map[string]int64{}, insertRun))

		_, err := db.Exec(ctx, "UPDATE runs SET stop_request = $1 WHERE run_id = $2", stopRequest, runId)
		require.NoError(t, err)
		require.NoError(t, pgx.BeginTxFunc(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
			return schedulerDb.WriteDbOp(ctx, tx, insertRun)
		}))

		runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{JobIds: []string{jobId}})
		require.NoError(t, err)
		require.Len(t, runs, 1)
		assert.Equal(t, stopRequest, runs[0].StopRequest)
		return nil
	})
	assert.NoError(t, err)
}

func TestWriteDbOp_StopRequestAndEndTime(t *testing.T) {
	first := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	second := first.Add(time.Minute)
	preemption := protoutil.MustMarshall(&armadaevents.JobRunStopRequested{Cause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION})
	cancellation := protoutil.MustMarshall(&armadaevents.JobRunStopRequested{Cause: armadaevents.StopCause_STOP_CAUSE_CANCELLATION})
	tests := []struct {
		name            string
		ops             func(jobId, runId string) []DbOperation
		expectedCause   armadaevents.StopCause
		expectedEndTime *time.Time
	}{
		{
			name: "a second stop request keeps the first",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsStopRequested{runId: preemption}, MarkRunsStopRequested{runId: cancellation}}
			},
			expectedCause: armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
		},
		{
			name: "a stop request for a terminated run is stored",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsSucceeded{runId: {Time: first}}, MarkRunsStopRequested{runId: preemption}}
			},
			expectedCause:   armadaevents.StopCause_STOP_CAUSE_PREEMPTION,
			expectedEndTime: &first,
		},
		{
			name: "a second stop time keeps the first",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsStopped{runId: {Time: first}}, MarkRunsStopped{runId: {Time: second}}}
			},
			expectedEndTime: &first,
		},
		{
			name: "a failure after the stop keeps the stop time",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsStopped{runId: {Time: first}}, MarkRunsFailed{runId: &JobRunFailed{FailureTime: second}}}
			},
			expectedEndTime: &first,
		},
		{
			name: "a success after the stop keeps the stop time",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsStopped{runId: {Time: first}}, MarkRunsSucceeded{runId: {Time: second}}}
			},
			expectedEndTime: &first,
		},
		{
			name: "a cancellation after the stop keeps the stop time",
			ops: func(jobId, runId string) []DbOperation {
				return []DbOperation{MarkRunsStopped{runId: {Time: first}}, MarkJobsCancelled{jobId: second}}
			},
			expectedEndTime: &first,
		},
		{
			name: "a job cancellation after a success keeps the success time",
			ops: func(jobId, runId string) []DbOperation {
				return []DbOperation{MarkRunsSucceeded{runId: {Time: first}}, MarkJobsCancelled{jobId: second}}
			},
			expectedEndTime: &first,
		},
		{
			name: "a stop after a success keeps the success time",
			ops: func(_, runId string) []DbOperation {
				return []DbOperation{MarkRunsSucceeded{runId: {Time: first}}, MarkRunsStopped{runId: {Time: second}}}
			},
			expectedEndTime: &first,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			jobId := util.NewULID()
			runId := uuid.NewString()
			err := schedulerdb.WithTestDb(func(queries *schedulerdb.Queries, db *pgxpool.Pool) error {
				schedulerDb := &SchedulerDb{db: db}
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 10*time.Second)
				defer cancel()

				ops := []DbOperation{
					addDefaultValues(InsertJobs{jobId: &JobInsertion{Job: &schedulerdb.Job{JobID: jobId, Queue: testQueueName, JobSet: "set1"}}}),
					InsertRuns{runId: &JobRunDetails{Queue: testQueueName, DbRun: &schedulerdb.Run{JobID: jobId, RunID: runId, JobSet: "set1"}}},
				}
				for _, op := range append(ops, tc.ops(jobId, runId)...) {
					require.NoError(t, pgx.BeginTxFunc(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
						return schedulerDb.WriteDbOp(ctx, tx, op)
					}))
				}

				runs, err := queries.SelectNewRunsForJobs(ctx, schedulerdb.SelectNewRunsForJobsParams{JobIds: []string{jobId}})
				require.NoError(t, err)
				require.Len(t, runs, 1)
				cause := armadaevents.StopCause_STOP_CAUSE_UNSPECIFIED
				if runs[0].StopRequest != nil {
					stopRequest := &armadaevents.JobRunStopRequested{}
					require.NoError(t, proto.Unmarshal(runs[0].StopRequest, stopRequest))
					cause = stopRequest.Cause
				}
				assert.Equal(t, tc.expectedCause, cause)
				if tc.expectedEndTime == nil {
					assert.Nil(t, runs[0].TerminatedTimestamp)
				} else if assert.NotNil(t, runs[0].TerminatedTimestamp) {
					assert.Equal(t, tc.expectedEndTime.UTC(), runs[0].TerminatedTimestamp.UTC())
				}
				return nil
			})
			assert.NoError(t, err)
		})
	}
}
