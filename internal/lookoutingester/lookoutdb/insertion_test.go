package lookoutdb

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/database/lookout"
	"github.com/armadaproject/armada/internal/common/ingest/testfixtures"
	"github.com/armadaproject/armada/internal/common/pulsarutils"
	"github.com/armadaproject/armada/internal/lookoutingester/instructions"
	"github.com/armadaproject/armada/internal/lookoutingester/metrics"
	"github.com/armadaproject/armada/internal/lookoutingester/model"
)

const (
	JobId            = "01f3j0g1md4qx7z5qb148qnh4r"
	RunId            = "123e4567-e89b-12d3-a456-426614174000"
	jobSetName       = "testJobset"
	cpu              = 12500
	memory           = 2000 * 1024 * 1024 * 1024
	ephemeralStorage = 3000 * 1024 * 1024 * 1024
	gpu              = 8
	executorId       = "testCluster"
	nodeName         = "testNode"
	podName          = "testPod"
	queue            = "test-queue"
	userId           = "testUser"
	priority         = 3
	updatePriority   = 4
	priorityClass    = "default"
	jobProto         = "hello world"
)

var m = metrics.Get()

var annotations = map[string]string{
	"a": "0",
	"b": "1",
}

var (
	initialIngressAddresses = map[int32]string{
		80: "ingress.example.com",
	}
	updatedIngressAddresses = map[int32]string{
		80:  "ingress.example.com",
		443: "ingress-backup.example.com",
	}
	testFailureCategory    = "infrastructure"
	testFailureSubcategory = "oom"
	testTerminationReason  = "test termination reason"
)

var (
	baseTime, _     = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:05.000Z")
	updateTime, _   = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:06.000Z")
	startTime, _    = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:07.000Z")
	finishedTime, _ = time.Parse("2006-01-02T15:04:05.000Z", "2022-03-01T15:04:08.000Z")
	fatalErrors     = []*regexp.Regexp{regexp.MustCompile("SQLSTATE 22001")}
)

// An invalid job id that exceeds the varchar count
var invalidId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

type JobRow struct {
	JobId                     string
	Queue                     string
	Owner                     string
	JobSet                    string
	Cpu                       int64
	Memory                    int64
	EphemeralStorage          int64
	Gpu                       int64
	Priority                  uint32
	Submitted                 time.Time
	Cancelled                 *time.Time
	State                     int32
	LastTransitionTime        time.Time
	LastTransitionTimeSeconds int64
	JobProto                  []byte
	Duplicate                 bool
	PriorityClass             string
	LatestRunId               *string
	CancelReason              *string
	CancelUser                *string
	PreemptUser               *string
	ReprioritizeUser          *string
	Annotations               map[string]string
	ExternalJobUri            string
}

type JobSpecRow struct {
	JobId    string
	JobProto []byte
}

type JobRunRow struct {
	RunId                      string
	JobId                      string
	Cluster                    string
	Node                       *string
	PodName                    *string
	Pending                    time.Time
	Started                    *time.Time
	Finished                   *time.Time
	JobRunState                int32
	Error                      []byte
	Debug                      []byte
	ExitCode                   *int32
	IngressAddresses           map[int32]string
	FailureCategory            *string
	FailureSubcategory         *string
	SchedulerTerminationReason map[string]any
}

type JobErrorRow struct {
	JobId string
	Error []byte
}

func defaultInstructionSet() *model.InstructionSet {
	return &model.InstructionSet{
		JobsToCreate: []*model.CreateJobInstruction{makeCreateJobInstruction(JobId)},
		JobsToUpdate: []*model.UpdateJobInstruction{{
			JobId:                     JobId,
			Priority:                  pointer.Int64(updatePriority),
			State:                     pointer.Int32(lookout.JobFailedOrdinal),
			CancelUser:                pointer.String(userId),
			LastTransitionTime:        &updateTime,
			LastTransitionTimeSeconds: pointer.Int64(updateTime.Unix()),
		}},
		JobRunsToCreate: []*model.CreateJobRunInstruction{{
			RunId:            RunId,
			JobId:            JobId,
			Cluster:          executorId,
			Leased:           &updateTime,
			Pending:          &updateTime,
			JobRunState:      lookout.JobRunPendingOrdinal,
			IngressAddresses: cloneIngressAddresses(initialIngressAddresses),
		}},
		JobRunsToUpdate: []*model.UpdateJobRunInstruction{{
			RunId:                      RunId,
			Node:                       pointer.String(nodeName),
			PodName:                    pointer.String(podName),
			Started:                    &startTime,
			Finished:                   &finishedTime,
			Debug:                      []byte(testfixtures.DebugMsg),
			JobRunState:                pointer.Int32(lookout.JobRunSucceededOrdinal),
			ExitCode:                   pointer.Int32(0),
			IngressAddresses:           cloneIngressAddresses(updatedIngressAddresses),
			FailureCategory:            pointer.String(testFailureCategory),
			FailureSubcategory:         pointer.String(testFailureSubcategory),
			SchedulerTerminationReason: instructions.BuildTerminationReason(testTerminationReason, nil),
		}},
		JobErrorsToCreate: []*model.CreateJobErrorInstruction{{
			JobId: JobId,
			Error: []byte(testfixtures.ErrMsg),
		}},
		MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(3)},
	}
}

var expectedJobAfterSubmit = JobRow{
	JobId:                     JobId,
	Queue:                     queue,
	Owner:                     userId,
	JobSet:                    jobSetName,
	Cpu:                       cpu,
	Memory:                    memory,
	EphemeralStorage:          ephemeralStorage,
	Gpu:                       gpu,
	Priority:                  priority,
	Submitted:                 baseTime,
	State:                     lookout.JobQueuedOrdinal,
	LastTransitionTime:        baseTime,
	LastTransitionTimeSeconds: baseTime.Unix(),
	JobProto:                  []byte(nil),
	Duplicate:                 false,
	PriorityClass:             priorityClass,
	Annotations:               annotations,
	ExternalJobUri:            "external-job-uri",
}

var expectedJobAfterUpdate = JobRow{
	JobId:                     JobId,
	Queue:                     queue,
	Owner:                     userId,
	JobSet:                    jobSetName,
	Cpu:                       cpu,
	Memory:                    memory,
	EphemeralStorage:          ephemeralStorage,
	Gpu:                       gpu,
	Priority:                  updatePriority,
	Submitted:                 baseTime,
	State:                     lookout.JobFailedOrdinal,
	LastTransitionTime:        updateTime,
	LastTransitionTimeSeconds: updateTime.Unix(),
	JobProto:                  []byte(nil),
	Duplicate:                 false,
	PriorityClass:             priorityClass,
	CancelUser:                pointer.String(userId),
	Annotations:               annotations,
	ExternalJobUri:            "external-job-uri",
}

var expectedJobRun = JobRunRow{
	RunId:            RunId,
	JobId:            JobId,
	Cluster:          executorId,
	Pending:          updateTime,
	JobRunState:      lookout.JobRunPendingOrdinal,
	IngressAddresses: cloneIngressAddresses(initialIngressAddresses),
}

var expectedJobError = JobErrorRow{
	JobId: JobId,
	Error: []byte(testfixtures.ErrMsg),
}

var expectedJobRunAfterUpdate = JobRunRow{
	RunId:                      RunId,
	JobId:                      JobId,
	Cluster:                    executorId,
	Node:                       pointer.String(nodeName),
	PodName:                    pointer.String(podName),
	Pending:                    updateTime,
	Started:                    &startTime,
	Finished:                   &finishedTime,
	JobRunState:                lookout.JobRunSucceededOrdinal,
	ExitCode:                   pointer.Int32(0),
	Debug:                      []byte(testfixtures.DebugMsg),
	IngressAddresses:           cloneIngressAddresses(updatedIngressAddresses),
	FailureCategory:            pointer.String(testFailureCategory),
	FailureSubcategory:         pointer.String(testFailureSubcategory),
	SchedulerTerminationReason: instructions.BuildTerminationReason(testTerminationReason, nil),
}

func TestCreateJobsBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Insert
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)
		job := getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)

		// Insert again and test that it's idempotent
		err = ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)

		// If a row is bad then we should return an error and no updates should happen
		_, err = db.Exec(armadacontext.Background(), "DELETE FROM job")
		assert.NoError(t, err)
		invalidJob := &model.CreateJobInstruction{
			JobId: invalidId,
		}
		err = ldb.CreateJobsBatch(armadacontext.Background(), append(defaultInstructionSet().JobsToCreate, invalidJob))
		assert.Error(t, err)
		assertNoRows(t, db, "job")
		return nil
	})
	assert.NoError(t, err)
}

func TestUpdateJobsBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Insert
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		// Update
		err = ldb.UpdateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToUpdate)
		assert.Nil(t, err)
		job := getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterUpdate, job)

		err = ldb.UpdateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToUpdate)
		assert.Nil(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterUpdate, job)

		// If an update is bad then we should return an error and no updates should happen
		_, err = db.Exec(armadacontext.Background(), "DELETE FROM job")
		assert.NoError(t, err)
		err = ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)
		invalidUpdate := &model.UpdateJobInstruction{
			JobId: invalidId,
		}
		err = ldb.UpdateJobsBatch(armadacontext.Background(), append(defaultInstructionSet().JobsToUpdate, invalidUpdate))
		assert.Error(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)
		return nil
	})
	assert.NoError(t, err)
}

func TestUpdateJobsScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Insert
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		// Update
		err = ldb.UpdateJobsScalar(armadacontext.Background(), defaultInstructionSet().JobsToUpdate)
		assert.NoError(t, err)
		job := getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterUpdate, job)

		// Insert again and test that it's idempotent
		err = ldb.UpdateJobsScalar(armadacontext.Background(), defaultInstructionSet().JobsToUpdate)
		assert.NoError(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterUpdate, job)

		// If a update is bad then we should return an error and no updates should happen
		_, err = db.Exec(armadacontext.Background(), "DELETE FROM job")
		assert.NoError(t, err)
		err = ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)
		invalidUpdate := &model.UpdateJobInstruction{
			JobId: invalidId,
		}
		err = ldb.UpdateJobsScalar(armadacontext.Background(), append(defaultInstructionSet().JobsToUpdate, invalidUpdate))
		assert.NoError(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterUpdate, job)
		return nil
	})
	assert.NoError(t, err)
}

func TestUpdateJobsWithTerminal(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		initial := []*model.CreateJobInstruction{
			{
				JobId:                     JobId,
				Queue:                     queue,
				Owner:                     userId,
				JobSet:                    jobSetName,
				Cpu:                       cpu,
				Memory:                    memory,
				EphemeralStorage:          ephemeralStorage,
				Gpu:                       gpu,
				Priority:                  priority,
				Submitted:                 baseTime,
				State:                     lookout.JobQueuedOrdinal,
				LastTransitionTime:        baseTime,
				LastTransitionTimeSeconds: baseTime.Unix(),
				JobProto:                  []byte(jobProto),
				PriorityClass:             pointer.String(priorityClass),
				Annotations:               map[string]string{},
			},
			{
				JobId:                     "job2",
				Queue:                     queue,
				Owner:                     userId,
				JobSet:                    jobSetName,
				Cpu:                       cpu,
				Memory:                    memory,
				EphemeralStorage:          ephemeralStorage,
				Gpu:                       gpu,
				Priority:                  priority,
				Submitted:                 baseTime,
				State:                     lookout.JobQueuedOrdinal,
				LastTransitionTime:        baseTime,
				LastTransitionTimeSeconds: baseTime.Unix(),
				JobProto:                  []byte(jobProto),
				PriorityClass:             pointer.String(priorityClass),
				Annotations:               map[string]string{},
			},
			{
				JobId:                     "job3",
				Queue:                     queue,
				Owner:                     userId,
				JobSet:                    jobSetName,
				Cpu:                       cpu,
				Memory:                    memory,
				EphemeralStorage:          ephemeralStorage,
				Gpu:                       gpu,
				Priority:                  priority,
				Submitted:                 baseTime,
				State:                     lookout.JobQueuedOrdinal,
				LastTransitionTime:        baseTime,
				LastTransitionTimeSeconds: baseTime.Unix(),
				JobProto:                  []byte(jobProto),
				PriorityClass:             pointer.String(priorityClass),
				Annotations:               map[string]string{},
			},
		}

		update1 := []*model.UpdateJobInstruction{
			{
				JobId:                     JobId,
				State:                     pointer.Int32(lookout.JobCancelledOrdinal),
				Cancelled:                 &baseTime,
				CancelReason:              pointer.String(testfixtures.CancelReason),
				CancelUser:                pointer.String(userId),
				LastTransitionTime:        &baseTime,
				LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			},
			{
				JobId:                     "job2",
				State:                     pointer.Int32(lookout.JobSucceededOrdinal),
				Cancelled:                 &baseTime,
				LastTransitionTime:        &baseTime,
				LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			},
			{
				JobId:                     "job3",
				State:                     pointer.Int32(lookout.JobFailedOrdinal),
				Cancelled:                 &baseTime,
				LastTransitionTime:        &baseTime,
				LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			},
		}

		update2 := []*model.UpdateJobInstruction{{
			JobId:                     JobId,
			State:                     pointer.Int32(lookout.JobRunningOrdinal),
			LastTransitionTime:        &baseTime,
			LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			LatestRunId:               pointer.String(RunId),
		}, {
			JobId:                     "job2",
			State:                     pointer.Int32(lookout.JobRunningOrdinal),
			LastTransitionTime:        &baseTime,
			LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			LatestRunId:               pointer.String(RunId),
		}, {
			JobId:                     "job3",
			State:                     pointer.Int32(lookout.JobRunningOrdinal),
			LastTransitionTime:        &baseTime,
			LastTransitionTimeSeconds: pointer.Int64(baseTime.Unix()),
			LatestRunId:               pointer.String(RunId),
		}}

		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		// Insert
		err := ldb.CreateJobs(armadacontext.Background(), initial)
		assert.NoError(t, err)

		// Mark the jobs terminal
		err = ldb.UpdateJobs(armadacontext.Background(), update1)
		assert.NoError(t, err)

		// Update the jobs - these should be discarded
		err = ldb.UpdateJobs(armadacontext.Background(), update2)
		assert.NoError(t, err)

		// Assert the states are still terminal
		job := getJob(t, db, JobId)
		assert.Equal(t, lookout.JobCancelledOrdinal, int(job.State))
		assert.Equal(t, testfixtures.CancelReason, *job.CancelReason)
		assert.Equal(t, testfixtures.UserId, *job.CancelUser)

		job2 := getJob(t, db, "job2")
		assert.Equal(t, lookout.JobSucceededOrdinal, int(job2.State))

		job3 := getJob(t, db, "job3")
		assert.Equal(t, lookout.JobFailedOrdinal, int(job3.State))

		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobsScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Simple create
		err := ldb.CreateJobsScalar(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.NoError(t, err)
		job := getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)

		// Insert again and check for idempotency
		err = ldb.CreateJobsScalar(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.NoError(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)

		// If a row is bad then we should update only the good rows
		_, err = ldb.db.Exec(armadacontext.Background(), "DELETE FROM job")
		assert.NoError(t, err)
		invalidJob := &model.CreateJobInstruction{
			JobId: invalidId,
		}
		err = ldb.CreateJobsScalar(armadacontext.Background(), append(defaultInstructionSet().JobsToCreate, invalidJob))
		assert.NoError(t, err)
		job = getJob(t, db, JobId)
		assert.Equal(t, expectedJobAfterSubmit, job)
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobRunsBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Need to make sure we have a job, so we can satisfy PK
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		// Insert
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)
		job := getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, job)

		// Insert again and test that it's idempotent
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)
		job = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, job)

		// If a row is bad then we should return an error and no updates should happen
		_, err = ldb.db.Exec(armadacontext.Background(), "DELETE FROM job_run")
		assert.NoError(t, err)
		invalidRun := &model.CreateJobRunInstruction{
			RunId: invalidId,
		}
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), append(defaultInstructionSet().JobRunsToCreate, invalidRun))
		assert.Error(t, err)
		assertNoRows(t, db, "job_run")
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobRunsScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Need to make sure we have a job, so we can satisfy PK
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		// Insert
		err = ldb.CreateJobRunsScalar(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.NoError(t, err)
		job := getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, job)

		// Insert again and test that it's idempotent
		err = ldb.CreateJobRunsScalar(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.NoError(t, err)
		job = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, job)

		// If a row is bad then we create rows that can be created
		_, err = db.Exec(armadacontext.Background(), "DELETE FROM job_run")
		assert.NoError(t, err)
		invalidRun := &model.CreateJobRunInstruction{
			RunId: invalidId,
		}
		err = ldb.CreateJobRunsScalar(armadacontext.Background(), append(defaultInstructionSet().JobRunsToCreate, invalidRun))
		assert.NoError(t, err)
		job = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, job)
		return nil
	})
	assert.NoError(t, err)
}

func TestUpdateJobRunsBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Need to make sure we have a job and run
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)

		// Update
		err = ldb.UpdateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToUpdate)
		assert.Nil(t, err)
		run := getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRunAfterUpdate, run)

		// Update again and test that it's idempotent
		err = ldb.UpdateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToUpdate)
		assert.Nil(t, err)
		run = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRunAfterUpdate, run)

		// If a row is bad then we should return an error and no updates should happen
		_, err = db.Exec(armadacontext.Background(), "DELETE FROM job_run;")
		assert.Nil(t, err)
		invalidRun := &model.UpdateJobRunInstruction{
			RunId: invalidId,
		}
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)
		err = ldb.UpdateJobRunsBatch(armadacontext.Background(), append(defaultInstructionSet().JobRunsToUpdate, invalidRun))
		assert.Error(t, err)
		run = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRun, run)
		return nil
	})
	assert.NoError(t, err)
}

func TestUpdateJobRunsScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Need to make sure we have a job and run
		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)

		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)

		// Update
		err = ldb.UpdateJobRunsScalar(armadacontext.Background(), defaultInstructionSet().JobRunsToUpdate)
		assert.NoError(t, err)
		run := getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRunAfterUpdate, run)

		// Update again and test that it's idempotent
		err = ldb.UpdateJobRunsScalar(armadacontext.Background(), defaultInstructionSet().JobRunsToUpdate)
		assert.NoError(t, err)
		run = getJobRun(t, db, RunId)
		assert.Equal(t, expectedJobRunAfterUpdate, run)

		// If a row is bad then we should update the rows we can
		_, err = ldb.db.Exec(armadacontext.Background(), "DELETE FROM job_run;")
		assert.Nil(t, err)
		invalidRun := &model.UpdateJobRunInstruction{
			RunId: invalidId,
		}
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)
		err = ldb.UpdateJobRunsScalar(armadacontext.Background(), append(defaultInstructionSet().JobRunsToUpdate, invalidRun))
		assert.NoError(t, err)
		run = getJobRun(t, ldb.db, RunId)
		assert.Equal(t, expectedJobRunAfterUpdate, run)
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobErrorsBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		// Insert
		err := ldb.CreateJobErrorsBatch(armadacontext.Background(), defaultInstructionSet().JobErrorsToCreate)
		assert.Nil(t, err)
		jobError := getJobError(t, db, JobId)
		assert.Equal(t, expectedJobError, jobError)

		// Insert again and test that it's idempotent
		err = ldb.CreateJobErrorsBatch(armadacontext.Background(), defaultInstructionSet().JobErrorsToCreate)
		assert.Nil(t, err)
		jobError = getJobError(t, db, JobId)
		assert.Equal(t, expectedJobError, jobError)

		// Insert again with a different value and check we don't overwrite
		jobErrors := defaultInstructionSet().JobErrorsToCreate
		jobErrors[0].Error = []byte{}
		err = ldb.CreateJobErrorsBatch(armadacontext.Background(), jobErrors)
		assert.Nil(t, err)
		jobError = getJobError(t, db, JobId)
		assert.Equal(t, expectedJobError, jobError)

		// If a row is bad then we should return an error and no updates should happen
		_, err = ldb.db.Exec(armadacontext.Background(), "DELETE FROM job_error")
		assert.NoError(t, err)
		invalidError := &model.CreateJobErrorInstruction{
			JobId: invalidId,
		}
		err = ldb.CreateJobErrorsBatch(armadacontext.Background(), append(defaultInstructionSet().JobErrorsToCreate, invalidError))
		assert.Error(t, err)
		assertNoRows(t, db, "job_error")
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobErrorsScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		// Insert
		err := ldb.CreateJobErrorsScalar(armadacontext.Background(), defaultInstructionSet().JobErrorsToCreate)
		assert.NoError(t, err)
		jobError := getJobError(t, db, JobId)
		assert.Equal(t, expectedJobError, jobError)

		// Insert again and test that it's idempotent
		err = ldb.CreateJobErrorsScalar(armadacontext.Background(), defaultInstructionSet().JobErrorsToCreate)
		assert.NoError(t, err)
		jobError = getJobError(t, db, JobId)
		assert.Equal(t, expectedJobError, jobError)
		return nil
	})
	assert.NoError(t, err)
}

func TestStoreWithEmptyInstructionSet(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		err := ldb.Store(armadacontext.Background(), &model.InstructionSet{
			MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(1)},
		})
		assert.NoError(t, err)
		assertNoRows(t, ldb.db, "job")
		assertNoRows(t, ldb.db, "job_run")
		return nil
	})
	assert.NoError(t, err)
}

// TestStoreReturnsErrorOnContextCancellation guards against the silent-message-loss bug where
// a context cancellation during Store (e.g. ingester shutdown) caused per-row SQL failures
// to be logged-and-ignored, while Store itself returned nil. The pipeline would then ack the
// Pulsar messages despite no DB writes having succeeded, leaving jobs as zombies in Lookout.
// Store must propagate the cancellation error so the pipeline does not ack the affected
// messages and they are re-processed on the next run.
func TestStoreReturnsErrorOnContextCancellation(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		ctx, cancel := armadacontext.WithCancel(armadacontext.Background())
		cancel()
		err := ldb.Store(ctx, defaultInstructionSet())
		assert.Error(t, err)
		return nil
	})
	assert.NoError(t, err)
}

// TestScalarMethodsReturnErrorOnContextCancellation verifies that each scalar method propagates
// context cancellation rather than swallowing it. Targets the specific edge case where the
// cancellation lands on the last (or only) iteration of the per-row loop: without the post-call
// ctx.Err() recheck the loop simply exits and the function returns nil, silently losing the
// cancellation and allowing the pipeline to ack messages whose DB writes never succeeded.
func TestScalarMethodsReturnErrorOnContextCancellation(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		ctx, cancel := armadacontext.WithCancel(armadacontext.Background())
		cancel()

		assert.Error(t, ldb.CreateJobsScalar(ctx, defaultInstructionSet().JobsToCreate))
		assert.Error(t, ldb.CreateJobSpecsScalar(ctx, defaultInstructionSet().JobsToCreate))
		assert.Error(t, ldb.UpdateJobsScalar(ctx, defaultInstructionSet().JobsToUpdate))
		assert.Error(t, ldb.CreateJobRunsScalar(ctx, defaultInstructionSet().JobRunsToCreate))
		assert.Error(t, ldb.UpdateJobRunsScalar(ctx, defaultInstructionSet().JobRunsToUpdate))
		assert.Error(t, ldb.CreateJobErrorsScalar(ctx, defaultInstructionSet().JobErrorsToCreate))
		return nil
	})
	assert.NoError(t, err)
}

func TestStore(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Do the update
		err := ldb.Store(armadacontext.Background(), defaultInstructionSet())
		assert.NoError(t, err)

		job := getJob(t, ldb.db, JobId)
		jobRun := getJobRun(t, ldb.db, RunId)

		assert.Equal(t, expectedJobAfterUpdate, job)
		assert.Equal(t, expectedJobRunAfterUpdate, jobRun)
		return nil
	})
	assert.NoError(t, err)
}

// ensure executor update doesn't write over scheduler termination reason update
func TestSchedulerTerminationReasonNotOverwritten(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		err := ldb.CreateJobsBatch(armadacontext.Background(), defaultInstructionSet().JobsToCreate)
		assert.Nil(t, err)
		err = ldb.CreateJobRunsBatch(armadacontext.Background(), defaultInstructionSet().JobRunsToCreate)
		assert.Nil(t, err)

		// scheduler writes the preemption reason
		schedulerUpdate := []*model.UpdateJobRunInstruction{{
			RunId:                      RunId,
			JobRunState:                pointer.Int32(lookout.JobRunPreemptedOrdinal),
			SchedulerTerminationReason: instructions.BuildTerminationReason(testfixtures.PreemptionReason, nil),
		}}
		err = ldb.UpdateJobRunsBatch(armadacontext.Background(), schedulerUpdate)
		assert.Nil(t, err)

		run := getJobRun(t, db, RunId)
		assert.Equal(t, instructions.BuildTerminationReason(testfixtures.PreemptionReason, nil), run.SchedulerTerminationReason)

		// executor writes run errors without a termination reason (nil)
		executorUpdate := []*model.UpdateJobRunInstruction{{
			RunId:                      RunId,
			JobRunState:                pointer.Int32(lookout.JobRunFailedOrdinal),
			SchedulerTerminationReason: nil,
		}}
		err = ldb.UpdateJobRunsBatch(armadacontext.Background(), executorUpdate)
		assert.Nil(t, err)

		// scheduler termination reason must be unchanged
		run = getJobRun(t, db, RunId)
		assert.Equal(t, instructions.BuildTerminationReason(testfixtures.PreemptionReason, nil), run.SchedulerTerminationReason)
		return nil
	})
	assert.NoError(t, err)
}

func TestConflateJobUpdates(t *testing.T) {
	// Empty
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{})
	assert.Equal(t, []*model.UpdateJobInstruction{}, updates)

	// Non-Empty
	updates = conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, Priority: pointer.Int64(3)},
		{JobId: JobId, State: pointer.Int32(2)},
		{JobId: "someOtherJob", State: pointer.Int32(3)},
	})

	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, Priority: pointer.Int64(3), State: pointer.Int32(2)},
		{JobId: "someOtherJob", State: pointer.Int32(3)},
	}
	sort.Slice(updates, func(i, j int) bool {
		return updates[i].JobId < updates[j].JobId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].JobId < expected[j].JobId
	})
	assert.Equal(t, expected, updates)
}

func TestConflateJobUpdatesPreservesActorFields(t *testing.T) {
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: JobId, PreemptUser: pointer.String(userId)},
		{JobId: "someOtherJob", State: pointer.Int32(lookout.JobRunningOrdinal)},
	})

	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal), PreemptUser: pointer.String(userId)},
		{JobId: "someOtherJob", State: pointer.Int32(lookout.JobRunningOrdinal)},
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].JobId < updates[j].JobId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].JobId < expected[j].JobId
	})
	assert.Equal(t, expected, updates)
}

func TestConflateJobUpdatesWithTerminal(t *testing.T) {
	// Updates after the cancelled shouldn't be processed
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobCancelledOrdinal)},
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: "someSucceededJob", State: pointer.Int32(lookout.JobSucceededOrdinal)},
		{JobId: "someSucceededJob", State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: "someFailedJob", State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: "someFailedJob", State: pointer.Int32(lookout.JobRunningOrdinal)},
	})

	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobCancelledOrdinal)},
		{JobId: "someSucceededJob", State: pointer.Int32(lookout.JobSucceededOrdinal)},
		{JobId: "someFailedJob", State: pointer.Int32(lookout.JobFailedOrdinal)},
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].JobId < updates[j].JobId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].JobId < expected[j].JobId
	})
	assert.Equal(t, expected, updates)
}

func TestConflateJobUpdatesWithPreempted(t *testing.T) {
	// Updates after the cancelled shouldn't be processed
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: JobId, State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: "job2", State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: "job2", State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: "job2", State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: "job3", State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: "job3", State: pointer.Int32(lookout.JobSucceededOrdinal)},
		{JobId: "job3", State: pointer.Int32(lookout.JobPreemptedOrdinal)},
	})

	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: "job2", State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: "job3", State: pointer.Int32(lookout.JobPreemptedOrdinal)},
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].JobId < updates[j].JobId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].JobId < expected[j].JobId
	})
	assert.Equal(t, expected, updates)
}

func TestConflateJobUpdatesWithPreemptedPreservesPreemptUser(t *testing.T) {
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: JobId, PreemptUser: pointer.String(userId)},
		{JobId: JobId, State: pointer.Int32(lookout.JobRunningOrdinal)},
	})

	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobPreemptedOrdinal), PreemptUser: pointer.String(userId)},
	}

	assert.Equal(t, expected, updates)
}

func TestConflateJobUpdatesWithNullState(t *testing.T) {
	updates := conflateJobUpdates([]*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: JobId, LatestRunId: pointer.String("test-id")},
	})

	// Ignored because terminal event received
	expected := []*model.UpdateJobInstruction{
		{JobId: JobId, State: pointer.Int32(lookout.JobFailedOrdinal)},
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].JobId < updates[j].JobId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].JobId < expected[j].JobId
	})
	assert.Equal(t, expected, updates)
}

func TestConflateJobRunUpdates(t *testing.T) {
	// Empty
	updates := conflateJobRunUpdates([]*model.UpdateJobRunInstruction{})
	assert.Equal(t, []*model.UpdateJobRunInstruction{}, updates)

	// Non-Empty
	updates = conflateJobRunUpdates([]*model.UpdateJobRunInstruction{
		{RunId: RunId, Started: &baseTime},
		{RunId: RunId, Node: pointer.String(nodeName), PodName: pointer.String(podName), Debug: []byte("some \000 debug \000")},
		{RunId: "someOtherJobRun", Started: &baseTime},
	})

	expected := []*model.UpdateJobRunInstruction{
		{RunId: RunId, Started: &baseTime, Node: pointer.String(nodeName), PodName: pointer.String(podName), Debug: []byte("some \000 debug \000")},
		{RunId: "someOtherJobRun", Started: &baseTime},
	}

	sort.Slice(updates, func(i, j int) bool {
		return updates[i].RunId < updates[j].RunId
	})

	sort.Slice(expected, func(i, j int) bool {
		return expected[i].RunId < expected[j].RunId
	})
	assert.Equal(t, expected, updates)

	// Latest job run state is used
	updates = conflateJobRunUpdates([]*model.UpdateJobRunInstruction{
		{RunId: RunId, Started: &baseTime, JobRunState: pointer.Int32(lookout.JobRunRunningOrdinal)},
		{RunId: RunId, Node: pointer.String(nodeName), JobRunState: pointer.Int32(lookout.JobRunSucceededOrdinal)},
	})

	expected = []*model.UpdateJobRunInstruction{
		{RunId: RunId, Started: &baseTime, Node: pointer.String(nodeName), JobRunState: pointer.Int32(lookout.JobRunSucceededOrdinal)},
	}

	assert.Equal(t, expected, updates)
}

func TestStoreNullValue(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		jobProto := []byte("hello \000 world \000")
		errorMsg := []byte("some \000 error \000")
		debugMsg := []byte("some \000 debug \000")
		instructions := defaultInstructionSet()
		instructions.JobsToCreate[0].JobProto = jobProto
		instructions.JobRunsToUpdate[0].Error = errorMsg
		instructions.JobRunsToUpdate[0].Debug = debugMsg

		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		// Do the update
		err := ldb.Store(armadacontext.Background(), instructions)
		assert.NoError(t, err)

		jobSpec := getJobSpec(t, ldb.db, JobId)
		jobRun := getJobRun(t, ldb.db, RunId)

		assert.Equal(t, jobProto, jobSpec.JobProto)
		assert.Equal(t, errorMsg, jobRun.Error)
		assert.Equal(t, debugMsg, jobRun.Debug)
		return nil
	})
	assert.NoError(t, err)
}

func TestStoreEventsForAlreadyTerminalJobs(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		baseInstructions := &model.InstructionSet{
			JobsToCreate: []*model.CreateJobInstruction{
				makeCreateJobInstruction("job-1"),
				makeCreateJobInstruction("job-2"),
				makeCreateJobInstruction("job-3"),
			},
			JobsToUpdate: []*model.UpdateJobInstruction{
				makeUpdateJobInstruction("job-1", lookout.JobFailedOrdinal),
				makeUpdateJobInstruction("job-2", lookout.JobSucceededOrdinal),
				makeUpdateJobInstruction("job-3", lookout.JobCancelledOrdinal),
			},
			MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(3)},
		}

		// Create the jobs in the DB
		err := ldb.Store(armadacontext.Background(), baseInstructions)
		assert.NoError(t, err)

		mutateInstructions := &model.InstructionSet{
			JobsToUpdate: []*model.UpdateJobInstruction{
				makeUpdateJobInstruction("job-1", lookout.JobFailedOrdinal),
				makeUpdateJobInstruction("job-2", lookout.JobSucceededOrdinal),
				makeUpdateJobInstruction("job-3", lookout.JobCancelledOrdinal),

				makeUpdateJobInstruction("job-1", lookout.JobPreemptedOrdinal),
				makeUpdateJobInstruction("job-2", lookout.JobPreemptedOrdinal),
				makeUpdateJobInstruction("job-3", lookout.JobPreemptedOrdinal),

				makeUpdateJobInstruction("job-1", lookout.JobFailedOrdinal),
				makeUpdateJobInstruction("job-2", lookout.JobSucceededOrdinal),
				makeUpdateJobInstruction("job-3", lookout.JobCancelledOrdinal),
			},
		}

		// Update the jobs in the DB
		err = ldb.Store(armadacontext.Background(), mutateInstructions)
		assert.NoError(t, err)

		for _, jobId := range []string{"job-1", "job-2", "job-3"} {
			job := getJob(t, db, jobId)
			assert.Equal(t, lookout.JobPreemptedOrdinal, int(job.State))
		}

		return nil
	})
	assert.NoError(t, err)
}

func TestPreemptUserIsScopedToQueueAndJobSet(t *testing.T) {
	scopes := map[string]*model.JobScope{
		"different queue":   {Queue: "other-queue", JobSet: jobSetName},
		"different job set": {Queue: queue, JobSet: "other-job-set"},
	}
	updaters := map[string]func(*LookoutDb, []*model.UpdateJobInstruction) error{
		"batch": func(ldb *LookoutDb, i []*model.UpdateJobInstruction) error {
			return ldb.UpdateJobsBatch(armadacontext.Background(), i)
		},
		"scalar": func(ldb *LookoutDb, i []*model.UpdateJobInstruction) error {
			return ldb.UpdateJobsScalar(armadacontext.Background(), i)
		},
	}
	for updaterName, update := range updaters {
		for scopeName, scope := range scopes {
			t.Run(updaterName+"/"+scopeName, func(t *testing.T) {
				err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
					ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
					create := &model.InstructionSet{
						JobsToCreate: []*model.CreateJobInstruction{makeCreateJobInstruction(JobId)},
						MessageIds:   []pulsar.MessageID{pulsarutils.NewMessageId(1)},
					}
					assert.NoError(t, ldb.Store(armadacontext.Background(), create))

					// A request that names another queue or job set must not set preempt_user
					assert.NoError(t, update(ldb, []*model.UpdateJobInstruction{
						{JobId: JobId, PreemptUser: pointer.String("wrong-" + userId), PreemptScope: scope},
					}))
					job := getJob(t, db, JobId)
					assert.Nil(t, job.PreemptUser)

					// The same request for the job's own queue and job set does
					assert.NoError(t, update(ldb, []*model.UpdateJobInstruction{
						{JobId: JobId, PreemptUser: pointer.String(userId), PreemptScope: &model.JobScope{Queue: queue, JobSet: jobSetName}},
					}))
					job = getJob(t, db, JobId)
					require.NotNil(t, job.PreemptUser)
					assert.Equal(t, userId, *job.PreemptUser)

					// An update without a scope is not restricted (e.g. a preempted event)
					assert.NoError(t, update(ldb, []*model.UpdateJobInstruction{
						{JobId: JobId, Priority: pointer.Int64(updatePriority)},
					}))
					job = getJob(t, db, JobId)
					assert.Equal(t, userId, *job.PreemptUser)
					return nil
				})
				assert.NoError(t, err)
			})
		}
	}
}

func TestStorePreemptUserForAlreadyPreemptedJob(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		baseInstructions := &model.InstructionSet{
			JobsToCreate: []*model.CreateJobInstruction{
				makeCreateJobInstruction(JobId),
			},
			JobsToUpdate: []*model.UpdateJobInstruction{
				makeUpdateJobInstruction(JobId, lookout.JobPreemptedOrdinal),
			},
			MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(3)},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), baseInstructions))

		preemptUserUpdate := &model.InstructionSet{
			JobsToUpdate: []*model.UpdateJobInstruction{
				{JobId: JobId, PreemptUser: pointer.String(userId)},
			},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), preemptUserUpdate))

		job := getJob(t, db, JobId)
		assert.Equal(t, lookout.JobPreemptedOrdinal, int(job.State))
		assert.Equal(t, updateTime, job.LastTransitionTime)
		assert.Equal(t, userId, *job.PreemptUser)

		mixedPreemptUserUpdate := &model.InstructionSet{
			JobsToUpdate: []*model.UpdateJobInstruction{
				{
					JobId:                     JobId,
					State:                     pointer.Int32(lookout.JobRunningOrdinal),
					PreemptUser:               pointer.String("updated-" + userId),
					LastTransitionTime:        &updateTime,
					LastTransitionTimeSeconds: pointer.Int64(updateTime.Unix()),
				},
			},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), mixedPreemptUserUpdate))

		job = getJob(t, db, JobId)
		assert.Equal(t, lookout.JobPreemptedOrdinal, int(job.State))
		assert.Equal(t, updateTime, job.LastTransitionTime)
		assert.Equal(t, userId, *job.PreemptUser)
		return nil
	})
	assert.NoError(t, err)
}

func TestStoreCancelUserForAlreadyCancelledJob(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		baseInstructions := &model.InstructionSet{
			JobsToCreate: []*model.CreateJobInstruction{
				makeCreateJobInstruction(JobId),
			},
			JobsToUpdate: []*model.UpdateJobInstruction{
				{
					JobId:                     JobId,
					State:                     pointer.Int32(lookout.JobCancelledOrdinal),
					CancelReason:              pointer.String(testfixtures.CancelReason),
					CancelUser:                pointer.String(userId),
					LastTransitionTime:        &updateTime,
					LastTransitionTimeSeconds: pointer.Int64(updateTime.Unix()),
				},
			},
			MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(3)},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), baseInstructions))

		mixedCancelUserUpdate := &model.InstructionSet{
			JobsToUpdate: []*model.UpdateJobInstruction{
				{
					JobId:                     JobId,
					State:                     pointer.Int32(lookout.JobRunningOrdinal),
					CancelReason:              pointer.String("updated-" + testfixtures.CancelReason),
					CancelUser:                pointer.String("updated-" + userId),
					LastTransitionTime:        &updateTime,
					LastTransitionTimeSeconds: pointer.Int64(updateTime.Unix()),
				},
			},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), mixedCancelUserUpdate))

		job := getJob(t, db, JobId)
		assert.Equal(t, lookout.JobCancelledOrdinal, int(job.State))
		assert.Equal(t, updateTime, job.LastTransitionTime)
		assert.Equal(t, userId, *job.CancelUser)
		assert.Equal(t, testfixtures.CancelReason, *job.CancelReason)
		return nil
	})
	assert.NoError(t, err)
}

func TestStoreReprioritizeUserUsesLatestRequestor(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		baseInstructions := &model.InstructionSet{
			JobsToCreate: []*model.CreateJobInstruction{
				makeCreateJobInstruction(JobId),
			},
			JobsToUpdate: []*model.UpdateJobInstruction{
				{JobId: JobId, ReprioritizeUser: pointer.String(userId)},
			},
			MessageIds: []pulsar.MessageID{pulsarutils.NewMessageId(3)},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), baseInstructions))

		reprioritizeUserUpdate := &model.InstructionSet{
			JobsToUpdate: []*model.UpdateJobInstruction{
				{JobId: JobId, ReprioritizeUser: pointer.String("updated-" + userId)},
			},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), reprioritizeUserUpdate))

		job := getJob(t, db, JobId)
		assert.Equal(t, "updated-"+userId, *job.ReprioritizeUser)
		return nil
	})
	assert.NoError(t, err)
}

func TestRecordTerminalStateUpdates(t *testing.T) {
	ldb := NewLookoutDb(nil, fatalErrors, m, 10, 10)

	instructions := []*model.UpdateJobInstruction{
		{JobId: "job1", State: pointer.Int32(lookout.JobSucceededOrdinal)},
		{JobId: "job2", State: pointer.Int32(lookout.JobFailedOrdinal)},
		{JobId: "job3", State: pointer.Int32(lookout.JobCancelledOrdinal)},
		{JobId: "job4", State: pointer.Int32(lookout.JobRunningOrdinal)},
		{JobId: "job5", State: pointer.Int32(lookout.JobPreemptedOrdinal)},
		{JobId: "job6", State: pointer.Int32(lookout.JobRejectedOrdinal)},
		{JobId: "job7"},
	}

	// Should not panic; counts 6 states (job7=nil state is skipped)
	ldb.recordStateUpdates(instructions)
}

func TestRecordTerminalStateUpdates_Empty(t *testing.T) {
	ldb := NewLookoutDb(nil, fatalErrors, m, 10, 10)
	// Neither nil nor empty should panic
	ldb.recordStateUpdates(nil)
	ldb.recordStateUpdates([]*model.UpdateJobInstruction{})
}

func makeCreateJobInstruction(jobId string) *model.CreateJobInstruction {
	return &model.CreateJobInstruction{
		JobId:                     jobId,
		Queue:                     queue,
		Owner:                     userId,
		JobSet:                    jobSetName,
		Cpu:                       cpu,
		Memory:                    memory,
		EphemeralStorage:          ephemeralStorage,
		Gpu:                       gpu,
		Priority:                  priority,
		Submitted:                 baseTime,
		State:                     lookout.JobQueuedOrdinal,
		LastTransitionTime:        baseTime,
		LastTransitionTimeSeconds: baseTime.Unix(),
		JobProto:                  []byte(jobProto),
		PriorityClass:             pointer.String(priorityClass),
		Annotations:               annotations,
		ExternalJobUri:            "external-job-uri",
	}
}

func makeUpdateJobInstruction(jobId string, state int32) *model.UpdateJobInstruction {
	return &model.UpdateJobInstruction{
		JobId:                     jobId,
		Priority:                  pointer.Int64(updatePriority),
		State:                     pointer.Int32(state),
		CancelUser:                pointer.String(userId),
		LastTransitionTime:        &updateTime,
		LastTransitionTimeSeconds: pointer.Int64(updateTime.Unix()),
	}
}

func getJob(t *testing.T, db *pgxpool.Pool, jobId string) JobRow {
	job := JobRow{}
	r := db.QueryRow(
		armadacontext.Background(),
		`SELECT
    		job_id,
    		queue,
    		owner,
    		jobset,
    		cpu,
    		memory,
    		ephemeral_storage,
    		gpu,
    		priority,
    		submitted,
    		cancelled,
    		state,
    		last_transition_time,
    		last_transition_time_seconds,
    		job_spec,
    		duplicate,
			priority_class,
			latest_run_id,
			cancel_reason,
			cancel_user,
			preempt_user,
			reprioritize_user,
			annotations,
			external_job_uri
		FROM job WHERE job_id = $1`,
		jobId)
	err := r.Scan(
		&job.JobId,
		&job.Queue,
		&job.Owner,
		&job.JobSet,
		&job.Cpu,
		&job.Memory,
		&job.EphemeralStorage,
		&job.Gpu,
		&job.Priority,
		&job.Submitted,
		&job.Cancelled,
		&job.State,
		&job.LastTransitionTime,
		&job.LastTransitionTimeSeconds,
		&job.JobProto,
		&job.Duplicate,
		&job.PriorityClass,
		&job.LatestRunId,
		&job.CancelReason,
		&job.CancelUser,
		&job.PreemptUser,
		&job.ReprioritizeUser,
		&job.Annotations,
		&job.ExternalJobUri,
	)
	assert.Nil(t, err)
	return job
}

func cloneIngressAddresses(source map[int32]string) map[int32]string {
	if source == nil {
		return nil
	}
	copy := make(map[int32]string, len(source))
	for k, v := range source {
		copy[k] = v
	}
	return copy
}

func getJobSpec(t *testing.T, db *pgxpool.Pool, jobId string) JobSpecRow {
	jobSpec := JobSpecRow{}
	r := db.QueryRow(
		armadacontext.Background(),
		`SELECT
    		job_id,
    		job_spec
		FROM job_spec WHERE job_id = $1`,
		jobId)
	err := r.Scan(
		&jobSpec.JobId,
		&jobSpec.JobProto,
	)
	assert.Nil(t, err)
	return jobSpec
}

func getJobRun(t *testing.T, db *pgxpool.Pool, runId string) JobRunRow {
	run := JobRunRow{}
	r := db.QueryRow(
		armadacontext.Background(),
		`SELECT
			run_id,
			job_id,
			cluster,
			node,
			pod_name,
			pending,
			started,
			finished,
			job_run_state,
			error,
			exit_code,
			debug,
			ingress_addresses,
			failure_category,
			failure_subcategory,
			scheduler_termination_reason
		FROM job_run WHERE run_id = $1`,
		runId)
	var ingressJSON []byte
	var schedulerTerminationReasonJSON []byte
	err := r.Scan(
		&run.RunId,
		&run.JobId,
		&run.Cluster,
		&run.Node,
		&run.PodName,
		&run.Pending,
		&run.Started,
		&run.Finished,
		&run.JobRunState,
		&run.Error,
		&run.ExitCode,
		&run.Debug,
		&ingressJSON,
		&run.FailureCategory,
		&run.FailureSubcategory,
		&schedulerTerminationReasonJSON,
	)
	assert.NoError(t, err)
	if len(ingressJSON) > 0 {
		err = json.Unmarshal(ingressJSON, &run.IngressAddresses)
		assert.NoError(t, err)
	}
	if len(schedulerTerminationReasonJSON) > 0 {
		err = json.Unmarshal(schedulerTerminationReasonJSON, &run.SchedulerTerminationReason)
		assert.NoError(t, err)
	}
	return run
}

func getJobError(t *testing.T, db *pgxpool.Pool, jobId string) JobErrorRow {
	errorRow := JobErrorRow{}
	r := db.QueryRow(
		armadacontext.Background(),
		"SELECT job_id, error FROM job_error WHERE job_id = $1",
		jobId)

	err := r.Scan(&errorRow.JobId, &errorRow.Error)

	assert.NoError(t, err)
	return errorRow
}

func assertNoRows(t *testing.T, db *pgxpool.Pool, table string) {
	t.Helper()
	var count int
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", table)
	r := db.QueryRow(armadacontext.Background(), query)
	err := r.Scan(&count)
	assert.NoError(t, err)
	assert.Equal(t, 0, count)
}

const testStartUpInfo = `{"createdAt": "2022-03-01T15:04:05Z", "containers": [{"name": "main"}]}`

func jobRunInfosToCreate() []*model.CreateJobRunInfoInstruction {
	return []*model.CreateJobRunInfoInstruction{{RunId: RunId, StartUpInfo: []byte(testStartUpInfo)}}
}

func TestCreateJobRunInfosBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		// Insert
		err := ldb.CreateJobRunInfosBatch(armadacontext.Background(), jobRunInfosToCreate())
		assert.NoError(t, err)
		assert.JSONEq(t, testStartUpInfo, getJobRunStartUpInfo(t, db, RunId))

		// Insert again with a different value and check the latest value wins
		changed := jobRunInfosToCreate()
		changed[0].StartUpInfo = []byte(`{}`)
		err = ldb.CreateJobRunInfosBatch(armadacontext.Background(), changed)
		assert.NoError(t, err)
		assert.JSONEq(t, `{}`, getJobRunStartUpInfo(t, db, RunId))
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobRunInfosScalar(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)

		// Insert
		err := ldb.CreateJobRunInfosScalar(armadacontext.Background(), jobRunInfosToCreate())
		assert.NoError(t, err)
		assert.JSONEq(t, testStartUpInfo, getJobRunStartUpInfo(t, db, RunId))

		// Insert again with a different value and check the latest value wins
		changed := jobRunInfosToCreate()
		changed[0].StartUpInfo = []byte(`{}`)
		err = ldb.CreateJobRunInfosScalar(armadacontext.Background(), changed)
		assert.NoError(t, err)
		assert.JSONEq(t, `{}`, getJobRunStartUpInfo(t, db, RunId))
		return nil
	})
	assert.NoError(t, err)
}

func TestCreateJobRunInfosScalarSameRunTwice(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		latest := `{"createdAt": "2022-03-01T15:05:05Z"}`
		err := ldb.CreateJobRunInfosScalar(armadacontext.Background(), []*model.CreateJobRunInfoInstruction{
			{RunId: RunId, StartUpInfo: []byte(testStartUpInfo)},
			{RunId: RunId, StartUpInfo: []byte(latest)},
		})
		assert.NoError(t, err)
		assert.JSONEq(t, latest, getJobRunStartUpInfo(t, db, RunId))
		return nil
	})
	assert.NoError(t, err)
}

func TestStoreJobRunInfoSameRunTwiceInOneBatch(t *testing.T) {
	err := lookout.WithLookoutDb(func(db *pgxpool.Pool) error {
		ldb := NewLookoutDb(db, fatalErrors, m, 10, 10)
		latest := `{"createdAt": "2022-03-01T15:05:05Z"}`
		instructions := &model.InstructionSet{
			JobRunInfosToCreate: []*model.CreateJobRunInfoInstruction{
				{RunId: RunId, StartUpInfo: []byte(testStartUpInfo)},
				{RunId: "someOtherJobRun", StartUpInfo: []byte(testStartUpInfo)},
				{RunId: RunId, StartUpInfo: []byte(latest)},
			},
		}
		assert.NoError(t, ldb.Store(armadacontext.Background(), instructions))
		assert.JSONEq(t, latest, getJobRunStartUpInfo(t, db, RunId))
		assert.JSONEq(t, testStartUpInfo, getJobRunStartUpInfo(t, db, "someOtherJobRun"))
		return nil
	})
	assert.NoError(t, err)
}

func TestConflateJobRunInfos(t *testing.T) {
	// Empty
	assert.Equal(t, []*model.CreateJobRunInfoInstruction{}, conflateJobRunInfos([]*model.CreateJobRunInfoInstruction{}))

	// Latest instruction for each run is kept, in the order of the latest instructions
	infos := conflateJobRunInfos([]*model.CreateJobRunInfoInstruction{
		{RunId: RunId, StartUpInfo: []byte("first")},
		{RunId: "someOtherJobRun", StartUpInfo: []byte("other")},
		{RunId: RunId, StartUpInfo: []byte("second")},
	})
	expected := []*model.CreateJobRunInfoInstruction{
		{RunId: "someOtherJobRun", StartUpInfo: []byte("other")},
		{RunId: RunId, StartUpInfo: []byte("second")},
	}
	assert.Equal(t, expected, infos)
}

func getJobRunStartUpInfo(t *testing.T, db *pgxpool.Pool, runId string) string {
	t.Helper()
	var startUpInfo string
	err := db.QueryRow(
		armadacontext.Background(),
		"SELECT start_up_info::text FROM job_run_info WHERE run_id = $1",
		runId).Scan(&startUpInfo)
	assert.NoError(t, err)
	return startUpInfo
}
