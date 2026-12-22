package scheduleringester

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gogo/protobuf/proto"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"golang.org/x/exp/slices"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/ingest/metrics"
	"github.com/armadaproject/armada/internal/common/ingest/utils"
	log "github.com/armadaproject/armada/internal/common/logging"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/scheduler/adapters"
	schedulerdb "github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/bidstore"
	"github.com/armadaproject/armada/pkg/controlplaneevents"
)

// Cancel reasons recorded as cancel_reason when a cancellation does not carry an explicit reason,
// so the persisted reason still reflects which path initiated the cancel. User-initiated cancels
// carry a requestor; control-plane cancels do not. The control-plane values are stamped at the DB
// write in schedulerdb.go; the user-initiated value is applied here during event conversion.
const (
	cancelReasonUserInitiated    = "cancelled by user"
	cancelReasonCancelOnQueue    = "cancelled by CancelOnQueue"
	cancelReasonCancelOnExecutor = "cancelled by CancelOnExecutor"
	cancelReasonCancelOnNode     = "cancelled by CancelOnNode"
)

type eventSequenceCommon struct {
	queue  string
	jobset string
	user   string
	groups []string
}

type JobSetEventsInstructionConverter struct {
	metrics    *metrics.Metrics
	compressor compress.Compressor
}

type ControlPlaneEventsInstructionConverter struct {
	metrics *metrics.Metrics
}

func NewJobSetEventsInstructionConverter(
	metrics *metrics.Metrics,
) (*JobSetEventsInstructionConverter, error) {
	compressor, err := compress.NewZlibCompressor(1024)
	if err != nil {
		return nil, errors.WithMessage(err, "failed to create compressor")
	}
	return &JobSetEventsInstructionConverter{
		metrics:    metrics,
		compressor: compressor,
	}, nil
}

func (c *JobSetEventsInstructionConverter) Convert(ctx *armadacontext.Context, eventsWithIds *utils.EventsWithIds[*armadaevents.EventSequence]) *DbOperationsWithMessageIds {
	operations := make([]DbOperation, 0)
	for _, es := range eventsWithIds.Events {
		for _, op := range c.dbOperationsFromEventSequence(es) {
			operations = AppendDbOperation(operations, op)
		}
	}
	log.Infof("Converted sequences into %d db operations", len(operations))
	return &DbOperationsWithMessageIds{
		Ops:        operations,
		MessageIds: eventsWithIds.MessageIds,
	}
}

// Postgres rejects NUL and invalid UTF-8 in text columns and text parameters with SQLSTATE 22021,
// and SchedulerDb.Store retries every error, so one such value in a batch would block ingestion
// for every tenant. User-controlled strings are handled in two ways:
//   - Names that pick which jobs an event acts on (queue, job set, job id) are never rewritten,
//     because a rewritten name can match a different, valid job or job set. Events carrying an
//     unstorable name are dropped instead. No job can be stored under such a name, so a dropped
//     event would have matched nothing anyway.
//   - Strings that are only recorded (user id, reasons) are rewritten with pgText.

// storableText reports whether Postgres can store s as text.
func storableText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// pgText makes s storable in a Postgres text column.
func pgText(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "")
}

// userJobId returns the user-supplied job id that event targets, if it has one.
func userJobId(event *armadaevents.EventSequence_Event) (string, bool) {
	switch e := event.GetEvent().(type) {
	case *armadaevents.EventSequence_Event_SubmitJob:
		return e.SubmitJob.JobId, true
	case *armadaevents.EventSequence_Event_CancelJob:
		return e.CancelJob.JobId, true
	case *armadaevents.EventSequence_Event_JobPreemptionRequested:
		return e.JobPreemptionRequested.JobId, true
	case *armadaevents.EventSequence_Event_ReprioritiseJob:
		return e.ReprioritiseJob.JobId, true
	}
	return "", false
}

// scrubRecordedStrings rewrites the user-controlled strings of es that are only recorded, not
// matched against existing rows.
func scrubRecordedStrings(es *armadaevents.EventSequence) {
	es.UserId = pgText(es.UserId)
	for _, event := range es.Events {
		switch e := event.GetEvent().(type) {
		case *armadaevents.EventSequence_Event_CancelJob:
			e.CancelJob.Reason = pgText(e.CancelJob.Reason)
		case *armadaevents.EventSequence_Event_CancelJobSet:
			e.CancelJobSet.Reason = pgText(e.CancelJobSet.Reason)
		case *armadaevents.EventSequence_Event_JobPreemptionRequested:
			e.JobPreemptionRequested.Reason = pgText(e.JobPreemptionRequested.Reason)
		}
	}
}

func (c *JobSetEventsInstructionConverter) dbOperationsFromEventSequence(es *armadaevents.EventSequence) []DbOperation {
	if !storableText(es.Queue) || !storableText(es.JobSetName) {
		c.metrics.RecordPulsarMessageError(metrics.PulsarMessageErrorProcessing)
		log.Warnf("Dropping event sequence for queue %q, job set %q: names Postgres cannot store as text", es.Queue, es.JobSetName)
		return nil
	}
	scrubRecordedStrings(es)
	meta := eventSequenceCommon{
		queue:  es.Queue,
		jobset: es.JobSetName,
		user:   es.UserId,
		groups: es.Groups,
	}
	operations := make([]DbOperation, 0, len(es.Events))
	for idx, event := range es.Events {
		if jobId, ok := userJobId(event); ok && !storableText(jobId) {
			c.metrics.RecordPulsarMessageError(metrics.PulsarMessageErrorProcessing)
			log.Warnf("Dropping %T at index %d: job id %q cannot be stored as text", event.GetEvent(), idx, jobId)
			continue
		}
		eventTime := protoutil.ToStdTime(event.Created)
		var err error = nil
		var operationsFromEvent []DbOperation
		switch eventType := event.GetEvent().(type) {
		case *armadaevents.EventSequence_Event_SubmitJob:
			operationsFromEvent, err = c.handleSubmitJob(event.GetSubmitJob(), eventTime, meta)
		case *armadaevents.EventSequence_Event_JobRunLeased:
			operationsFromEvent, err = c.handleJobRunLeased(event.GetJobRunLeased(), eventTime, meta)
		case *armadaevents.EventSequence_Event_JobRunRunning:
			operationsFromEvent, err = c.handleJobRunRunning(event.GetJobRunRunning(), eventTime)
		case *armadaevents.EventSequence_Event_JobRunSucceeded:
			operationsFromEvent, err = c.handleJobRunSucceeded(event.GetJobRunSucceeded(), eventTime)
		case *armadaevents.EventSequence_Event_JobRunErrors:
			operationsFromEvent, err = c.handleJobRunErrors(event.GetJobRunErrors(), eventTime)
		case *armadaevents.EventSequence_Event_JobSucceeded:
			operationsFromEvent, err = c.handleJobSucceeded(event.GetJobSucceeded())
		case *armadaevents.EventSequence_Event_JobErrors:
			operationsFromEvent, err = c.handleJobErrors(event.GetJobErrors())
		case *armadaevents.EventSequence_Event_JobPreemptionRequested:
			operationsFromEvent, err = c.handleJobPreemptionRequested(event.GetJobPreemptionRequested(), meta)
		case *armadaevents.EventSequence_Event_ReprioritiseJob:
			operationsFromEvent, err = c.handleReprioritiseJob(event.GetReprioritiseJob(), meta)
		case *armadaevents.EventSequence_Event_ReprioritiseJobSet:
			operationsFromEvent, err = c.handleReprioritiseJobSet(event.GetReprioritiseJobSet(), meta)
		case *armadaevents.EventSequence_Event_CancelJob:
			operationsFromEvent, err = c.handleCancelJob(event.GetCancelJob(), meta)
		case *armadaevents.EventSequence_Event_CancelJobSet:
			operationsFromEvent, err = c.handleCancelJobSet(event.GetCancelJobSet(), meta)
		case *armadaevents.EventSequence_Event_CancelledJob:
			operationsFromEvent, err = c.handleCancelledJob(event.GetCancelledJob(), eventTime)
		case *armadaevents.EventSequence_Event_JobRequeued:
			operationsFromEvent, err = c.handleJobRequeued(event.GetJobRequeued())
		case *armadaevents.EventSequence_Event_PartitionMarker:
			operationsFromEvent, err = c.handlePartitionMarker(event.GetPartitionMarker(), eventTime)
		case *armadaevents.EventSequence_Event_JobRunPreempted:
			operationsFromEvent, err = c.handleJobRunPreempted(event.GetJobRunPreempted(), eventTime)
		case *armadaevents.EventSequence_Event_JobRunAssigned:
			operationsFromEvent, err = c.handleJobRunAssigned(event.GetJobRunAssigned(), eventTime)
		case *armadaevents.EventSequence_Event_JobValidated:
			operationsFromEvent, err = c.handleJobValidated(event.GetJobValidated())
		case *armadaevents.EventSequence_Event_JobRunStopRequested:
			operationsFromEvent, err = c.handleJobRunStopRequested(event.GetJobRunStopRequested())
		case *armadaevents.EventSequence_Event_JobRunStopped:
			operationsFromEvent, err = c.handleJobRunStopped(event.GetJobRunStopped(), eventTime)
		case *armadaevents.EventSequence_Event_ReprioritisedJob,
			*armadaevents.EventSequence_Event_ResourceUtilisation,
			*armadaevents.EventSequence_Event_JobRunCancelled,
			*armadaevents.EventSequence_Event_JobRunTerminatedDebugInfo,
			*armadaevents.EventSequence_Event_StandaloneIngressInfo:
			// These events can all be safely ignored
			log.Debugf("Ignoring event type %T", event)
		default:
			// This is an event type we haven't considered. Log a warning
			log.Warnf("Ignoring unknown event type %T", eventType)
		}
		if err != nil {
			c.metrics.RecordPulsarMessageError(metrics.PulsarMessageErrorProcessing)
			log.WithError(err).Errorf("Could not convert event at index %d.", idx)
		} else {
			operations = append(operations, operationsFromEvent...)
		}
	}
	return operations
}

func (c *JobSetEventsInstructionConverter) handleSubmitJob(job *armadaevents.SubmitJob, submitTime time.Time, meta eventSequenceCommon) ([]DbOperation, error) {
	jobId := job.JobId

	// Store the job submit message so that it can be sent to an executor.
	submitJobBytes, err := proto.Marshal(job)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	compressedSubmitJobBytes, err := c.compressor.Compress(submitJobBytes)
	if err != nil {
		return nil, err
	}

	// Produce a minimal representation of the job for the scheduler.
	// To avoid the scheduler needing to load the entire job spec.
	schedulingInfo, err := c.schedulingInfoFromSubmitJob(job, submitTime)
	if err != nil {
		return nil, err
	}
	schedulingInfoBytes, err := proto.Marshal(schedulingInfo)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	compressedGroups, err := compress.CompressStringArray(meta.groups, c.compressor)
	if err != nil {
		return nil, err
	}

	pricingBand := int32(0)
	if job.ObjectMeta != nil {
		pricingBandValue, ok := job.ObjectMeta.Annotations[constants.JobPriceBand]
		if ok {
			priceBandValue, exists := bidstore.PriceBandFromShortName[strings.ToUpper(pricingBandValue)]
			if !exists {
				log.Errorf("not setting pricing band for job %s, as an invalid pricing band was specified (pricing band %s)", jobId, priceBandValue)
			}
			pricingBand = int32(priceBandValue)
		}
	}

	return []DbOperation{InsertJobs{jobId: &JobInsertion{
		Job: &schedulerdb.Job{
			JobID:                 jobId,
			JobSet:                meta.jobset,
			UserID:                meta.user,
			Queue:                 meta.queue,
			Queued:                true,
			QueuedVersion:         0,
			Submitted:             submitTime.UnixNano(),
			Priority:              int64(job.Priority),
			SchedulingInfo:        schedulingInfoBytes,
			SchedulingInfoVersion: int32(schedulingInfo.Version),
			PriceBand:             pricingBand,
		},
		Metadata: JobInsertionMetadata{
			SubmitMessage: compressedSubmitJobBytes,
			Groups:        compressedGroups,
		},
	}}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunLeased(jobRunLeased *armadaevents.JobRunLeased, eventTime time.Time, meta eventSequenceCommon) ([]DbOperation, error) {
	runId := jobRunLeased.RunId
	var scheduledAtPriority *int32
	if jobRunLeased.HasScheduledAtPriority {
		scheduledAtPriority = &jobRunLeased.ScheduledAtPriority
	}
	PodRequirementsOverlay, err := proto.Marshal(jobRunLeased.GetPodRequirementsOverlay())
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return []DbOperation{
		InsertRuns{runId: &JobRunDetails{
			Queue: meta.queue,
			DbRun: &schedulerdb.Run{
				RunID:                  runId,
				JobID:                  jobRunLeased.JobId,
				Created:                eventTime.UnixNano(),
				JobSet:                 meta.jobset,
				Queue:                  meta.queue,
				Executor:               jobRunLeased.GetExecutorId(),
				Node:                   jobRunLeased.GetNodeId(),
				Pool:                   jobRunLeased.GetPool(),
				ScheduledAtPriority:    scheduledAtPriority,
				LeasedTimestamp:        &eventTime,
				PodRequirementsOverlay: PodRequirementsOverlay,
			},
		}},
		UpdateJobQueuedState{jobRunLeased.JobId: &JobQueuedStateUpdate{
			Queued:             false,
			QueuedStateVersion: jobRunLeased.UpdateSequenceNumber,
		}},
	}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRequeued(jobRequeued *armadaevents.JobRequeued) ([]DbOperation, error) {
	schedulingInfoBytes, err := proto.Marshal(jobRequeued.SchedulingInfo)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return []DbOperation{
		UpdateJobQueuedState{jobRequeued.JobId: &JobQueuedStateUpdate{
			Queued:             true,
			QueuedStateVersion: jobRequeued.UpdateSequenceNumber,
		}},
		UpdateJobSchedulingInfo{jobRequeued.JobId: &JobSchedulingInfoUpdate{
			JobSchedulingInfo:        schedulingInfoBytes,
			JobSchedulingInfoVersion: int32(jobRequeued.SchedulingInfo.Version),
		}},
	}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunRunning(jobRunRunning *armadaevents.JobRunRunning, runningTime time.Time) ([]DbOperation, error) {
	runId := jobRunRunning.RunId
	return []DbOperation{MarkRunsRunning{runId: runningTime}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunSucceeded(jobRunSucceeded *armadaevents.JobRunSucceeded, successTime time.Time) ([]DbOperation, error) {
	runId := jobRunSucceeded.RunId
	return []DbOperation{MarkRunsSucceeded{runId: RunEnd{JobId: jobRunSucceeded.JobId, Time: successTime}}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunStopRequested(stopRequested *armadaevents.JobRunStopRequested) ([]DbOperation, error) {
	stopRequest, err := proto.Marshal(stopRequested)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return []DbOperation{MarkRunsStopRequested{stopRequested.RunId: stopRequest}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunStopped(stopped *armadaevents.JobRunStopped, stopTime time.Time) ([]DbOperation, error) {
	return []DbOperation{MarkRunsStopped{stopped.RunId: RunEnd{JobId: stopped.JobId, Time: stopTime}}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunPreempted(jobRunPreempted *armadaevents.JobRunPreempted, preemptedTime time.Time) ([]DbOperation, error) {
	runId := jobRunPreempted.PreemptedRunId
	return []DbOperation{MarkRunsPreempted{runId: preemptedTime}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunAssigned(jobRunAssigned *armadaevents.JobRunAssigned, assignedTime time.Time) ([]DbOperation, error) {
	runId := jobRunAssigned.RunId
	return []DbOperation{MarkRunsPending{runId: assignedTime}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobRunErrors(jobRunErrors *armadaevents.JobRunErrors, failureTime time.Time) ([]DbOperation, error) {
	runId := jobRunErrors.RunId
	jobId := jobRunErrors.JobId
	insertJobRunErrors := make(InsertJobRunErrors)
	markRunsFailed := make(MarkRunsFailed)
	for _, runError := range jobRunErrors.GetErrors() {
		// There should only be one terminal error.
		if runError.GetTerminal() {
			bytes, err := protoutil.MarshallAndCompress(runError, c.compressor)
			if err != nil {
				return nil, errors.Wrap(err, "failed to marshal RunError")
			}
			insertJobRunErrors[runId] = &schedulerdb.JobRunError{
				RunID: runId,
				JobID: jobId,
				Error: bytes,
			}
			runAttempted := true
			if runError.GetPodLeaseReturned() != nil {
				runAttempted = runError.GetPodLeaseReturned().RunAttempted
			}
			markRunsFailed[runId] = &JobRunFailed{
				JobId:         jobId,
				LeaseReturned: runError.GetPodLeaseReturned() != nil,
				RunAttempted:  runAttempted,
				FailureTime:   failureTime,
			}
			return []DbOperation{insertJobRunErrors, markRunsFailed}, nil
		}
	}
	return nil, nil
}

func (c *JobSetEventsInstructionConverter) handleJobSucceeded(jobSucceeded *armadaevents.JobSucceeded) ([]DbOperation, error) {
	return []DbOperation{MarkJobsSucceeded{
		jobSucceeded.JobId: true,
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobErrors(jobErrors *armadaevents.JobErrors) ([]DbOperation, error) {
	for _, jobError := range jobErrors.GetErrors() {
		// For terminal errors, we also need to mark the job as failed.
		if jobError.GetTerminal() {
			markJobsFailed := make(MarkJobsFailed)
			markJobsFailed[jobErrors.JobId] = true
			return []DbOperation{markJobsFailed}, nil
		}
	}
	return nil, nil
}

func (c *JobSetEventsInstructionConverter) handleJobPreemptionRequested(preemptionRequested *armadaevents.JobPreemptionRequested, meta eventSequenceCommon) ([]DbOperation, error) {
	preemptUser := strings.TrimSpace(meta.user)
	reasonWithUser := buildPreemptionReason(preemptionRequested.Reason, preemptUser)
	return []DbOperation{MarkRunsForJobPreemptRequested{
		preemptUser: preemptUser,
		jobSets: map[JobSetKey]map[string]string{
			{
				queue:  meta.queue,
				jobSet: meta.jobset,
			}: {
				preemptionRequested.JobId: reasonWithUser,
			},
		},
	}}, nil
}

func buildPreemptionReason(reason, user string) string {
	if user != "" && reason != "" {
		return "Preempted by " + user + " - " + reason
	}
	if user != "" {
		return "Preempted by " + user
	}
	return reason
}

func (c *JobSetEventsInstructionConverter) handleReprioritiseJob(reprioritiseJob *armadaevents.ReprioritiseJob, meta eventSequenceCommon) ([]DbOperation, error) {
	reprioritiseUser := strings.TrimSpace(meta.user)
	return []DbOperation{&UpdateJobPriorities{
		key: JobReprioritiseKey{
			JobSetKey: JobSetKey{
				queue:  meta.queue,
				jobSet: meta.jobset,
			},
			Priority: int64(reprioritiseJob.Priority),
		},
		jobIds:    []string{reprioritiseJob.JobId},
		Requestor: reprioritiseUser,
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleReprioritiseJobSet(reprioritiseJobSet *armadaevents.ReprioritiseJobSet, meta eventSequenceCommon) ([]DbOperation, error) {
	reprioritiseUser := strings.TrimSpace(meta.user)
	return []DbOperation{UpdateJobSetPriorities{
		jobSets: map[JobSetKey]int64{
			{queue: meta.queue, jobSet: meta.jobset}: int64(reprioritiseJobSet.Priority),
		},
		Requestor: reprioritiseUser,
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleCancelJob(cancelJob *armadaevents.CancelJob, meta eventSequenceCommon) ([]DbOperation, error) {
	cancelUser := strings.TrimSpace(meta.user)
	cancelReason := cancelJob.Reason
	if cancelReason == "" {
		cancelReason = cancelReasonUserInitiated
	}
	return []DbOperation{MarkJobsCancelRequested{
		cancelUser:   cancelUser,
		cancelReason: cancelReason,
		jobIds: map[JobSetKey][]string{
			{
				queue:  meta.queue,
				jobSet: meta.jobset,
			}: {cancelJob.JobId},
		},
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleCancelJobSet(cancelJobSet *armadaevents.CancelJobSet, meta eventSequenceCommon) ([]DbOperation, error) {
	cancelQueued := len(cancelJobSet.States) == 0 || slices.Contains(cancelJobSet.States, armadaevents.JobState_QUEUED)
	cancelLeased := len(cancelJobSet.States) == 0 || slices.Contains(cancelJobSet.States, armadaevents.JobState_PENDING) || slices.Contains(cancelJobSet.States, armadaevents.JobState_RUNNING)
	cancelUser := strings.TrimSpace(meta.user)

	cancelReason := cancelJobSet.Reason
	if cancelReason == "" {
		cancelReason = cancelReasonUserInitiated
	}
	return []DbOperation{MarkJobSetsCancelRequested{
		cancelUser:   cancelUser,
		cancelReason: cancelReason,
		jobSets: map[JobSetKey]*JobSetCancelAction{
			{
				queue:  meta.queue,
				jobSet: meta.jobset,
			}: {
				cancelQueued: cancelQueued,
				cancelLeased: cancelLeased,
			},
		},
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleCancelledJob(cancelledJob *armadaevents.CancelledJob, cancelTime time.Time) ([]DbOperation, error) {
	return []DbOperation{MarkJobsCancelled{
		cancelledJob.JobId: cancelTime,
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handlePartitionMarker(pm *armadaevents.PartitionMarker, created time.Time) ([]DbOperation, error) {
	return []DbOperation{&InsertPartitionMarker{
		markers: []*schedulerdb.Marker{
			{
				GroupID:     uuid.MustParse(pm.GroupId),
				PartitionID: int32(pm.Partition),
				Created:     created,
			},
		},
	}}, nil
}

func (c *JobSetEventsInstructionConverter) handleJobValidated(checked *armadaevents.JobValidated) ([]DbOperation, error) {
	return []DbOperation{
		MarkJobsValidated{checked.JobId: checked.Pools},
	}, nil
}

func NewControlPlaneEventsInstructionConverter(
	metrics *metrics.Metrics,
) (*ControlPlaneEventsInstructionConverter, error) {
	return &ControlPlaneEventsInstructionConverter{
		metrics: metrics,
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) Convert(ctx *armadacontext.Context, controlPlaneEvents *utils.EventsWithIds[*controlplaneevents.Event]) *DbOperationsWithMessageIds {
	operations := make([]DbOperation, 0)
	for _, controlPlaneEvent := range controlPlaneEvents.Events {
		for _, op := range c.dbOperationFromControlPlaneEvent(controlPlaneEvent) {
			operations = AppendDbOperation(operations, op)
		}
	}

	log.Infof("Converted events into %d db operations", len(operations))
	return &DbOperationsWithMessageIds{
		Ops:        operations,
		MessageIds: controlPlaneEvents.MessageIds,
	}
}

func (c *ControlPlaneEventsInstructionConverter) dbOperationFromControlPlaneEvent(event *controlplaneevents.Event) []DbOperation {
	var operations []DbOperation
	var err error

	switch ev := event.Event.(type) {
	case *controlplaneevents.Event_ExecutorSettingsUpsert:
		eventTime := protoutil.ToStdTime(event.Created)
		operations, err = c.handleExecutorSettingsUpsert(event.GetExecutorSettingsUpsert(), eventTime)
	case *controlplaneevents.Event_ExecutorSettingsDelete:
		operations, err = c.handleExecutorSettingsDelete(event.GetExecutorSettingsDelete())
	case *controlplaneevents.Event_ExecutorDelete:
		operations, err = c.handleExecutorDelete(event.GetExecutorDelete())
	case *controlplaneevents.Event_PreemptOnExecutor:
		operations, err = c.handlePreemptOnExecutor(event.GetPreemptOnExecutor())
	case *controlplaneevents.Event_CancelOnNode:
		operations, err = c.handleCancelOnNode(event.GetCancelOnNode())
	case *controlplaneevents.Event_CancelOnExecutor:
		operations, err = c.handleCancelOnExecutor(event.GetCancelOnExecutor())
	case *controlplaneevents.Event_PreemptOnQueue:
		operations, err = c.handlePreemptOnQueue(event.GetPreemptOnQueue())
	case *controlplaneevents.Event_CancelOnQueue:
		operations, err = c.handleCancelOnQueue(event.GetCancelOnQueue())
	case *controlplaneevents.Event_PreemptOnNode:
		operations, err = c.handlePreemptOnNode(event.GetPreemptOnNode())
	default:
		log.Errorf("Unknown event of type %T", ev)
	}

	if err != nil {
		log.Errorf("Failed to convert event to db operations: %v", err)
	}

	return operations
}

func (c *ControlPlaneEventsInstructionConverter) handleExecutorSettingsUpsert(upsert *controlplaneevents.ExecutorSettingsUpsert, setAtTime time.Time) ([]DbOperation, error) {
	return []DbOperation{
		UpsertExecutorSettings{
			upsert.Name: &ExecutorSettingsUpsert{
				ExecutorID:   upsert.Name,
				Cordoned:     upsert.Cordoned,
				CordonReason: upsert.CordonReason,
				SetByUser:    upsert.SetByUser,
				SetAtTime:    setAtTime,
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handleExecutorSettingsDelete(delete *controlplaneevents.ExecutorSettingsDelete) ([]DbOperation, error) {
	return []DbOperation{
		DeleteExecutorSettings{
			delete.Name: &ExecutorSettingsDelete{
				ExecutorID: delete.Name,
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handleExecutorDelete(delete *controlplaneevents.ExecutorDelete) ([]DbOperation, error) {
	return []DbOperation{
		DeleteExecutor{
			delete.Name: &ExecutorDelete{
				ExecutorID: delete.Name,
				Requestor:  delete.Requestor,
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handlePreemptOnExecutor(preempt *controlplaneevents.PreemptOnExecutor) ([]DbOperation, error) {
	return []DbOperation{
		PreemptExecutor{
			preempt.Name: {
				Name:            preempt.Name,
				Queues:          preempt.Queues,
				PriorityClasses: preempt.PriorityClasses,
				Pools:           preempt.Pools,
				Requestor:       preempt.GetRequestor(),
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handleCancelOnNode(cancel *controlplaneevents.CancelOnNode) ([]DbOperation, error) {
	return []DbOperation{
		CancelNode{
			NodeOnExecutor{
				Node:     cancel.Name,
				Executor: cancel.Executor,
			}: {
				Name:            cancel.Name,
				Executor:        cancel.Executor,
				Queues:          cancel.Queues,
				PriorityClasses: cancel.PriorityClasses,
				Requestor:       cancel.GetRequestor(),
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handleCancelOnExecutor(cancel *controlplaneevents.CancelOnExecutor) ([]DbOperation, error) {
	return []DbOperation{
		CancelExecutor{
			cancel.Name: {
				Name:            cancel.Name,
				Queues:          cancel.Queues,
				PriorityClasses: cancel.PriorityClasses,
				Pools:           cancel.Pools,
				Requestor:       cancel.GetRequestor(),
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handlePreemptOnNode(preempt *controlplaneevents.PreemptOnNode) ([]DbOperation, error) {
	return []DbOperation{
		PreemptNode{
			NodeOnExecutor{
				Node:     preempt.Name,
				Executor: preempt.Executor,
			}: {
				Name:            preempt.Name,
				Executor:        preempt.Executor,
				Queues:          preempt.Queues,
				PriorityClasses: preempt.PriorityClasses,
				Requestor:       preempt.GetRequestor(),
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handlePreemptOnQueue(preempt *controlplaneevents.PreemptOnQueue) ([]DbOperation, error) {
	return []DbOperation{
		PreemptQueue{
			preempt.Name: {
				Name:            preempt.Name,
				PriorityClasses: preempt.PriorityClasses,
				Pools:           preempt.Pools,
				Requestor:       preempt.GetRequestor(),
			},
		},
	}, nil
}

func (c *ControlPlaneEventsInstructionConverter) handleCancelOnQueue(cancel *controlplaneevents.CancelOnQueue) ([]DbOperation, error) {
	return []DbOperation{
		CancelQueue{
			cancel.Name: {
				Name:            cancel.Name,
				PriorityClasses: cancel.PriorityClasses,
				JobStates:       cancel.JobStates,
				Pools:           cancel.Pools,
				Requestor:       cancel.GetRequestor(),
			},
		},
	}, nil
}

// schedulingInfoFromSubmitJob returns a minimal representation of a job containing only the info needed by the scheduler.
func (c *JobSetEventsInstructionConverter) schedulingInfoFromSubmitJob(submitJob *armadaevents.SubmitJob, submitTime time.Time) (*schedulerobjects.JobSchedulingInfo, error) {
	return SchedulingInfoFromSubmitJob(submitJob, submitTime)
}

// SchedulingInfoFromSubmitJob returns a minimal representation of a job containing only the info needed by the scheduler.
func SchedulingInfoFromSubmitJob(submitJob *armadaevents.SubmitJob, submitTime time.Time) (*schedulerobjects.JobSchedulingInfo, error) {
	// Component common to all jobs.
	schedulingInfo := &schedulerobjects.JobSchedulingInfo{
		Lifetime:        submitJob.Lifetime,
		AtMostOnce:      submitJob.AtMostOnce,
		Preemptible:     submitJob.Preemptible,
		ConcurrencySafe: submitJob.ConcurrencySafe,
		SubmitTime:      protoutil.ToTimestamp(submitTime),
		Priority:        submitJob.Priority,
		Version:         0,
	}

	// Scheduling requirements specific to the objects that make up this job.
	switch object := submitJob.MainObject.Object.(type) {
	case *armadaevents.KubernetesMainObject_PodSpec:
		podSpec := object.PodSpec.PodSpec
		schedulingInfo.PriorityClassName = podSpec.PriorityClassName
		podRequirements := adapters.PodRequirementsFromPodSpec(podSpec)
		if podRequirements.Annotations == nil {
			podRequirements.Annotations = make(map[string]string, constants.SchedulingAnnotationCount())
		}

		if submitJob.ObjectMeta != nil {
			for k, v := range submitJob.ObjectMeta.Annotations {
				if constants.IsSchedulingAnnotation(k) {
					podRequirements.Annotations[k] = v
				}
			}
		}
		if submitJob.MainObject.ObjectMeta != nil {
			for k, v := range submitJob.MainObject.ObjectMeta.Annotations {
				if constants.IsSchedulingAnnotation(k) {
					podRequirements.Annotations[k] = v
				}
			}
		}
		schedulingInfo.ObjectRequirements = append(
			schedulingInfo.ObjectRequirements,
			&schedulerobjects.ObjectRequirements{
				Requirements: &schedulerobjects.ObjectRequirements_PodRequirements{
					PodRequirements: podRequirements,
				},
			},
		)
	default:
		return nil, errors.Errorf("unsupported object type %T", object)
	}
	return schedulingInfo, nil
}
