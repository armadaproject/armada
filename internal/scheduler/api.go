package scheduler

import (
	"context"
	"math"
	"math/big"
	"strconv"
	"sync"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/gogo/protobuf/types"
	"github.com/pkg/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/common/auth"
	"github.com/armadaproject/armada/internal/common/compress"
	"github.com/armadaproject/armada/internal/common/constants"
	log "github.com/armadaproject/armada/internal/common/logging"
	"github.com/armadaproject/armada/internal/common/maps"
	protoutil "github.com/armadaproject/armada/internal/common/proto"
	"github.com/armadaproject/armada/internal/common/pulsarutils"
	priorityTypes "github.com/armadaproject/armada/internal/common/types"
	"github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/internal/server/permissions"
	"github.com/armadaproject/armada/pkg/armadaevents"
	"github.com/armadaproject/armada/pkg/executorapi"
)

const armadaJobPreemptibleLabel = "armada_preemptible"

// ExecutorApi is the gRPC service executors use to synchronise their state with that of the scheduler.
type ExecutorApi struct {
	// Used to send event sequences received from the executors about job state change to Pulsar
	publisher pulsarutils.Publisher[*armadaevents.EventSequence]
	// Interface to the component storing job information, such as which jobs are leased to a particular executor.
	jobRepository database.JobRepository
	// Interface to the component storing executor information, such as which when we last heard from an executor.
	executorRepository database.ExecutorRepository
	// Allowed priority class priorities.
	allowedPriorities []int32
	// Known priority classes
	priorityClasses map[string]priorityTypes.PriorityClass
	// Allowed resource names - resource requests/limits not on this list are dropped.
	// This is needed to ensure floating resources are not passed to k8s.
	allowedResources map[string]bool
	nodeIdLabel      string
	// Executors already warned about nodes missing the node id label.
	nodeIdLabelWarnings sync.Map
	// See scheduling schedulingConfig.
	priorityClassNameOverride *string
	clock                     clock.Clock
	authorizer                auth.ActionAuthorizer
	// stoppedRuns holds the runs of the last stop check of each executor, so that this replica publishes each JobRunStopped once.
	stoppedRuns stoppedRunTracker
	// stoppedRunPublishes counts the publishes that run in the background.
	stoppedRunPublishes sync.WaitGroup
}

func NewExecutorApi(publisher pulsarutils.Publisher[*armadaevents.EventSequence],
	jobRepository database.JobRepository,
	executorRepository database.ExecutorRepository,
	allowedPriorities []int32,
	allowedResources []string,
	nodeIdLabel string,
	priorityClassNameOverride *string,
	priorityClasses map[string]priorityTypes.PriorityClass,
	authorizer auth.ActionAuthorizer,
) (*ExecutorApi, error) {
	if len(allowedPriorities) == 0 {
		return nil, errors.New("allowedPriorities cannot be empty")
	}
	return &ExecutorApi{
		publisher:                 publisher,
		jobRepository:             jobRepository,
		executorRepository:        executorRepository,
		allowedPriorities:         allowedPriorities,
		allowedResources:          maps.FromSlice(allowedResources, func(name string) string { return name }, func(name string) bool { return true }),
		nodeIdLabel:               nodeIdLabel,
		priorityClassNameOverride: priorityClassNameOverride,
		priorityClasses:           priorityClasses,
		clock:                     clock.RealClock{},
		authorizer:                authorizer,
	}, nil
}

// LeaseJobRuns reconciles the state of the executor with that of the scheduler. Specifically it:
// 1. Stores job and capacity information received from the executor to make it available to the scheduler.
// 2. Notifies the executor if any of its jobs are no longer active, e.g., due to being preempted by the scheduler.
// 3. Transfers any jobs scheduled on this executor cluster that the executor don't already have.
func (srv *ExecutorApi) LeaseJobRuns(stream executorapi.ExecutorApi_LeaseJobRunsServer) error {
	// Receive once to get info necessary to get jobs to lease.
	req, err := stream.Recv()
	if err != nil {
		return errors.WithStack(err)
	}

	ctx := armadacontext.WithLogField(armadacontext.FromGrpcCtx(stream.Context()), "executor", req.ExecutorId)
	err = srv.authorize(ctx)
	if err != nil {
		return err
	}

	executor := srv.executorFromLeaseRequest(ctx, req)
	if err := srv.executorRepository.StoreExecutor(ctx, executor); err != nil {
		return err
	}

	requestRuns, err := runIdsFromLeaseRequest(req)
	if err != nil {
		return err
	}
	// The stop check runs before the lease query, so it never reports a run that this response leases.
	runCheck, err := srv.jobRepository.CheckExecutorRuns(ctx, req.ExecutorId, requestRuns)
	if err != nil {
		return err
	}
	runsToCancel := runCheck.RunsToCancel
	newRuns, err := srv.jobRepository.FetchJobRunLeases(ctx, req.ExecutorId, uint(req.MaxJobsToLease), requestRuns)
	if err != nil {
		return err
	}
	ctx.Infof(
		"Executor currently has %d job runs; sending %d cancellations and %d new runs",
		len(requestRuns), len(runsToCancel), len(newRuns),
	)

	// Send any runs that should be cancelled.
	if len(runsToCancel) > 0 {
		if err := stream.Send(&executorapi.LeaseStreamMessage{
			Event: &executorapi.LeaseStreamMessage_CancelRuns{
				CancelRuns: &executorapi.CancelRuns{
					JobRunIdsToCancel: runsToCancel,
				},
			},
		}); err != nil {
			return errors.WithStack(err)
		}
	}

	// Send any scheduled jobs the executor doesn't already have.
	decompressor := compress.NewZlibDecompressor()
	for _, lease := range newRuns {
		submitMsg := &armadaevents.SubmitJob{}
		if err := unmarshalFromCompressedBytes(lease.SubmitMessage, decompressor, submitMsg); err != nil {
			return err
		}

		srv.addNodeIdSelector(submitMsg, lease.Node)
		addAnnotations(submitMsg, map[string]string{constants.PoolAnnotation: lease.Pool})

		if len(lease.PodRequirementsOverlay) > 0 {
			PodRequirementsOverlay := schedulerobjects.PodRequirements{}
			if err := proto.Unmarshal(lease.PodRequirementsOverlay, &PodRequirementsOverlay); err != nil {
				return err
			}
			addTolerations(submitMsg, PodRequirementsOverlay.Tolerations)
			addAnnotations(submitMsg, PodRequirementsOverlay.Annotations)
			if err := applyResourceMutations(submitMsg, PodRequirementsOverlay.ResourceMutations); err != nil {
				return err
			}
		}

		srv.addPreemptibleLabel(submitMsg)

		srv.dropDisallowedResources(submitMsg.MainObject.GetPodSpec().PodSpec)

		// This must happen after anything that relies on the priorityClassName
		if srv.priorityClassNameOverride != nil {
			srv.setPriorityClassName(submitMsg, *srv.priorityClassNameOverride)
		}

		var groups []string
		if len(lease.Groups) > 0 {
			groups, err = compress.DecompressStringArray(lease.Groups, decompressor)
			if err != nil {
				return err
			}
		}

		err := stream.Send(&executorapi.LeaseStreamMessage{
			Event: &executorapi.LeaseStreamMessage_Lease{
				Lease: &executorapi.JobRunLease{
					JobRunId: lease.RunID,
					Queue:    lease.Queue,
					Jobset:   lease.JobSet,
					User:     lease.UserID,
					Groups:   groups,
					Job:      submitMsg,
				},
			},
		})
		if err != nil {
			return errors.WithStack(err)
		}
	}

	// Finally, send an end marker
	err = stream.Send(&executorapi.LeaseStreamMessage{
		Event: &executorapi.LeaseStreamMessage_End{
			End: &executorapi.EndMarker{},
		},
	})
	if err != nil {
		return errors.WithStack(err)
	}
	srv.startStoppedRunPublish(req.ExecutorId, runCheck.StoppedRuns)
	return nil
}

// startStoppedRunPublish publishes the stopped runs of the executor in the background. The executor waits for the end
// of the stream before it acts on the answer, so a publish inside the request would delay its leases and cancels when
// Pulsar is slow. At most one publish runs for each executor. While it runs, a later request of the executor publishes
// nothing, and the first request after it publishes the runs that are still not published.
func (srv *ExecutorApi) startStoppedRunPublish(executor string, stoppedRuns []database.StoppedRun) {
	if len(srv.stoppedRuns.pending(executor, stoppedRuns)) == 0 {
		srv.stoppedRuns.commit(executor, stoppedRuns)
		return
	}
	if !srv.stoppedRuns.startPublish(executor) {
		return
	}
	srv.stoppedRunPublishes.Add(1)
	go func() {
		defer srv.stoppedRunPublishes.Done()
		defer srv.stoppedRuns.endPublish(executor)
		ctx := armadacontext.WithLogField(armadacontext.Background(), "executor", executor)
		srv.publishStoppedRuns(ctx, executor, stoppedRuns)
	}()
}

// publishStoppedRuns publishes JobRunStopped for each stopped run that this replica has not published yet. A publish
// error does not fail a request, and a later request of the executor publishes the runs that it did not publish. Each call publishes at most
// stoppedRunsPerPublish runs, because one call fails as a whole and a send timeout applies to the whole call. So after
// a mass stop, a failed call resends only its own runs.
func (srv *ExecutorApi) publishStoppedRuns(ctx *armadacontext.Context, executor string, stoppedRuns []database.StoppedRun) {
	pending := srv.stoppedRuns.pending(executor, stoppedRuns)
	pendingRunIds := make(map[string]bool, len(pending))
	for _, run := range pending {
		pendingRunIds[run.RunId] = true
	}
	published := make([]database.StoppedRun, 0, len(stoppedRuns))
	for _, run := range stoppedRuns {
		if !pendingRunIds[run.RunId] {
			published = append(published, run)
		}
	}
	for start := 0; start < len(pending); start += stoppedRunsPerPublish {
		chunk := pending[start:min(start+stoppedRunsPerPublish, len(pending))]
		if err := srv.publisher.PublishMessages(ctx, stoppedRunSequences(chunk, srv.clock.Now())...); err != nil {
			ctx.Logger().WithStacktrace(err).Warnf("failed to publish %d of %d stopped runs", len(pending)-start, len(pending))
			srv.stoppedRuns.commit(executor, published)
			return
		}
		published = append(published, chunk...)
	}
	srv.stoppedRuns.commit(executor, stoppedRuns)
}

// stoppedRunsPerPublish is the maximum number of stopped runs in one publish call. The publisher sends one message for
// each job set, so one call sends at most this number of messages.
const stoppedRunsPerPublish = 1000

// stoppedRunSequences builds one event sequence with one JobRunStopped event for each run. The publisher compacts
// the sequences of one job set into one message.
func stoppedRunSequences(stoppedRuns []database.StoppedRun, now time.Time) []*armadaevents.EventSequence {
	sequences := make([]*armadaevents.EventSequence, 0, len(stoppedRuns))
	for _, run := range stoppedRuns {
		sequences = append(sequences, &armadaevents.EventSequence{
			Queue:      run.Queue,
			JobSetName: run.JobSet,
			Events: []*armadaevents.EventSequence_Event{{
				Created: protoutil.ToTimestamp(now),
				Event: &armadaevents.EventSequence_Event_JobRunStopped{
					JobRunStopped: &armadaevents.JobRunStopped{JobId: run.JobId, RunId: run.RunId},
				},
			}},
		})
	}
	return sequences
}

// stoppedRunTracker holds, for each executor, the runs that the last stop check returned. A run leaves the set
// when the database records its stop time. The set then holds only the runs that wait for their pod to stop.
type stoppedRunTracker struct {
	mu             sync.Mutex
	runsByExecutor map[string]map[string]bool
	// publishing holds the executors whose publish runs.
	publishing map[string]bool
}

// startPublish marks a publish of the executor as running. It returns false when a publish of the executor already runs.
func (t *stoppedRunTracker) startPublish(executor string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.publishing[executor] {
		return false
	}
	if t.publishing == nil {
		t.publishing = map[string]bool{}
	}
	t.publishing[executor] = true
	return true
}

func (t *stoppedRunTracker) endPublish(executor string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.publishing, executor)
}

// pending returns the stopped runs that the last committed stop check of the executor did not return.
func (t *stoppedRunTracker) pending(executor string, stoppedRuns []database.StoppedRun) []database.StoppedRun {
	t.mu.Lock()
	known := t.runsByExecutor[executor]
	t.mu.Unlock()
	var pending []database.StoppedRun
	for _, run := range stoppedRuns {
		if !known[run.RunId] {
			pending = append(pending, run)
		}
	}
	return pending
}

// commit replaces the runs of the executor with the runs of the latest stop check. It never changes a map after it
// stores it, so pending can read the map without the lock.
func (t *stoppedRunTracker) commit(executor string, stoppedRuns []database.StoppedRun) {
	if len(stoppedRuns) == 0 {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.runsByExecutor, executor)
		return
	}
	runs := make(map[string]bool, len(stoppedRuns))
	for _, run := range stoppedRuns {
		runs[run.RunId] = true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.runsByExecutor == nil {
		t.runsByExecutor = map[string]map[string]bool{}
	}
	t.runsByExecutor[executor] = runs
}

func (srv *ExecutorApi) setPriorityClassName(job *armadaevents.SubmitJob, priorityClassName string) {
	if job == nil {
		return
	}
	if job.MainObject != nil {
		switch typed := job.MainObject.Object.(type) {
		case *armadaevents.KubernetesMainObject_PodSpec:
			setPriorityClassName(typed.PodSpec, priorityClassName)
		}
	}
}

func setPriorityClassName(podSpec *armadaevents.PodSpecWithAvoidList, priorityClassName string) {
	if podSpec == nil || podSpec.PodSpec == nil {
		return
	}
	podSpec.PodSpec.PriorityClassName = priorityClassName
}

func (srv *ExecutorApi) addPreemptibleLabel(job *armadaevents.SubmitJob) {
	isPreemptible := srv.isPreemptible(job)
	labels := map[string]string{armadaJobPreemptibleLabel: strconv.FormatBool(isPreemptible)}
	addLabels(job, labels)
}

// Drop non-supported resources. This is needed to ensure floating resources
// are not passed to k8s.
func (srv *ExecutorApi) dropDisallowedResources(pod *v1.PodSpec) {
	if pod == nil {
		return
	}
	srv.dropDisallowedResourcesFromContainers(pod.InitContainers)
	srv.dropDisallowedResourcesFromContainers(pod.Containers)
	// Pod-level resources (KEP-2837) must be filtered by the same allow-list, else
	// a disallowed resource could bypass it via the pod-level block.
	if pod.Resources != nil {
		removeDisallowedKeys(pod.Resources.Limits, srv.allowedResources)
		removeDisallowedKeys(pod.Resources.Requests, srv.allowedResources)
	}
}

func (srv *ExecutorApi) dropDisallowedResourcesFromContainers(containers []v1.Container) {
	for _, container := range containers {
		removeDisallowedKeys(container.Resources.Limits, srv.allowedResources)
		removeDisallowedKeys(container.Resources.Requests, srv.allowedResources)
	}
}

func removeDisallowedKeys(rl v1.ResourceList, allowedKeys map[string]bool) {
	maps.RemoveInPlace(rl, func(name v1.ResourceName) bool {
		return !allowedKeys[string(name)]
	})
}

func (srv *ExecutorApi) isPreemptible(job *armadaevents.SubmitJob) bool {
	priorityClassName := ""

	if job.MainObject != nil {
		switch typed := job.MainObject.Object.(type) {
		case *armadaevents.KubernetesMainObject_PodSpec:
			if typed.PodSpec != nil && typed.PodSpec.PodSpec != nil {
				priorityClassName = typed.PodSpec.PodSpec.PriorityClassName
			}
		default:
			return false
		}
	}

	priority, known := srv.priorityClasses[priorityClassName]
	if priorityClassName == "" {
		log.Errorf("priority class name not set on job %s", job.JobId)
		return false
	}

	if !known {
		log.Errorf("unknown priority class found %s on job %s", priorityClassName, job.JobId)
		return false
	}

	return priority.Preemptible
}

func (srv *ExecutorApi) addNodeIdSelector(job *armadaevents.SubmitJob, nodeId string) {
	if job == nil || nodeId == "" {
		return
	}
	if job.MainObject != nil {
		switch typed := job.MainObject.Object.(type) {
		case *armadaevents.KubernetesMainObject_PodSpec:
			addNodeSelector(typed.PodSpec, srv.nodeIdLabel, nodeId)
		}
	}
}

func addNodeSelector(podSpec *armadaevents.PodSpecWithAvoidList, key string, value string) {
	if podSpec == nil || podSpec.PodSpec == nil || key == "" || value == "" {
		return
	}
	if podSpec.PodSpec.NodeSelector == nil {
		podSpec.PodSpec.NodeSelector = map[string]string{key: value}
	} else {
		podSpec.PodSpec.NodeSelector[key] = value
	}
}

func addTolerations(job *armadaevents.SubmitJob, tolerations []*v1.Toleration) {
	if job == nil || len(tolerations) == 0 {
		return
	}
	if job.MainObject != nil {
		switch typed := job.MainObject.Object.(type) {
		case *armadaevents.KubernetesMainObject_PodSpec:
			if typed.PodSpec != nil && typed.PodSpec.PodSpec != nil {
				for _, toleration := range tolerations {
					typed.PodSpec.PodSpec.Tolerations = append(typed.PodSpec.PodSpec.Tolerations, *toleration)
				}
			}
		}
	}
}

// applyResourceMutations grows the pod's memory by the cumulative retry-policy
// bump the scheduler attached to the run. The factor multiplies every
// container's memory. The static amount is shared across the main containers
// in proportion to their current requests. The pod total then grows by
// exactly the static amount and stays consistent with the scheduler's
// reservation. Each init container receives the full static amount, because
// init containers run alone and each must fit the reserved total on its own.
// With pod-level memory, the block receives the full static amount and each
// container's share is proportional to its request within that budget. This
// keeps concurrent sidecars and init containers within the enlarged pod budget.
// Requests and limits move together. Containers without a memory value stay
// unchanged.
func applyResourceMutations(job *armadaevents.SubmitJob, mutations *schedulerobjects.RetryResourceMutations) error {
	if job == nil || mutations == nil {
		return nil
	}
	factor := mutations.MemoryFactor
	if factor == 0 {
		factor = 1
	}
	static := int64(0)
	if mutations.MemoryStatic != "" {
		parsed, err := resource.ParseQuantity(mutations.MemoryStatic)
		if err != nil {
			return errors.Errorf("invalid memory_static %q on run lease: %s", mutations.MemoryStatic, err)
		}
		static = parsed.Value()
	}
	podSpec := job.MainObject.GetPodSpec().GetPodSpec()
	if podSpec == nil {
		return nil
	}

	totalRequests := int64(0)
	for _, container := range podSpec.Containers {
		if request, ok := container.Resources.Requests[v1.ResourceMemory]; ok {
			totalRequests += request.Value()
		}
	}
	pooledMemory := false
	if podSpec.Resources != nil {
		if request, ok := podSpec.Resources.Requests[v1.ResourceMemory]; ok {
			pooledMemory = true
			totalRequests = request.Value()
		}
	}
	staticShare := func(resources v1.ResourceList) int64 {
		if request, ok := resources[v1.ResourceMemory]; ok && totalRequests > 0 {
			// Multiplying byte quantities can overflow int64 even for ordinary GiB-sized requests.
			share := new(big.Int).Mul(big.NewInt(static), big.NewInt(request.Value()))
			return share.Quo(share, big.NewInt(totalRequests)).Int64()
		}
		return 0
	}
	bump := func(resources v1.ResourceList, staticShare int64, round func(float64) float64) {
		if current, ok := resources[v1.ResourceMemory]; ok {
			grown := int64(round(float64(current.Value())*factor)) + staticShare
			resources[v1.ResourceMemory] = *resource.NewQuantity(grown, current.Format)
		}
	}
	for i := range podSpec.Containers {
		share := staticShare(podSpec.Containers[i].Resources.Requests)
		bump(podSpec.Containers[i].Resources.Requests, share, math.Floor)
		bump(podSpec.Containers[i].Resources.Limits, share, math.Floor)
	}
	for i := range podSpec.InitContainers {
		share := static
		if pooledMemory {
			share = staticShare(podSpec.InitContainers[i].Resources.Requests)
		}
		bump(podSpec.InitContainers[i].Resources.Requests, share, math.Floor)
		bump(podSpec.InitContainers[i].Resources.Limits, share, math.Floor)
	}
	// Round up, like the scheduler's reservation, so the budget covers the rounded-down container requests.
	if podSpec.Resources != nil {
		bump(podSpec.Resources.Requests, static, math.Ceil)
		bump(podSpec.Resources.Limits, static, math.Ceil)
	}
	return nil
}

func addLabels(job *armadaevents.SubmitJob, labels map[string]string) {
	if job == nil || len(labels) == 0 {
		return
	}
	if job.ObjectMeta == nil {
		job.ObjectMeta = &armadaevents.ObjectMeta{}
	}
	if job.ObjectMeta.Labels == nil {
		job.ObjectMeta.Labels = make(map[string]string, len(labels))
	}
	for k, v := range labels {
		job.ObjectMeta.Labels[k] = v
	}
}

func addAnnotations(job *armadaevents.SubmitJob, annotations map[string]string) {
	if job == nil || len(annotations) == 0 {
		return
	}
	if job.ObjectMeta == nil {
		job.ObjectMeta = &armadaevents.ObjectMeta{}
	}
	if job.ObjectMeta.Annotations == nil {
		job.ObjectMeta.Annotations = make(map[string]string, len(annotations))
	}
	for k, v := range annotations {
		job.ObjectMeta.Annotations[k] = v
	}
}

// ReportEvents publishes all eventSequences to Pulsar. The eventSequences are compacted for more efficient publishing.
func (srv *ExecutorApi) ReportEvents(grpcCtx context.Context, list *executorapi.EventList) (*types.Empty, error) {
	ctx := armadacontext.FromGrpcCtx(grpcCtx)
	err := srv.authorize(ctx)
	if err != nil {
		return nil, err
	}

	err = srv.publisher.PublishMessages(ctx, list.GetEvents()...)
	return &types.Empty{}, err
}

func (srv *ExecutorApi) authorize(ctx *armadacontext.Context) error {
	err := srv.authorizer.AuthorizeAction(ctx, permissions.ExecuteJobs)
	var ep *armadaerrors.ErrUnauthorized
	if errors.As(err, &ep) {
		return status.Error(codes.PermissionDenied, err.Error())
	} else if err != nil {
		return status.Errorf(codes.Unavailable, "error checking permissions: %s", err)
	}

	return nil
}

// executorFromLeaseRequest extracts a schedulerobjects.Executor from the request.
func (srv *ExecutorApi) executorFromLeaseRequest(ctx *armadacontext.Context, req *executorapi.LeaseRequest) *schedulerobjects.Executor {
	nodes := make([]*schedulerobjects.Node, 0, len(req.Nodes))
	now := srv.clock.Now().UTC()
	nodeIdLabelMissing := false
	for _, nodeInfo := range req.Nodes {
		if node, err := executorapi.NewNodeFromNodeInfo(nodeInfo, req.ExecutorId, srv.allowedPriorities, now); err != nil {
			ctx.Logger().WithStacktrace(err).Warnf(
				"skipping node %s from executor %s", nodeInfo.GetName(), req.GetExecutorId(),
			)
		} else {
			if _, ok := node.Labels[srv.nodeIdLabel]; !ok {
				nodeIdLabelMissing = true
			}
			nodes = append(nodes, node)
		}
	}
	// Node anti-affinity on retries matches against the node id label. A node
	// without it satisfies every avoidance vacuously, so warn loudly. Once per
	// executor: the executor must add the label to trackedNodeLabels.
	if nodeIdLabelMissing {
		if _, warned := srv.nodeIdLabelWarnings.LoadOrStore(req.ExecutorId, true); !warned {
			ctx.Warnf(
				"executor %s reports nodes without the node id label %q: retry node anti-affinity cannot work; add the label to the executor's trackedNodeLabels",
				req.ExecutorId, srv.nodeIdLabel,
			)
		}
	}
	return &schedulerobjects.Executor{
		Id:                req.ExecutorId,
		Pool:              req.Pool,
		Nodes:             nodes,
		LastUpdateTime:    protoutil.ToTimestamp(now),
		UnassignedJobRuns: req.UnassignedJobRunIds,
	}
}

// runIdsFromLeaseRequest returns the ids of all runs in a lease request, including any not yet assigned to a node.
func runIdsFromLeaseRequest(req *executorapi.LeaseRequest) ([]string, error) {
	runIds := make([]string, 0, 256)
	for _, node := range req.Nodes {
		for runId := range node.RunIdsByState {
			runIds = append(runIds, runId)
		}
	}
	for _, runId := range req.UnassignedJobRunIds {
		runIds = append(runIds, runId)
	}
	return runIds, nil
}

func unmarshalFromCompressedBytes(bytes []byte, decompressor compress.Decompressor, msg proto.Message) error {
	decompressedBytes, err := decompressor.Decompress(bytes)
	if err != nil {
		return err
	}
	return proto.Unmarshal(decompressedBytes, msg)
}
