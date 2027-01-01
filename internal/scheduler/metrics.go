package scheduler

import (
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/exp/maps"
	"golang.org/x/text/cases"
	"golang.org/x/text/language"
	"k8s.io/utils/clock"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	armadamaps "github.com/armadaproject/armada/internal/common/maps"
	commonmetrics "github.com/armadaproject/armada/internal/common/metrics"
	"github.com/armadaproject/armada/internal/common/resource"
	"github.com/armadaproject/armada/internal/common/slices"
	"github.com/armadaproject/armada/internal/scheduler/configuration"
	"github.com/armadaproject/armada/internal/scheduler/database"
	"github.com/armadaproject/armada/internal/scheduler/floatingresources"
	"github.com/armadaproject/armada/internal/scheduler/internaltypes"
	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/metrics"
	"github.com/armadaproject/armada/internal/scheduler/pricing"
	"github.com/armadaproject/armada/internal/scheduler/queue"
	"github.com/armadaproject/armada/internal/scheduler/schedulerobjects"
	"github.com/armadaproject/armada/pkg/api"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

// Metrics Recorders associated with a queue
type queueState struct {
	queuedJobRecorder  *commonmetrics.JobMetricsRecorder
	runningJobRecorder *commonmetrics.JobMetricsRecorder
	queue              *api.Queue
}

// metricProvider is a simple implementation of QueueMetricProvider
type metricProvider struct {
	queueStates map[string]*queueState
}

func (m metricProvider) GetAllQueues() []*api.Queue {
	return slices.Map(maps.Values(m.queueStates), func(state *queueState) *api.Queue {
		return state.queue
	})
}

func (m metricProvider) GetQueuedJobMetrics(queueName string) []*commonmetrics.QueueMetrics {
	state, ok := m.queueStates[queueName]
	if ok {
		return state.queuedJobRecorder.Metrics()
	}
	return nil
}

func (m metricProvider) GetRunningJobMetrics(queueName string) []*commonmetrics.QueueMetrics {
	state, ok := m.queueStates[queueName]
	if ok {
		return state.runningJobRecorder.Metrics()
	}
	return nil
}

// MetricsCollector is a Prometheus Collector that handles scheduler metrics.
// The metrics themselves are calculated asynchronously every refreshPeriod
type MetricsCollector struct {
	jobDb                              *jobdb.JobDb
	queueCache                         queue.QueueCache
	bidPriceProvider                   pricing.BidPriceProvider
	executorRepository                 database.ExecutorRepository
	pools                              []configuration.PoolConfig
	queuedJobPrimaryPoolReportingOrder []string
	refreshPeriod                      time.Duration
	clock                              clock.WithTicker
	state                              atomic.Value
	floatingResourceTypes              *floatingresources.FloatingResourceTypes
	scalableUnitLabel                  string
}

func NewMetricsCollector(
	jobDb *jobdb.JobDb,
	queueCache queue.QueueCache,
	bidPriceProvider pricing.BidPriceProvider,
	executorRepository database.ExecutorRepository,
	pools []configuration.PoolConfig,
	queuedJobPrimaryPoolReportingOrder []string,
	refreshPeriod time.Duration,
	floatingResourceTypes *floatingresources.FloatingResourceTypes,
	scalableUnitLabel string,
) *MetricsCollector {
	return &MetricsCollector{
		jobDb:                              jobDb,
		queueCache:                         queueCache,
		bidPriceProvider:                   bidPriceProvider,
		executorRepository:                 executorRepository,
		pools:                              pools,
		queuedJobPrimaryPoolReportingOrder: queuedJobPrimaryPoolReportingOrder,
		refreshPeriod:                      refreshPeriod,
		clock:                              clock.RealClock{},
		state:                              atomic.Value{},
		floatingResourceTypes:              floatingResourceTypes,
		scalableUnitLabel:                  scalableUnitLabel,
	}
}

// Run enters s a loop which updates the metrics every refreshPeriod until the supplied context is cancelled
func (c *MetricsCollector) Run(ctx *armadacontext.Context) error {
	ticker := c.clock.NewTicker(c.refreshPeriod)
	ctx.Infof("Will update metrics every %s", c.refreshPeriod)
	for {
		select {
		case <-ctx.Done():
			ctx.Debugf("Context cancelled, returning..")
			return nil
		case <-ticker.C():
			err := c.refresh(ctx)
			if err != nil {
				ctx.Logger().
					WithStacktrace(err).
					Warnf("error refreshing metrics state")
			}
		}
	}
}

// Describe returns all descriptions of the collector.
func (c *MetricsCollector) Describe(out chan<- *prometheus.Desc) {
	commonmetrics.Describe(out)
}

// Collect returns the current state of all metrics of the collector.
func (c *MetricsCollector) Collect(metrics chan<- prometheus.Metric) {
	state, ok := c.state.Load().([]prometheus.Metric)
	if ok {
		for _, m := range state {
			metrics <- m
		}
	}
}

func (c *MetricsCollector) refresh(ctx *armadacontext.Context) error {
	ctx.Debugf("Refreshing prometheus metrics")
	start := time.Now()
	poolMetrics := c.updatePoolMetrics()
	queueMetrics, err := c.updateQueueMetrics(ctx)
	if err != nil {
		return err
	}
	clusterMetrics, err := c.updateClusterMetrics(ctx)
	if err != nil {
		return err
	}
	jobDbMetrics := c.updateJobDBMetrics()
	allMetrics := append(append(append(queueMetrics, clusterMetrics...), jobDbMetrics...), poolMetrics...)
	c.state.Store(allMetrics)
	ctx.Debugf("Refreshed prometheus metrics in %s", time.Since(start))
	return nil
}

func (c *MetricsCollector) updatePoolMetrics() []prometheus.Metric {
	poolMetrics := make([]prometheus.Metric, 0, len(c.pools))

	for _, pool := range c.pools {
		poolMetrics = append(poolMetrics, commonmetrics.NewPoolInfoMetric(pool.Name))
	}

	return poolMetrics
}

func (c *MetricsCollector) updateQueueMetrics(ctx *armadacontext.Context) ([]prometheus.Metric, error) {
	queues, err := c.queueCache.GetAll(ctx)
	if err != nil {
		return nil, err
	}
	bidPrices, err := c.bidPriceProvider.GetBidPrices(ctx)
	if err != nil {
		return nil, err
	}

	provider := metricProvider{queueStates: make(map[string]*queueState, len(queues))}
	queuedJobsCount := make(map[string]commonmetrics.QueueSizeCounts, len(queues))
	schedulingKeysByQueue := make(map[string]map[internaltypes.SchedulingKey]bool, len(queues))
	stoppingJobsCount := map[stoppingJobsKey]int{}

	for _, queue := range queues {
		provider.queueStates[queue.Name] = &queueState{
			queuedJobRecorder:  commonmetrics.NewJobMetricsRecorder(),
			runningJobRecorder: commonmetrics.NewJobMetricsRecorder(),
			queue:              queue,
		}
		queuedJobsCount[queue.Name] = commonmetrics.QueueSizeCounts{}
		schedulingKeysByQueue[queue.Name] = map[internaltypes.SchedulingKey]bool{}
	}

	currentTime := c.clock.Now()
	for _, job := range c.jobDb.ReadTxn().GetAll() {
		// Don't calculate metrics for dead jobs
		if job.InTerminalState() {
			continue
		}
		if job.Stopping() {
			run := job.LatestRun()
			stoppingJobsCount[stoppingJobsKey{pool: run.Pool(), cause: stopCauseLabel(run.StopRequest().Cause)}]++
		}
		qs, ok := provider.queueStates[job.Queue()]
		if !ok {
			ctx.Warnf("job %s is in queue %s, but this queue does not exist; skipping", job.Id(), job.Queue())
			continue
		}

		pools := job.ResolvedPools()

		priorityClass := job.JobSchedulingInfo().PriorityClassName()
		resourceRequirements := job.JobSchedulingInfo().PodRequirements.ResourceRequirements.Requests
		jobResources := make(map[string]float64)
		for key, value := range resourceRequirements {
			jobResources[string(key)] = value.AsApproximateFloat64()
		}

		var recorder *commonmetrics.JobMetricsRecorder
		var timeInState time.Duration
		if job.InTerminalState() {
			// Jobs in a terminal state should have been removed from the jobDb.
			continue
		} else if job.Queued() {
			if run := job.LatestRun(); run != nil && !run.InTerminalState() {
				ctx.Warnf("job %s is marked as queued but has active runs: %s", job.Id(), job)
				continue
			}
			recorder = qs.queuedJobRecorder
			queuedTime := time.Unix(0, job.Created())
			if job.HasRuns() {
				terminationTimeOfLatestRun := job.LatestRun().TerminatedTime()
				if terminationTimeOfLatestRun != nil && terminationTimeOfLatestRun.After(queuedTime) {
					queuedTime = *terminationTimeOfLatestRun
				}
			}
			timeInState = currentTime.Sub(queuedTime)
			counts := queuedJobsCount[job.Queue()]
			if job.Validated() {
				counts.Validated++
			} else {
				counts.Unvalidated++
			}
			queuedJobsCount[job.Queue()] = counts
			schedulingKeysByQueue[job.Queue()][job.SchedulingKey()] = true
		} else {
			run := job.LatestRun()
			if run == nil {
				ctx.Warnf("job %s is active and not marked as queued, but has no runs associated with it: %s", job.Id(), job)
				continue
			} else if run.InTerminalState() {
				// TODO(albin): Jobs are not always updated in the same transaction as runs,
				//              so jobs will briefly be marked as inactive despite having a terminal run associated with it.
				// ctx.Warnf("job %s is active and not marked as queued, but its most recent run is in a terminal state: %s", job.Id(), job)
				continue
			}
			recorder = qs.runningJobRecorder
			timeInState = currentTime.Sub(time.Unix(0, run.Created()))
		}
		primaryReportingPool := c.calculateQueuedJobPrimaryPool(job)
		for _, pool := range pools {
			accountingRole := ""
			if primaryReportingPool != "" {
				if pool == primaryReportingPool {
					accountingRole = commonmetrics.AccountingRolePrimary
				} else {
					accountingRole = commonmetrics.AccountingRoleSecondary
				}
			}

			recorder.RecordJobRuntime(pool, priorityClass, accountingRole, timeInState)
			recorder.RecordResources(pool, priorityClass, accountingRole, job.GetPriceBand(), jobResources)
			recorder.RecordBidPrice(pool, priorityClass, accountingRole, job.GetBidPrice(pool))
		}
	}

	queuedDistinctSchedulingKeysCount := armadamaps.MapValues(schedulingKeysByQueue, func(schedulingKeys map[internaltypes.SchedulingKey]bool) int {
		return len(schedulingKeys)
	})

	queueMetrics := commonmetrics.CollectQueueMetrics(c.pools, queuedJobsCount, bidPrices, queuedDistinctSchedulingKeysCount, provider)
	if !bidPrices.Timestamp.IsZero() {
		queueMetrics = append(queueMetrics, commonmetrics.NewBidPriceCacheLastRefreshMetric(bidPrices.Timestamp))
	}
	for key, count := range stoppingJobsCount {
		queueMetrics = append(queueMetrics, commonmetrics.NewStoppingJobsMetric(count, key.pool, key.cause))
	}
	return queueMetrics, nil
}

type stoppingJobsKey struct {
	pool  string
	cause string
}

// stopCauseLabel returns the cause label of the stopping jobs gauge.
func stopCauseLabel(cause armadaevents.StopCause) string {
	if cause == armadaevents.StopCause_STOP_CAUSE_PREEMPTION {
		return "preemption"
	}
	return "cancellation"
}

func (c *MetricsCollector) calculateQueuedJobPrimaryPool(job *jobdb.Job) string {
	if !job.Queued() || !job.Validated() {
		return ""
	}

	pools := job.Pools()
	if len(pools) == 0 {
		return ""
	}

	if len(pools) == 1 {
		return pools[0]
	}

	poolSet := make(map[string]bool, len(pools))
	for _, pool := range pools {
		poolSet[pool] = true
	}

	for _, pool := range c.queuedJobPrimaryPoolReportingOrder {
		if poolSet[pool] {
			return pool
		}
	}

	// fallback to first item
	return pools[0]
}

type queueMetricKey struct {
	cluster      string
	pool         string
	queueName    string
	nodeType     string
	reservation  string
	physicalPool string
	scalableUnit string
}

type queuePriceBandMetricKey struct {
	cluster       string
	pool          string
	queueName     string
	nodeType      string
	reservation   string
	priorityClass string
	priceBand     string
	physicalPool  string
	scalableUnit  string
}

type queuePhaseMetricKey struct {
	cluster     string
	pool        string
	queueName   string
	nodeType    string
	reservation string
	phase       string
}

type clusterMetricKey struct {
	cluster       string
	pool          string
	nodeType      string
	reservation   string
	physicalPool  string
	capacityClass string
	scalableUnit  string
	category      string
}

type clusterCordonedStatus struct {
	status    float64
	reason    string
	setByUser string
}

type nodeJobPhaseMetricKey struct {
	node    string
	cluster string
	phase   string
}

func (c *MetricsCollector) updateClusterMetrics(ctx *armadacontext.Context) ([]prometheus.Metric, error) {
	executors, err := c.executorRepository.GetExecutors(ctx)
	if err != nil {
		return nil, err
	}
	executorSettings, err := c.executorRepository.GetExecutorSettings(ctx)
	if err != nil {
		return nil, err
	}

	cordonedStatusByCluster := map[string]*clusterCordonedStatus{}
	phaseCountByQueue := map[queuePhaseMetricKey]int{}
	allocatedResourceByQueue := map[queuePriceBandMetricKey]resource.ComputeResources{}
	usedResourceByQueue := map[queueMetricKey]resource.ComputeResources{}
	availableResourceByCluster := map[clusterMetricKey]resource.ComputeResources{}
	totalResourceByCluster := map[clusterMetricKey]resource.ComputeResources{}
	totalFarmResourceByCluster := map[clusterMetricKey]resource.ComputeResources{}
	schedulableNodeCountByCluster := map[clusterMetricKey]int{}
	totalNodeCountByCluster := map[clusterMetricKey]int{}
	nodeJobsMetricCounts := map[nodeJobPhaseMetricKey]int{}

	poolsSchedulingOntoNodePool := map[string][]string{}
	for _, poolConfig := range c.pools {
		for _, nodePool := range poolConfig.GetCrossPoolSchedulingPools() {
			poolsSchedulingOntoNodePool[nodePool] = append(poolsSchedulingOntoNodePool[nodePool], poolConfig.Name)
		}
	}

	txn := c.jobDb.ReadTxn()

	for _, executorSetting := range executorSettings {
		if executorSetting.Cordoned {
			// We may have settings for executors that don't exist in the repository.
			cordonedStatusByCluster[executorSetting.ExecutorId] = &clusterCordonedStatus{
				status:    1.0,
				reason:    executorSetting.CordonReason,
				setByUser: executorSetting.SetByUser,
			}
		} else {
			cordonedStatusByCluster[executorSetting.ExecutorId] = &clusterCordonedStatus{
				status:    0.0,
				reason:    executorSetting.CordonReason,
				setByUser: executorSetting.SetByUser,
			}
		}
	}

	for _, executor := range executors {
		if _, statusExists := cordonedStatusByCluster[executor.Id]; !statusExists {
			// We may not have executorSettings for all known executors, but we still want a cordon status metric for them.
			cordonedStatusByCluster[executor.Id] = &clusterCordonedStatus{
				status:    0.0,
				reason:    "",
				setByUser: "",
			}
		}
		for _, node := range executor.Nodes {
			nodePool := node.GetPool()
			reservation := node.GetReservation()
			awayPools := poolsSchedulingOntoNodePool[nodePool]
			scalableUnit := ""
			if c.scalableUnitLabel != "" {
				scalableUnit = node.GetLabels()[c.scalableUnitLabel]
			}

			category := metrics.CategoriseNodeByTaints(internaltypes.NodeTaintsFromSchedulerObjects(node.GetNodeTaints()))
			clusterKey := clusterMetricKey{
				cluster:       executor.Id,
				pool:          nodePool,
				nodeType:      node.ReportingNodeType,
				reservation:   reservation,
				physicalPool:  nodePool,
				capacityClass: metrics.CapacityClassDedicated,
				scalableUnit:  scalableUnit,
				category:      category,
			}

			if _, ok := schedulableNodeCountByCluster[clusterKey]; !ok {
				schedulableNodeCountByCluster[clusterKey] = 0
			}

			awayClusterKeys := make([]clusterMetricKey, 0, len(awayPools))
			for _, ap := range awayPools {
				awayClusterKeys = append(awayClusterKeys, clusterMetricKey{
					cluster:       executor.Id,
					pool:          ap,
					nodeType:      node.ReportingNodeType,
					reservation:   reservation,
					physicalPool:  nodePool,
					capacityClass: metrics.CapacityClassShared,
					scalableUnit:  scalableUnit,
					category:      category,
				})
			}

			uncordonedNodeResources := node.AvailableArmadaResource()
			nodeResources := node.AvailableArmadaResource()

			isNodeSchedulable := !node.Unschedulable && cordonedStatusByCluster[executor.Id].status != 1.0
			if isNodeSchedulable {
				schedulableNodeCountByCluster[clusterKey]++
			} else {
				// We still want to publish these metrics, just with zeroed values
				uncordonedNodeResources.Zero()
			}

			// Add resources to the home cluster pool
			addToResourceListMap(availableResourceByCluster, clusterKey, uncordonedNodeResources)
			addToResourceListMap(totalFarmResourceByCluster, clusterKey, nodeResources)
			addToResourceListMap(totalResourceByCluster, clusterKey, node.TotalResources.ToComputeResources())

			// Add available resources to the away cluster pool
			for _, awayClusterKey := range awayClusterKeys {
				addToResourceListMap(availableResourceByCluster, awayClusterKey, uncordonedNodeResources)
				addToResourceListMap(totalFarmResourceByCluster, awayClusterKey, nodeResources)
				addToResourceListMap(totalResourceByCluster, awayClusterKey, node.TotalResources.ToComputeResources())
			}
			totalNodeCountByCluster[clusterKey]++

			for _, resourceUsageQp := range node.ResourceUsageByQueueAndPool {
				queueKey := queueMetricKey{
					cluster:      executor.Id,
					pool:         resourceUsageQp.Pool,
					queueName:    resourceUsageQp.Queue,
					nodeType:     node.ReportingNodeType,
					reservation:  reservation,
					physicalPool: nodePool,
					scalableUnit: scalableUnit,
				}
				addToResourceListMap(usedResourceByQueue, queueKey, resourceUsageQp.Resources.ToComputeResources())
			}

			for runId, jobRunState := range node.StateByJobRunId {
				job := txn.GetByRunId(runId)
				if job != nil && !job.InTerminalState() && job.LatestRun() != nil {
					jobPool := job.LatestRun().Pool()
					phase := schedulerobjects.JobRunState_name[int32(jobRunState)]
					key := queuePhaseMetricKey{
						cluster:     executor.Id,
						pool:        jobPool,
						queueName:   job.Queue(),
						nodeType:    node.ReportingNodeType,
						reservation: reservation,
						// Convert to string with first letter capitalised
						phase: cases.Title(language.English).String(strings.ToLower(phase)),
					}
					phaseCountByQueue[key]++

					switch jobRunState {
					case schedulerobjects.JobRunState_RUNNING, schedulerobjects.JobRunState_PENDING: // Only active phases
						nodeJobsMetricCounts[nodeJobPhaseMetricKey{
							node:    node.Name,
							cluster: executor.Id,
							phase:   cases.Title(language.English).String(strings.ToLower(phase)),
						}]++
					}

					podRequirements := job.PodRequirements()
					if podRequirements != nil {
						jobRequirements := resource.FromResourceList(podRequirements.ResourceRequirements.Requests)
						queueKey := queuePriceBandMetricKey{
							cluster:       executor.Id,
							pool:          jobPool,
							queueName:     job.Queue(),
							priorityClass: job.PriorityClassName(),
							nodeType:      node.ReportingNodeType,
							reservation:   reservation,
							priceBand:     commonmetrics.GetPriceBandShortName(job.GetPriceBand()),
							physicalPool:  nodePool,
							scalableUnit:  scalableUnit,
						}
						addToResourceListMap(allocatedResourceByQueue, queueKey, jobRequirements)

						// If the job is running on its home pool, then remove the resources from all the away pools
						if jobPool == nodePool {
							for _, awayClusterKey := range awayClusterKeys {
								subtractFromResourceListMap(totalResourceByCluster, awayClusterKey, jobRequirements)
								if isNodeSchedulable {
									// Don't subtract for non-schedule nodes, as their available resource is already 0
									subtractFromResourceListMap(availableResourceByCluster, awayClusterKey, jobRequirements)
								}
							}
						}
					}
				}
			}
		}
	}

	for _, pool := range c.floatingResourceTypes.AllPools() {
		totalFloatingResources := c.floatingResourceTypes.GetTotalAvailableForPoolAsMap(pool)
		clusterKey := clusterMetricKey{
			cluster:  "floating",
			pool:     pool,
			nodeType: "",
		}
		addToResourceListMap(availableResourceByCluster, clusterKey, totalFloatingResources)
		addToResourceListMap(totalResourceByCluster, clusterKey, totalFloatingResources)
	}

	clusterMetrics := make([]prometheus.Metric, 0, len(phaseCountByQueue))
	for k, v := range phaseCountByQueue {
		clusterMetrics = append(clusterMetrics, commonmetrics.NewQueueLeasedPodCount(float64(v), k.cluster, k.pool, k.queueName, k.phase, k.nodeType, k.reservation))
	}
	for k, r := range allocatedResourceByQueue {
		for resourceKey, resourceValue := range r {
			clusterMetrics = append(clusterMetrics, commonmetrics.NewQueueAllocated(resourceValue.AsApproximateFloat64(), k.queueName, k.cluster, k.pool, k.priorityClass, k.priceBand, resourceKey, k.nodeType, k.reservation, k.physicalPool, k.scalableUnit))
		}
	}
	for k, r := range usedResourceByQueue {
		for resourceKey, resourceValue := range r {
			clusterMetrics = append(clusterMetrics, commonmetrics.NewQueueUsed(resourceValue.AsApproximateFloat64(), k.queueName, k.cluster, k.pool, resourceKey, k.nodeType, k.reservation, k.physicalPool, k.scalableUnit))
		}
	}
	for k, r := range availableResourceByCluster {
		for resourceKey, resourceValue := range r {
			clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterAvailableCapacity(resourceValue.AsApproximateFloat64(), k.cluster, k.pool, resourceKey, k.nodeType, k.reservation, k.physicalPool, k.capacityClass, k.scalableUnit, k.category))
		}
	}
	for k, r := range totalFarmResourceByCluster {
		for resourceKey, resourceValue := range r {
			clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterFarmCapacity(resourceValue.AsApproximateFloat64(), k.cluster, k.pool, resourceKey, k.nodeType, k.reservation, k.physicalPool, k.capacityClass, k.scalableUnit, k.category))
		}
	}
	for k, r := range totalResourceByCluster {
		for resourceKey, resourceValue := range r {
			clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterTotalCapacity(resourceValue.AsApproximateFloat64(), k.cluster, k.pool, resourceKey, k.nodeType, k.reservation, k.physicalPool, k.capacityClass, k.scalableUnit, k.category))
		}
	}
	for k, v := range schedulableNodeCountByCluster {
		clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterAvailableCapacity(float64(v), k.cluster, k.pool, "nodes", k.nodeType, k.reservation, k.physicalPool, k.capacityClass, k.scalableUnit, k.category))
	}
	for k, v := range totalNodeCountByCluster {
		clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterTotalCapacity(float64(v), k.cluster, k.pool, "nodes", k.nodeType, k.reservation, k.physicalPool, k.capacityClass, k.scalableUnit, k.category))
	}
	for k, v := range nodeJobsMetricCounts {
		clusterMetrics = append(
			clusterMetrics,
			commonmetrics.NewNodeJobPhaseCountMetric(
				float64(v),
				k.node,
				k.cluster,
				k.phase,
			),
		)
	}
	for cluster, v := range cordonedStatusByCluster {
		clusterMetrics = append(clusterMetrics, commonmetrics.NewClusterCordonedStatus(v.status, cluster, v.reason, v.setByUser))
	}
	return clusterMetrics, nil
}

func (c *MetricsCollector) updateJobDBMetrics() []prometheus.Metric {
	return []prometheus.Metric{commonmetrics.NewJobDBCumulativeInternedStrings(float64(c.jobDb.CumulativeInternedStringsCount()))}
}

func addToResourceListMap[K comparable](m map[K]resource.ComputeResources, key K, value resource.ComputeResources) {
	if _, exists := m[key]; !exists {
		m[key] = resource.ComputeResources{}
	}
	newValue := m[key]
	newValue.Add(value)
	m[key] = newValue
}

func subtractFromResourceListMap[K comparable](m map[K]resource.ComputeResources, key K, value resource.ComputeResources) {
	if _, exists := m[key]; !exists {
		m[key] = resource.ComputeResources{}
	}
	newValue := m[key]
	newValue.Sub(value)
	newValue.LimitToZero()
	m[key] = newValue
}
