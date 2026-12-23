package metrics

import (
	"math"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	v1 "k8s.io/api/core/v1"

	"github.com/armadaproject/armada/internal/scheduler/jobdb"
	"github.com/armadaproject/armada/internal/scheduler/scheduling/context"
	"github.com/armadaproject/armada/pkg/armadaevents"
)

type jobStateMetrics struct {
	resetInterval          time.Duration
	jobCheckpointIntervals []time.Duration
	lastResetTime          time.Time
	enabled                bool
	trackedResourceNames   []v1.ResourceName

	completedRunDurations                     *prometheus.HistogramVec
	jobStateCounterByQueue                    *prometheus.CounterVec
	jobStateCounterByNode                     *prometheus.CounterVec
	jobStateSecondsByQueue                    *prometheus.CounterVec
	jobStateSecondsByNode                     *prometheus.CounterVec
	jobStateResourceSecondsByQueue            *prometheus.CounterVec
	jobStateResourceSecondsByNode             *prometheus.CounterVec
	jobErrorsByQueue                          *prometheus.CounterVec
	jobErrorsByNode                           *prometheus.CounterVec
	jobResourceSecondsLostToPreemptionByQueue *prometheus.CounterVec
	retryPolicyDecisionsByQueue               *prometheus.CounterVec
	allMetrics                                []resettableMetric
}

func newJobStateMetrics(
	trackedResourceNames []v1.ResourceName,
	jobCheckpointIntervals []time.Duration,
	resetInterval time.Duration,
) *jobStateMetrics {
	completedRunDurations := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    ArmadaSchedulerMetricsPrefix + "job_run_completed_duration_seconds",
			Help:    "Time",
			Buckets: prometheus.ExponentialBuckets(2, 2, 20),
		},
		[]string{queueLabel, poolLabel},
	)
	jobStateCounterByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_counter_by_queue",
			Help: "Job states at queue level",
		},
		[]string{queueLabel, poolLabel, stateLabel, priorStateLabel},
	)
	jobStateCounterByNode := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_counter_by_node",
			Help: "Job states at node level",
		},
		[]string{nodeLabel, poolLabel, clusterLabel, stateLabel, priorStateLabel},
	)
	jobStateSecondsByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_seconds_by_queue",
			Help: "time spent in different states at the queue level",
		},
		[]string{queueLabel, poolLabel, stateLabel, priorStateLabel},
	)
	jobStateSecondsByNode := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_seconds_by_node",
			Help: "time spent in different states at the node level",
		},
		[]string{nodeLabel, poolLabel, clusterLabel, stateLabel, priorStateLabel},
	)
	jobStateResourceSecondsByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_resource_seconds_by_queue",
			Help: "Resource-seconds spent in different states at the queue level",
		},
		[]string{queueLabel, poolLabel, stateLabel, priorStateLabel, resourceLabel},
	)
	jobStateResourceSecondsByNode := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_state_resource_seconds_by_node",
			Help: "Resource-seconds spent in different states at the node level",
		},
		[]string{nodeLabel, poolLabel, clusterLabel, stateLabel, priorStateLabel, resourceLabel},
	)
	jobErrorsByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_error_classification_by_queue",
			Help: "Failed jobs by error classification at the queue level",
		},
		[]string{queueLabel, poolLabel, errorCategoryLabel, errorSubcategoryLabel},
	)
	jobErrorsByNode := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_error_classification_by_node",
			Help: "Failed jobs by error classification at the node level",
		},
		[]string{nodeLabel, poolLabel, clusterLabel, errorCategoryLabel, errorSubcategoryLabel},
	)
	jobResourceSecondsLostToPreemptionByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "job_resource_seconds_lost_to_preemption",
			Help: "Resource seconds lost to preemption",
		},
		[]string{queueLabel, poolLabel, checkpointLabel, resourceLabel, typeLabel, preemptingPoolLabel},
	)
	retryPolicyDecisionsByQueue := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: ArmadaSchedulerMetricsPrefix + "retry_policy_decisions_total",
			Help: "Retry policy engine decisions at the queue level",
		},
		[]string{queueLabel, poolLabel, retryPolicyLabel, retryDecisionLabel},
	)
	return &jobStateMetrics{
		trackedResourceNames:                      trackedResourceNames,
		jobCheckpointIntervals:                    jobCheckpointIntervals,
		resetInterval:                             resetInterval,
		lastResetTime:                             time.Now(),
		enabled:                                   true,
		completedRunDurations:                     completedRunDurations,
		jobStateCounterByQueue:                    jobStateCounterByQueue,
		jobStateCounterByNode:                     jobStateCounterByNode,
		jobStateSecondsByQueue:                    jobStateSecondsByQueue,
		jobStateSecondsByNode:                     jobStateSecondsByNode,
		jobStateResourceSecondsByQueue:            jobStateResourceSecondsByQueue,
		jobStateResourceSecondsByNode:             jobStateResourceSecondsByNode,
		jobErrorsByQueue:                          jobErrorsByQueue,
		jobErrorsByNode:                           jobErrorsByNode,
		jobResourceSecondsLostToPreemptionByQueue: jobResourceSecondsLostToPreemptionByQueue,
		retryPolicyDecisionsByQueue:               retryPolicyDecisionsByQueue,
		allMetrics: []resettableMetric{
			completedRunDurations,
			jobStateCounterByQueue,
			jobStateCounterByNode,
			jobStateSecondsByQueue,
			jobStateSecondsByNode,
			jobStateResourceSecondsByQueue,
			jobStateResourceSecondsByNode,
			jobErrorsByQueue,
			jobErrorsByNode,
			jobResourceSecondsLostToPreemptionByQueue,
			retryPolicyDecisionsByQueue,
		},
	}
}

func (m *jobStateMetrics) describe(ch chan<- *prometheus.Desc) {
	if m.enabled {
		for _, metric := range m.allMetrics {
			metric.Describe(ch)
		}
	}
}

func (m *jobStateMetrics) collect(ch chan<- prometheus.Metric) {
	if m.enabled {
		// Reset metrics periodically.
		if time.Now().Sub(m.lastResetTime) > m.resetInterval {
			m.reset()
		}
		for _, metric := range m.allMetrics {
			metric.Collect(ch)
		}
	}
}

// ReportJobLeasedStateTransition reports the job as being leased. This has to be reported separately because the state transition
// logic does not work for job leased!
func (m *jobStateMetrics) ReportJobLeasedStateTransition(job *jobdb.Job) {
	run := job.LatestRun()
	duration, priorState := stateDuration(job, run, run.LeaseTime())
	m.updateStateDuration(job, leased, priorState, duration)
}

// ReportJobPreemptedStateTransition reports the job as being preempted. This has to be reported separately because the state transition
// logic does not work for job preempted!
// preemptingPool is the pool whose scheduling caused the preemption, or "" if the preemption was not caused by a pool (e.g. via the API).
func (m *jobStateMetrics) ReportJobPreemptedStateTransition(job *jobdb.Job, preemptionType context.PreemptionType, preemptingPool string) {
	run := job.LatestRun()
	duration, priorState := stateDuration(job, run, run.PreemptedTime())
	m.updateStateDuration(job, preempted, priorState, duration)
	m.recordPreemptedSecondsLost(job, duration, preemptionType, preemptingPool, noCheckpointLabelValue)
	for _, checkpointDuration := range m.jobCheckpointIntervals {
		timeSinceCheckpoint := math.Min(duration, checkpointDuration.Seconds())
		m.recordPreemptedSecondsLost(job, timeSinceCheckpoint, preemptionType, preemptingPool, durationToShortString(checkpointDuration))
	}
}

// ReportRetryPolicyDecision records the final outcome of a retry engine
// decision. The scheduler reports after the mutation gates, so a granted retry
// it abandoned counts as what actually happened, not as a retry.
func (m *jobStateMetrics) ReportRetryPolicyDecision(job *jobdb.Job, policyName string, decision string) {
	run := job.LatestRun()
	m.retryPolicyDecisionsByQueue.WithLabelValues(job.Queue(), run.Pool(), policyName, decision).Inc()
}

func (m *jobStateMetrics) recordPreemptedSecondsLost(job *jobdb.Job, duration float64, preemptionType context.PreemptionType, preemptingPool string, checkpointLabel string) {
	run := job.LatestRun()
	requests := job.AllResourceRequirements()

	for _, res := range m.trackedResourceNames {
		resQty := requests.GetByNameZeroIfMissing(string(res))
		resSeconds := duration * float64(resQty.MilliValue()) / 1000
		m.jobResourceSecondsLostToPreemptionByQueue.
			WithLabelValues(job.Queue(), run.Pool(), checkpointLabel, res.String(), string(preemptionType), preemptingPool).Add(resSeconds)
	}
}

func durationToShortString(duration time.Duration) string {
	result := duration.String()
	if strings.HasSuffix(result, "m0s") {
		result = result[:len(result)-2]
	}
	if strings.HasSuffix(result, "h0m") {
		result = result[:len(result)-2]
	}
	return result
}

func (m *jobStateMetrics) ReportStateTransitions(
	jsts []jobdb.JobStateTransitions,
	jobRunErrorsByRunId map[string]*armadaevents.Error,
) {
	for _, jst := range jsts {
		job := jst.Job
		run := job.LatestRun()
		if jst.Pending {
			duration, priorState := stateDuration(job, run, run.PendingTime())
			m.updateStateDuration(job, pending, priorState, duration)
		}
		if jst.Running {
			duration, priorState := stateDuration(job, run, run.RunningTime())
			m.updateStateDuration(job, running, priorState, duration)
		}
		if jst.Cancelled {
			duration, priorState := stateDuration(job, run, run.TerminatedTime())
			m.updateStateDuration(job, cancelled, priorState, duration)
			if job.LatestRun() != nil {
				m.completedRunDurations.WithLabelValues(job.Queue(), run.Pool()).Observe(duration)
			}
		}
		if jst.Failed {
			duration, priorState := stateDuration(job, run, run.TerminatedTime())
			m.updateStateDuration(job, failed, priorState, duration)
			m.completedRunDurations.WithLabelValues(job.Queue(), run.Pool()).Observe(duration)
			jobRunError := jobRunErrorsByRunId[run.Id()]
			category, subCategory := jobRunError.GetFailureCategory(), jobRunError.GetFailureSubcategory()
			m.jobErrorsByQueue.WithLabelValues(job.Queue(), run.Pool(), category, subCategory).Inc()
			m.jobErrorsByNode.WithLabelValues(run.NodeName(), run.Pool(), run.Executor(), category, subCategory).Inc()
		}
		if jst.Succeeded {
			duration, priorState := stateDuration(job, run, run.TerminatedTime())
			m.updateStateDuration(job, succeeded, priorState, duration)
			m.completedRunDurations.WithLabelValues(job.Queue(), run.Pool()).Observe(duration)
		}
		if jst.Preempted {
			duration, priorState := stateDuration(job, run, run.PreemptedTime())
			m.updateStateDuration(job, preempted, priorState, duration)
			m.completedRunDurations.WithLabelValues(job.Queue(), run.Pool()).Observe(duration)
		}
	}
}

func (m *jobStateMetrics) updateStateDuration(job *jobdb.Job, state string, priorState string, duration float64) {
	if duration <= 0 {
		return
	}

	queue := job.Queue()
	requests := job.AllResourceRequirements()
	latestRun := job.LatestRun()
	pool := ""
	node := ""
	cluster := ""
	if latestRun != nil {
		pool = latestRun.Pool()
		node = latestRun.NodeName()
		cluster = latestRun.Executor()
	}

	// Counters
	m.jobStateCounterByQueue.
		WithLabelValues(queue, pool, state, priorState).Inc()

	m.jobStateCounterByNode.
		WithLabelValues(node, pool, cluster, state, priorState).Inc()

	// State seconds
	m.jobStateSecondsByQueue.
		WithLabelValues(queue, pool, state, priorState).Add(duration)

	m.jobStateSecondsByNode.
		WithLabelValues(node, pool, cluster, state, priorState).Add(duration)

	// Resource Seconds
	for _, res := range m.trackedResourceNames {
		resQty := requests.GetByNameZeroIfMissing(string(res))
		resSeconds := duration * float64(resQty.MilliValue()) / 1000
		resSeconds = math.Max(resSeconds, 0)
		m.jobStateResourceSecondsByQueue.
			WithLabelValues(queue, pool, state, priorState, res.String()).Add(resSeconds)
		m.jobStateResourceSecondsByNode.
			WithLabelValues(node, pool, cluster, state, priorState, res.String()).Add(resSeconds)
	}
}

func (m *jobStateMetrics) reset() {
	m.jobStateCounterByNode.Reset()
	for _, metric := range m.allMetrics {
		metric.Reset()
	}
	m.lastResetTime = time.Now()
}

func (m *jobStateMetrics) disable() {
	m.reset()
	m.enabled = false
}

func (m *jobStateMetrics) enable() {
	m.enabled = true
}

// stateDuration returns:
// -  the duration of the current state (stateTime - priorTime)
// -  the prior state name
func stateDuration(job *jobdb.Job, run *jobdb.JobRun, stateTime *time.Time) (float64, string) {
	if stateTime == nil {
		return 0, ""
	}

	queuedTime := time.Unix(0, job.Created())
	diff := stateTime.Sub(queuedTime).Seconds()
	prior := queued
	priorTime := &queuedTime

	if run.LeaseTime() != nil {
		if sub := stateTime.Sub(*run.LeaseTime()).Seconds(); sub < diff && sub > 0 {
			prior = leased
			priorTime = run.LeaseTime()
			diff = sub
		}
	}
	if run.PendingTime() != nil {
		if sub := stateTime.Sub(*run.PendingTime()).Seconds(); sub < diff && sub > 0 {
			prior = pending
			priorTime = run.PendingTime()
			diff = sub
		}
	}
	if run.RunningTime() != nil {
		if sub := stateTime.Sub(*run.RunningTime()).Seconds(); sub < diff && sub > 0 {
			prior = running
			priorTime = run.RunningTime()
		}
	}
	// succeeded, failed, cancelled, preempted are not prior states
	return stateTime.Sub(*priorTime).Seconds(), prior
}
