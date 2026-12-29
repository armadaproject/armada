package job

import (
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	k8s_errors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/armadaproject/armada/internal/common/armadaerrors"
	"github.com/armadaproject/armada/internal/executor/configuration"
	"github.com/armadaproject/armada/internal/executor/context/fake"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/fake/context"
)

const (
	AdmissionWebhookRegex  = "admission webhook"
	NamespaceNotFoundRegex = "namespaces \".*\" not found"
	HelloRegex             = "hello, [a-z]+!"
)

var testAppConfig = configuration.ApplicationConfiguration{ClusterId: "test", Pool: "pool"}

type rejectingServiceContext struct {
	*fake.SyncFakeClusterContext
	serviceErr  error
	deletedPods []types.NamespacedName
}

func (c *rejectingServiceContext) SubmitService(*v1.Service) (*v1.Service, error) {
	if len(c.Pods) == 0 {
		return nil, errors.New("Service submitted before pod creation")
	}
	return nil, c.serviceErr
}

func (c *rejectingServiceContext) DeletePods(pods []*v1.Pod) {
	for _, pod := range pods {
		c.deletedPods = append(c.deletedPods, types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name})
	}
}

func TestSubmitJobs_ServiceFailureRequestsPodDeletion(t *testing.T) {
	serviceErr := newK8sApiError("service rejected", metav1.StatusReasonForbidden)
	cluster := &rejectingServiceContext{SyncFakeClusterContext: fake.NewSyncFakeClusterContext(), serviceErr: serviceErr}
	podKey := types.NamespacedName{Namespace: "workloads", Name: "job-pod"}
	const runID = "run-1"
	runStateStore := NewJobRunStateStoreWithInitialState([]*RunState{{Meta: &RunMeta{RunId: runID}, Phase: Leased}})
	submitter := NewSubmitter(cluster, runStateStore, nil, 1, nil)
	job := &SubmitJob{
		Meta:     SubmitJobMeta{RunMeta: &RunMeta{RunId: runID}},
		Pod:      &v1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: podKey.Namespace, Name: podKey.Name}},
		Services: []*v1.Service{{ObjectMeta: metav1.ObjectMeta{Namespace: podKey.Namespace, Name: "job-service"}}},
	}

	failures := submitter.SubmitJobs([]*SubmitJob{job})

	require.Len(t, failures, 1)
	require.NotNil(t, failures[0].JobRunMeta)
	assert.Equal(t, runID, failures[0].JobRunMeta.RunId)
	assert.ErrorIs(t, failures[0].Error, serviceErr)
	assert.Equal(t, []types.NamespacedName{podKey}, cluster.deletedPods)
}

func TestIsRecoverable_ArbitraryErrorIsNotRecoverable(t *testing.T) {
	clusterContext := context.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", []*context.NodeSpec{})
	submitter := NewSubmitter(clusterContext, nil, &configuration.PodDefaults{}, 1, []string{
		AdmissionWebhookRegex,
		HelloRegex,
		NamespaceNotFoundRegex,
	})

	recoverable := submitter.isRecoverable(newArbitraryError("some error"))
	assert.False(t, recoverable)
}

func TestIsRecoverable_KubernetesStatusInvalidIsUnrecoverable(t *testing.T) {
	clusterContext := context.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", []*context.NodeSpec{})
	submitter := NewSubmitter(clusterContext, nil, &configuration.PodDefaults{}, 1, []string{})

	recoverable := submitter.isRecoverable(newK8sApiError("", metav1.StatusReasonInvalid))
	assert.False(t, recoverable)
}

func TestIsRecoverable_KubernetesStatusForbiddenIsUnrecoverable(t *testing.T) {
	clusterContext := context.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", []*context.NodeSpec{})
	submitter := NewSubmitter(clusterContext, nil, &configuration.PodDefaults{}, 1, []string{})

	recoverable := submitter.isRecoverable(newK8sApiError("", metav1.StatusReasonForbidden))
	assert.False(t, recoverable)
}

func TestIsRecoverable_K8sApiMatchingRegexIsUnrecoverable(t *testing.T) {
	clusterContext := context.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", []*context.NodeSpec{})
	submitter := NewSubmitter(clusterContext, nil, &configuration.PodDefaults{}, 1, []string{
		AdmissionWebhookRegex,
		HelloRegex,
		NamespaceNotFoundRegex,
	})

	recoverable := submitter.isRecoverable(newK8sApiError("admission webhook failure: some webhook failed validation", "other status"))
	assert.False(t, recoverable)

	recoverable = submitter.isRecoverable(newK8sApiError("Error: hello, john!", "other status"))
	assert.False(t, recoverable)

	recoverable = submitter.isRecoverable(newK8sApiError("namespaces \"test-1\" not found", "other status"))
	assert.False(t, recoverable)

	recoverable = submitter.isRecoverable(newK8sApiError("hello world!", "other status"))
	assert.True(t, recoverable)
}

func TestIsRecoverable_ArmadaErrCreateResourceIsRecoverable(t *testing.T) {
	clusterContext := context.NewFakeClusterContext(testAppConfig, "kubernetes.io/hostname", []*context.NodeSpec{})
	submitter := NewSubmitter(clusterContext, nil, &configuration.PodDefaults{}, 1, []string{})

	recoverable := submitter.isRecoverable(newArmadaErrCreateResource())
	assert.True(t, recoverable)
}

func newK8sApiError(message string, reason metav1.StatusReason) *k8s_errors.StatusError {
	return &k8s_errors.StatusError{
		ErrStatus: metav1.Status{
			Message: message,
			Reason:  reason,
		},
	}
}

func newArbitraryError(message string) error {
	return errors.New(message)
}

func newArmadaErrCreateResource() error {
	return &armadaerrors.ErrCreateResource{}
}

func TestSubmitService_SubmitJobs_CreatesNoPodForACancelledRun(t *testing.T) {
	store, clusterContext := setup(t, []*v1.Pod{})
	jobs := []*SubmitJob{}
	for _, pod := range []*v1.Pod{createPod(), createPod()} {
		runMeta := &RunMeta{JobId: pod.Labels[domain.JobId], RunId: pod.Labels[domain.JobRunId], Queue: pod.Labels[domain.Queue]}
		job := &SubmitJob{Meta: SubmitJobMeta{RunMeta: runMeta}, Pod: pod}
		store.ReportRunLeased(job.Meta.RunMeta, job)
		jobs = append(jobs, job)
	}
	submitted, cancelled := jobs[0], jobs[1]
	store.RequestRunCancellation(cancelled.Meta.RunMeta.RunId)

	failed := NewSubmitter(clusterContext, store, &configuration.PodDefaults{}, 1, []string{}).SubmitJobs(jobs)

	assert.Empty(t, failed)
	pods, err := clusterContext.GetBatchPods()
	require.NoError(t, err)
	require.Len(t, pods, 1)
	assert.Equal(t, submitted.Pod.Name, pods[0].Name)
	assert.Equal(t, Submitting, store.Get(submitted.Meta.RunMeta.RunId).Phase)
	assert.Equal(t, Leased, store.Get(cancelled.Meta.RunMeta.RunId).Phase)
}
