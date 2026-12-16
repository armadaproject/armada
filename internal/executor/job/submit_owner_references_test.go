package job

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/armadaproject/armada/internal/executor/context/fake"
)

func TestSubmitJobs_DependentOwnerReferences(t *testing.T) {
	const podName = "job-pod"
	const assignedUID types.UID = "12345678-1234-1234-1234-123456789abc"
	cluster := &recordingSubmissionContext{
		SyncFakeClusterContext: fake.NewSyncFakeClusterContext(),
		assignedUID:            assignedUID,
	}
	job := &SubmitJob{
		Meta:      SubmitJobMeta{RunMeta: &RunMeta{JobId: "job", RunId: "run"}},
		Pod:       &v1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName}},
		Services:  []*v1.Service{{}},
		Ingresses: []*networking.Ingress{{}},
	}

	runStateStore := NewJobRunStateStoreWithInitialState([]*RunState{{Meta: job.Meta.RunMeta, Phase: Leased}})
	failures := NewSubmitter(cluster, runStateStore, nil, 1, nil).SubmitJobs([]*SubmitJob{job})
	require.Empty(t, failures)

	checkOwner := func(t *testing.T, refs []metav1.OwnerReference) {
		t.Helper()
		require.Len(t, refs, 1)
		assert.Equal(t, "Pod", refs[0].Kind)
		assert.Equal(t, podName, refs[0].Name)
		assert.Equal(t, assignedUID, refs[0].UID)
	}
	t.Run("Service", func(t *testing.T) {
		require.NotNil(t, cluster.service)
		checkOwner(t, cluster.service.OwnerReferences)
	})
	t.Run("Ingress", func(t *testing.T) {
		require.NotNil(t, cluster.ingress)
		checkOwner(t, cluster.ingress.OwnerReferences)
	})
}

type recordingSubmissionContext struct {
	*fake.SyncFakeClusterContext
	assignedUID types.UID
	service     *v1.Service
	ingress     *networking.Ingress
}

func (c *recordingSubmissionContext) SubmitPod(pod *v1.Pod, _ string, _ []string) (*v1.Pod, error) {
	created := pod.DeepCopy()
	created.UID = c.assignedUID
	return created, nil
}

func (c *recordingSubmissionContext) SubmitService(service *v1.Service) (*v1.Service, error) {
	c.service = service.DeepCopy()
	return service, nil
}

func (c *recordingSubmissionContext) SubmitIngress(ingress *networking.Ingress) (*networking.Ingress, error) {
	c.ingress = ingress.DeepCopy()
	return ingress, nil
}
