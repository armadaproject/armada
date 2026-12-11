package context

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	networking "k8s.io/api/networking/v1"
	errors2 "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	clientTesting "k8s.io/client-go/testing"
	clock "k8s.io/utils/clock/testing"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	"github.com/armadaproject/armada/internal/common/constants"
	util2 "github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/executor/configuration"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/internal/executor/metrics"
	"github.com/armadaproject/armada/internal/executor/util"
)

func setupTest() (*KubernetesClusterContext, *fake.Clientset) {
	context, provider := setupTestWithMinRepeatedDeletePeriod(2 * time.Minute)
	return context, provider.FakeClient
}

func setupTestWithProvider() (*KubernetesClusterContext, *FakeClientProvider) {
	return setupTestWithMinRepeatedDeletePeriod(2 * time.Minute)
}

func setupTestWithMinRepeatedDeletePeriod(minRepeatedDeletePeriod time.Duration) (*KubernetesClusterContext, *FakeClientProvider) {
	prometheus.DefaultRegisterer = prometheus.NewRegistry()
	client := fake.NewSimpleClientset()
	clientProvider := &FakeClientProvider{FakeClient: client}
	clusterContext := NewClusterContext(
		configuration.ApplicationConfiguration{ClusterId: "test-cluster-1", Pool: "pool", DeleteConcurrencyLimit: 1},
		minRepeatedDeletePeriod,
		clientProvider,
		5*time.Minute,
	)
	return clusterContext, clientProvider
}

// Informers can start their watches after the initial cache sync.
func nonWatchActions(actions []clientTesting.Action) []clientTesting.Action {
	var operations []clientTesting.Action
	for _, action := range actions {
		if action.GetVerb() != "watch" {
			operations = append(operations, action)
		}
	}
	return operations
}

func TestKubernetesClusterContext_SubmitPod(t *testing.T) {
	clusterContext, client := setupTest()
	t.Cleanup(clusterContext.Stop)

	pod := createBatchPod()
	expectedPod := pod.DeepCopy()
	client.Fake.ClearActions()

	_, err := clusterContext.SubmitPod(pod, "user1", []string{})
	require.NoError(t, err)

	recorded := client.Fake.Actions()
	actions := nonWatchActions(recorded)
	require.Len(t, actions, 1, "expected one Pod creation, recorded actions: %+v", recorded)
	action := actions[0]
	require.True(t, action.Matches("create", "pods"), "expected create pods, got %+v", action)

	createAction, ok := action.(clientTesting.CreateAction)
	require.True(t, ok, "expected a CreateAction, got %T", action)
	assert.Equal(t, expectedPod, createAction.GetObject(), "SubmitPod must submit the expected payload")
	assert.Equal(t, expectedPod, pod, "SubmitPod must not mutate its input")
}

func TestKubernetesClusterContext_ProcessPodsToDelete_DoesNotCallClient_WhenNoPodsMarkedForDeletion(t *testing.T) {
	clusterContext, client := setupTest()

	client.Fake.ClearActions()
	clusterContext.ProcessPodsToDelete()

	assert.Len(t, nonWatchActions(client.Fake.Actions()), 0)
}

func TestKubernetesClusterContext_SubmitService(t *testing.T) {
	clusterContext, client := setupTest()
	t.Cleanup(clusterContext.Stop)

	service := createService()
	service.Labels = map[string]string{"app": "submit-test"}
	service.Spec.Selector = map[string]string{"app": "submit-test"}
	service.Spec.Ports = []v1.ServicePort{{Name: "http", Port: 80, Protocol: v1.ProtocolTCP}}
	expectedService := service.DeepCopy()
	client.Fake.ClearActions()

	_, err := clusterContext.SubmitService(service)
	require.NoError(t, err)

	recorded := client.Fake.Actions()
	actions := nonWatchActions(recorded)
	require.Len(t, actions, 1, "expected one Service creation, recorded actions: %+v", recorded)
	action := actions[0]
	require.True(t, action.Matches("create", "services"), "expected create services, got %+v", action)

	createAction, ok := action.(clientTesting.CreateAction)
	require.True(t, ok, "expected a CreateAction, got %T", action)
	assert.Equal(t, expectedService, createAction.GetObject(), "SubmitService must submit the expected payload")
	assert.Equal(t, expectedService, service, "SubmitService must not mutate its input")
}

func TestKubernetesClusterContext_DeleteService(t *testing.T) {
	tests := map[string]struct {
		// replaced makes the API server answer as for a service that a later run created with the same name.
		replaced bool
	}{
		"the service is deleted": {},
		"a service that a later run created with the same name stays": {replaced: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			clusterContext, client := setupTest()
			service := createService()
			service.UID = "uid-of-run-1"
			_, err := client.CoreV1().Services(service.Namespace).Create(armadacontext.Background(), service, metav1.CreateOptions{})
			require.NoError(t, err)
			var preconditions *metav1.Preconditions
			// The fake API server does not check preconditions, so the reactor returns the conflict of a real one.
			client.PrependReactor("delete", "services", func(action clientTesting.Action) (bool, runtime.Object, error) {
				preconditions = action.(clientTesting.DeleteAction).GetDeleteOptions().Preconditions
				if tc.replaced {
					return true, nil, errors2.NewConflict(v1.Resource("services"), service.Name, fmt.Errorf("precondition failed"))
				}
				return false, nil, nil
			})

			err = clusterContext.DeleteService(service)

			assert.NoError(t, err)
			require.NotNil(t, preconditions)
			assert.Equal(t, service.UID, *preconditions.UID)
			if !tc.replaced {
				_, err = client.CoreV1().Services(service.Namespace).Get(armadacontext.Background(), service.Name, metav1.GetOptions{})
				assert.True(t, errors2.IsNotFound(err))
			}
		})
	}
}

func TestKubernetesClusterContext_DeleteService_NonExistent(t *testing.T) {
	clusterContext, _ := setupTest()
	service := createService()

	err := clusterContext.DeleteService(service)
	assert.NoError(t, err)
}

func TestKubernetesClusterContext_GetServices(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createBatchPod()
	service := createService()
	service.ObjectMeta.Labels = util2.MergeMaps(service.ObjectMeta.Labels, pod.ObjectMeta.Labels)

	_, err := clusterContext.SubmitService(service)
	assert.NoError(t, err)
	waitForServiceContextSync(t, clusterContext, service)
	client.Fake.ClearActions()

	result, err := clusterContext.GetServices(pod)
	assert.NoError(t, err)

	assert.NotNil(t, result)
	assert.Equal(t, len(result), 1)
	assert.Equal(t, service.Name, result[0].Name)
}

func TestKubernetesClusterContext_GetServices_ReturnsOnlyServicesOfTheSameRun(t *testing.T) {
	clusterContext, _ := setupTest()

	pod := createBatchPod()
	newRunPod := createBatchPodForNewRun(pod)
	service := createService()
	service.ObjectMeta.Labels = util2.MergeMaps(service.ObjectMeta.Labels, pod.ObjectMeta.Labels)
	newRunService := createService()
	newRunService.ObjectMeta.Labels = util2.MergeMaps(newRunService.ObjectMeta.Labels, newRunPod.ObjectMeta.Labels)

	for _, s := range []*v1.Service{service, newRunService} {
		_, err := clusterContext.SubmitService(s)
		require.NoError(t, err)
		waitForServiceContextSync(t, clusterContext, s)
	}

	result, err := clusterContext.GetServices(pod)
	require.NoError(t, err)
	require.Len(t, result, 1)
	assert.Equal(t, service.Name, result[0].Name)

	result, err = clusterContext.GetServices(newRunPod)
	require.NoError(t, err)
	require.Len(t, result, 1)
	assert.Equal(t, newRunService.Name, result[0].Name)
}

func TestKubernetesClusterContext_GetServices_MissingPodLabels(t *testing.T) {
	tests := map[string]string{
		"a pod without a pod number label": domain.PodNumber,
		"a pod without a run ID label":     domain.JobRunId,
	}
	for name, missingLabel := range tests {
		t.Run(name, func(t *testing.T) {
			clusterContext, _ := setupTest()
			pod := createBatchPod()
			service := createService()
			service.ObjectMeta.Labels = util2.MergeMaps(service.ObjectMeta.Labels, pod.ObjectMeta.Labels)
			delete(pod.ObjectMeta.Labels, missingLabel)
			_, err := clusterContext.SubmitService(service)
			require.NoError(t, err)
			waitForServiceContextSync(t, clusterContext, service)

			result, err := clusterContext.GetServices(pod)

			assert.Error(t, err)
			assert.Empty(t, result)
		})
	}
}

func TestKubernetesClusterContext_GetServices_NonExistent(t *testing.T) {
	clusterContext, _ := setupTest()
	pod := createBatchPod()

	result, err := clusterContext.GetServices(pod)
	assert.NoError(t, err)
	assert.Equal(t, len(result), 0)
}

func TestKubernetesClusterContext_SubmitIngress(t *testing.T) {
	clusterContext, client := setupTest()
	t.Cleanup(clusterContext.Stop)

	ingress := createIngress()
	expectedIngress := ingress.DeepCopy()
	client.Fake.ClearActions()

	_, err := clusterContext.SubmitIngress(ingress)
	require.NoError(t, err)

	recorded := client.Fake.Actions()
	actions := nonWatchActions(recorded)
	require.Len(t, actions, 1, "expected one Ingress creation, recorded actions: %+v", recorded)
	action := actions[0]
	require.True(t, action.Matches("create", "ingresses"), "expected create ingresses, got %+v", action)

	createAction, ok := action.(clientTesting.CreateAction)
	require.True(t, ok, "expected a CreateAction, got %T", action)
	assert.Equal(t, expectedIngress, createAction.GetObject(), "SubmitIngress must submit the expected payload")
	assert.Equal(t, expectedIngress, ingress, "SubmitIngress must not mutate its input")
}

func TestKubernetesClusterContext_DeleteIngress(t *testing.T) {
	tests := map[string]struct {
		// replaced makes the API server answer as for an ingress that a later run created with the same name.
		replaced bool
	}{
		"the ingress is deleted": {},
		"an ingress that a later run created with the same name stays": {replaced: true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			clusterContext, client := setupTest()
			ingress := createIngress()
			ingress.UID = "uid-of-run-1"
			_, err := client.NetworkingV1().Ingresses(ingress.Namespace).Create(armadacontext.Background(), ingress, metav1.CreateOptions{})
			require.NoError(t, err)
			var preconditions *metav1.Preconditions
			// The fake API server does not check preconditions, so the reactor returns the conflict of a real one.
			client.PrependReactor("delete", "ingresses", func(action clientTesting.Action) (bool, runtime.Object, error) {
				preconditions = action.(clientTesting.DeleteAction).GetDeleteOptions().Preconditions
				if tc.replaced {
					return true, nil, errors2.NewConflict(networking.Resource("ingresses"), ingress.Name, fmt.Errorf("precondition failed"))
				}
				return false, nil, nil
			})

			err = clusterContext.DeleteIngress(ingress)

			assert.NoError(t, err)
			require.NotNil(t, preconditions)
			assert.Equal(t, ingress.UID, *preconditions.UID)
			if !tc.replaced {
				_, err = client.NetworkingV1().Ingresses(ingress.Namespace).Get(armadacontext.Background(), ingress.Name, metav1.GetOptions{})
				assert.True(t, errors2.IsNotFound(err))
			}
		})
	}
}

func TestKubernetesClusterContext_DeleteIngress_NonExistent(t *testing.T) {
	clusterContext, _ := setupTest()
	ingress := createIngress()

	err := clusterContext.DeleteIngress(ingress)
	assert.NoError(t, err)
}

func TestKubernetesClusterContext_GetIngresses(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createBatchPod()
	ingress := createIngress()
	ingress.ObjectMeta.Labels = util2.MergeMaps(ingress.ObjectMeta.Labels, pod.ObjectMeta.Labels)

	_, err := clusterContext.SubmitIngress(ingress)
	assert.NoError(t, err)
	waitForIngressContextSync(t, clusterContext, ingress)
	client.Fake.ClearActions()

	result, err := clusterContext.GetIngresses(pod)
	assert.NoError(t, err)

	assert.NotNil(t, result)
	assert.Equal(t, len(result), 1)
	assert.Equal(t, ingress.Name, result[0].Name)
}

func TestKubernetesClusterContext_GetIngresses_MissingPodLabels(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createBatchPod()
	ingress := createIngress()
	ingress.ObjectMeta.Labels = util2.MergeMaps(ingress.ObjectMeta.Labels, pod.ObjectMeta.Labels)
	delete(pod.ObjectMeta.Labels, domain.PodNumber)

	_, err := clusterContext.SubmitIngress(ingress)
	assert.NoError(t, err)
	waitForIngressContextSync(t, clusterContext, ingress)
	client.Fake.ClearActions()

	result, err := clusterContext.GetIngresses(pod)
	assert.Error(t, err)
	assert.Equal(t, len(result), 0)
}

func TestKubernetesClusterContext_GetIngresses_NonExistent(t *testing.T) {
	clusterContext, _ := setupTest()
	pod := createBatchPod()

	result, err := clusterContext.GetIngresses(pod)
	assert.NoError(t, err)
	assert.Equal(t, len(result), 0)
}

func TestKubernetesClusterContext_DeletePodWithCondition(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createBatchPod()
	// The fake client does not set resource versions
	pod.ResourceVersion = "checked-version"
	submitPodsWithWait(t, clusterContext, pod)

	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	assert.NoError(t, err)
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 3)
	// Reads the live pod, then marks it for deletion before deleting
	assert.True(t, actions[0].Matches("get", "pods"))
	assert.True(t, actions[1].Matches("patch", "pods"))

	patchAction, ok := actions[1].(clientTesting.PatchAction)
	require.True(t, ok)
	assert.Equal(t, patchAction.GetName(), pod.Name)
	patch := &domain.Patch{}
	err = json.Unmarshal(patchAction.GetPatch(), patch)
	assert.NoError(t, err)
	_, exists := patch.MetaData.Annotations[domain.MarkedForDeletion]
	assert.True(t, exists)
	assert.Equal(t, pod.UID, patch.MetaData.UID)
	assert.Equal(t, "checked-version", patch.MetaData.ResourceVersion, "the mark must apply only to the version that was checked")

	// Calls delete, only for this pod
	assert.True(t, actions[2].Matches("delete", "pods"))
	deleteAction, ok := actions[2].(clientTesting.DeleteAction)
	require.True(t, ok)
	require.NotNil(t, deleteAction.GetDeleteOptions().Preconditions)
	assert.Equal(t, pod.UID, *deleteAction.GetDeleteOptions().Preconditions.UID)
}

func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotReapplyMarkForDeletion(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createBatchPod()
	pod.ObjectMeta.Annotations = map[string]string{domain.MarkedForDeletion: "now"}
	submitPodsWithWait(t, clusterContext, pod)
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	assert.NoError(t, err)
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 2)
	assert.True(t, actions[0].Matches("get", "pods"))
	assert.True(t, actions[1].Matches("delete", "pods"))
}

func TestKubernetesClusterContext_DeletePodWithCondition_WhenPodDoesNotExist(t *testing.T) {
	clusterContext, _ := setupTest()
	pod := createBatchPod() // Not submitted pod

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	assert.Error(t, err)
}

func TestKubernetesClusterContext_DeletePodWithCondition_ForceDeletesPod(t *testing.T) {
	clusterContext, client := setupTest()
	testClock := clock.NewFakeClock(time.Now())
	// create a pod with a deletion event 4 minutes and 59 seconds in the past. This should be ignored as timeout is 5 mins
	pod := createBatchPod()
	pod.ObjectMeta.Annotations = map[string]string{domain.MarkedForDeletion: "now"}
	pod.DeletionGracePeriodSeconds = pointer.Int64(10)
	pod.DeletionTimestamp = &metav1.Time{Time: testClock.Now().Add(-299 * time.Second)}
	submitPodsWithWait(t, clusterContext, pod)
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)
	assert.NoError(t, err)
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 1)
	assert.True(t, actions[0].Matches("get", "pods"))

	// create another pod with a deletion event 5 minutes in the past. This should be force killed
	pod = createBatchPod()
	pod.ObjectMeta.Annotations = map[string]string{domain.MarkedForDeletion: "now"}
	pod.DeletionGracePeriodSeconds = pointer.Int64(10)
	pod.DeletionTimestamp = &metav1.Time{Time: testClock.Now().Add(-300 * time.Second)}
	submitPodsWithWait(t, clusterContext, pod)
	client.Fake.ClearActions()

	err = clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)
	assert.NoError(t, err)
	actions = nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 2)
	assert.True(t, actions[0].Matches("get", "pods"))
	assert.True(t, actions[1].Matches("delete", "pods"))
}

func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotDelete_WhenPodDoesNotMatchCondition(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)
	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return false
	}, true)

	assert.Error(t, err)
	assert.False(t, util.IsMarkedForDeletion(getTrackedPod(t, client, pod)))
}

// A pod can leave the state the condition checks for between the informer snapshot and the
// deletion, for example a stuck Pending pod that starts Running. Such a pod must not be marked,
// as the marker stops its phase changes from being reported.
func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotMark_WhenLivePodDoesNotMatchCondition(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createBatchPod()
	pod.Status.Phase = v1.PodPending
	submitPodsWithWait(t, clusterContext, pod)

	running := getTrackedPod(t, client, pod).DeepCopy()
	running.Status.Phase = v1.PodRunning
	client.PrependReactor("get", "pods", func(clientTesting.Action) (bool, runtime.Object, error) {
		return true, running, nil
	})
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return pod.Status.Phase == v1.PodPending
	}, true)

	assert.ErrorContains(t, err, "pod does not match provided condition")
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 1)
	assert.True(t, actions[0].Matches("get", "pods"))
	assert.False(t, util.IsMarkedForDeletion(getTrackedPod(t, client, pod)))
}

// The pod can also change after the live read. The mark applies only to the version that was
// checked, so the API server rejects it and the pod is neither marked nor deleted.
func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotMarkOrDelete_WhenPodChangesBeforeMark(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createBatchPod()
	pod.Status.Phase = v1.PodPending
	pod.ResourceVersion = "checked-version"
	submitPodsWithWait(t, clusterContext, pod)

	checkedVersion := getTrackedPod(t, client, pod).ResourceVersion
	require.Equal(t, "checked-version", checkedVersion)
	client.PrependReactor("patch", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		patch := &domain.Patch{}
		require.NoError(t, json.Unmarshal(action.(clientTesting.PatchAction).GetPatch(), patch))
		assert.Equal(t, checkedVersion, patch.MetaData.ResourceVersion)
		// The fake client does not check resource versions, so return the API server's conflict.
		return true, nil, errors2.NewConflict(v1.Resource("pods"), pod.Name, errors.New("the object has been modified"))
	})
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return pod.Status.Phase == v1.PodPending
	}, true)

	assert.True(t, errors2.IsConflict(err))
	for _, action := range nonWatchActions(client.Fake.Actions()) {
		assert.False(t, action.Matches("delete", "pods"))
	}
	assert.False(t, util.IsMarkedForDeletion(getTrackedPod(t, client, pod)))
}

// Marking the pod changes its resource version. A pessimistic DELETE must use the marked version, or
// it would conflict with the executor's own mark.
func TestKubernetesClusterContext_DeletePodWithCondition_DeletesMarkedVersion(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createBatchPod()
	pod.ResourceVersion = "checked-version"
	submitPodsWithWait(t, clusterContext, pod)

	client.PrependReactor("patch", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		marked := getTrackedPod(t, client, pod).DeepCopy()
		marked.ResourceVersion = "marked-version"
		marked.Annotations = map[string]string{domain.MarkedForDeletion: "now"}
		return true, marked, nil
	})
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	require.NoError(t, err)
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 3)
	deleteAction, ok := actions[2].(clientTesting.DeleteAction)
	require.True(t, ok)
	preconditions := deleteAction.GetDeleteOptions().Preconditions
	require.NotNil(t, preconditions)
	require.NotNil(t, preconditions.ResourceVersion)
	assert.Equal(t, "marked-version", *preconditions.ResourceVersion)
}

// An admission webhook can accept the mark but drop the annotation. The pod must not then be deleted,
// as its deletion would look like an external one.
func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotDelete_WhenMarkIsNotApplied(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createSubmittedBatchPod(t, clusterContext)

	client.PrependReactor("patch", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		return true, getTrackedPod(t, client, pod).DeepCopy(), nil
	})
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	assert.ErrorContains(t, err, "failed to mark pod")
	for _, action := range nonWatchActions(client.Fake.Actions()) {
		assert.False(t, action.Matches("delete", "pods"))
	}
}

func TestKubernetesClusterContext_DeletePodWithCondition_DoesNotMarkOrDelete_WhenPodWasReplaced(t *testing.T) {
	clusterContext, client := setupTest()
	pod := createSubmittedBatchPod(t, clusterContext)

	replacement := getTrackedPod(t, client, pod).DeepCopy()
	replacement.UID = types.UID(util2.NewULID())
	client.PrependReactor("get", "pods", func(clientTesting.Action) (bool, runtime.Object, error) {
		return true, replacement, nil
	})
	client.Fake.ClearActions()

	err := clusterContext.DeletePodWithCondition(pod, func(pod *v1.Pod) bool {
		return true
	}, true)

	assert.ErrorContains(t, err, "was replaced")
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 1)
	assert.True(t, actions[0].Matches("get", "pods"))
}

func getTrackedPod(t *testing.T, client *fake.Clientset, pod *v1.Pod) *v1.Pod {
	t.Helper()
	obj, err := client.Tracker().Get(v1.SchemeGroupVersion.WithResource("pods"), pod.Namespace, pod.Name)
	require.NoError(t, err)
	return obj.(*v1.Pod)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_CallDeleteOnClient_WhenPodsMarkedForDeletion(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()

	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 2)
	assert.True(t, actions[1].Matches("delete", "pods"))

	deleteAction, ok := actions[1].(clientTesting.DeleteAction)
	require.True(t, ok)
	assert.Equal(t, deleteAction.GetName(), pod.Name)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_CallPatchOnClient_WhenPodsMarkedForDeletion(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()

	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 2)
	assert.True(t, actions[0].Matches("patch", "pods"))

	patchAction, ok := actions[0].(clientTesting.PatchAction)
	require.True(t, ok)
	assert.Equal(t, patchAction.GetName(), pod.Name)

	patch := &domain.Patch{}
	err := json.Unmarshal(patchAction.GetPatch(), patch)
	assert.NoError(t, err)
	_, exists := patch.MetaData.Annotations[domain.MarkedForDeletion]
	assert.True(t, exists)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_ForceKill(t *testing.T) {
	clusterContext, client := setupTest()
	testClock := clock.NewFakeClock(time.Now())

	// create a pod with a deletion event 4 minutes and 59 seconds in the past. This should be ignored as timeout is 5 mins
	pod := createSubmittedBatchPod(t, clusterContext)
	pod.DeletionGracePeriodSeconds = pointer.Int64(10)
	pod.DeletionTimestamp = &metav1.Time{Time: testClock.Now().Add(-299 * time.Second)}
	client.Fake.ClearActions()

	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 0)

	// create another pod with a deletion event 5 minutes in the past. This should be force killed
	pod = createSubmittedBatchPod(t, clusterContext)
	pod.DeletionGracePeriodSeconds = pointer.Int64(10)
	pod.DeletionTimestamp = &metav1.Time{Time: testClock.Now().Add(-300 * time.Second)}
	client.Fake.ClearActions()

	// submitPodsWithWait(t, clusterContext, pod)
	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_ForceKill_IncrementsCounter(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)
	pod.Annotations = map[string]string{constants.PoolAnnotation: "pool-1"}
	pod.DeletionTimestamp = &metav1.Time{Time: clusterContext.clock.Now().Add(-6 * time.Minute)}
	client.Fake.ClearActions()

	before := forceDeletedCount(t, "pool-1")
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()

	assert.Equal(t, before+1, forceDeletedCount(t, "pool-1"))
}

// The metric is registered against the default registry at init, before setupTest swaps
// DefaultRegisterer, so it is read from the default gatherer rather than a per-test registry.
func forceDeletedCount(t *testing.T, pool string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != metrics.ArmadaExecutorMetricsPrefix+"pod_force_deleted_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "pool" && label.GetValue() == pool {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// The escalation to a force delete is gated on the repeat-deletion cache record expiring, not only
// on podKillTimeout: doDelete refreshes the record on success, and DeletePods is a no-op while a
// record is present. This debounce is what actually sets the earliest force kill time, so pin it.
func TestKubernetesClusterContext_ProcessPodsToDelete_DoesNotForceKillUntilRepeatDeletePeriodExpires(t *testing.T) {
	clusterContext, clientProvider := setupTestWithMinRepeatedDeletePeriod(500 * time.Millisecond)
	client := clientProvider.FakeClient
	// Accept deletes without removing the pod, modelling a pod that lingers in terminating.
	client.Fake.PrependReactor("delete", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		return true, nil, nil
	})

	pod := createSubmittedBatchPod(t, clusterContext)
	pod.ObjectMeta.Annotations = map[string]string{domain.MarkedForDeletion: "now"}
	client.Fake.ClearActions()

	// A successful graceful delete leaves a cache record behind.
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	require.Len(t, nonWatchActions(client.Fake.Actions()), 1)

	// Now past podKillTimeout, so the stuck-terminating detection re-adds the pod on every interval.
	pod.DeletionTimestamp = &metav1.Time{Time: clusterContext.clock.Now().Add(-6 * time.Minute)}
	for i := 0; i < 3; i++ {
		client.Fake.ClearActions()
		clusterContext.DeletePods([]*v1.Pod{pod})
		clusterContext.ProcessPodsToDelete()
		assert.Len(t, nonWatchActions(client.Fake.Actions()), 0, "no delete should be issued while the repeat-delete record is present")
	}

	time.Sleep(600 * time.Millisecond)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 1, "the re-add is accepted once the record expires")
	deleteAction, ok := actions[0].(clientTesting.DeleteAction)
	require.True(t, ok)
	assert.Equal(t, pod.Name, deleteAction.GetName())
	assert.Equal(t, int64(0), *deleteAction.GetDeleteOptions().GracePeriodSeconds, "the escalated delete must be a force delete")
}

func TestKubernetesClusterContext_ProcessPodsToDelete_PreventsRepeatedPatchCallsToClient_WhenPodAlreadyMarkedForDeletion(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)
	pod.ObjectMeta.Annotations = map[string]string{domain.MarkedForDeletion: "now"}

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()

	actions := nonWatchActions(client.Fake.Actions())
	require.Len(t, actions, 1)
	assert.True(t, actions[0].Matches("delete", "pods"))
}

func TestKubernetesClusterContext_ProcessPodsToDelete_PreventsRepeatedDeleteCallsToClient_OnDeleteClientSuccess(t *testing.T) {
	clusterContext, client := setupTest()

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 0)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_PreventsRepeatedDeleteCallsToClient_OnPatchClientErrorNotFound(t *testing.T) {
	clusterContext, client := setupTest()
	client.Fake.PrependReactor("patch", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		notFound := errors2.StatusError{
			ErrStatus: metav1.Status{
				Reason: metav1.StatusReasonNotFound,
			},
		}
		return true, nil, &notFound
	})

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 1)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 0)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_PreventsRepeatedDeleteCallsToClient_OnClientErrorNotFound(t *testing.T) {
	clusterContext, client := setupTest()
	client.Fake.PrependReactor("delete", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		notFound := errors2.StatusError{
			ErrStatus: metav1.Status{
				Reason: metav1.StatusReasonNotFound,
			},
		}
		return true, nil, &notFound
	})

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 0)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_AllowsRepeatedDeleteCallToClient_OnClientError(t *testing.T) {
	clusterContext, client := setupTest()
	client.Fake.PrependReactor("delete", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("server error")
	})

	pod := createSubmittedBatchPod(t, clusterContext)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)

	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)
}

func TestKubernetesClusterContext_ProcessPodsToDelete_AllowsRepeatedDeleteCallToClient_AfterMinimumDeletePeriodHasPassed(t *testing.T) {
	timeBetweenRepeatedDeleteCalls := 500 * time.Millisecond
	clusterContext, provider := setupTestWithMinRepeatedDeletePeriod(timeBetweenRepeatedDeleteCalls)
	client := provider.FakeClient

	pod := createSubmittedBatchPod(t, clusterContext)
	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)

	// Wait time required between repeated delete calls
	time.Sleep(timeBetweenRepeatedDeleteCalls + 200*time.Millisecond)

	submitPodsWithWait(t, clusterContext, pod)
	client.Fake.ClearActions()
	clusterContext.DeletePods([]*v1.Pod{pod})
	clusterContext.ProcessPodsToDelete()
	assert.Len(t, nonWatchActions(client.Fake.Actions()), 2)
}

func TestKubernetesClusterContext_AddAnnotation(t *testing.T) {
	clusterContext, _ := setupTest()
	pod := createSubmittedBatchPod(t, clusterContext)

	annotationsToAdd := map[string]string{"test": "annotation"}
	err := clusterContext.AddAnnotation(pod, annotationsToAdd)
	assert.Nil(t, err)

	updateOccurred := waitForCondition(func() bool {
		pods, err := clusterContext.GetActiveBatchPods()
		assert.Nil(t, err)
		return len(pods) > 0 && pods[0].Annotations["test"] == "annotation"
	})
	assert.True(t, updateOccurred)
}

func TestKubernetesClusterContext_AddAnnotation_ReturnsError_OnClientError(t *testing.T) {
	clusterContext, client := setupTest()
	client.Fake.PrependReactor("patch", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("server error")
	})

	pod := createSubmittedBatchPod(t, clusterContext)

	annotationsToAdd := map[string]string{"test": "\\"}
	err := clusterContext.AddAnnotation(pod, annotationsToAdd)
	assert.NotNil(t, err)
}

func TestKubernetesClusterContext_GetAllPods(t *testing.T) {
	clusterContext, _ := setupTest()

	nonBatchPod := createPod()
	batchPod := createBatchPod()
	submitPodsWithWait(t, clusterContext, nonBatchPod, batchPod)

	clusterContext.Stop() // This prevents newly submitted pods being picked up by the informers
	transientBatchPod := createBatchPod()
	submitPod(t, clusterContext, transientBatchPod)

	allPods, err := clusterContext.GetAllPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 3)

	// Confirm the pods returned are the ones created
	podSet := util2.StringListToSet(util.ExtractNames(allPods))
	assert.True(t, podSet[nonBatchPod.Name])
	assert.True(t, podSet[batchPod.Name])
	assert.True(t, podSet[transientBatchPod.Name])
}

func TestKubernetesClusterContext_GetAllPods_DeduplicatesTransientPods(t *testing.T) {
	clusterContext, _ := setupTest()

	batchPod := createSubmittedBatchPod(t, clusterContext)

	// Forcibly add pod back to cache, so now it exists in kubernetes + cache
	clusterContext.submittedPods.Add(batchPod)

	allPods, err := clusterContext.GetAllPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 1)

	// Confirm the pods returned are the ones created
	podSet := util2.StringListToSet(util.ExtractNames(allPods))
	assert.True(t, podSet[batchPod.Name])
}

func TestKubernetesClusterContext_GetBatchPods_ReturnsOnlyBatchPods_IncludingTransient(t *testing.T) {
	clusterContext, _ := setupTest()

	nonBatchPod := createPod()
	batchPod := createBatchPod()
	submitPodsWithWait(t, clusterContext, nonBatchPod, batchPod)

	clusterContext.Stop() // This prevents newly submitted pods being picked up by the informers
	transientBatchPod := createBatchPod()
	submitPod(t, clusterContext, transientBatchPod)

	allPods, err := clusterContext.GetBatchPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 2)

	// Confirm the pods returned are the ones created
	podSet := util2.StringListToSet(util.ExtractNames(allPods))
	assert.True(t, podSet[batchPod.Name])
	assert.True(t, podSet[transientBatchPod.Name])
}

func TestKubernetesClusterContext_GetBatchPods_DoesNotShowTransient_OnSubmitFailure(t *testing.T) {
	clusterContext, client := setupTest()
	client.Fake.PrependReactor("create", "pods", func(action clientTesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("server error")
	})

	batchPod := createBatchPod()
	_, err := clusterContext.SubmitPod(batchPod, "user", []string{})
	assert.NotNil(t, err)

	allPods, err := clusterContext.GetBatchPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 0)
}

func TestKubernetesClusterContext_GetBatchPods_DeduplicatesTransientPods(t *testing.T) {
	clusterContext, _ := setupTest()

	batchPod := createSubmittedBatchPod(t, clusterContext)

	// Forcibly add pod back to cache, so now it exists in kubernetes + cache
	clusterContext.submittedPods.Add(batchPod)

	allPods, err := clusterContext.GetBatchPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 1)

	// Confirm the pods returned are the ones created
	podSet := util2.StringListToSet(util.ExtractNames(allPods))
	assert.True(t, podSet[batchPod.Name])
}

func TestKubernetesClusterContext_GetActiveBatchPods_ReturnsOnlyBatchPods_ExcludingTransient(t *testing.T) {
	clusterContext, _ := setupTest()

	nonBatchPod := createPod()
	batchPod := createBatchPod()
	submitPodsWithWait(t, clusterContext, batchPod, nonBatchPod)

	clusterContext.Stop() // This prevents newly submitted pods being picked up by the informers
	transientBatchPod := createBatchPod()
	submitPod(t, clusterContext, transientBatchPod)

	allPods, err := clusterContext.GetActiveBatchPods()

	assert.Nil(t, err)
	assert.Equal(t, len(allPods), 1)

	podSet := util2.StringListToSet(util.ExtractNames(allPods))
	assert.True(t, podSet[batchPod.Name])
}

func TestKubernetesClusterContext_GetNodes(t *testing.T) {
	clusterContext, client := setupTest()

	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "Node1",
		},
	}

	_, err := client.CoreV1().Nodes().Create(armadacontext.Background(), node, metav1.CreateOptions{})
	assert.Nil(t, err)

	nodeFound := waitForCondition(func() bool {
		nodes, err := clusterContext.GetNodes()
		assert.Nil(t, err)
		return len(nodes) > 0 && nodes[0].Name == node.Name
	})
	assert.True(t, nodeFound)
}

func TestKubernetesClusterContext_Submit_UseUserSpecificClient(t *testing.T) {
	clusterContext, provider := setupTestWithProvider()

	_, err := clusterContext.SubmitPod(createBatchPod(), "user", []string{})
	assert.Nil(t, err)
	assert.Contains(t, provider.users, "user")
}

func submitPod(t *testing.T, context ClusterContext, pod *v1.Pod) {
	_, err := context.SubmitPod(pod, "user", []string{})
	assert.Nil(t, err)
}

func submitPodsWithWait(t *testing.T, context *KubernetesClusterContext, pods ...*v1.Pod) {
	for _, pod := range pods {
		submitPod(t, context, pod)
	}

	waitForContextSync(t, context, pods)
}

func waitForContextSync(t *testing.T, context *KubernetesClusterContext, pods []*v1.Pod) {
	synced := waitForCondition(func() bool {
		existingPods, err := context.podInformer.Lister().List(labels.Everything())
		assert.Nil(t, err)

		allSync := true
		existPodNamesMap := util2.StringListToSet(util.ExtractNames(existingPods))
		for _, pod := range pods {
			if _, present := existPodNamesMap[pod.Name]; !present {
				allSync = false
				break
			}
			if cachedPod := context.submittedPods.Get(util.ExtractPodKey(pod)); cachedPod != nil {
				allSync = false
				break
			}
		}
		return allSync
	})
	if !synced {
		t.Error("Timed out waiting for context sync. Submitted pods were never synced to context.")
		t.Fail()
	}
}

func waitForServiceContextSync(t *testing.T, context *KubernetesClusterContext, createdService *v1.Service) {
	synced := waitForCondition(func() bool {
		existingServices, err := context.serviceInformer.Lister().List(labels.Everything())
		assert.Nil(t, err)

		for _, service := range existingServices {
			if service.Name == createdService.Name {
				return true
			}
		}
		return false
	})
	if !synced {
		t.Error("Timed out waiting for context sync. Submitted service was never synced to context.")
		t.Fail()
	}
}

func waitForIngressContextSync(t *testing.T, context *KubernetesClusterContext, createdIngress *networking.Ingress) {
	synced := waitForCondition(func() bool {
		existingIngresses, err := context.ingressInformer.Lister().List(labels.Everything())
		assert.Nil(t, err)

		for _, ingress := range existingIngresses {
			if ingress.Name == createdIngress.Name {
				return true
			}
		}
		return false
	})
	if !synced {
		t.Error("Timed out waiting for context sync. Submitted ingress was never synced to context.")
		t.Fail()
	}
}

func TestKubernetesClusterContext_GetNodeEvents(t *testing.T) {
	clusterContext, client := setupTest()

	nodeEvent := &v1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "node-event", Namespace: "default"},
		InvolvedObject: v1.ObjectReference{Kind: "Node", Name: "node-1"},
		Reason:         "NodeNotReady",
	}
	podEvent := &v1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "pod-event", Namespace: "default"},
		InvolvedObject: v1.ObjectReference{Kind: "Pod", Name: "pod-1", UID: types.UID("pod-uid")},
		Reason:         "FailedScheduling",
	}
	for _, event := range []*v1.Event{nodeEvent, podEvent} {
		_, err := client.CoreV1().Events("default").Create(armadacontext.Background(), event, metav1.CreateOptions{})
		require.NoError(t, err)
	}
	synced := waitForCondition(func() bool {
		events, err := clusterContext.GetNodeEvents("node-1")
		return err == nil && len(events) == 1
	})
	require.True(t, synced, "timed out waiting for the node event to sync to the informer")

	events, err := clusterContext.GetNodeEvents("node-1")
	require.NoError(t, err)
	require.Len(t, events, 1, "the pod event must not be indexed against the node")
	assert.Equal(t, "NodeNotReady", events[0].Reason)

	otherNodeEvents, err := clusterContext.GetNodeEvents("node-2")
	require.NoError(t, err)
	assert.Empty(t, otherNodeEvents)
}

func waitForCondition(conditionCheck func() bool) bool {
	conditionMet := false
	for i := 0; i < 20; i++ {
		conditionMet = conditionCheck()
		if conditionMet {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	return conditionMet
}

func createSubmittedBatchPod(t *testing.T, context *KubernetesClusterContext) *v1.Pod {
	pod := createBatchPod()
	submitPodsWithWait(t, context, pod)
	return pod
}

func createBatchPod() *v1.Pod {
	pod := createPod()
	pod.ObjectMeta.Labels = map[string]string{
		domain.JobId:     "jobid" + util2.NewULID(),
		domain.JobRunId:  util2.NewULID(),
		domain.Queue:     "test",
		domain.PodNumber: "0",
	}
	return pod
}

func createBatchPodForNewRun(pod *v1.Pod) *v1.Pod {
	newRunPod := createBatchPod()
	newRunPod.Name = pod.Name + "-next-run"
	newRunPod.Labels[domain.JobId] = pod.Labels[domain.JobId]
	return newRunPod
}

func createPod() *v1.Pod {
	return &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util2.NewULID(),
			UID:       types.UID(util2.NewULID()),
			Namespace: "default",
		},
	}
}

func createService() *v1.Service {
	return &v1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util2.NewULID(),
			Namespace: "default",
		},
	}
}

func createIngress() *networking.Ingress {
	return &networking.Ingress{
		ObjectMeta: metav1.ObjectMeta{
			Name:      util2.NewULID(),
			Namespace: "default",
		},
	}
}

type FakeClientProvider struct {
	FakeClient *fake.Clientset
	users      []string
}

func (p *FakeClientProvider) ClientForUser(user string, groups []string) (kubernetes.Interface, error) {
	p.users = append(p.users, user)
	return p.FakeClient, nil
}

func (p *FakeClientProvider) Client() kubernetes.Interface {
	return p.FakeClient
}

func (p *FakeClientProvider) ClientConfig() *rest.Config {
	return nil
}
