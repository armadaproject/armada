package reporter

import (
	"context"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/gogo/protobuf/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sTypes "k8s.io/apimachinery/pkg/types"

	"github.com/armadaproject/armada/internal/common/constants"
	"github.com/armadaproject/armada/internal/common/util"
	"github.com/armadaproject/armada/internal/executor/categorizer"
	"github.com/armadaproject/armada/internal/executor/domain"
	"github.com/armadaproject/armada/pkg/executorapi"
)

func TestSendEvents_MakesNoCallToClient_IfNoEventsToSend(t *testing.T) {
	eventSender, fakeExecutorApiClient := setup()

	err := eventSender.SendEvents([]EventMessage{})
	assert.NoError(t, err)
	assert.Equal(t, 0, fakeExecutorApiClient.GetNumberOfReportEventCalls())
}

func TestSendEvents_LimitsMessageSize(t *testing.T) {
	maxMessageSize := 1024
	eventSender, fakeExecutorApiClient := setupWithMaxMessageSize(maxMessageSize)
	messages := generateEventMessages(t, 100)
	expectedRunIds := make([]string, 0, len(messages))
	for _, message := range messages {
		expectedRunIds = append(expectedRunIds, message.JobRunId)
	}

	require.NoError(t, eventSender.SendEvents(messages))

	numberOfApiCalls := fakeExecutorApiClient.GetNumberOfReportEventCalls()
	require.Greater(t, numberOfApiCalls, 1)
	var reportedRunIds []string
	for i := 0; i < numberOfApiCalls; i++ {
		sentMessage := fakeExecutorApiClient.GetReportedEvents(i)
		assert.Less(t, proto.Size(sentMessage), maxMessageSize)
		for _, sequence := range sentMessage.Events {
			for _, event := range sequence.Events {
				reportedRunIds = append(reportedRunIds, event.GetJobRunRunning().GetRunId())
			}
		}
	}
	assert.ElementsMatch(t, expectedRunIds, reportedRunIds)
}

func generateEventMessages(t *testing.T, count int) []EventMessage {
	result := make([]EventMessage, 0, count)

	for i := 0; i < count; i++ {
		pod := makeTestPod(v1.PodRunning)
		event, err := CreateEventForCurrentState(pod, "cluster-1", categorizer.ClassifyResult{}, "", nil)
		require.NoError(t, err)
		result = append(result, EventMessage{Event: event, JobRunId: pod.Labels[domain.JobRunId]})
	}
	return result
}

func setupWithMaxMessageSize(maxMessageSize int) (EventSender, *fakeExecutorApiClient) {
	fakeExecutorApiClient := newFakeExecutorApiClient()
	eventSender := NewExecutorApiEventSender(fakeExecutorApiClient, maxMessageSize)
	return eventSender, fakeExecutorApiClient
}

func setup() (EventSender, *fakeExecutorApiClient) {
	return setupWithMaxMessageSize(4 * 1024 * 1024)
}

type fakeExecutorApiClient struct {
	reportedEvents []*executorapi.EventList
}

func newFakeExecutorApiClient() *fakeExecutorApiClient {
	return &fakeExecutorApiClient{
		reportedEvents: []*executorapi.EventList{},
	}
}

func (fakeClient *fakeExecutorApiClient) LeaseJobRuns(_ context.Context, opts ...grpc.CallOption) (executorapi.ExecutorApi_LeaseJobRunsClient, error) {
	// Not implemented
	return nil, nil
}

// Reports job run events to the scheduler
func (fakeClient *fakeExecutorApiClient) ReportEvents(_ context.Context, in *executorapi.EventList, opts ...grpc.CallOption) (*types.Empty, error) {
	fakeClient.reportedEvents = append(fakeClient.reportedEvents, in)
	return nil, nil
}

func (fakeClient *fakeExecutorApiClient) GetNumberOfReportEventCalls() int {
	return len(fakeClient.reportedEvents)
}

func (fakeClient *fakeExecutorApiClient) GetReportedEvents(callIndex int) *executorapi.EventList {
	return fakeClient.reportedEvents[callIndex]
}

func makeTestPod(phase v1.PodPhase) *v1.Pod {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				domain.JobId:    util.ULID().String(),
				domain.Queue:    "queue-id-1",
				domain.JobRunId: uuid.New().String(),
			},
			Annotations: map[string]string{
				domain.JobSetId:          "job-set-id-1",
				constants.PoolAnnotation: "test-pool",
			},
			CreationTimestamp: metav1.Time{Time: time.Now().Add(-10 * time.Minute)},
			UID:               k8sTypes.UID(util.NewULID()),
		},
		Spec: v1.PodSpec{
			NodeName: "node1",
		},
		Status: v1.PodStatus{
			Phase: phase,
		},
	}
	return pod
}
