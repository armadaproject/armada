package leaderelection

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	v1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/pointer"

	"github.com/armadaproject/armada/internal/common/armadacontext"
	schedulermocks "github.com/armadaproject/armada/internal/scheduler/mocks"
)

const (
	lockName      = "armada-test-lock"
	lockNamespace = "armada-test-namespace"
	podName       = "armada-test-pod"
	otherPodName  = "armada-test-pod-2"
)

type State int64

const (
	NotLeader State = iota
	Leader
)

func TestK8sLeaderController_BecomingLeader(t *testing.T) {
	tests := map[string]struct {
		states         []State // states to be returned from the server.
		expectedStates []State // state transitions observed by the client
	}{
		"Always Leader": {
			states:         []State{Leader, Leader, Leader},
			expectedStates: []State{Leader},
		},
		"Become Leader after some time": {
			states:         []State{NotLeader, NotLeader, NotLeader, Leader},
			expectedStates: []State{Leader},
		},
		"Lose Leader": {
			states:         []State{Leader, Leader, NotLeader},
			expectedStates: []State{Leader, NotLeader},
		},
		"Flip Flopping": {
			states:         []State{Leader, NotLeader, Leader, NotLeader, Leader, NotLeader},
			expectedStates: []State{Leader, NotLeader, Leader, NotLeader, Leader, NotLeader},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctrl := gomock.NewController(t)
				client := schedulermocks.NewMockLeasesGetter(ctrl)
				leaseInterface := schedulermocks.NewMockLeaseInterface(ctrl)
				client.EXPECT().Leases(lockNamespace).Return(leaseInterface).AnyTimes()

				var lease atomic.Pointer[v1.Lease]
				lease.Store(&v1.Lease{})
				leaseInterface.EXPECT().Get(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(context.Context, string, metav1.GetOptions) (*v1.Lease, error) {
						return lease.Load().DeepCopy(), nil
					}).AnyTimes()
				leaseInterface.EXPECT().Update(gomock.Any(), gomock.Any(), gomock.Any()).
					DoAndReturn(func(context.Context, *v1.Lease, metav1.UpdateOptions) (*v1.Lease, error) {
						return lease.Load().DeepCopy(), nil
					}).AnyTimes()

				controller := NewKubernetesLeaderController(testLeaderConfig(), client)
				listener := newTestLeaseListener(controller)
				controller.RegisterListener(listener)
				ctx, cancel := armadacontext.WithTimeout(armadacontext.Background(), 20*time.Second)
				updatesDone := make(chan struct{})
				go func() {
					defer close(updatesDone)
					for _, state := range tc.states {
						holder := otherPodName
						if state == Leader {
							holder = podName
						}
						lease.Store(&v1.Lease{Spec: v1.LeaseSpec{
							HolderIdentity:       pointer.String(holder),
							LeaseDurationSeconds: pointer.Int32(1),
						}})
						select {
						case <-ctx.Done():
							return
						case <-time.After(2 * time.Second):
							// Give the elector virtual time to observe each lease.
						}
					}
				}()
				controllerDone := make(chan error, 1)
				go func() { controllerDone <- controller.Run(ctx) }()
				defer func() {
					cancel()
					assert.ErrorIs(t, <-controllerDone, context.Canceled)
					<-updatesDone
				}()

				for _, state := range tc.expectedStates {
					select {
					case observation := <-listener.observations:
						assert.Equal(t, state == Leader, observation.token.leader)
						assert.Equal(t, state == Leader, observation.valid)
					case <-ctx.Done():
						t.Fatal("timed out waiting for a leadership transition")
					}
				}
				synctest.Wait()
				require.Empty(t, listener.observations)
			})
		})
	}
}

func testLeaderConfig() Config {
	return Config{
		LeaseLockName:      lockName,
		LeaseLockNamespace: lockNamespace,
		LeaseDuration:      100 * time.Millisecond,
		RenewDeadline:      90 * time.Millisecond,
		RetryPeriod:        10 * time.Millisecond,
		PodName:            podName,
	}
}

type leaseObservation struct {
	token LeaderToken
	valid bool
}

type testLeaseListener struct {
	controller   LeaderController
	observations chan leaseObservation
}

func newTestLeaseListener(controller LeaderController) *testLeaseListener {
	return &testLeaseListener{controller: controller, observations: make(chan leaseObservation, 32)}
}

func (l *testLeaseListener) onStartedLeading(_ *armadacontext.Context) {
	l.observe()
}

func (l *testLeaseListener) onStoppedLeading() {
	l.observe()
}

func (l *testLeaseListener) observe() {
	token := l.controller.GetToken()
	l.observations <- leaseObservation{token: token, valid: l.controller.ValidateToken(token)}
}
