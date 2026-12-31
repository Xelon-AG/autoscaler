/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package xelon

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	xelonsdk "github.com/Xelon-AG/xelon-sdk-go/xelon"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	apiv1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
	cactx "k8s.io/autoscaler/cluster-autoscaler/context"
	"k8s.io/autoscaler/cluster-autoscaler/processors/customresources"
	"k8s.io/autoscaler/cluster-autoscaler/processors/nodeinfosprovider"
	csisnapshot "k8s.io/autoscaler/cluster-autoscaler/simulator/csi/snapshot"
	drasnapshot "k8s.io/autoscaler/cluster-autoscaler/simulator/dynamicresources/snapshot"
	"k8s.io/autoscaler/cluster-autoscaler/simulator/framework"
	caerrors "k8s.io/autoscaler/cluster-autoscaler/utils/errors"
	kubeutil "k8s.io/autoscaler/cluster-autoscaler/utils/kubernetes"
	"k8s.io/autoscaler/cluster-autoscaler/utils/taints"
	testutil "k8s.io/autoscaler/cluster-autoscaler/utils/test"
)

func requireMembership(t *testing.T, provider *xelonCloudProvider, localID string, member bool) {
	t.Helper()
	group, err := provider.NodeGroupForNode(testNode(localID, toProviderID(localID)))
	require.NoError(t, err)
	if member {
		require.Same(t, provider.nodeGroup, group)
	} else {
		require.Nil(t, group)
	}
}

func requireUnknownMembership(t *testing.T, provider *xelonCloudProvider, localID string) {
	t.Helper()
	group, err := provider.NodeGroupForNode(testNode(localID, toProviderID(localID)))
	require.Error(t, err)
	require.Nil(t, group)
}

func expireMembership(group *NodeGroup) {
	group.membership.mu.Lock()
	defer group.membership.mu.Unlock()
	group.membership.expires = time.Time{}
}

func TestMembershipRequestCount(t *testing.T) {
	for _, workers := range []int{1, 5, 20} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			service := newFakeKubernetesService(deployedWorkers(workers))
			provider := testProvider(t, service, 1, 100)
			require.Equal(t, 1, service.getCalls)
			for range 3 {
				for i := 1; i <= workers; i++ {
					requireMembership(t, provider, fmt.Sprintf("vm-%d", i), true)
				}
				requireMembership(t, provider, "other-pool-worker", false)
				requireMembership(t, provider, "control-plane", false)
				group, err := provider.NodeGroupForNode(testNode("foreign", "aws://vm-1"))
				require.NoError(t, err)
				require.Nil(t, group)
				group, err = provider.NodeGroupForNode(testNode("invalid", "xelon://"))
				require.Error(t, err)
				require.Nil(t, group)
			}
			require.Equal(t, 1, service.getCalls)
			require.NoError(t, provider.Refresh())
			for range 3 {
				requireMembership(t, provider, "vm-1", true)
			}
			require.Equal(t, 2, service.getCalls)
			for range 2 {
				size, err := provider.nodeGroup.TargetSize()
				require.NoError(t, err)
				require.Equal(t, workers, size)
				instances, err := provider.nodeGroup.Nodes()
				require.NoError(t, err)
				require.Len(t, instances, workers)
			}
			require.Equal(t, 6, service.getCalls)
		})
	}
}

func TestMembershipExternalChangesAndExpiry(t *testing.T) {
	service := newFakeKubernetesService(deployedWorkers(2))
	provider := testProvider(t, service, 1, 5)
	// External removal and addition between observations. TargetSize and Nodes
	// remain live and must not also publish their independent observations.
	service.pool.Nodes = deployedWorkers(4)[1:] // vm-2, vm-3, vm-4
	size, err := provider.nodeGroup.TargetSize()
	require.NoError(t, err)
	require.Equal(t, 3, size)
	instances, err := provider.nodeGroup.Nodes()
	require.NoError(t, err)
	require.Len(t, instances, 3)
	require.Equal(t, "xelon://vm-3", instances[1].Id)
	requireMembership(t, provider, "vm-1", true)
	requireMembership(t, provider, "vm-3", false)
	require.Equal(t, 3, service.getCalls)
	require.NoError(t, provider.Refresh())
	requireMembership(t, provider, "vm-1", false)
	requireMembership(t, provider, "vm-3", true)
	require.Equal(t, 4, service.getCalls)
	service.pool.Nodes = deployedWorkers(1)
	expireMembership(provider.nodeGroup)
	requireMembership(t, provider, "vm-3", false)
	requireMembership(t, provider, "vm-1", true)
	require.Equal(t, 5, service.getCalls)
}

// The 1.36 cluster-state registry uses this live read after a restart to
// distinguish backend-confirmed provisioning from an arbitrary target gap.
func TestProviderConfirmedUpcomingNodesRemainsLive(t *testing.T) {
	service := newFakeKubernetesService(deployedWorkers(1))
	provider := testProvider(t, service, 1, 5)
	group := provider.nodeGroup
	service.pool.Nodes = append(service.pool.Nodes, xelonsdk.KubernetesClusterNode{ID: "worker-2", Status: workerStateCreated})
	upcoming, err := group.ProviderConfirmedUpcomingNodes()
	require.NoError(t, err)
	require.Equal(t, 1, upcoming)
	require.Equal(t, 2, service.getCalls)

	// An independent upcoming-capacity read must not publish membership.
	service.pool.Nodes[1].LocalVMID = "vm-2"
	service.pool.Nodes[1].Status = workerStateDeployed
	upcoming, err = group.ProviderConfirmedUpcomingNodes()
	require.NoError(t, err)
	require.Zero(t, upcoming)
	requireMembership(t, provider, "vm-2", false)
	require.Equal(t, 3, service.getCalls)

	service.pool.Nodes[1].LocalVMID = ""
	_, err = group.ProviderConfirmedUpcomingNodes()
	require.ErrorContains(t, err, "has no LocalVMID")
	_, err = group.TargetSize()
	require.ErrorContains(t, err, "has no LocalVMID")
	_, err = group.Nodes()
	require.ErrorContains(t, err, "has no LocalVMID")
	require.Equal(t, 6, service.getCalls)
	require.ErrorContains(t, provider.Refresh(), "has no LocalVMID")
	requireUnknownMembership(t, provider, "vm-1")
	service.pool.Nodes[1].LocalVMID = "vm-2"
	require.NoError(t, provider.Refresh())
	requireMembership(t, provider, "vm-2", true)
	require.Equal(t, 8, service.getCalls)
}

func TestMembershipRefreshFailureAndRecovery(t *testing.T) {
	for _, failure := range []struct {
		name string
		fail func(*fakeKubernetesService)
	}{
		{"HQ unavailable", func(s *fakeKubernetesService) { s.getErr = errors.New("unavailable") }},
		{"wrong pool", func(s *fakeKubernetesService) { s.pool.ID = "other" }},
		{"duplicate identity", func(s *fakeKubernetesService) { s.pool.Nodes[1].LocalVMID = s.pool.Nodes[0].LocalVMID }},
		{"unsupported state", func(s *fakeKubernetesService) { s.pool.Nodes[0].Status = "unknown" }},
		{"deployed without identity", func(s *fakeKubernetesService) { s.pool.Nodes[0].LocalVMID = "" }},
	} {
		t.Run(failure.name, func(t *testing.T) {
			service := newFakeKubernetesService(deployedWorkers(2))
			provider := testProvider(t, service, 1, 5)
			failure.fail(service)
			require.Error(t, provider.Refresh())
			for range 20 {
				requireUnknownMembership(t, provider, "vm-1")
				requireUnknownMembership(t, provider, "other-pool")
			}
			var wg sync.WaitGroup
			for range 20 {
				wg.Go(func() {
					if group, err := provider.NodeGroupForNode(testNode("worker", "xelon://vm-1")); group != nil || err == nil {
						t.Errorf("unavailable membership = %v, %v", group, err)
					}
				})
			}
			wg.Wait()
			require.Equal(t, 2, service.getCalls)
			group, err := provider.NodeGroupForNode(testNode("foreign", "aws://instance"))
			require.NoError(t, err)
			require.Nil(t, group)
			// An expired negative observation permits a single retry, including
			// when no subsequent main evaluation reaches Refresh.
			expireMembership(provider.nodeGroup)
			for range 20 {
				requireUnknownMembership(t, provider, "vm-1")
			}
			require.Equal(t, 3, service.getCalls)
			service.getErr = nil
			service.pool = xelonsdk.KubernetesClusterNodePool{ID: "pool", Nodes: deployedWorkers(1)}
			require.NoError(t, provider.Refresh())
			requireMembership(t, provider, "vm-1", true)
			requireMembership(t, provider, "vm-2", false)
			require.Equal(t, 4, service.getCalls)
		})
	}
}

// A read gate captures the backend response before waiting, so tests can model
// delayed responses to requests issued before a later observation or mutation.
type poolReadGate struct {
	started chan struct{}
	release chan struct{}
}

type controlledPoolService struct {
	*fakeKubernetesService
	gateMu sync.Mutex
	next   *poolReadGate
}

func (service *controlledPoolService) blockNextRead() *poolReadGate {
	service.gateMu.Lock()
	defer service.gateMu.Unlock()
	gate := &poolReadGate{started: make(chan struct{}), release: make(chan struct{})}
	service.next = gate
	return gate
}

func (service *controlledPoolService) GetNodePool(ctx context.Context, clusterID, poolID string) (*xelonsdk.KubernetesClusterNodePool, *xelonsdk.Response, error) {
	service.gateMu.Lock()
	gate := service.next
	service.next = nil
	service.gateMu.Unlock()
	pool, response, err := service.fakeKubernetesService.GetNodePool(ctx, clusterID, poolID)
	if gate != nil {
		close(gate.started)
		select {
		case <-gate.release:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
	return pool, response, err
}

func awaitResult[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for concurrent operation")
		var zero T
		return zero
	}
}

func TestConcurrentMembershipRetrieval(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(2))}
			provider := testProvider(t, service, 1, 5)
			expireMembership(provider.nodeGroup)
			if fail {
				service.getErr = errors.New("HQ unavailable")
			}
			gate := service.blockNextRead()
			var wg sync.WaitGroup
			for range 30 {
				wg.Go(func() {
					group, err := provider.NodeGroupForNode(testNode("worker", "xelon://vm-1"))
					if fail && (group != nil || err == nil) || !fail && (group == nil || err != nil) {
						t.Errorf("membership = %v, %v; failure=%t", group, err, fail)
					}
				})
			}
			awaitResult(t, gate.started)
			close(gate.release)
			wg.Wait()
			for range 20 {
				if fail {
					requireUnknownMembership(t, provider, "vm-1")
				} else {
					requireMembership(t, provider, "vm-1", true)
				}
			}
			require.Equal(t, 2, service.getCalls)
		})
	}
}

func TestOverlappingMembershipRefreshes(t *testing.T) {
	for _, olderFails := range []bool{false, true} {
		for _, newerFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("olderFails=%t/newerFails=%t", olderFails, newerFails), func(t *testing.T) {
				service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(2))}
				provider := testProvider(t, service, 1, 5)
				if olderFails {
					service.getErr = errors.New("older failed read")
				}
				gate := service.blockNextRead()
				oldResult := make(chan error, 1)
				go func() { oldResult <- provider.Refresh() }()
				awaitResult(t, gate.started)
				service.mu.Lock()
				service.pool.Nodes = deployedWorkers(1)
				service.getErr = nil
				if newerFails {
					service.getErr = errors.New("newer failed read")
				}
				service.mu.Unlock()
				newErr := provider.Refresh()
				require.Equal(t, newerFails, newErr != nil)
				close(gate.release)
				oldErr := awaitResult(t, oldResult)
				require.Equal(t, olderFails || newerFails, oldErr != nil)
				if newerFails {
					requireUnknownMembership(t, provider, "vm-2")
				} else {
					requireMembership(t, provider, "vm-2", false)
					requireMembership(t, provider, "vm-1", true)
				}
				require.Equal(t, 3, service.getCalls)
			})
		}
	}
}

func TestRefreshSupersededByPreflight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(2))}
		provider := testProvider(t, service, 1, 2)
		refreshGate := service.blockNextRead()
		refreshResult := make(chan error, 1)
		go func() { refreshResult <- provider.Refresh() }()
		awaitResult(t, refreshGate.started)

		preflightGate := service.blockNextRead()
		mutationResult := make(chan error, 1)
		go func() { mutationResult <- provider.nodeGroup.IncreaseSize(1) }()
		awaitResult(t, preflightGate.started)

		// The initial observation is still fresh, but neither overlapping
		// retrieval has published. Refresh must report its supersession.
		close(refreshGate.release)
		refreshErr := awaitResult(t, refreshResult)
		requireMembership(t, provider, "vm-1", true)
		close(preflightGate.release)
		require.ErrorContains(t, awaitResult(t, mutationResult), "maximum is 2")
		require.ErrorIs(t, refreshErr, errMembershipSuperseded)
		require.Equal(t, 3, service.getCalls)
		require.Zero(t, service.createCalls)
	})
}

func TestSupersededMembershipRead(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("oldReadFails=%t", fail), func(t *testing.T) {
			service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(2))}
			provider := testProvider(t, service, 1, 3)
			expireMembership(provider.nodeGroup)
			if fail {
				service.getErr = errors.New("old read failed")
			}
			gate := service.blockNextRead()
			result := make(chan error, 1)
			go func() {
				group, err := provider.NodeGroupForNode(testNode("worker", "xelon://vm-2"))
				if group != nil {
					err = fmt.Errorf("superseded read returned old membership")
				}
				result <- err
			}()
			awaitResult(t, gate.started)
			service.mu.Lock()
			service.getErr = nil
			service.pool.Nodes = deployedWorkers(1)
			service.mu.Unlock()
			require.NoError(t, provider.Refresh())
			requireMembership(t, provider, "vm-2", false)
			close(gate.release)
			require.NoError(t, awaitResult(t, result))
			require.Equal(t, 3, service.getCalls)
		})
	}
}

func TestMembershipAfterMutations(t *testing.T) {
	for _, lostResponse := range []bool{false, true} {
		t.Run(fmt.Sprintf("lostResponse=%t", lostResponse), func(t *testing.T) {
			service := newFakeKubernetesService(deployedWorkers(2))
			provider := testProvider(t, service, 1, 3)
			var writeErr error
			if lostResponse {
				writeErr = errors.New("response lost")
			}
			service.create = func(s *fakeKubernetesService) error {
				s.pool.Nodes = deployedWorkers(3)
				return writeErr
			}
			require.NoError(t, provider.nodeGroup.IncreaseSize(1))
			requireMembership(t, provider, "vm-3", true)
			require.Equal(t, 1, service.createCalls)
			require.Equal(t, 3, service.getCalls)
			// HQ replaced the worker ID for this LocalVMID after the last
			// observation. Deletion must use the live preflight's exact ID.
			service.pool.Nodes[1].ID = "replacement-worker"
			service.delete = func(s *fakeKubernetesService, workerID string) error {
				s.removeWorker(workerID)
				return writeErr
			}
			require.NoError(t, provider.nodeGroup.DeleteNodes([]*apiv1.Node{testNode("not-the-worker-id", "xelon://vm-2")}))
			requireMembership(t, provider, "vm-2", false)
			requireMembership(t, provider, "vm-3", true)
			require.Equal(t, []string{"replacement-worker"}, service.deleteIDs)
			require.Equal(t, 5, service.getCalls)
		})
	}
}

func TestMembershipWhileWorkerAcquiresIdentity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(1))}
		provider := testProvider(t, service, 1, 3)
		service.create = func(s *fakeKubernetesService) error {
			s.pool.Nodes = append(s.pool.Nodes, xelonsdk.KubernetesClusterNode{ID: "worker-2", Status: workerStateCreated})
			return nil
		}
		require.NoError(t, provider.nodeGroup.IncreaseSize(1))
		requireMembership(t, provider, "vm-1", true)
		require.Equal(t, 3, service.getCalls)

		// Concurrent misses share a live observation even when the worker
		// has yet to acquire its identity.
		gate := service.blockNextRead()
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				group, err := provider.NodeGroupForNode(testNode("foreign", "xelon://not-in-pool"))
				if err != nil || group != nil {
					t.Errorf("membership = %v, %v; want nil, nil", group, err)
				}
			})
		}
		awaitResult(t, gate.started)
		synctest.Wait()
		close(gate.release)
		wg.Wait()
		require.Equal(t, 4, service.getCalls)

		service.pool.Nodes[1].LocalVMID = "vm-2"
		requireMembership(t, provider, "vm-2", true)
		requireMembership(t, provider, "vm-1", true)
		requireMembership(t, provider, "not-in-pool", false)
		require.Equal(t, 5, service.getCalls)
	})
}

func TestConfirmedIdentitylessWorkerInvalidatesConflictingObservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(1))}
		provider := testProvider(t, service, 1, 3)
		group := provider.nodeGroup
		pending := &pendingMutation{kind: mutationAdd, baselineIDs: map[string]struct{}{"worker-1": {}}, expectedTarget: 2}
		group.pending = pending
		service.pool.Nodes = append(service.pool.Nodes, xelonsdk.KubernetesClusterNode{ID: "worker-2", Status: workerStateCreated})
		gate := service.blockNextRead()
		result := make(chan error, 1)
		ctx, cancel := context.WithTimeout(context.Background(), group.reconciliationTimeout)
		defer cancel()
		go func() { result <- group.reconcile(ctx, pending, nil) }()
		awaitResult(t, gate.started)

		// An overlapping GET reports the original worker set. The known
		// LocalVMIDs agree, but this observation misses the identityless add.
		service.mu.Lock()
		service.pool.Nodes = deployedWorkers(1)
		service.mu.Unlock()
		require.NoError(t, provider.Refresh())
		close(gate.release)
		require.NoError(t, awaitResult(t, result))
		service.pool.Nodes = deployedWorkers(2)
		requireMembership(t, provider, "vm-2", true)
		require.Equal(t, 4, service.getCalls)
	})
}

func TestMembershipAfterRejectedPreflight(t *testing.T) {
	service := newFakeKubernetesService(deployedWorkers(2))
	provider := testProvider(t, service, 1, 3)
	service.pool.Nodes = deployedWorkers(3)
	require.ErrorContains(t, provider.nodeGroup.IncreaseSize(1), "maximum is 3")
	requireMembership(t, provider, "vm-3", true)
	require.Equal(t, 2, service.getCalls)
	service.pool.Nodes = service.pool.Nodes[1:]
	require.ErrorContains(t, provider.nodeGroup.DeleteNodes([]*apiv1.Node{testNode("removed", "xelon://vm-1")}), "has no worker")
	requireMembership(t, provider, "vm-1", false)
	service.getErr = errors.New("HQ unavailable")
	require.Error(t, provider.nodeGroup.IncreaseSize(1))
	requireUnknownMembership(t, provider, "vm-2")
	require.Equal(t, 4, service.getCalls)
	require.Zero(t, service.createCalls)
	require.Empty(t, service.deleteIDs)
}

func TestMembershipWithPendingMutation(t *testing.T) {
	service := newFakeKubernetesService(deployedWorkers(2))
	provider := testProvider(t, service, 1, 3)
	group := provider.nodeGroup
	group.pollInterval = time.Millisecond
	group.reconciliationTimeout = 5 * time.Millisecond
	service.create = func(*fakeKubernetesService) error { return errors.New("lost response") }
	require.ErrorContains(t, group.IncreaseSize(1), "remains ambiguous")
	require.NotNil(t, group.pending)
	requireMembership(t, provider, "vm-3", false) // live retrieval after invalidation
	require.ErrorContains(t, group.IncreaseSize(1), "unresolved add mutation")
	require.Equal(t, 1, service.createCalls)
	service.pool.Nodes = deployedWorkers(3)
	// Resolving the pending write still requires the exact matching worker
	// set. The next requested increase is rejected at its own live preflight.
	require.ErrorContains(t, group.IncreaseSize(1), "maximum is 3")
	require.Nil(t, group.pending)
	requireMembership(t, provider, "vm-3", true)
	require.Equal(t, 1, service.createCalls)
}

func TestReconciliationMembershipClassification(t *testing.T) {
	for _, invalidStatus := range []string{workerStateDeployed, "Unknown"} {
		t.Run(invalidStatus, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				service := newFakeKubernetesService(deployedWorkers(1))
				provider := testProvider(t, service, 1, 3)
				group := provider.nodeGroup
				group.pollInterval = time.Millisecond
				group.reconciliationTimeout = 5 * time.Millisecond
				service.create = func(s *fakeKubernetesService) error {
					s.pool.Nodes = append(s.pool.Nodes, xelonsdk.KubernetesClusterNode{ID: "worker-2", Status: invalidStatus})
					return nil
				}

				// The expected worker ID exists, but its classification is
				// invalid. Neither reconciliation path can confirm the add.
				require.ErrorContains(t, group.IncreaseSize(1), "remains ambiguous")
				require.NotNil(t, group.pending)
				requireUnknownMembership(t, provider, "vm-1")
				require.ErrorContains(t, group.resolvePending(), "unresolved add mutation")
				require.NotNil(t, group.pending)
				requireUnknownMembership(t, provider, "vm-1")

				// Created without LocalVMID is a publicly valid observation.
				service.pool.Nodes[1].Status = workerStateCreated
				require.NoError(t, group.resolvePending())
				require.Nil(t, group.pending)
				gets := service.getCalls
				requireMembership(t, provider, "vm-1", true)
				require.Equal(t, gets, service.getCalls)
				requireMembership(t, provider, "vm-2", false)
				require.Equal(t, gets+1, service.getCalls)
				require.Equal(t, 1, service.createCalls)
			})
		})
	}
}

func TestMembershipWithPendingDeletion(t *testing.T) {
	service := newFakeKubernetesService(deployedWorkers(3))
	provider := testProvider(t, service, 2, 5)
	group := provider.nodeGroup
	group.pollInterval = time.Millisecond
	group.reconciliationTimeout = 5 * time.Millisecond
	service.delete = func(*fakeKubernetesService, string) error { return errors.New("lost response") }
	node := testNode("worker", "xelon://vm-2")
	require.ErrorContains(t, group.DeleteNodes([]*apiv1.Node{node}), "remains ambiguous")
	// The target size decreased, but an unrelated worker disappeared. Pending
	// deletion must not be resolved from target size or membership alone.
	service.pool.Nodes = deployedWorkers(2)
	require.ErrorContains(t, group.DeleteNodes([]*apiv1.Node{node}), "unresolved delete mutation")
	requireMembership(t, provider, "vm-2", true)
	requireMembership(t, provider, "vm-3", false)
	require.Equal(t, []string{"worker-2"}, service.deleteIDs)
	// The exact expected worker set is now observed. A subsequent deletion is
	// refused because the pool is already at its minimum.
	workers := deployedWorkers(3)
	service.pool.Nodes = []xelonsdk.KubernetesClusterNode{workers[0], workers[2]}
	require.ErrorContains(t, group.DeleteNodes([]*apiv1.Node{node}), "minimum is 2")
	require.Nil(t, group.pending)
	requireMembership(t, provider, "vm-2", false)
	requireMembership(t, provider, "vm-3", true)
	require.Equal(t, []string{"worker-2"}, service.deleteIDs)
}

func TestSlowRefreshCannotOverwriteMutation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("oldRefreshFails=%t", fail), func(t *testing.T) {
			service := &controlledPoolService{fakeKubernetesService: newFakeKubernetesService(deployedWorkers(2))}
			provider := testProvider(t, service, 1, 3)
			if fail {
				service.getErr = errors.New("old refresh failed")
			}
			gate := service.blockNextRead()
			refreshResult := make(chan error, 1)
			go func() { refreshResult <- provider.Refresh() }()
			awaitResult(t, gate.started)
			service.mu.Lock()
			service.getErr = nil
			service.delete = func(s *fakeKubernetesService, workerID string) error {
				s.removeWorker(workerID)
				return nil
			}
			service.mu.Unlock()
			mutationResult := make(chan error, 1)
			go func() {
				mutationResult <- provider.nodeGroup.DeleteNodes([]*apiv1.Node{testNode("worker", "xelon://vm-2")})
			}()
			require.NoError(t, awaitResult(t, mutationResult))
			requireMembership(t, provider, "vm-2", false)
			close(gate.release)
			_ = awaitResult(t, refreshResult)
			requireMembership(t, provider, "vm-2", false)
			requireMembership(t, provider, "vm-1", true)
			require.Equal(t, []string{"worker-2"}, service.deleteIDs)
			require.Equal(t, 4, service.getCalls)
		})
	}
}

// Hold a write response and a reconciliation response separately to emulate
// asynchronous upstream deletion while the next main evaluation is running.
type controlledDeletionService struct {
	*controlledPoolService
	writeDone, releaseWrite chan struct{}
	reconciliation          chan *poolReadGate
}

func (service *controlledDeletionService) DeleteNode(ctx context.Context, clusterID, workerID string) (*xelonsdk.Response, error) {
	response, err := service.fakeKubernetesService.DeleteNode(ctx, clusterID, workerID)
	close(service.writeDone)
	<-service.releaseWrite
	service.reconciliation <- service.blockNextRead()
	return response, err
}

func TestMembershipDuringAsynchronousDeletion(t *testing.T) {
	for _, externalChange := range []bool{false, true} {
		t.Run(fmt.Sprintf("externalChange=%t", externalChange), func(t *testing.T) {
			base := newFakeKubernetesService(deployedWorkers(2))
			base.delete = func(s *fakeKubernetesService, workerID string) error { s.removeWorker(workerID); return nil }
			service := &controlledDeletionService{
				controlledPoolService: &controlledPoolService{fakeKubernetesService: base},
				writeDone:             make(chan struct{}), releaseWrite: make(chan struct{}), reconciliation: make(chan *poolReadGate, 1),
			}
			provider := testProvider(t, service, 1, 3)
			mutationResult := make(chan error, 1)
			go func() {
				mutationResult <- provider.nodeGroup.DeleteNodes([]*apiv1.Node{testNode("worker", "xelon://vm-2")})
			}()
			awaitResult(t, service.writeDone)
			requireUnknownMembership(t, provider, "vm-2")
			require.ErrorIs(t, provider.Refresh(), errMembershipWriting)
			close(service.releaseWrite)
			// Wait for the reconciliation read to be in flight, then perform a live
			// membership retrieval independently of the mutation's reconciliation.
			gate := awaitResult(t, service.reconciliation)
			awaitResult(t, gate.started)
			membershipResult := make(chan error, 1)
			go func() {
				group, err := provider.NodeGroupForNode(testNode("worker", "xelon://vm-2"))
				if group != nil && err == nil {
					err = fmt.Errorf("deleted worker still belongs to pool")
				}
				membershipResult <- err
			}()
			require.NoError(t, awaitResult(t, membershipResult))
			if externalChange {
				base.mu.Lock()
				base.pool.Nodes = append(base.pool.Nodes, deployedWorkers(3)[2])
				base.mu.Unlock()
			}
			require.NoError(t, provider.Refresh())
			close(gate.release)
			require.NoError(t, awaitResult(t, mutationResult))
			requireMembership(t, provider, "vm-2", false)
			requireMembership(t, provider, "vm-1", true)
			require.Equal(t, []string{"worker-2"}, base.deleteIDs)
			requireMembership(t, provider, "vm-3", externalChange)
			wantGETs := 6
			if externalChange {
				// The overlapping refresh and the confirmed result disagree. A
				// single live retrieval must resolve the conflicting observations.
				wantGETs++
			}
			require.Equal(t, wantGETs, base.getCalls)
		})
	}
}

// A previously computed DRA template is used by the real upstream readiness
// processor before the next Refresh. Xelon does not supply a CSI template.
type readinessTemplate struct {
	info *framework.NodeInfo
}

func (template readinessTemplate) Process(*cactx.AutoscalingContext, []*apiv1.Node, []*appsv1.DaemonSet, taints.TaintConfig, time.Time) (map[string]*framework.NodeInfo, caerrors.AutoscalerError) {
	return map[string]*framework.NodeInfo{"pool": template.info}, nil
}

func (readinessTemplate) CleanUp() {}

func TestMembershipPreRefreshReadiness(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const scanInterval = 2 * time.Second
		service := newFakeKubernetesService(deployedWorkers(1))
		provider, err := newXelonCloudProvider(service, &Config{ClusterID: "cluster"}, "pool", 1, 5, cloudprovider.NewResourceLimiter(nil, nil), scanInterval)
		require.NoError(t, err)
		worker := testutil.BuildTestNode("existing", 1000, 1000)
		worker.Spec.ProviderID = "xelon://vm-1"
		joined := testutil.BuildTestNode("joined", 1000, 1000)
		joined.Spec.ProviderID = "xelon://vm-2"
		for _, n := range []*apiv1.Node{worker, joined} {
			testutil.SetNodeReadyState(n, true, time.Now())
		}
		nodes := []*apiv1.Node{worker, joined}
		slice := &resourceapi.ResourceSlice{Spec: resourceapi.ResourceSliceSpec{
			Driver: "example.com/dra", Pool: resourceapi.ResourcePool{Name: "complete", ResourceSliceCount: 1},
		}}
		registry := nodeinfosprovider.NewTemplateNodeInfoRegistry(readinessTemplate{framework.NewNodeInfo(worker, []*resourceapi.ResourceSlice{slice})})
		ctx := &cactx.AutoscalingContext{CloudProvider: provider, TemplateNodeInfoRegistry: registry}
		require.Nil(t, registry.Recompute(ctx, nodes, nil, taints.TaintConfig{}, time.Now()))
		dra := drasnapshot.NewSnapshot(nil, map[string][]*resourceapi.ResourceSlice{worker.Name: {slice}}, nil, nil)
		csi := csisnapshot.NewSnapshot(nil)
		processor := customresources.NewDefaultCustomResourcesProcessor(true, true)
		checkReadiness := func(readyCount int, joinedReady bool) {
			t.Helper()
			all, ready := processor.FilterOutNodesWithUnreadyResources(ctx, nodes, nodes, dra, csi)
			require.Len(t, ready, readyCount)
			readiness, err := kubeutil.GetNodeReadiness(all[1])
			require.NoError(t, err)
			require.Equal(t, joinedReady, readiness.Ready)
			if !joinedReady {
				require.Equal(t, kubeutil.ResourceUnready, readiness.Reason)
			}
		}
		checkReadiness(2, true) // constructor; vm-2 is still outside this pool
		require.Equal(t, 1, service.getCalls)
		service.pool.Nodes = deployedWorkers(2)
		time.Sleep(scanInterval - time.Nanosecond)
		// An event-triggered evaluation can use the previous membership before
		// Refresh. The joined worker can miss the DRA check during that pass.
		checkReadiness(2, true)
		require.Equal(t, 1, service.getCalls)
		time.Sleep(time.Nanosecond)
		// At the configured scan boundary the first pre-refresh lookup must
		// fetch current membership. Both processors reuse that observation.
		checkReadiness(1, false)
		require.Equal(t, 2, service.getCalls)
		// A successful Refresh can also replace a still-fresh observation of
		// membership. A previously filtered node list is not retroactively fixed.
		service.pool.Nodes = deployedWorkers(1)
		checkReadiness(1, false)
		require.NoError(t, provider.Refresh())
		checkReadiness(2, true)
		require.Equal(t, 3, service.getCalls)
		// CSI invokes membership too, but cannot impose a driver readiness
		// requirement because Xelon TemplateNodeInfo returns ErrNotImplemented.
		service.pool.Nodes = deployedWorkers(2)
		require.NoError(t, provider.Refresh())
		csiProcessor := &customresources.CSICustomResourcesProcessor{}
		_, ready := csiProcessor.FilterOutNodesWithUnreadyResources(ctx, nodes, nodes, nil, csi)
		require.Len(t, ready, 2)
		require.Equal(t, 4, service.getCalls)
	})
}
