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

package core

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/Xelon-AG/xelon-sdk-go/xelon"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	resourceapi "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/util/feature"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider/xelon"
	"k8s.io/autoscaler/cluster-autoscaler/config"
	"k8s.io/autoscaler/cluster-autoscaler/config/flags"
	cactx "k8s.io/autoscaler/cluster-autoscaler/context"
	coreopts "k8s.io/autoscaler/cluster-autoscaler/core/options"
	"k8s.io/autoscaler/cluster-autoscaler/core/podlistprocessor"
	coretest "k8s.io/autoscaler/cluster-autoscaler/core/test"
	"k8s.io/autoscaler/cluster-autoscaler/observers/loopstart"
	"k8s.io/autoscaler/cluster-autoscaler/processors"
	"k8s.io/autoscaler/cluster-autoscaler/processors/nodeinfosprovider"
	"k8s.io/autoscaler/cluster-autoscaler/processors/scaledowncandidates"
	"k8s.io/autoscaler/cluster-autoscaler/processors/status"
	"k8s.io/autoscaler/cluster-autoscaler/resourcequotas"
	"k8s.io/autoscaler/cluster-autoscaler/simulator/drainability/rules"
	draprovider "k8s.io/autoscaler/cluster-autoscaler/simulator/dynamicresources/provider"
	"k8s.io/autoscaler/cluster-autoscaler/simulator/options"
	"k8s.io/autoscaler/cluster-autoscaler/simulator/scheduling"
	kubeutil "k8s.io/autoscaler/cluster-autoscaler/utils/kubernetes"
	testutil "k8s.io/autoscaler/cluster-autoscaler/utils/test"
	featuretesting "k8s.io/component-base/featuregate/testing"
	"k8s.io/kubernetes/pkg/features"
)

type membershipCallCounts struct {
	refresh, targetSize, nodes, membership, beforeRefresh int
}

type membershipCounts struct {
	mu    sync.Mutex
	calls membershipCallCounts
}

func (c *membershipCounts) record(method string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch method {
	case "Refresh":
		c.calls.refresh++
	case "TargetSize":
		c.calls.targetSize++
	case "Nodes":
		c.calls.nodes++
	case "NodeGroupForNode":
		c.calls.membership++
		if c.calls.refresh == 0 {
			c.calls.beforeRefresh++
		}
	}
}

func (c *membershipCounts) reset() membershipCallCounts {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.calls
	c.calls = membershipCallCounts{}
	return old
}

type membershipCountingProvider struct {
	cloudprovider.CloudProvider
	group  *membershipCountingGroup
	counts *membershipCounts
}

func (p *membershipCountingProvider) Refresh() error {
	p.counts.record("Refresh")
	return p.CloudProvider.Refresh()
}
func (p *membershipCountingProvider) NodeGroups() []cloudprovider.NodeGroup {
	return []cloudprovider.NodeGroup{p.group}
}
func (p *membershipCountingProvider) NodeGroupForNode(n *v1.Node) (cloudprovider.NodeGroup, error) {
	g, err := p.CloudProvider.NodeGroupForNode(n)
	if strings.HasPrefix(n.Spec.ProviderID, "xelon://") {
		p.counts.record("NodeGroupForNode")
	}
	if err != nil || g == nil {
		return nil, err
	}
	return p.group, nil
}

type membershipCountingGroup struct {
	cloudprovider.NodeGroup
	counts *membershipCounts
}

func (g *membershipCountingGroup) Nodes() ([]cloudprovider.Instance, error) {
	g.counts.record("Nodes")
	return g.NodeGroup.Nodes()
}
func (g *membershipCountingGroup) TargetSize() (int, error) {
	g.counts.record("TargetSize")
	return g.NodeGroup.TargetSize()
}

func TestXelonMembershipRunOnceRequests(t *testing.T) {
	for _, tc := range []struct {
		workers             int
		busy                bool
		foreignControlPlane bool
	}{
		{1, true, false}, {1, false, false},
		{5, true, false}, {5, false, false},
		{20, true, false}, {20, false, false},
		{5, true, true},
	} {
		workers, busy := tc.workers, tc.busy
		t.Run(fmt.Sprintf("workers=%d/busy=%t/foreign-control-plane=%t", workers, busy, tc.foreignControlPlane), func(t *testing.T) {
			now := time.Now()
			var nodes []*v1.Node
			var pods []*v1.Pod
			pool := sdk.KubernetesClusterNodePool{ID: "pool"}
			for i := 0; i <= workers; i++ {
				name := fmt.Sprintf("node-%d", i)
				node := testutil.BuildTestNode(name, 2000, 2000)
				node.Spec.ProviderID = fmt.Sprintf("xelon://vm-%d", i)
				node.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
				testutil.SetNodeReadyState(node, true, now.Add(-time.Hour))
				if i == 0 {
					if tc.foreignControlPlane {
						node.Spec.ProviderID = "aws://control-plane"
					}
					node.Labels["node-role.kubernetes.io/control-plane"] = ""
					node.Spec.Taints = []v1.Taint{{Key: "node-role.kubernetes.io/control-plane", Effect: v1.TaintEffectNoSchedule}}
				} else {
					pool.Nodes = append(pool.Nodes, sdk.KubernetesClusterNode{ID: fmt.Sprintf("worker-%d", i), LocalVMID: fmt.Sprintf("vm-%d", i), Status: "Deployed"})
					if busy {
						pod := testutil.BuildTestPod(fmt.Sprintf("pod-%d", i), 1500, 100)
						pod.Spec.NodeName = name
						pods = append(pods, pod)
					}
				}
				nodes = append(nodes, node)
			}
			var gets atomic.Int64
			var status atomic.Int64
			status.Store(http.StatusOK)
			var invalid atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != "/api/v2/kubernetes/cluster/pools/pool" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				gets.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if code := int(status.Load()); code != http.StatusOK {
					w.WriteHeader(code)
					return
				}
				responsePool := pool
				if invalid.Load() {
					responsePool.ID = "wrong-pool"
				}
				if err := json.NewEncoder(w).Encode(responsePool); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()
			t.Setenv("XELON_BASE_URL", server.URL+"/api/v2/")
			t.Setenv("XELON_CLIENT_ID", "client")
			t.Setenv("XELON_KUBERNETES_CLUSTER_ID", "cluster")
			t.Setenv("XELON_TOKEN", "token")
			opts := flags.AutoscalingOptions()
			opts.CloudProviderName = "xelon"
			opts.MaxScaleDownParallelism = 1
			opts.MaxNodesPerScaleUp = 1
			opts.ScaleUpFromZero = false
			opts.ForceDeleteLongUnregisteredNodes = false
			opts.ForceDeleteFailedNodes = false
			opts.NodeGroupDefaults.MaxNodeProvisionTime = 15 * time.Minute
			opts.WriteStatusConfigMap = false
			raw := xelon.BuildXelon(&coreopts.AutoscalerOptions{AutoscalingOptions: opts}, cloudprovider.NodeGroupDiscoveryOptions{NodeGroupSpecs: []string{"1:100:pool"}}, cactx.NewResourceLimiterFromAutoscalingOptions(opts))
			require.EqualValues(t, 1, gets.Swap(0))
			counts := &membershipCounts{}
			provider := &membershipCountingProvider{CloudProvider: raw, group: &membershipCountingGroup{NodeGroup: raw.NodeGroups()[0], counts: counts}, counts: counts}
			ds, err := kubeutil.NewTestDaemonSetLister(nil)
			if err != nil {
				t.Fatal(err)
			}
			listers := kubeutil.NewListerRegistry(kubeutil.NewTestNodeLister(nodes), kubeutil.NewTestNodeLister(nodes), kubeutil.NewTestPodLister(pods), kubeutil.NewTestPodDisruptionBudgetLister(nil), ds, nil, nil, nil, nil)
			ps := processors.DefaultProcessors(opts)
			ps.TemplateNodeInfoProvider = nodeinfosprovider.NewDefaultTemplateNodeInfoProvider(&opts.NodeInfoCacheExpireTime, opts.ForceDaemonSets)
			ps.PodListProcessor = podlistprocessor.NewDefaultPodListProcessor(scheduling.ScheduleAnywhere)
			cp := scaledowncandidates.NewCombinedScaleDownCandidatesProcessor()
			cp.Register(scaledowncandidates.NewScaleDownCandidatesSortingProcessor(nil))
			ps.ScaleDownNodeProcessor = cp
			ctx, err := coretest.NewScaleTestAutoscalingContext(opts, buildFakeClient(t, nodes...), listers, provider, newStaticAutoscalerProcessorCallbacks(), nil, nodeinfosprovider.NewTemplateNodeInfoRegistry(ps.TemplateNodeInfoProvider))
			if err != nil {
				t.Fatal(err)
			}
			dra := draprovider.NewProvider(&fakeAllObjectsLister[*resourceapi.ResourceClaim]{}, &fakeAllObjectsLister[*resourceapi.ResourceSlice]{}, &fakeAllObjectsLister[*resourceapi.DeviceClass]{})
			deleteOpts := options.NewNodeDeleteOptions(opts)
			ca := NewStaticAutoscaler(opts, ctx.FrameworkHandle, ctx.ClusterSnapshot, &ctx.AutoscalingKubeClients, ps, loopstart.NewObserversList(nil), provider, ctx.ExpanderStrategy, newEstimatorBuilder(), coretest.NewBackoff(), ctx.DebuggingSnapshotter, ctx.RemainingPdbTracker, nil, deleteOpts, rules.Default(deleteOpts), dra, resourcequotas.TrackerOptions{}, nil)
			// Deterministic equivalent of the startup instance-cache refresh. Avoid counting a real-time background ticker in each RunOnce.
			ca.clusterStateRegistry.RefreshCloudProviderNodeInstancesCache()
			require.EqualValues(t, 1, gets.Swap(0))
			require.Equal(t, 1, counts.reset().nodes)
			want := int64(4)
			if workers == 1 {
				want = 3
			}
			checkEvaluation := func(i int, expected int64) {
				t.Helper()
				require.Nil(t, ca.RunOnce(now.Add(time.Duration(i)*config.DefaultScanInterval)))
				calls := counts.reset()
				got := gets.Swap(0)
				t.Logf("cycle=%d GETs=%d calls=%+v", i, got, calls)
				require.Equal(t, expected, got)
				require.Equal(t, 1, calls.refresh)
				require.Equal(t, int(want)-1, calls.targetSize)
				require.Zero(t, calls.nodes)
				require.GreaterOrEqual(t, calls.beforeRefresh, workers)
				require.GreaterOrEqual(t, calls.membership, workers)
			}
			for i := 0; i < 3; i++ {
				checkEvaluation(i, want)
			}
			if workers == 5 && busy && !tc.foreignControlPlane {
				// RunOnce takes a synthetic evaluation timestamp, but membership
				// expiry uses elapsed wall time. Model the ordinary upstream wait.
				time.Sleep(opts.ScanInterval)
				checkEvaluation(3, want+1) // one shared pre-Refresh GET
				status.Store(http.StatusServiceUnavailable)
				for i := 4; i < 6; i++ {
					require.NotNil(t, ca.RunOnce(now.Add(time.Duration(i)*opts.ScanInterval)))
					require.EqualValues(t, 1, gets.Swap(0))
					require.Equal(t, 1, counts.reset().refresh)
				}
				status.Store(http.StatusOK)
				invalid.Store(true)
				require.NotNil(t, ca.RunOnce(now.Add(6*opts.ScanInterval)))
				require.EqualValues(t, 1, gets.Swap(0))
				require.Equal(t, 1, counts.reset().refresh)
				invalid.Store(false)
				checkEvaluation(7, want)
			}
			ca.clusterStateRegistry.RefreshCloudProviderNodeInstancesCache()
			require.EqualValues(t, 1, gets.Swap(0))
			require.Equal(t, 1, counts.reset().nodes)
		})
	}
}

func TestXelonMembershipProvisioningDRA(t *testing.T) {
	featuretesting.SetFeatureGateDuringTest(t, feature.DefaultFeatureGate, features.DynamicResourceAllocation, true)
	for _, tc := range []struct {
		name                 string
		interveningRun       bool
		freshBeforeReadiness bool
	}{
		{name: "afterCreateReconciliation"},
		{name: "afterRefreshWhileIdentityless", interveningRun: true},
		{name: "liveMembershipControl", interveningRun: true, freshBeforeReadiness: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			worker := testutil.BuildTestNode("existing", 2000, 2000)
			worker.Spec.ProviderID = "xelon://vm-1"
			worker.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
			testutil.SetNodeReadyState(worker, true, now.Add(-time.Hour))
			joined := testutil.BuildTestNode("joined", 2000, 2000)
			joined.Spec.ProviderID = "xelon://vm-2"
			joined.CreationTimestamp = metav1.NewTime(now)
			testutil.SetNodeReadyState(joined, true, now)

			// The existing worker has a complete device pool, occupied by a
			// scheduled pod. One more pod needs one device on the new worker.
			request := testDeviceRequest{name: "gpu", count: 1}
			busy := scheduledPod(testutil.BuildTestPod("", 100, 100), "busy", worker.Name, map[*testDeviceRequest][]string{&request: {"gpu-0"}})
			waiting := unscheduledPod(testutil.BuildTestPod("", 100, 100), "waiting", "workload", []testDeviceRequest{request})
			slices := nodeTemplateResourceSlices(exampleDriver, 1, 0, []testDevice{{name: "gpu-0"}})
			claimLister := &fakeAllObjectsLister[*resourceapi.ResourceClaim]{objects: append(busy.claims, waiting.claims...)}
			sliceLister := &fakeAllObjectsLister[*resourceapi.ResourceSlice]{objects: slices(worker.Name)}
			dra := draprovider.NewProvider(claimLister, sliceLister, &fakeAllObjectsLister[*resourceapi.DeviceClass]{objects: []*resourceapi.DeviceClass{defaultDeviceClass}})

			var mu sync.Mutex
			pool := sdk.KubernetesClusterNodePool{ID: "pool", Nodes: []sdk.KubernetesClusterNode{{ID: "worker-1", LocalVMID: "vm-1", Status: "Deployed"}}}
			creates := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == "GET" && r.URL.Path == "/api/v2/kubernetes/cluster/pools/pool":
					if err := json.NewEncoder(w).Encode(pool); err != nil {
						t.Error(err)
					}
				case r.Method == "POST" && r.URL.Path == "/api/v2/kubernetes/cluster/pools/pool/nodes":
					creates++
					pool.Nodes = append(pool.Nodes, sdk.KubernetesClusterNode{ID: fmt.Sprintf("worker-%d", len(pool.Nodes)+1), Status: "Created"})
					w.WriteHeader(http.StatusNoContent)
				default:
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			createCount := func() int {
				mu.Lock()
				defer mu.Unlock()
				return creates
			}
			t.Setenv("XELON_BASE_URL", server.URL+"/api/v2/")
			t.Setenv("XELON_CLIENT_ID", "client")
			t.Setenv("XELON_KUBERNETES_CLUSTER_ID", "cluster")
			t.Setenv("XELON_TOKEN", "token")
			opts := flags.AutoscalingOptions()
			opts.CloudProviderName = "xelon"
			opts.DynamicResourceAllocationEnabled = true
			opts.ScaleDownEnabled = false
			opts.MaxNodesPerScaleUp = 1
			opts.ScanInterval = time.Minute
			opts.WriteStatusConfigMap = false
			opts.NodeGroupDefaults.MaxNodeProvisionTime = 15 * time.Minute
			provider := xelon.BuildXelon(&coreopts.AutoscalerOptions{AutoscalingOptions: opts}, cloudprovider.NodeGroupDiscoveryOptions{NodeGroupSpecs: []string{"1:5:pool"}}, cactx.NewResourceLimiterFromAutoscalingOptions(opts))
			nodes := kubeutil.NewTestNodeLister([]*v1.Node{worker})
			ds, err := kubeutil.NewTestDaemonSetLister(nil)
			require.NoError(t, err)
			listers := kubeutil.NewListerRegistry(nodes, nodes, kubeutil.NewTestPodLister([]*v1.Pod{busy.pod, waiting.pod}), kubeutil.NewTestPodDisruptionBudgetLister(nil), ds, nil, nil, nil, nil)
			ps := processors.DefaultProcessors(opts)
			ps.PodListProcessor = podlistprocessor.NewDefaultPodListProcessor(scheduling.ScheduleAnywhere)
			scaleUp := &fakeScaleUpStatusProcessor{}
			ps.ScaleUpStatusProcessor = scaleUp
			ctx, err := coretest.NewScaleTestAutoscalingContext(opts, buildFakeClient(t, worker, joined), listers, provider, newStaticAutoscalerProcessorCallbacks(), nil, nodeinfosprovider.NewTemplateNodeInfoRegistry(ps.TemplateNodeInfoProvider))
			require.NoError(t, err)
			deleteOpts := options.NewNodeDeleteOptions(opts)
			ca := NewStaticAutoscaler(opts, ctx.FrameworkHandle, ctx.ClusterSnapshot, &ctx.AutoscalingKubeClients, ps, loopstart.NewObserversList(nil), provider, ctx.ExpanderStrategy, newEstimatorBuilder(), coretest.NewBackoff(), ctx.DebuggingSnapshotter, ctx.RemainingPdbTracker, nil, deleteOpts, rules.Default(deleteOpts), dra, resourcequotas.TrackerOptions{
				QuotaProvider: resourcequotas.NewCloudQuotasProvider(provider), CustomResourcesProcessor: ps.CustomResourcesProcessor,
			}, nil)
			ca.clusterStateRegistry.RefreshCloudProviderNodeInstancesCache()

			observationStart := time.Now()
			require.Nil(t, ca.RunOnce(now))
			require.Equal(t, status.ScaleUpSuccessful, scaleUp.lastStatus.Result)
			require.Equal(t, 1, createCount())
			if tc.interveningRun {
				observationStart = time.Now()
				require.Nil(t, ca.RunOnce(now.Add(time.Second)))
			}
			upcoming, registered := ca.clusterStateRegistry.GetUpcomingNodes()
			require.Equal(t, 1, upcoming["pool"])
			require.Empty(t, registered["pool"])
			require.Equal(t, 1, createCount())

			mu.Lock()
			pool.Nodes[1].LocalVMID = "vm-2"
			mu.Unlock()
			nodes.SetNodes([]*v1.Node{worker, joined})
			if tc.freshBeforeReadiness {
				// Compare with live membership at the pre-Refresh readiness check.
				require.NoError(t, provider.Refresh())
			}
			require.Nil(t, ca.RunOnce(now.Add(2*time.Second)))
			require.Less(t, time.Since(observationStart), opts.ScanInterval)
			readiness := ca.clusterStateRegistry.GetClusterReadiness()
			upcoming, registered = ca.clusterStateRegistry.GetUpcomingNodes()
			t.Logf("ready=%v notStarted=%v upcoming=%v registeredUpcoming=%v scaleUp=%v creates=%d", readiness.Ready, readiness.NotStarted, upcoming, registered, scaleUp.lastStatus.Result, createCount())
			require.Equal(t, []string{worker.Name}, readiness.Ready)
			require.Equal(t, []string{joined.Name}, readiness.NotStarted)
			require.Equal(t, 1, upcoming["pool"])
			require.Equal(t, []string{joined.Name}, registered["pool"])
			require.Equal(t, status.ScaleUpNotNeeded, scaleUp.lastStatus.Result)
			require.Equal(t, 1, createCount())

			// Once the driver reports its pool, the real node replaces the
			// simulated capacity during the next evaluation.
			mu.Lock()
			pool.Nodes[1].Status = "Deployed"
			mu.Unlock()
			sliceLister.objects = append(sliceLister.objects, slices(joined.Name)...)
			require.Nil(t, ca.RunOnce(now.Add(3*time.Second)))
			readiness = ca.clusterStateRegistry.GetClusterReadiness()
			upcoming, registered = ca.clusterStateRegistry.GetUpcomingNodes()
			require.Equal(t, []string{worker.Name, joined.Name}, readiness.Ready)
			require.Empty(t, readiness.NotStarted)
			require.Empty(t, upcoming)
			require.Empty(t, registered)
			require.Equal(t, status.ScaleUpNotNeeded, scaleUp.lastStatus.Result)
			require.Equal(t, 1, createCount())
		})
	}
}
