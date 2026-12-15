package nodemigrate

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type hostFunc func(context.Context, Host, string) (string, error)

func (f hostFunc) Run(ctx context.Context, n Host, command string) (string, error) {
	return f(ctx, n, command)
}

func (f hostFunc) Filesystem(ctx context.Context, n Host, path, mode string) (string, error) {
	return f(ctx, n, "filesystem --path "+shellQuote(path)+" --mode "+shellQuote(mode))
}

func shellQuote(value string) string { return "'" + value + "'" }

func testRun(f Hosts, ctx context.Context, n Host, command string) (string, error) {
	return f.(interface {
		Run(context.Context, Host, string) (string, error)
	}).Run(ctx, n, command)
}

type copierFunc func(context.Context, *State, *Workload) error

func (f copierFunc) Copy(ctx context.Context, s *State, w *Workload) error { return f(ctx, s, w) }

func testNode(name, ip string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid"), Labels: map[string]string{hostnameLabel: name}},
		Status: corev1.NodeStatus{Images: []corev1.ContainerImage{{Names: []string{"db:v1", "helper:v1", "mover:v0.4.0"}}}, Allocatable: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("16"), corev1.ResourceMemory: resource.MustParse("32Gi"), corev1.ResourcePods: resource.MustParse("110")}, NodeInfo: corev1.NodeSystemInfo{Architecture: "amd64", OperatingSystem: "linux"}, Addresses: []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: ip}}, Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
}

func testState() *State {
	return &State{Version: stateVersion, ID: "0123456789abcdef", ClusterUID: "cluster-uid", CreatedAt: time.Now().UTC(), Phase: phasePlanned,
		Source: NodeIdentity{Name: "old", UID: "old-uid", Hostname: "old"}, Target: NodeIdentity{Name: "new", UID: "new-uid", Hostname: "new"},
		SourceConfig: Host{Name: "old", IP: "10.0.0.1", Architecture: "amd64"},
		TargetConfig: Host{Name: "new", IP: "10.0.0.2", Architecture: "amd64"},
		Options:      Options{Namespaces: []string{"app"}, Source: "old", Target: "new", StatePath: "/tmp/private/state.json", Kubeconfig: "/tmp/kubeconfig", CopyTimeout: time.Hour, WaitTimeout: 100 * time.Millisecond, HelperImage: "helper:v1", MoverImage: "mover:v0.4.0", VerificationMode: "strict"}}
}

func testPV(name, node, claim string, uid types.UID) *corev1.PersistentVolume {
	return &corev1.PersistentVolume{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID(name + "-uid")}, Spec: corev1.PersistentVolumeSpec{
		PersistentVolumeSource:        corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/data/" + name}},
		PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimRetain,
		ClaimRef:                      &corev1.ObjectReference{Namespace: "app", Name: claim, UID: uid},
		NodeAffinity:                  &corev1.VolumeNodeAffinity{Required: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: hostnameLabel, Operator: corev1.NodeSelectorOpIn, Values: []string{node}}}}}}}}, Status: corev1.PersistentVolumeStatus{Phase: corev1.VolumeBound}}
}

// fixture returns a single-volume view for copy primitives. Only the owning
// instance and its Volumes are persisted, as in a plan created by Engine.Plan.
func fixture(t *testing.T) (*Engine, *Workload, Options) {
	t.Helper()
	s := testState()
	claim := corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-db-0", Namespace: "app", UID: "source-claim"}, Spec: corev1.PersistentVolumeClaimSpec{VolumeName: "old-pv", StorageClassName: pointer("local-path"), AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}, Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}}, Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound}}
	temporary := claim.DeepCopy()
	temporary.Name = "km-migrate-" + s.ID + "-0"
	temporary.UID = "temporary-uid"
	temporary.Spec.VolumeName = "new-pv"
	temporary.Labels = map[string]string{labelKey: s.ID}
	oldPV, newPV := testPV("old-pv", "old", claim.Name, claim.UID), testPV("new-pv", "new", temporary.Name, temporary.UID)
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "db", Image: "db:v1"}}, Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim.Name}}}}}}
	w := &Workload{Kind: "StatefulSet", Namespace: "app", Name: "db", UID: "db-uid", Replicas: 1, Template: template, Phase: phasePlanned,
		Volumes: []*Volume{{PVC: claim, PV: *oldPV, TemporaryPVC: temporary.Name, TemporaryUID: temporary.UID, TargetPV: newPV, CopyID: "km-" + s.ID + "-0", Phase: phasePrepared}}}
	s.Workloads = []*Workload{w}
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: w.Name, Namespace: w.Namespace, UID: w.UID, Generation: 1}, Spec: appsv1.StatefulSetSpec{Replicas: pointer(int32(1)), Template: template}}
	pod := businessPod(w, "old")
	w.Instance = &Instance{Pod: *pod.DeepCopy(), StatefulSetSpec: sts.Spec.DeepCopy()}
	cfg := s.Options
	objects := []client.Object{testNode("old", "10.0.0.1"), testNode("new", "10.0.0.2"), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "kube-system", UID: s.ClusterUID}}, sts, pod, &claim, temporary, oldPV, newPV,
		&corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "app"}},
		&storagev1.StorageClass{ObjectMeta: metav1.ObjectMeta{Name: "local-path"}, Provisioner: "rancher.io/local-path", VolumeBindingMode: pointer(storagev1.VolumeBindingWaitForFirstConsumer)}}
	c := fake.NewClientBuilder().WithScheme(scheme.Scheme).WithObjects(objects...).Build()
	e := &Engine{Client: c, State: s, Save: func(*State) error { return nil }, Copier: copierFunc(func(context.Context, *State, *Workload) error { return nil })}
	e.Hosts = hostFunc(func(_ context.Context, _ Host, command string) (string, error) {
		if strings.HasSuffix(command, "--mode 'check-mounts'") {
			return "ok\n", nil
		}
		return `{"version":2,"sha256":"` + strings.Repeat("a", 64) + `","entries":2,"bytes":8,"device":7,"blockSize":4096,"freeBytes":1048576,"freeInodes":100,"inventory":[{"path":"Lg==","type":16384,"size":4096,"allocatedBytes":4096},{"path":"ZGF0YQ==","type":32768,"size":8,"allocatedBytes":4096}]}`, nil
	})
	return e, volumeView(w, w.Volumes[0]), cfg
}

func businessPod(w *Workload, node string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: w.Name + "-0", Namespace: w.Namespace, UID: types.UID(w.Name + "-0-uid"), OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: w.Kind, Name: w.Name, UID: w.UID, Controller: pointer(true)}}}, Spec: corev1.PodSpec{NodeName: node, Containers: w.Template.Spec.Containers, Volumes: w.Template.Spec.Volumes}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.42.0.9", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
}

func TestPlanInventoryIsReadOnlyAndRejectsUnsafeObjects(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*testing.T, *Engine, *Workload, Options)
		want  string
	}{
		{name: "local-path", alter: func(*testing.T, *Engine, *Workload, Options) {}},
		{name: "ownerless", want: "必须有控制器", alter: func(t *testing.T, e *Engine, _ *Workload, _ Options) {
			var p corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: "app", Name: "db-0"}, &p))
			p.OwnerReferences = nil
			require.NoError(t, e.Client.Update(t.Context(), &p))
		}},
		{name: "server-workloads", alter: func(t *testing.T, e *Engine, _ *Workload, _ Options) {
			var n corev1.Node
			require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: "old"}, &n))
			n.Labels["node-role.kubernetes.io/control-plane"] = "true"
			require.NoError(t, e.Client.Update(t.Context(), &n))
		}},
		{name: "hpa", want: "HPA", alter: func(t *testing.T, e *Engine, w *Workload, _ Options) {
			require.NoError(t, e.Client.Create(t.Context(), &autoscalingv2.HorizontalPodAutoscaler{ObjectMeta: metav1.ObjectMeta{Name: "db", Namespace: w.Namespace}, Spec: autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{Kind: w.Kind, Name: w.Name}}}))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w, cfg := fixture(t)
			tc.alter(t, e, w, cfg)
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Update: func(context.Context, client.WithWatch, client.Object, ...client.UpdateOption) error {
				return errors.New("plan modified cluster")
			}, Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				return errors.New("plan modified cluster")
			}, Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return errors.New("plan modified cluster")
			}})
			s, err := e.Plan(t.Context(), cfg)
			if tc.want != "" {
				require.ErrorContains(t, err, tc.want)
				return
			}
			require.NoError(t, err)
			require.Len(t, s.Workloads, 1)
			require.Equal(t, w.Volume.PVC.UID, s.Workloads[0].Volumes[0].PVC.UID)
			require.Equal(t, phasePlanned, s.Workloads[0].Volumes[0].Phase)
		})
	}
}

func TestApplyPreservesData(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	v := w.Volumes[0]
	var phases []string
	e.Save = func(s *State) error { phases = append(phases, w.Phase); return validateState(s) }
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, phaseValidated, e.State.Phase)
	require.Contains(t, phases, phaseStarting)
	require.Equal(t, phaseStarted, v.Phase)
	var old corev1.PersistentVolume
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PV), &old))
	require.Equal(t, v.PV.UID, old.UID)
	require.Equal(t, corev1.PersistentVolumeReclaimRetain, old.Spec.PersistentVolumeReclaimPolicy)
	var claim corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PVC), &claim))
	require.NotEqual(t, v.PVC.UID, claim.UID)
	require.Equal(t, v.TargetPV.Name, claim.Spec.VolumeName)
}

func TestCopyFailureNeverDeletesOriginalClaim(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	v := w.Volumes[0]
	e.Copier = copierFunc(func(context.Context, *State, *Workload) error { return errors.New("disk full") })
	require.ErrorContains(t, e.Apply(t.Context(), true), "disk full")
	require.Equal(t, phaseCopying, v.Phase)
	var c corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PVC), &c))
	require.Equal(t, v.PVC.UID, c.UID)
	require.NoError(t, e.instanceStopped(t.Context(), w))
}

func TestTargetTakeoverBlocksBeforeOriginalClaimDeletion(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	v := w.Volumes[0]
	// Pause at the persisted switching intent, then simulate another claim
	// taking the target while this operation is suspended.
	pause := errors.New("pause before switch")
	e.Save = func(s *State) error {
		if v.Phase == phaseSwitching {
			return pause
		}
		return validateState(s)
	}
	require.ErrorIs(t, e.Apply(t.Context(), true), pause)
	var target corev1.PersistentVolume
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(v.TargetPV), &target))
	target.Spec.ClaimRef.UID = "foreign"
	require.NoError(t, e.Client.Update(t.Context(), &target))
	e.Save = validateState
	require.ErrorContains(t, e.Apply(t.Context(), true), "保留原 PVC")
	var original corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PVC), &original))
	require.Equal(t, v.PVC.UID, original.UID)
	require.NoError(t, e.checkHold(t.Context(), w))
}

func TestStartingCheckpointMustSucceedBeforeReleasingHold(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	e.Save = func(s *State) error {
		if w.Phase == phaseStarting {
			return errors.New("state disk full")
		}
		return validateState(s)
	}
	require.ErrorContains(t, e.Apply(t.Context(), true), "state disk full")
	require.NoError(t, e.instanceStopped(t.Context(), w))
	require.Equal(t, phaseSwitched, w.Volumes[0].Phase)
	e.Save = validateState
	require.NoError(t, e.Apply(t.Context(), true))
	require.NoError(t, e.Verify(t.Context()))
}

func TestLeaseRejectsSameOperationFromAnotherClient(t *testing.T) {
	e, _, _ := fixture(t)
	l, err := e.acquireLease(t.Context())
	require.NoError(t, err)
	_, err = e.acquireLease(t.Context())
	require.ErrorContains(t, err, "另一个")
	require.NoError(t, e.releaseLease(t.Context(), l.UID, "foreign-holder"))
	var existing coordinationv1.Lease
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(l), &existing))
	require.ErrorContains(t, e.renewLease(t.Context(), l.UID, "foreign-holder"), "所有权")
	require.NoError(t, e.releaseLease(t.Context(), l.UID, *l.Spec.HolderIdentity))
}

func TestNoMountsBlocksEvenTerminatingConsumer(t *testing.T) {
	e, w, _ := fixture(t)
	require.ErrorContains(t, e.Apply(t.Context(), false), "allow-downtime")
	var pod corev1.Pod
	key := client.ObjectKeyFromObject(&w.Instance.Pod)
	require.NoError(t, e.Client.Get(t.Context(), key, &pod))
	pod.Finalizers = []string{"example.com/hold"}
	require.NoError(t, e.Client.Update(t.Context(), &pod))
	require.NoError(t, e.Client.Delete(t.Context(), &pod))
	require.NoError(t, e.Client.Get(t.Context(), key, &pod))
	require.NotNil(t, pod.DeletionTimestamp)
	require.ErrorContains(t, e.RequireUnmounted(t.Context(), w), "引用")
}

func TestImageCacheNormalizesDockerHubReferences(t *testing.T) {
	cache := normalizedImageCache([]string{"busybox:1.34.1", "docker.io/library/busybox:1.34.1", "discarded:v1", "invalid image ref"})
	require.True(t, cache["docker.io/library/busybox:1.34.1"])
	require.True(t, cache["docker.io/library/discarded:v1"])
	require.Len(t, cache, 2)
}

func TestWarmVolumesAllowsOnlyReadOnlyConfigMaps(t *testing.T) {
	pod := &corev1.Pod{Spec: corev1.PodSpec{
		Volumes:    []corev1.Volume{{Name: "timezone", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{}}}},
		Containers: []corev1.Container{{VolumeMounts: []corev1.VolumeMount{{Name: "timezone", ReadOnly: true}}}},
	}}
	require.True(t, safeHelperVolumes(pod, ""))
	pod.Spec.Containers[0].VolumeMounts[0].ReadOnly = false
	require.False(t, safeHelperVolumes(pod, ""))
	pod.Spec.Containers[0].VolumeMounts[0].ReadOnly = true
	pod.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "business"}}
	require.False(t, safeHelperVolumes(pod, ""))
	pod.Spec.Volumes[0].VolumeSource = corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/data"}}
	require.False(t, safeHelperVolumes(pod, ""))
	pod.Spec.Volumes[0] = corev1.Volume{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "temporary"}}}
	pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{Name: "timezone", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{}}})
	pod.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "data"}, {Name: "timezone", ReadOnly: true}}
	require.True(t, safeHelperVolumes(pod, "temporary"))
	require.False(t, safeHelperVolumes(pod, "wrong-claim"))
}

func TestSuspendedMigrationProtectsNodesAfterLeaseRelease(t *testing.T) {
	e, _, cfg := fixture(t)
	require.NoError(t, e.claimNodes(t.Context()))
	_, err := e.Plan(t.Context(), cfg)
	require.ErrorContains(t, err, "未完成")
	other := *e.State
	other.ID = "fedcba9876543210"
	second := &Engine{Client: e.Client, State: &other}
	require.Error(t, second.claimNodes(t.Context()))
}

func TestLeaseReleasesAfterCancellation(t *testing.T) {
	e, _, _ := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	err := e.WithLease(ctx, func(ctx context.Context) error { cancel(); <-ctx.Done(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
	var lease coordinationv1.Lease
	err = e.Client.Get(t.Context(), types.NamespacedName{Namespace: "kube-system", Name: leaseName}, &lease)
	require.True(t, apierrors.IsNotFound(err))
}

// 迁移锁续租在宽限内失败要重试而不是立刻弃锁。
func TestLeaseRetriesRenewalWithinGrace(t *testing.T) {
	restoreLeaseTiming(t)
	leaseRenewInterval, leaseRenewGrace = 10*time.Millisecond, 5*time.Second
	e, _, _ := fixture(t)
	var log bytes.Buffer
	e.Output = &log
	e.Client = &failingLeaseUpdates{Client: e.Client, failures: 2}
	done := make(chan error, 1)
	go func() {
		done <- e.WithLease(t.Context(), func(context.Context) error { time.Sleep(150 * time.Millisecond); return nil })
	}()
	require.NoError(t, <-done)
	require.Contains(t, log.String(), "租约有效期内重试")
}

// 持续失败超过宽限才弃锁并中止操作。
func TestLeaseAbandonsRenewalAfterGrace(t *testing.T) {
	restoreLeaseTiming(t)
	leaseRenewInterval, leaseRenewGrace = 10*time.Millisecond, 30*time.Millisecond
	e, _, _ := fixture(t)
	var log bytes.Buffer
	e.Output = &log
	e.Client = &failingLeaseUpdates{Client: e.Client, failures: 1 << 20}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := e.WithLease(ctx, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	require.ErrorContains(t, err, "迁移锁续租失败")
	require.ErrorIs(t, err, context.Canceled)
}

func restoreLeaseTiming(t *testing.T) {
	t.Helper()
	interval, grace := leaseRenewInterval, leaseRenewGrace
	t.Cleanup(func() { leaseRenewInterval, leaseRenewGrace = interval, grace })
}

type failingLeaseUpdates struct {
	client.Client
	failures int32
}

func (f *failingLeaseUpdates) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if lease, ok := obj.(*coordinationv1.Lease); ok && lease.Name == leaseName && atomic.AddInt32(&f.failures, -1) >= 0 {
		return errors.New("simulated renewal failure")
	}
	return f.Client.Update(ctx, obj, opts...)
}

func notReadyPod(t *testing.T, e *Engine, name string) {
	t.Helper()
	var p corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: "app", Name: name}, &p))
	p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	require.NoError(t, e.Client.Status().Update(t.Context(), &p))
}

// 源实例未 Ready 只在「有卷 + 在线预同步」时拦截；无卷替换与
// 停机先停后拷（--precopy=false）都必须放行。
func TestPlanNotReadySourceFollowsMigrationMode(t *testing.T) {
	deploymentWithoutVolumes := func(t *testing.T, e *Engine) {
		template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "web", Image: "web:v1"}}}}
		dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "web", Namespace: "app", UID: "web-deploy-uid"}, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(1)), Template: template}}
		rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "web-abc", Namespace: "app", UID: "web-rs-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kindDeployment, Name: "web", UID: "web-deploy-uid", Controller: pointer(true)}}}, Spec: appsv1.ReplicaSetSpec{Replicas: pointer(int32(1)), Template: template}}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "web-xyz", Namespace: "app", UID: "web-pod-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: "web-abc", UID: "web-rs-uid", Controller: pointer(true)}}}, Spec: corev1.PodSpec{NodeName: "old", Containers: template.Spec.Containers}, Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}}}
		for _, obj := range []client.Object{dep, rs, pod} {
			require.NoError(t, e.Client.Create(t.Context(), obj))
		}
	}
	t.Run("statefulset precopy on rejected with guidance", func(t *testing.T) {
		e, _, cfg := fixture(t)
		cfg.Precopy, cfg.PrecopyRounds = true, 1
		notReadyPod(t, e, "db-0")
		_, err := e.Plan(t.Context(), cfg)
		require.ErrorContains(t, err, "--precopy=false")
	})
	t.Run("statefulset precopy off allowed", func(t *testing.T) {
		e, _, cfg := fixture(t)
		cfg.Precopy = false
		notReadyPod(t, e, "db-0")
		s, err := e.Plan(t.Context(), cfg)
		require.NoError(t, err)
		require.Len(t, s.Workloads, 1)
	})
	t.Run("deployment without volumes allowed under precopy", func(t *testing.T) {
		e, _, cfg := fixture(t)
		cfg.Precopy, cfg.PrecopyRounds = true, 1
		deploymentWithoutVolumes(t, e)
		s, err := e.Plan(t.Context(), cfg)
		require.NoError(t, err)
		require.Len(t, s.Workloads, 2)
	})
}

func TestLiveInstanceReadinessFollowsPrecopyMode(t *testing.T) {
	e, w, _ := fixture(t)
	notReadyPod(t, e, "db-0")
	e.State.Options.Precopy = true
	_, err := e.liveInstance(t.Context(), w)
	require.ErrorContains(t, err, "--precopy=false")
	e.State.Options.Precopy = false
	_, err = e.liveInstance(t.Context(), w)
	require.NoError(t, err)
}

// 目标节点缺失工作负载要求的 nodeSelector 标签：计划收集补齐项并警告；
// 冲突值与系统前缀键仍拒绝。
func TestPlanTargetLabelPatches(t *testing.T) {
	setSelector := func(t *testing.T, e *Engine, selector map[string]string) {
		t.Helper()
		var sts appsv1.StatefulSet
		require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: "app", Name: "db"}, &sts))
		sts.Spec.Template.Spec.NodeSelector = selector
		require.NoError(t, e.Client.Update(t.Context(), &sts))
	}
	labelNode := func(t *testing.T, e *Engine, node string, kv map[string]string) {
		t.Helper()
		var n corev1.Node
		require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: node}, &n))
		for k, v := range kv {
			n.Labels[k] = v
		}
		require.NoError(t, e.Client.Update(t.Context(), &n))
	}
	t.Run("missing label collected for auto patch", func(t *testing.T) {
		e, _, cfg := fixture(t)
		setSelector(t, e, map[string]string{"example.com/kafka": "true"})
		var log bytes.Buffer
		e.Output = &log
		s, err := e.Plan(t.Context(), cfg)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"example.com/kafka": "true"}, s.TargetLabelPatches)
		require.Contains(t, log.String(), "kubectl label node new example.com/kafka=true")
		var target corev1.Node
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Name: s.Target.Name}, &target))
		require.NotContains(t, target.Labels, "example.com/kafka")
		require.NoError(t, e.applyTargetLabels(t.Context()))
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Name: s.Target.Name}, &target))
		require.Equal(t, "true", target.Labels["example.com/kafka"])
	})
	t.Run("conflicting value rejected", func(t *testing.T) {
		e, _, cfg := fixture(t)
		setSelector(t, e, map[string]string{"example.com/kafka": "true"})
		labelNode(t, e, "new", map[string]string{"example.com/kafka": "false"})
		_, err := e.Plan(t.Context(), cfg)
		require.ErrorContains(t, err, "冲突")
	})
	t.Run("system key rejected", func(t *testing.T) {
		e, _, cfg := fixture(t)
		setSelector(t, e, map[string]string{"kubernetes.io/role": "db"})
		_, err := e.Plan(t.Context(), cfg)
		require.ErrorContains(t, err, "不允许迁移工具自动写入")
	})
}

func TestApplyTargetLabelsIdempotent(t *testing.T) {
	e, _, _ := fixture(t)
	e.State.TargetLabelPatches = map[string]string{"example.com/kafka": "true"}
	require.NoError(t, e.applyTargetLabels(t.Context()))
	var n corev1.Node
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: "new"}, &n))
	require.Equal(t, "true", n.Labels["example.com/kafka"])
	require.True(t, e.State.TargetLabelsApplied)
	require.NoError(t, e.applyTargetLabels(t.Context()))
}

func TestApplyTargetLabelsConflictStops(t *testing.T) {
	e, _, _ := fixture(t)
	var n corev1.Node
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: "new"}, &n))
	n.Labels["example.com/kafka"] = "false"
	require.NoError(t, e.Client.Update(t.Context(), &n))
	e.State.TargetLabelPatches = map[string]string{"example.com/kafka": "true"}
	err := e.applyTargetLabels(t.Context())
	require.ErrorContains(t, err, "冲突")
	require.False(t, e.State.TargetLabelsApplied)
}

// 目标为 control-plane 且复制未限速时计划要显式警告。
func TestPlanWarnsUnlimitedCopyToControlPlaneTarget(t *testing.T) {
	labelTarget := func(t *testing.T, e *Engine) {
		t.Helper()
		var n corev1.Node
		require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: e.State.Target.Name}, &n))
		n.Labels["node-role.kubernetes.io/control-plane"] = ""
		require.NoError(t, e.Client.Update(t.Context(), &n))
	}
	run := func(t *testing.T, bandwidth int64, precopy, label bool) string {
		t.Helper()
		e, _, cfg := fixture(t)
		cfg.Precopy, cfg.PrecopyRounds = precopy, 3
		cfg.RsyncBandwidthLimit = bandwidth
		if label {
			labelTarget(t, e)
		}
		var log bytes.Buffer
		e.Output = &log
		_, err := e.Plan(t.Context(), cfg)
		require.NoError(t, err)
		return log.String()
	}
	t.Run("unlimited to control-plane warns", func(t *testing.T) {
		log := run(t, 0, true, true)
		require.Contains(t, log, "control-plane")
		require.Contains(t, log, "未限速")
	})
	t.Run("limited stays quiet", func(t *testing.T) {
		require.NotContains(t, run(t, 51200, true, true), "未限速")
	})
	t.Run("stopped copy always unlimited", func(t *testing.T) {
		require.Contains(t, run(t, 51200, false, true), "数据复制未限速")
	})
	t.Run("plain target stays quiet", func(t *testing.T) {
		require.NotContains(t, run(t, 0, true, false), "未限速")
	})
}

func TestPlanDaemonSetCoverageGap(t *testing.T) {
	e, _, cfg := fixture(t)
	var n corev1.Node
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: "old"}, &n))
	n.Labels["deploy"] = "daemonset-server-os-daemon"
	require.NoError(t, e.Client.Update(t.Context(), &n))
	ds := func(name string, selector map[string]string) *appsv1.DaemonSet {
		return &appsv1.DaemonSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "app", UID: types.UID(name + "-uid")},
			Spec: appsv1.DaemonSetSpec{Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": name}},
				Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": name}},
					Spec: corev1.PodSpec{NodeSelector: selector, Containers: []corev1.Container{{Name: "daemon", Image: "daemon:v1"}}}}}}
	}
	require.NoError(t, e.Client.Create(t.Context(), ds("os-daemon", map[string]string{"deploy": "daemonset-server-os-daemon"})))
	require.NoError(t, e.Client.Create(t.Context(), ds("everywhere", nil)))
	require.NoError(t, e.Client.Create(t.Context(), ds("gpu-only", map[string]string{"dedicated": "gpu"})))
	var log bytes.Buffer
	e.Output = &log
	s, err := e.Plan(t.Context(), cfg)
	require.NoError(t, err)
	require.Len(t, s.DaemonSets, 1)
	require.Equal(t, "os-daemon", s.DaemonSets[0].Name)
	require.Contains(t, log.String(), "kubectl label node new deploy=daemonset-server-os-daemon")
}

func TestMigrationPullSecretIsIsolatedFromWorkloads(t *testing.T) {
	e, w, _ := fixture(t)
	app := []corev1.LocalObjectReference{{Name: "business"}}
	tools := []corev1.LocalObjectReference{{Name: "km-pull"}}
	e.State.Workloads[0].Template.Spec.ImagePullSecrets = app
	w.Template.Spec.ImagePullSecrets = app
	e.State.Options.MoverPullSecret = "km-pull"
	e.State.Options.HelperPullSecret = "km-helper"
	e.State.Options.HelperImage = "reg.example/km/busybox:1.36.1"
	e.State.Options.MoverImage = "reg.example/km/kube-migrate-mover:v0.4.0"
	groups, err := e.imageGroups(t.Context(), true)
	require.NoError(t, err)
	require.Len(t, groups, 4)
	for _, g := range groups {
		for image := range g.images {
			if image == e.State.Options.HelperImage {
				require.Equal(t, []corev1.LocalObjectReference{{Name: "km-helper"}}, g.secrets)
			} else if image == "db:v1" {
				require.Equal(t, app, g.secrets)
			} else {
				require.Equal(t, tools, g.secrets)
			}
		}
	}
	p, err := (&podInspector{e: e}).scanPod(t.Context(), w, e.State.SourceConfig, "inventory")
	require.NoError(t, err)
	require.Equal(t, tools, p.Spec.ImagePullSecrets)
	require.Equal(t, app, w.Template.Spec.ImagePullSecrets)
	e.State.Options.MoverPullSecret = ""
	got, err := e.PullSecrets(t.Context(), w.Namespace, &w.Template.Spec, e.State.Options.MoverPullSecret)
	require.NoError(t, err)
	require.Equal(t, app, got)
}
