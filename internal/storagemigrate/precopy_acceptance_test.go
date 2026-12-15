package storagemigrate

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The simulated cluster records the actual native mover Pods created by ApplyStorage.
// Its workload controller removes live consumers only after accepting a hold.
type precopyCluster struct {
	*simulatedStorageClient
	consumer         *corev1.Pod
	replica          *corev1.Pod
	scales           []int32
	scaleAfter       []int
	sources, targets []*corev1.Pod
	atHold           []int
	beforeSource     func(*corev1.Pod) error
}

func (c *precopyCluster) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pod, ok := obj.(*corev1.Pod); ok && pod.Labels["kube-migrate.io/role"] == "source" && c.beforeSource != nil {
		if err := c.beforeSource(pod); err != nil {
			return err
		}
	}
	if obj.GetUID() == "" {
		obj.SetUID(types.UID(obj.GetName()))
	}
	if err := c.simulatedStorageClient.Create(ctx, obj, opts...); err != nil {
		return err
	}
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	switch pod.Labels["kube-migrate.io/role"] {
	case "source":
		c.sources = append(c.sources, pod.DeepCopy())
	case "target":
		c.targets = append(c.targets, pod.DeepCopy())
		pod.Status.Phase = corev1.PodSucceeded
		pod.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "rsync", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			Message: `{"kind":"summary","syncMs":1}`,
		}}}}
		return c.Status().Update(ctx, pod)
	}
	return nil
}

func (c *precopyCluster) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	_, daemon := obj.(*appsv1.DaemonSet)
	deployment, isDeployment := obj.(*appsv1.Deployment)
	if isDeployment {
		c.scales = append(c.scales, *deployment.Spec.Replicas)
		c.scaleAfter = append(c.scaleAfter, len(c.targets))
	}
	hold := (daemon || isDeployment) && obj.GetAnnotations()[storageHoldKey] != ""
	if hold {
		c.atHold = append(c.atHold, len(c.targets))
	}
	if err := c.simulatedStorageClient.Update(ctx, obj, opts...); err != nil {
		return err
	}
	if hold && c.replica != nil {
		if err := c.Delete(ctx, c.replica); err != nil {
			return err
		}
	}
	if hold && c.consumer != nil {
		return c.Delete(ctx, c.consumer)
	}
	return nil
}

func newPrecopyCluster(t *testing.T, kind string, mode corev1.PersistentVolumeAccessMode, consuming bool) (*precopyCluster, StorageOptions) {
	t.Helper()
	base, options, owner := storageFixture(t, kind)
	options.Precopy = true
	options.PrecopyRounds = 2
	options.WaitTimeout = 2 * time.Second
	options.CopyTimeout = 2 * time.Second
	options.RsyncBandwidthLimit = 512
	ctx := t.Context()
	var pvc corev1.PersistentVolumeClaim
	if err := base.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: "data"}, &pvc); err != nil {
		t.Fatal(err)
	}
	pvc.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{mode}
	if err := base.Update(ctx, &pvc); err != nil {
		t.Fatal(err)
	}
	c := &precopyCluster{simulatedStorageClient: &simulatedStorageClient{Client: base}}
	if consuming {
		podOwner := metav1.NewControllerRef(owner, appsv1.SchemeGroupVersion.WithKind(kind))
		if kind == kindDeployment {
			deployment := owner.(*appsv1.Deployment)
			deployment.Spec.Replicas = pointer(int32(2))
			if err := base.Update(ctx, deployment); err != nil {
				t.Fatal(err)
			}
			rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "service-rs", Namespace: options.Namespace, UID: "service-rs", OwnerReferences: []metav1.OwnerReference{*podOwner}}}
			if err := base.Create(ctx, rs); err != nil {
				t.Fatal(err)
			}
			podOwner = metav1.NewControllerRef(rs, appsv1.SchemeGroupVersion.WithKind("ReplicaSet"))
		}
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "source-id", Labels: map[string]string{hostnameLabel: "source-host"}}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}}}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "live", Namespace: options.Namespace, UID: "live", OwnerReferences: []metav1.OwnerReference{*podOwner}},
			Spec:   corev1.PodSpec{NodeName: node.Name, Volumes: []corev1.Volume{testClaimVolume("data")}},
			Status: corev1.PodStatus{Phase: corev1.PodRunning}}
		for _, obj := range []client.Object{node, pod} {
			if err := base.Create(ctx, obj); err != nil {
				t.Fatal(err)
			}
		}
		c.consumer = pod
		if kind == kindDeployment {
			c.replica = pod.DeepCopy()
			c.replica.Name, c.replica.UID, c.replica.ResourceVersion = "live-2", "live-2", ""
			if err := base.Create(ctx, c.replica); err != nil {
				t.Fatal(err)
			}
		}
	}
	return c, options
}

func TestStoragePrecopyOrdersNativeMoverRounds(t *testing.T) {
	for _, tc := range []struct {
		name, kind string
		mode       corev1.PersistentVolumeAccessMode
		consuming  bool
		online     int
	}{
		{"live RWO", kindDaemonSet, corev1.ReadWriteOnce, true, 2},
		{"Deployment replicas", kindDeployment, corev1.ReadWriteOnce, true, 2},
		{"live RWOP", kindDaemonSet, corev1.ReadWriteOncePod, true, 0},
		{"unused RWO", kindDaemonSet, corev1.ReadWriteOnce, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, options := newPrecopyCluster(t, tc.kind, tc.mode, tc.consuming)
			state, err := PlanStorage(t.Context(), c, options)
			if err != nil {
				t.Fatal(err)
			}
			if err := ApplyStorage(t.Context(), c, state, nil, nil, true, nil); err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(c.atHold, []int{tc.online}) || len(c.targets) != tc.online+1 || len(c.sources) != len(c.targets) {
				t.Fatalf("hold after rounds %v, total copy Pods %d/%d; want hold after %d and one final round", c.atHold, len(c.sources), len(c.targets), tc.online)
			}
			if tc.kind == kindDeployment && (!slices.Equal(c.scales, []int32{0, 2}) || !slices.Equal(c.scaleAfter, []int{2, 3})) {
				t.Fatalf("Deployment updated to replica counts %v after copy rounds %v; want [0 2] after [2 3]", c.scales, c.scaleAfter)
			}
			for i, target := range c.targets {
				cmd := target.Spec.Containers[0].Command
				online := i < tc.online
				for flag, want := range map[string]bool{"--bwlimit=512": online, "--allow-vanished": online, "--checksum": !online, "--fsync": !online, "--delete": true, "--whole-file": i == 0} {
					if slices.Contains(cmd, flag) != want {
						t.Errorf("round %d command %v, want %s present=%v", i+1, cmd, flag, want)
					}
				}
				if target.Spec.NodeSelector[hostnameLabel] != "worker" {
					t.Errorf("unprobed target node %v", target.Spec.NodeSelector)
				}
				if tc.consuming && c.sources[i].Spec.NodeSelector[hostnameLabel] != "source-host" {
					t.Errorf("RWO source selector %v", c.sources[i].Spec.NodeSelector)
				}
			}
			if state.Phase != phaseValidated || state.Volumes[0].PrecopySkipped != (tc.online == 0) {
				t.Errorf("finished phase=%s skipped=%v", state.Phase, state.Volumes[0].PrecopySkipped)
			}
		})
	}
}

func TestStoragePrecopyUnmetThresholdKeepsSourceOnline(t *testing.T) {
	c, options := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
	// Two running replicas of the selected controller may share a source claim.
	replica := c.consumer.DeepCopy()
	replica.Name, replica.UID, replica.ResourceVersion = "second-replica", "second-replica", ""
	if err := c.Client.Create(t.Context(), replica); err != nil {
		t.Fatal(err)
	}
	options.PrecopyThreshold = time.Nanosecond
	state, err := PlanStorage(t.Context(), c, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyStorage(t.Context(), c, state, nil, nil, true, nil); err == nil {
		t.Fatal("threshold failure allowed cutover")
	}
	if len(c.atHold) != 0 || len(c.targets) != options.PrecopyRounds {
		t.Fatalf("hold after rounds %v, targets %d", c.atHold, len(c.targets))
	}
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(c.consumer), &corev1.Pod{}); err != nil {
		t.Fatal(err)
	}
	saved, err := LoadStorageMigration(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	v := saved.Volumes[0]
	if saved.StoppedGeneration != nil || v.CopySucceeded || v.Precopy == nil || v.Precopy.Ready || len(v.Precopy.Rounds) != options.PrecopyRounds {
		t.Fatal("failed threshold did not retain resumable online state")
	}
}

func TestStorageTargetSizeAccountsForPrecopiedDataBeforeHold(t *testing.T) {
	c, options := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
	options.PrecopyRounds = 1
	options.TargetSize = pointer(resource.MustParse("10Gi"))
	c.sourceSpace = "6291456 6442450944 600"
	c.targetSpace = "6291456 600 4194304 5"
	probedTarget := false
	c.scheduleProbe = func(pod *corev1.Pod) (string, error) {
		if strings.HasSuffix(pod.Name, "-target") {
			probedTarget = true
			if len(c.targets) != 1 || len(c.atHold) != 0 {
				t.Fatalf("target probe ran after %d copy rounds and %d holds", len(c.targets), len(c.atHold))
			}
		}
		return "worker", nil
	}
	state, err := PlanStorage(t.Context(), c, options)
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyStorage(t.Context(), c, state, nil, nil, true, nil); err != nil {
		t.Fatal(err)
	}
	if !probedTarget || !slices.Equal(c.atHold, []int{1}) || state.Phase != phaseValidated {
		t.Fatalf("probed target=%t, hold after rounds %v, phase=%s", probedTarget, c.atHold, state.Phase)
	}
}

func TestStoragePrecopyRefreshesReadyCheckpointBeforeHolding(t *testing.T) {
	c, options := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
	options.PrecopyRounds = 1
	ctx := t.Context()
	// Both claims remain active while the first completed round is checkpointed.
	var ds appsv1.DaemonSet
	if err := c.Get(ctx, client.ObjectKey{Namespace: options.Namespace, Name: options.Name}, &ds); err != nil {
		t.Fatal(err)
	}
	extra := testClaimVolume("unrelated")
	ds.Spec.Template.Spec.Volumes = append(ds.Spec.Template.Spec.Volumes, extra)
	if err := c.Update(ctx, &ds); err != nil {
		t.Fatal(err)
	}
	c.consumer.Spec.Volumes = append(c.consumer.Spec.Volumes, extra)
	if err := c.Update(ctx, c.consumer); err != nil {
		t.Fatal(err)
	}
	state, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("interrupted before second source Pod")
	c.beforeSource = func(pod *corev1.Pod) error {
		if pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName == extra.Name {
			return injected
		}
		return nil
	}
	if err := ApplyStorage(ctx, c, state, nil, nil, true, nil); !errors.Is(err, injected) {
		t.Fatalf("expected second-volume interruption, got %v", err)
	}
	state, err = LoadStorageMigration(options.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	if p := state.Volumes[0].Precopy; state.Phase != "precopying" || p == nil || !p.Ready || len(c.atHold) != 0 {
		t.Fatal("first ready round not persisted while workload was online")
	}
	c.beforeSource = nil
	if err := ApplyStorage(ctx, c, state, nil, nil, true, nil); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(c.atHold, []int{3}) || len(c.targets) != 5 {
		t.Fatalf("hold after rounds %v, total targets %d", c.atHold, len(c.targets))
	}
	if len(state.Volumes[0].Precopy.Rounds) != 2 || len(state.Volumes[1].Precopy.Rounds) != 1 {
		t.Fatal("resume did not refresh first ready volume")
	}

	if err := c.Get(t.Context(), client.ObjectKeyFromObject(c.consumer), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("consumer still present after stop: %v", err)
	}
}

func TestStoragePrecopyCheckpointVersions(t *testing.T) {
	for _, tc := range []struct {
		name           string
		online, resize bool
		version        int
	}{
		{"offline", false, false, 4}, {"offline with resize", false, true, 4}, {"online", true, false, 4}, {"online with resize", true, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, options := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
			options.Precopy = tc.online
			if !tc.online {
				options.PrecopyRounds = 0
			}
			if tc.resize {
				options.TargetSize = pointer(resource.MustParse("2Gi"))
			}
			_, err := PlanStorage(t.Context(), c, options)
			if err != nil {
				t.Fatal(err)
			}
			s, err := LoadStorageMigration(options.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			if s.Version != tc.version || s.Selection.Precopy != tc.online {
				t.Fatalf("version %d online=%v; want version %d online=%v", s.Version, s.Selection.Precopy, tc.version, tc.online)
			}
			if tc.online {
				s.Version = 1
			} else {
				s.Volumes[0].PrecopySkipped = true
			}
			if err := s.save(); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadStorageMigration(options.StatePath); err == nil {
				t.Fatal("inconsistent online state was accepted in legacy checkpoint")
			}
		})
	}
}

func TestStoragePrecopyRejectsForeignTargetConsumer(t *testing.T) {
	ctx := t.Context()
	c, o := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
	s, err := PlanStorage(ctx, c, o)
	if err != nil {
		t.Fatal(err)
	}
	foreign := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "foreign", Namespace: o.Namespace, UID: "foreign"}, Spec: corev1.PodSpec{
		NodeName: "worker", Volumes: []corev1.Volume{testClaimVolume(s.Volumes[0].TemporaryPVC)},
	}}
	if err := c.Client.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	if err := ApplyStorage(ctx, c, s, nil, nil, true, nil); err == nil {
		t.Fatal("foreign target writer was accepted")
	}
	if len(c.atHold) != 0 || len(c.targets) != 0 {
		t.Fatal("foreign target writer allowed copying or stopping")
	}
}

func TestStoragePrecopyRejectsInvalidOptions(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rounds    int
		threshold time.Duration
	}{
		{"zero rounds", 0, 0}, {"too many rounds", 21, 0}, {"negative threshold", 1, -time.Millisecond}, {"excessive threshold", 1, time.Hour + time.Nanosecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, o := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
			o.PrecopyRounds, o.PrecopyThreshold = tc.rounds, tc.threshold
			if _, err := PlanStorage(t.Context(), c, o); err == nil || !strings.Contains(err.Error(), "--precopy") {
				t.Fatalf("unexpected validation result: %v", err)
			}
			if _, err := os.Stat(o.StatePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid options left a checkpoint: %v", err)
			}
		})
	}
}

func TestStoragePrecopyRejectsCorruptRoundEvidence(t *testing.T) {
	ctx := t.Context()
	c, o := newPrecopyCluster(t, kindDaemonSet, corev1.ReadWriteOnce, true)
	s, err := PlanStorage(ctx, c, o)
	if err != nil {
		t.Fatal(err)
	}
	if err := ApplyStorage(ctx, c, s, nil, nil, true, nil); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		corrupt func(*StorageMigration)
	}{
		{"impossible duration", func(s *StorageMigration) { s.Volumes[0].Precopy.Rounds[0].ElapsedMillis = -1 }},
		{"finished before start", func(s *StorageMigration) {
			r := &s.Volumes[0].Precopy.Rounds[0]
			r.FinishedAt = r.StartedAt.Add(-time.Second)
		}},
		{"missing round", func(s *StorageMigration) { s.Volumes[0].Precopy.Rounds = s.Volumes[0].Precopy.Rounds[:1] }},
		{"unmeasured threshold", func(s *StorageMigration) {
			s.Selection.PrecopyThreshold = time.Second
			p := s.Volumes[0].Precopy
			p.Rounds[len(p.Rounds)-1].SyncMillis = nil
		}},
		{"skipped plus ready", func(s *StorageMigration) { s.Volumes[0].PrecopySkipped = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := s.save(); err != nil {
				t.Fatal(err)
			}
			corrupt, err := LoadStorageMigration(o.StatePath)
			if err != nil {
				t.Fatal(err)
			}
			tc.corrupt(corrupt)
			if err := corrupt.save(); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadStorageMigration(o.StatePath); err == nil {
				t.Fatal("accepted corrupt round evidence")
			}
		})
	}
}
