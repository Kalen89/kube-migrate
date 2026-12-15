package nodemigrate

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"
	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

// HA fixture: the lowest ordinal is on the source, two peers stay running.
// Copy and API controllers are simulated; no real host or cluster is modified.
func instanceFixture(t *testing.T) (*Engine, *Workload) {
	t.Helper()
	e, _, _ := fixture(t)
	w := e.State.Workloads[0]
	w.Replicas = 3
	var sts appsv1.StatefulSet
	require.NoError(t, e.Client.Get(context.Background(), types.NamespacedName{Namespace: w.Namespace, Name: w.Name}, &sts))
	sts.Spec.Replicas = pointer(int32(3))
	second := *w.Volumes[0]
	second.PVC = *w.Volumes[0].PVC.DeepCopy()
	second.PVC.Name = "logs-db-0"
	second.PVC.UID = "logs-original"
	second.PVC.Spec.VolumeName = "logs-old"
	second.CopyID = "km-" + e.State.ID + "-1"
	second.TemporaryPVC = "km-migrate-" + e.State.ID + "-1"
	second.TemporaryUID = "logs-temporary"
	second.PV = *testPV("logs-old", "old", second.PVC.Name, second.PVC.UID)
	second.TargetPV = testPV("logs-new", "new", second.TemporaryPVC, second.TemporaryUID)
	temporary := second.PVC.DeepCopy()
	temporary.Name = second.TemporaryPVC
	temporary.UID = second.TemporaryUID
	temporary.Spec.VolumeName = second.TargetPV.Name
	temporary.Labels = map[string]string{labelKey: e.State.ID}
	for _, o := range []client.Object{&second.PVC, &second.PV, second.TargetPV, temporary} {
		require.NoError(t, e.Client.Create(context.Background(), o))
	}
	w.Template.Spec.Volumes = append(w.Template.Spec.Volumes, corev1.Volume{Name: "logs", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: second.PVC.Name}}})
	sts.Spec.Template = *w.Template.DeepCopy()
	require.NoError(t, e.Client.Update(context.Background(), &sts))
	var original corev1.Pod
	require.NoError(t, e.Client.Get(context.Background(), types.NamespacedName{Namespace: w.Namespace, Name: "db-0"}, &original))
	original.Spec.Volumes = w.Template.Spec.Volumes
	require.NoError(t, e.Client.Update(context.Background(), &original))
	w.Instance = &Instance{Pod: *original.DeepCopy(), StatefulSetSpec: sts.Spec.DeepCopy()}
	w.Volumes = append(w.Volumes, &second)
	for _, name := range []string{"db-1", "db-2"} {
		peer := original.DeepCopy()
		peer.Name = name
		peer.UID = types.UID(name + "-uid")
		peer.ResourceVersion = ""
		peer.Spec.NodeName = "peer"
		peer.Spec.Volumes = nil
		require.NoError(t, e.Client.Create(context.Background(), peer))
	}
	enableTestPrecopy(e)
	e.State.SourceRoles = map[string]string{"node-role.kubernetes.io/control-plane": "true", "node-role.kubernetes.io/etcd": "true"}
	var source corev1.Node
	require.NoError(t, e.Client.Get(context.Background(), types.NamespacedName{Name: "old"}, &source))
	for k, v := range e.State.SourceRoles {
		source.Labels[k] = v
	}
	require.NoError(t, e.Client.Update(context.Background(), &source))
	simulateInstanceControllers(e, w)
	return e, w
}

func singleVolumeInstanceFixture(t *testing.T) (*Engine, *Workload) {
	t.Helper()
	e, _, _ := fixture(t)
	w := e.State.Workloads[0]
	simulateInstanceControllers(e, w)
	return e, w
}

func simulateInstanceControllers(e *Engine, w *Workload) {
	e.State.ExecutorUser = "system:admin"
	base := e.Client.(client.WithWatch)
	e.Client = interceptor.NewClient(base, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, objs client.ObjectList, opts ...client.ListOption) error {
			if err := c.List(ctx, objs, opts...); err != nil {
				return err
			}
			if pods, ok := objs.(*corev1.PodList); ok {
				pods.ResourceVersion = "9900"
			}
			return nil
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
				review.Status.Allowed = true
				return nil
			}
			if review, ok := obj.(*authenticationv1.SelfSubjectReview); ok {
				review.Status.UserInfo.Username = "system:admin"
				return nil
			}
			options := &client.CreateOptions{}
			for _, o := range opts {
				o.ApplyToCreate(options)
			}
			if len(options.DryRun) > 0 {
				return nil
			}
			if obj.GetUID() == "" {
				obj.SetUID(types.UID("created-" + obj.GetName()))
			}
			if p, ok := obj.(*corev1.PersistentVolumeClaim); ok {
				p.Status.Phase = corev1.ClaimBound
			}
			if p, ok := obj.(*corev1.Pod); ok && p.Spec.NodeSelector[hostnameLabel] == e.State.Target.Hostname && metav1.GetControllerOf(p) != nil && metav1.GetControllerOf(p).Kind == "ReplicaSet" {
				p.Spec.NodeName = e.State.Target.Name
				p.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
			}
			return c.Create(ctx, obj, opts...)
		},
		SubResourceCreate: func(ctx context.Context, c client.Client, sub string, obj client.Object, body client.Object, opts ...client.SubResourceCreateOption) error {
			if sub != "eviction" {
				return errors.New("unexpected subresource")
			}
			p := obj.(*corev1.Pod).DeepCopy()
			markTerminated(p)
			if err := c.Status().Update(ctx, p); err != nil {
				return err
			}
			return c.Delete(ctx, obj, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: pointer(obj.GetUID())}})
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err := c.Delete(ctx, obj, opts...); err != nil {
				return err
			}
			if _, ok := obj.(*admissionv1.ValidatingAdmissionPolicyBinding); ok && w.Kind == kindStatefulSet {
				var exists corev1.Pod
				if err := c.Get(ctx, client.ObjectKeyFromObject(&w.Instance.Pod), &exists); apierrors.IsNotFound(err) {
					for _, v := range w.Volumes {
						var claim corev1.PersistentVolumeClaim
						if err := c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim); err != nil || claim.Spec.VolumeName != v.TargetPV.Name {
							return errors.New("controller attempted start before all PVCs rebound")
						}
					}
					replacement := w.Instance.Pod.DeepCopy()
					replacement.UID = "replacement-pod"
					replacement.ResourceVersion = ""
					replacement.Spec.NodeName = e.State.Target.Name
					return c.Create(ctx, replacement)
				}
			}
			return nil
		},
	})
	e.AdmissionProbe = interceptor.NewClient(base, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
			review.Status.Allowed = true
			return nil
		}
		options := &client.CreateOptions{}
		for _, o := range opts {
			o.ApplyToCreate(options)
		}
		if len(options.DryRun) == 0 {
			return errors.New("probe must never persist an object")
		}
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New(holdMessage(e.State, w)))
	}})
}

func TestInstanceMigrationKeepsControllerAndPeersAcrossTwoVolumes(t *testing.T) {
	e, w := instanceFixture(t)
	ctx := context.Background()
	saved := 0
	e.Save = func(s *State) error { saved++; return validateState(s) }
	require.NoError(t, e.Apply(ctx, true))
	require.Greater(t, saved, 10)
	require.Equal(t, phaseValidated, e.State.Phase)
	require.True(t, e.State.SourceRestored)
	for _, v := range w.Volumes {
		require.Equal(t, phaseStarted, v.Phase)
		require.NotEqual(t, v.PVC.UID, v.NewPVCUID)
		require.Equal(t, v.SourceDigest, v.TargetDigest)
	}
	for _, name := range []string{"db-1", "db-2"} {
		var peer corev1.Pod
		require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: name}, &peer))
		require.Equal(t, types.UID(name+"-uid"), peer.UID)
	}
	var sts appsv1.StatefulSet
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Name}, &sts))
	require.Equal(t, *w.Instance.StatefulSetSpec, sts.Spec)
	require.Equal(t, w.UID, sts.UID)
	require.NoError(t, e.Verify(ctx))
}

func TestInstanceRejectsNestedMountBeforeEviction(t *testing.T) {
	e, w := instanceFixture(t)
	for _, v := range w.Volumes {
		v.Precopy = &PrecopyProgress{Ready: true}
	}
	base := e.Hosts
	e.Hosts = hostFunc(func(ctx context.Context, h Host, cmd string) (string, error) {
		if h.Name == e.State.Target.Name && strings.HasSuffix(cmd, "--mode 'check-mounts'") {
			return "", errors.New("nested mount under target PV path")
		}
		return testRun(base, ctx, h, cmd)
	})
	require.ErrorContains(t, e.stopInstance(t.Context(), w), "nested mount")
	require.True(t, w.Instance.EvictionRequestedAt.IsZero())
	var pod corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
	require.Equal(t, w.Instance.Pod.UID, pod.UID)
}

func TestInstanceRepeatsFinalCopyAfterMountCheckFails(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.VerificationMode = "fast"
	require.NoError(t, e.ensureHold(t.Context(), w))
	require.NoError(t, e.Client.Delete(t.Context(), &w.Instance.Pod))
	w.Instance.StoppedAt = time.Now()
	w.Instance.EvictionResourceVersion = "123"
	w.Phase = phaseStopped
	v := w.Volumes[0]
	v.Phase = phaseStopped
	nested, copies := false, 0
	base := e.Hosts
	e.Hosts = hostFunc(func(ctx context.Context, h Host, cmd string) (string, error) {
		if nested && strings.HasSuffix(cmd, "--mode 'check-mounts'") {
			return "", errors.New("nested mount after final copy")
		}
		return testRun(base, ctx, h, cmd)
	})
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		require.False(t, view.Volume.CopySucceeded)
		copies++
		nested = copies == 1
		view.Volume.CopySucceeded = true
		return nil
	})

	view := volumeView(w, v)
	require.ErrorContains(t, e.copyVolume(t.Context(), view), "nested mount")
	require.Equal(t, phaseCopying, v.Phase)
	require.False(t, v.CopySucceeded)
	nested = false
	require.NoError(t, e.copyVolume(t.Context(), view))
	require.Equal(t, 2, copies)
	require.Equal(t, phaseVerified, v.Phase)
}

func TestInstanceCutoverRejectsRetainDrift(t *testing.T) {
	for _, tc := range []struct {
		name  string
		phase string
		pv    string
	}{
		{"source before switching", phaseVerified, "old-pv"},
		{"target on resume", phaseSwitching, "new-pv"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w := instanceFixture(t)
			require.NoError(t, e.ensureHold(t.Context(), w))
			require.NoError(t, e.Client.Delete(t.Context(), &w.Instance.Pod))
			w.Instance.StoppedAt = time.Now()
			w.Instance.EvictionResourceVersion = "123"
			digest := &Digest{SHA256: strings.Repeat("a", 64), Entries: 1}
			for _, v := range w.Volumes {
				v.Phase, v.SourceDigest, v.TargetDigest = phaseVerified, digest, digest
			}
			v := w.Volumes[0]
			v.Phase = tc.phase
			key := client.ObjectKey{Name: tc.pv}
			var pv corev1.PersistentVolume
			require.NoError(t, e.Client.Get(t.Context(), key, &pv))
			pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			require.NoError(t, e.Client.Update(t.Context(), &pv))

			require.ErrorContains(t, e.switchVolume(t.Context(), volumeView(w, v)), "Retain")

			require.NoError(t, e.Client.Get(t.Context(), key, &pv))
			require.Equal(t, corev1.PersistentVolumeReclaimDelete, pv.Spec.PersistentVolumeReclaimPolicy)
			var pvc corev1.PersistentVolumeClaim
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PVC), &pvc))
			require.Equal(t, v.PVC.UID, pvc.UID)
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: v.TemporaryPVC}, &pvc))
			require.Equal(t, v.TemporaryUID, pvc.UID)
		})
	}
}

func TestInstanceSecondVolumeFailureNeverRebindsFirst(t *testing.T) {
	e, w := instanceFixture(t)
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		if view.Volume == w.Volumes[1] && view.Volume.Phase == phaseCopying {
			return errors.New("disk error")
		}
		return nil
	})
	require.ErrorContains(t, e.Apply(context.Background(), true), "disk error")
	require.Equal(t, phaseStopped, w.Phase)
	require.NoError(t, e.checkHold(context.Background(), w))
	for _, v := range w.Volumes {
		var original corev1.PersistentVolumeClaim
		require.NoError(t, e.Client.Get(context.Background(), client.ObjectKeyFromObject(&v.PVC), &original))
		require.Equal(t, v.PVC.UID, original.UID)
	}
	// The held source stays stopped; a new run resumes and verifies all volumes.
	e.Copier = copierFunc(func(context.Context, *State, *Workload) error { return nil })
	require.NoError(t, e.Apply(context.Background(), true))
	require.NoError(t, e.Verify(context.Background()))
}

func TestInstanceResumeAfterPartialRebindDoesNotStartEarly(t *testing.T) {
	e, w := instanceFixture(t)
	failed := false
	baseSave := e.Save
	e.Save = func(s *State) error {
		if w.Volumes[0].Phase == phaseSwitched && w.Volumes[1].Phase != phaseSwitched && !failed {
			failed = true
			return errors.New("checkpoint unavailable")
		}
		return baseSave(s)
	}
	require.ErrorContains(t, e.Apply(context.Background(), true), "checkpoint unavailable")
	require.Equal(t, phaseSwitching, w.Phase)
	var pod corev1.Pod
	require.True(t, apierrors.IsNotFound(e.Client.Get(context.Background(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod)))
	require.NoError(t, e.checkHold(context.Background(), w))
	e.Save = baseSave
	require.NoError(t, e.Apply(context.Background(), true))
	require.NoError(t, e.Verify(context.Background()))
}

func TestInstanceProtectionFailureLeavesOriginalRunning(t *testing.T) {
	e, w := instanceFixture(t)
	e.AdmissionProbe = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
		if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
			review.Status.Allowed = true
			return nil
		}
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "db-0", errors.New("RBAC denied"))
	}})
	e.State.Options.WaitTimeout = time.Millisecond
	require.Error(t, e.Apply(context.Background(), true))
	var pod corev1.Pod
	require.NoError(t, e.Client.Get(context.Background(), client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
	require.True(t, podReady(&pod))
	var policies admissionv1.ValidatingAdmissionPolicyList
	require.NoError(t, e.Client.List(context.Background(), &policies))
	require.Empty(t, policies.Items)
}

func TestInstanceDeploymentMovesOneReplicaWithoutRollout(t *testing.T) {
	e, w := instanceFixture(t)
	ctx := context.Background()
	var oldPods corev1.PodList
	require.NoError(t, e.Client.List(ctx, &oldPods))
	for i := range oldPods.Items {
		require.NoError(t, e.Client.Delete(ctx, &oldPods.Items[i]))
	}
	w.Kind, w.Name, w.UID, w.Replicas, w.Owner = kindDeployment, "app", "app-uid", 2, nil
	w.Volumes = nil
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "demo"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "db:v1"}}}}
	w.Template = template
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: w.Name, Namespace: w.Namespace, UID: w.UID}, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(2)), Template: template}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "app-rs", Namespace: w.Namespace, UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kindDeployment, Name: d.Name, UID: d.UID, Controller: pointer(true)}}}, Spec: appsv1.ReplicaSetSpec{Replicas: pointer(int32(2)), Template: template}}
	require.NoError(t, e.Client.Create(ctx, d))
	require.NoError(t, e.Client.Create(ctx, rs))
	basePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "app-pod-0", Namespace: w.Namespace, UID: "app-source-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: pointer(true)}}, Labels: map[string]string{"app": "demo"}}, Spec: *template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	basePod.Spec.NodeName = e.State.Source.Name
	require.NoError(t, e.Client.Create(ctx, basePod))
	peer := basePod.DeepCopy()
	peer.Name = "app-pod-1"
	peer.UID = "app-peer-uid"
	peer.ResourceVersion = ""
	peer.Spec.NodeName = "peer"
	require.NoError(t, e.Client.Create(ctx, peer))
	w.Instance = &Instance{Pod: *basePod.DeepCopy(), ReplicaSet: rs.DeepCopy(), DeploymentSpec: d.Spec.DeepCopy()}
	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
	var after appsv1.Deployment
	require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(d), &after))
	require.Equal(t, d.Spec, after.Spec)
	var samePeer corev1.Pod
	require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(peer), &samePeer))
	require.Equal(t, peer.UID, samePeer.UID)
	var replacement corev1.Pod
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Instance.ReplacementName}, &replacement))
	require.True(t, ownedBy(&replacement, rs.UID))
	require.Equal(t, e.State.Target.Name, replacement.Spec.NodeName)
}

func TestValidateInstanceAcceptsControllerReplacedHoldPod(t *testing.T) {
	e, w, _ := startedDeploymentFixture(t)
	ctx := context.Background()
	// 控制器轮换目标 Pod，另建同一 ReplicaSet 的 Ready 副本。
	var replacement corev1.Pod
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Instance.ReplacementName}, &replacement))
	require.NoError(t, e.Client.Delete(ctx, &replacement))
	churned := replacement.DeepCopy()
	churned.Name, churned.UID, churned.ResourceVersion = "app-pod-2", "app-churned-uid", ""
	// 轮换后的模板不再钉目标节点；夹具的 Create 钩子只会自动调度仍钉目标的
	// RS Pod，这里去掉 nodeSelector 让副本落在 peer 节点。
	churned.Spec.NodeSelector = map[string]string{}
	churned.Spec.NodeName = "peer"
	require.NoError(t, e.Client.Create(ctx, churned))
	require.NoError(t, e.validateInstance(ctx, w))
	// 轮换后的副本回流源节点才构成成果回退，必须拒绝。
	require.NoError(t, e.Client.Delete(ctx, churned))
	regressed := churned.DeepCopy()
	regressed.UID, regressed.ResourceVersion = "app-regressed-uid", ""
	regressed.Spec.NodeName = e.State.Source.Name
	require.NoError(t, e.Client.Create(ctx, regressed))
	err := e.validateInstance(ctx, w)
	require.ErrorContains(t, err, "源节点")
}

func startedDeploymentFixture(t *testing.T) (*Engine, *Workload, *appsv1.ReplicaSet) {
	t.Helper()
	e, w := instanceFixture(t)
	ctx := context.Background()
	var oldPods corev1.PodList
	require.NoError(t, e.Client.List(ctx, &oldPods))
	for i := range oldPods.Items {
		require.NoError(t, e.Client.Delete(ctx, &oldPods.Items[i]))
	}
	w.Kind, w.Name, w.UID, w.Replicas, w.Owner = kindDeployment, "app", "app-uid", 2, nil
	w.Volumes = nil
	template := corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "demo"}}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "db:v1"}}}}
	w.Template = template
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: w.Name, Namespace: w.Namespace, UID: w.UID}, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(2)), Template: template}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: "app-rs", Namespace: w.Namespace, UID: "rs-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kindDeployment, Name: d.Name, UID: d.UID, Controller: pointer(true)}}}, Spec: appsv1.ReplicaSetSpec{Replicas: pointer(int32(2)), Template: template}}
	require.NoError(t, e.Client.Create(ctx, d))
	require.NoError(t, e.Client.Create(ctx, rs))
	basePod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "app-pod-0", Namespace: w.Namespace, UID: "app-source-uid", OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: pointer(true)}}, Labels: map[string]string{"app": "demo"}}, Spec: *template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	basePod.Spec.NodeName = e.State.Source.Name
	require.NoError(t, e.Client.Create(ctx, basePod))
	peer := basePod.DeepCopy()
	peer.Name, peer.UID, peer.ResourceVersion = "app-pod-1", "app-peer-uid", ""
	peer.Spec.NodeName = "peer"
	require.NoError(t, e.Client.Create(ctx, peer))
	w.Instance = &Instance{Pod: *basePod.DeepCopy(), ReplicaSet: rs.DeepCopy(), DeploymentSpec: d.Spec.DeepCopy()}
	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
	return e, w, rs
}

func TestInstanceDeletionWithoutTerminationBlocksSwitch(t *testing.T) {
	e, w := instanceFixture(t)
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		SubResourceCreate: func(ctx context.Context, c client.Client, sub string, obj, body client.Object, opts ...client.SubResourceCreateOption) error {
			return c.Delete(ctx, obj)
		},
	})
	require.ErrorContains(t, e.Apply(t.Context(), true), "未观察到终止")
	require.True(t, w.Instance.StoppedAt.IsZero())
	require.NotEqual(t, phaseSwitched, w.Volumes[0].Phase)
}

func TestInstanceCompletedResumeDoesNotUndoLaterCordon(t *testing.T) {
	e, _ := instanceFixture(t)
	ctx := context.Background()
	require.NoError(t, e.Apply(ctx, true))
	var source corev1.Node
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Name: e.State.Source.Name}, &source))
	source.Spec.Unschedulable = true
	require.NoError(t, e.Client.Update(ctx, &source))
	e.State.Options.RegistryConfig = "unavailable.yaml"
	e.LoadRegistryAuth = func() ([]byte, error) {
		t.Fatal("validated resume must not load registry credentials")
		return nil, nil
	}
	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Name: source.Name}, &source))
	require.True(t, source.Spec.Unschedulable)
}

func TestInstanceStartOnlyResumeSkipsRegistryCredentials(t *testing.T) {
	e, w := instanceFixture(t)
	interrupted := errors.New("simulated interruption after volume rebinding")
	e.Save = func(s *State) error {
		if w.Phase == phaseStarting {
			return interrupted
		}
		return validateState(s)
	}
	require.ErrorIs(t, e.Apply(t.Context(), true), interrupted)
	require.Equal(t, phaseStarting, w.Phase)
	e.Save = validateState
	e.State.Options.RegistryConfig = "unavailable.yaml"
	e.LoadRegistryAuth = func() ([]byte, error) {
		t.Fatal("start-only resume must not load registry credentials")
		return nil, nil
	}
	var output observationRecorder
	stale := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Namespace: w.Namespace, Name: "km-pull-" + e.State.ID, Labels: map[string]string{labelKey: e.State.ID},
	}}
	require.NoError(t, e.Client.Create(t.Context(), stale))
	e.Progress = &output
	require.NoError(t, e.Apply(t.Context(), true))
	var warnings []string
	for _, event := range output.snapshot() {
		if event.Level == progress.Warn {
			warnings = append(warnings, event.Message)
		}
	}
	require.Contains(t, strings.Join(warnings, "\n"), "发现任务残留的临时拉取 Secret "+stale.Namespace+"/"+stale.Name)
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(stale), &corev1.Secret{}))
	require.Equal(t, phaseValidated, e.State.Phase)
}

func TestInstanceHoldCannotExpandScope(t *testing.T) {
	e, w := instanceFixture(t)
	p, b := e.holdObjects(w)
	require.Equal(t, "request.namespace == \"app\"", p.Spec.MatchConditions[0].Expression)
	require.Equal(t, []admissionv1.OperationType{admissionv1.Create}, p.Spec.MatchConstraints.ResourceRules[0].Operations)
	require.Contains(t, p.Spec.MatchConditions[1].Expression, "logs-db-0")
	require.Equal(t, []admissionv1.ValidationAction{admissionv1.Deny}, b.Spec.ValidationActions)
	require.Equal(t, metav1.StatusReasonForbidden, *p.Spec.Validations[0].Reason)
	broader := p.DeepCopy()
	broader.Spec.MatchConditions[0].Expression = "true"
	require.False(t, sameHoldPolicy(broader, p))
	broader = p.DeepCopy()
	broader.Spec.MatchConstraints.ResourceRules[0].Resources = append(broader.Spec.MatchConstraints.ResourceRules[0].Resources, "secrets")
	require.False(t, sameHoldPolicy(broader, p))
	broader = p.DeepCopy()
	broader.Spec.MatchConstraints.ObjectSelector = &metav1.LabelSelector{MatchExpressions: []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpDoesNotExist}}}
	require.False(t, sameHoldPolicy(broader, p))
	defaulted := p.DeepCopy()
	defaulted.Spec.MatchConstraints.NamespaceSelector = &metav1.LabelSelector{}
	defaulted.Spec.MatchConstraints.ObjectSelector = &metav1.LabelSelector{}
	require.True(t, sameHoldPolicy(defaulted, p))
}

func TestInstancePlanIncludesOnlySelectedNamespaceAndPreservesServer(t *testing.T) {
	e, w := instanceFixture(t)
	// Only the lowest ordinal is on the source; never aggregate all replicas.
	state, err := e.Plan(context.Background(), e.State.Options)
	require.NoError(t, err)
	require.Len(t, state.Workloads, 1)
	require.Len(t, state.Workloads[0].Volumes, 2)
	require.Equal(t, w.Instance.Pod.UID, state.Workloads[0].Instance.Pod.UID)
	require.Empty(t, state.SourceRoles)
}

func TestInstanceStateAndSummaryPreserveIdentityWithoutSecrets(t *testing.T) {
	e, w := instanceFixture(t)
	w.Instance.Pod.Spec.Containers[0].Env = []corev1.EnvVar{{Name: "PASSWORD", Value: "do-not-export-this"}}
	data, err := json.Marshal(Summary(e.State))
	require.NoError(t, err)
	require.NotContains(t, string(data), "do-not-export-this")
	require.Contains(t, string(data), "logs-db-0")
	require.NoError(t, validateState(e.State))
	w.Instance.Pod.UID = ""
	require.Error(t, validateState(e.State))
}

func statelessStatefulSetFixture(t *testing.T) (*Engine, *appsv1.StatefulSet, *corev1.Pod, *corev1.Pod, *bool) {
	t.Helper()
	e, oldW := instanceFixture(t)
	// Disable instanceFixture's db-0 StatefulSet Delete hook (which asserts on oldW.Volumes).
	oldW.Kind = ""
	oldW.Volumes = nil
	ctx := context.Background()
	var oldPods corev1.PodList
	require.NoError(t, e.Client.List(ctx, &oldPods))
	for i := range oldPods.Items {
		require.NoError(t, e.Client.Delete(ctx, &oldPods.Items[i]))
	}
	var oldSts appsv1.StatefulSetList
	require.NoError(t, e.Client.List(ctx, &oldSts))
	for i := range oldSts.Items {
		require.NoError(t, e.Client.Delete(ctx, &oldSts.Items[i]))
	}

	template := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      map[string]string{"app.kubernetes.io/name": "alertmanager"},
			Annotations: map[string]string{"example.io/keep": "yes"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "alertmanager", Image: "db:v1"}},
			Volumes:    []corev1.Volume{{Name: "alertmanager-db", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}},
		},
	}
	sts := &appsv1.StatefulSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "alertmanager",
			Namespace: "app",
			UID:       "am-sts-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "monitoring.coreos.com/v1",
				Kind:       kindAlertmanager,
				Name:       "main",
				UID:        "am-cr-uid",
				Controller: pointer(true),
			}},
		},
		Spec: appsv1.StatefulSetSpec{
			Replicas:    pointer(int32(2)),
			ServiceName: "alertmanager-operated",
			Selector:    &metav1.LabelSelector{MatchLabels: map[string]string{"app.kubernetes.io/name": "alertmanager"}},
			Template:    template,
		},
		Status: appsv1.StatefulSetStatus{
			CurrentRevision: "am-rev-1",
			UpdateRevision:  "am-rev-1",
		},
	}
	require.NoError(t, e.Client.Create(ctx, sts))
	sts.Status = appsv1.StatefulSetStatus{
		CurrentRevision: "am-rev-1",
		UpdateRevision:  "am-rev-1",
	}
	require.NoError(t, e.Client.Status().Update(ctx, sts))

	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "alertmanager-0",
			Namespace: "app",
			UID:       "am-0-source-uid",
			Labels: map[string]string{
				"app.kubernetes.io/name":              "alertmanager",
				appsv1.StatefulSetPodNameLabel:        "alertmanager-0",
				appsv1.PodIndexLabel:                  "0",
				appsv1.ControllerRevisionHashLabelKey: "am-rev-1",
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       kindStatefulSet,
				Name:       sts.Name,
				UID:        sts.UID,
				Controller: pointer(true),
			}},
		},
		Spec: *template.Spec.DeepCopy(),
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	pod0.Spec.NodeName = e.State.Source.Name
	pod0.Spec.Hostname = "alertmanager-0"
	pod0.Spec.Subdomain = "alertmanager-operated"
	require.NoError(t, e.Client.Create(ctx, pod0))

	peer := pod0.DeepCopy()
	peer.Name = "alertmanager-1"
	peer.UID = "am-1-peer-uid"
	peer.ResourceVersion = ""
	peer.Labels[appsv1.StatefulSetPodNameLabel] = "alertmanager-1"
	peer.Labels[appsv1.PodIndexLabel] = "1"
	peer.Spec.NodeName = "peer"
	peer.Spec.Hostname = "alertmanager-1"
	require.NoError(t, e.Client.Create(ctx, peer))

	createdUnderHold := false
	base := e.Client.(client.WithWatch)
	e.Client = interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if p, ok := obj.(*corev1.Pod); ok && p.Spec.NodeSelector[hostnameLabel] == e.State.Target.Hostname && metav1.GetControllerOf(p) != nil && metav1.GetControllerOf(p).Kind == kindStatefulSet {
				var policies admissionv1.ValidatingAdmissionPolicyList
				if err := c.List(ctx, &policies); err == nil && len(policies.Items) > 0 {
					createdUnderHold = true
				}
				p.Spec.NodeName = e.State.Target.Name
				p.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	e.AdmissionProbe = interceptor.NewClient(base, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
			review.Status.Allowed = true
			return nil
		}
		options := &client.CreateOptions{}
		for _, o := range opts {
			o.ApplyToCreate(options)
		}
		if len(options.DryRun) == 0 {
			return errors.New("probe must never persist an object")
		}
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, obj.GetName(), errors.New(holdMessage(e.State, e.State.Workloads[0])))
	}})
	return e, sts, pod0, peer, &createdUnderHold
}

func TestInstanceStatelessStatefulSetMovesOneReplicaToTarget(t *testing.T) {
	e, sts, pod0, peer, createdUnderHold := statelessStatefulSetFixture(t)
	ctx := context.Background()

	state, err := e.Plan(ctx, e.State.Options)
	require.NoError(t, err)
	require.Len(t, state.Workloads, 1)
	require.Empty(t, state.Workloads[0].Volumes)
	require.Equal(t, kindStatefulSet, state.Workloads[0].Kind)
	e.State = state
	e.Save = func(s *State) error { return validateState(s) }
	e.State.Options.RegistryConfig = "unavailable.yaml"
	e.LoadRegistryAuth = func() ([]byte, error) {
		t.Fatal("stateless migration must not load registry credentials for admission dry runs")
		return nil, nil
	}

	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
	require.True(t, *createdUnderHold, "PVC-less StatefulSet Pod should be created directly on target while hold is active")

	var replacement corev1.Pod
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: "app", Name: "alertmanager-0"}, &replacement))
	require.NotEqual(t, pod0.UID, replacement.UID)
	require.True(t, ownedBy(&replacement, sts.UID))
	require.Equal(t, e.State.Target.Name, replacement.Spec.NodeName)
	require.Equal(t, e.State.Target.Hostname, replacement.Spec.NodeSelector[hostnameLabel])
	require.Equal(t, "alertmanager-0", replacement.Spec.Hostname)
	require.Equal(t, "alertmanager-operated", replacement.Spec.Subdomain)
	require.Equal(t, "am-rev-1", replacement.Labels[appsv1.ControllerRevisionHashLabelKey])
	require.Equal(t, "alertmanager-0", replacement.Labels[appsv1.StatefulSetPodNameLabel])
	require.Equal(t, "0", replacement.Labels[appsv1.PodIndexLabel])
	require.Equal(t, e.State.ID, replacement.Labels[labelKey])
	require.Equal(t, "yes", replacement.Annotations["example.io/keep"])

	var samePeer corev1.Pod
	require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(peer), &samePeer))
	require.Equal(t, peer.UID, samePeer.UID)

	var afterSts appsv1.StatefulSet
	require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(sts), &afterSts))
	require.Equal(t, sts.Spec, afterSts.Spec)

	var policies admissionv1.ValidatingAdmissionPolicyList
	require.NoError(t, e.Client.List(ctx, &policies))
	require.Empty(t, policies.Items)
}

func TestInstanceStatelessStatefulSetPlanRejectsUnsafeShapes(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(sts *appsv1.StatefulSet, pod *corev1.Pod)
		want   string
	}{
		{
			name: "volumeClaimTemplates mismatch",
			mutate: func(sts *appsv1.StatefulSet, _ *corev1.Pod) {
				sts.Spec.VolumeClaimTemplates = []corev1.PersistentVolumeClaim{{ObjectMeta: metav1.ObjectMeta{Name: "data"}}}
			},
			want: "声明了 PVC",
		},
		{
			name: "template hostPath",
			mutate: func(sts *appsv1.StatefulSet, _ *corev1.Pod) {
				sts.Spec.Template.Spec.Volumes = append(sts.Spec.Template.Spec.Volumes, corev1.Volume{
					Name:         "host",
					VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/tmp"}},
				})
			},
			want: "hostPath/ephemeral",
		},
		{
			name: "rolling update in progress",
			mutate: func(sts *appsv1.StatefulSet, _ *corev1.Pod) {
				sts.Status.UpdateRevision = "am-rev-2"
			},
			want: "正在滚动更新",
		},
		{
			name: "pod revision behind updateRevision",
			mutate: func(sts *appsv1.StatefulSet, pod *corev1.Pod) {
				sts.Status.CurrentRevision = "am-rev-2"
				sts.Status.UpdateRevision = "am-rev-2"
				pod.Labels[appsv1.ControllerRevisionHashLabelKey] = "am-rev-1"
			},
			want: "正在滚动更新",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e, sts, pod0, _, _ := statelessStatefulSetFixture(t)
			tc.mutate(sts, pod0)
			status := sts.Status
			require.NoError(t, e.Client.Update(t.Context(), sts))
			sts.Status = status
			require.NoError(t, e.Client.Status().Update(t.Context(), sts))
			require.NoError(t, e.Client.Update(t.Context(), pod0))
			_, err := e.Plan(t.Context(), e.State.Options)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestInstanceStatelessStatefulSetResumeReusesCreatedTargetPod(t *testing.T) {
	e, _, _, _, _ := statelessStatefulSetFixture(t)
	ctx := context.Background()

	state, err := e.Plan(ctx, e.State.Options)
	require.NoError(t, err)
	e.State = state

	interrupted := false
	e.Save = func(s *State) error {
		if err := validateState(s); err != nil {
			return err
		}
		if !interrupted && len(s.Workloads) == 1 && s.Workloads[0].Instance.ReplacementUID != "" && s.Workloads[0].Phase != phaseStarted {
			interrupted = true
			return errors.New("simulated checkpoint failure after target pod create")
		}
		return nil
	}
	require.ErrorContains(t, e.Apply(ctx, true), "simulated checkpoint failure")
	require.True(t, interrupted)

	path := t.TempDir() + "/state.json"
	require.NoError(t, SaveState(path, e.State))
	loaded, err := LoadState(path)
	require.NoError(t, err)
	e.State = loaded
	e.Save = func(s *State) error { return validateState(s) }

	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
}
