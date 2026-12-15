package nodemigrate

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestApplyResumesAfterBindingPodCreateResponseLost(t *testing.T) {
	ctx := t.Context()
	e, w, cfg := fixture(t)
	base := e.Client
	source := w.Volume.PV.DeepCopy()
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(source), source))
	source.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	require.NoError(t, base.Update(ctx, source))

	cfg.StatePath = filepath.Join(t.TempDir(), "state.json")
	plan, err := e.Plan(ctx, cfg)
	require.NoError(t, err)
	v := plan.Workloads[0].Volumes[0]
	tempKey := client.ObjectKey{Namespace: w.Namespace, Name: v.TemporaryPVC}
	bindKey := client.ObjectKey{Namespace: w.Namespace, Name: "bind-" + v.TemporaryPVC}
	e.Save = func(s *State) error { return SaveState(cfg.StatePath, s) }
	simulateInstanceControllers(e, plan.Workloads[0])
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			switch client.ObjectKeyFromObject(obj) {
			case tempKey:
				// WaitForFirstConsumer leaves the PVC pending until a Pod is scheduled.
				pvc := obj.(*corev1.PersistentVolumeClaim)
				pvc.Status.Phase = corev1.ClaimPending
				return c.Status().Update(ctx, pvc)
			case bindKey:
				return context.DeadlineExceeded
			}
			return nil
		},
	})
	require.ErrorIs(t, e.Apply(ctx, true), context.DeadlineExceeded)

	var temp, original corev1.PersistentVolumeClaim
	var helper, pod corev1.Pod
	require.NoError(t, base.Get(ctx, tempKey, &temp))
	require.Equal(t, plan.ID, temp.Labels[labelKey])
	require.Equal(t, v.PVC.Spec.Resources, temp.Spec.Resources)
	require.Equal(t, v.PVC.Spec.StorageClassName, temp.Spec.StorageClassName)
	require.Empty(t, temp.Spec.VolumeName)
	require.NoError(t, base.Get(ctx, bindKey, &helper))
	require.Equal(t, plan.Target.Hostname, helper.Spec.NodeSelector[hostnameLabel])
	require.Equal(t, temp.Name, helper.Spec.Volumes[0].PersistentVolumeClaim.ClaimName)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(&w.Instance.Pod), &pod))
	require.Equal(t, w.Instance.Pod.UID, pod.UID)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &original))
	require.Equal(t, v.PVC.UID, original.UID)
	require.Equal(t, source.Name, original.Spec.VolumeName)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(source), source))
	require.Equal(t, corev1.PersistentVolumeReclaimRetain, source.Spec.PersistentVolumeReclaimPolicy)

	// The provisioner finishes binding while the migration process is down.
	target := testPV("provisioned-pv", plan.Target.Hostname, temp.Name, temp.UID)
	target.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
	require.NoError(t, base.Create(ctx, target))
	temp.Spec.VolumeName = target.Name
	require.NoError(t, base.Update(ctx, &temp))
	temp.Status.Phase = corev1.ClaimBound
	require.NoError(t, base.Status().Update(ctx, &temp))

	resumed, err := LoadState(cfg.StatePath)
	require.NoError(t, err)
	saved := resumed.Workloads[0].Volumes[0]
	require.Equal(t, phasePreparing, saved.Phase)
	require.NotEmpty(t, saved.TemporaryUID)
	require.Equal(t, temp.UID, saved.TemporaryUID)
	require.Nil(t, saved.TargetPV)
	e = &Engine{Client: base, State: resumed, Save: e.Save, Hosts: e.Hosts, Copier: e.Copier}
	simulateInstanceControllers(e, resumed.Workloads[0])
	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
	require.True(t, apierrors.IsNotFound(base.Get(ctx, bindKey, &helper)))
	require.True(t, apierrors.IsNotFound(base.Get(ctx, tempKey, &temp)))
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &original))
	require.NotEqual(t, v.PVC.UID, original.UID)
	require.Equal(t, target.Name, original.Spec.VolumeName)
	require.NoError(t, base.Get(ctx, client.ObjectKeyFromObject(target), target))
	require.Equal(t, corev1.PersistentVolumeReclaimRetain, target.Spec.PersistentVolumeReclaimPolicy)
	done, err := LoadState(cfg.StatePath)
	require.NoError(t, err)
	require.Equal(t, phaseValidated, done.Phase)
	require.Equal(t, original.UID, done.Workloads[0].Volumes[0].NewPVCUID)
}

func TestPrepareVolumeRejectsChangedBindingsBeforeCutover(t *testing.T) {
	for _, tc := range []struct{ change, want string }{
		{"source-rebound", "源 PVC 绑定已改变"},
		{"foreign-claim", "临时 PVC 不属于本次迁移"},
		{"replaced-claim", "临时 PVC UID 改变"},
		{"wrong-node", "目标 PV 节点或 claimRef 不匹配"},
		{"foreign-claim-ref", "目标 PV 节点或 claimRef 不匹配"},
	} {
		t.Run(tc.change, func(t *testing.T) {
			ctx := t.Context()
			e, w := singleVolumeInstanceFixture(t)
			v := w.Volumes[0]
			target := v.TargetPV.DeepCopy()
			v.Phase, v.TargetPV = phasePreparing, nil
			var temp corev1.PersistentVolumeClaim
			require.NoError(t, e.Client.Get(ctx, client.ObjectKey{Namespace: w.Namespace, Name: v.TemporaryPVC}, &temp))
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(target), target))
			target.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			switch tc.change {
			case "source-rebound":
				v.PVC.UID = "previous-source"
			case "foreign-claim":
				temp.Labels[labelKey] = "different-migration"
				require.NoError(t, e.Client.Update(ctx, &temp))
			case "replaced-claim":
				v.TemporaryUID = "previous-temp"
			case "wrong-node":
				target.Spec.NodeAffinity = v.PV.Spec.NodeAffinity.DeepCopy()
			case "foreign-claim-ref":
				target.Spec.ClaimRef.UID = "another-claim"
			}
			require.NoError(t, e.Client.Update(ctx, target))
			require.ErrorContains(t, e.prepareVolume(ctx, volumeView(w, v)), tc.want)
			require.Nil(t, v.TargetPV)
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(target), target))
			require.Equal(t, corev1.PersistentVolumeReclaimDelete, target.Spec.PersistentVolumeReclaimPolicy)
			var current corev1.PersistentVolumeClaim
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(&temp), &current))
			require.Equal(t, temp.UID, current.UID)
			require.NoError(t, e.Client.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &current))
			require.Equal(t, v.PV.Name, current.Spec.VolumeName)
		})
	}
}

func TestDeletePVCRefusesNameReuseDuringDeletion(t *testing.T) {
	e, w, _ := fixture(t)
	claim := &w.Volume.PVC
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			options := (&client.DeleteOptions{}).ApplyOptions(opts)
			require.NotNil(t, options.Preconditions)
			require.Equal(t, &claim.UID, options.Preconditions.UID)
			if err := c.Delete(ctx, obj, opts...); err != nil {
				return err
			}
			replacement := claim.DeepCopy()
			replacement.UID, replacement.Spec.VolumeName = "unrelated-uid", "unrelated-pv"
			return c.Create(ctx, replacement)
		},
	})
	require.ErrorContains(t, e.DeletePVC(t.Context(), claim), "PVC 名称已被其他对象使用")
	var live corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(claim), &live))
	require.Equal(t, "unrelated-uid", string(live.UID))
	require.Equal(t, "unrelated-pv", live.Spec.VolumeName)
}
