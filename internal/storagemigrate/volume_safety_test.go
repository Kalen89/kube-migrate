package storagemigrate

import (
	"context"
	"errors"
	"testing"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestStorageRejectsUnsafeProvisioningBeforeDowntime(t *testing.T) {
	for _, change := range []string{"same-csi-handle", "same-nfs-export", "wrong-claim", "wrong-provisioner"} {
		t.Run(change, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			var source corev1.PersistentVolume
			require.NoError(t, c.Get(ctx, client.ObjectKey{Name: "pv-data"}, &source))
			if change == "same-nfs-export" {
				source.Spec.NFS = &corev1.NFSVolumeSource{Server: "nfs.example", Path: "/data"}
			} else {
				source.Spec.CSI = &corev1.CSIPersistentVolumeSource{Driver: "example.test/driver", VolumeHandle: "source"}
			}
			require.NoError(t, c.Update(ctx, &source))
			plan, err := PlanStorage(ctx, c, options)
			require.NoError(t, err)
			r := testStorageRunner(&simulatedStorageClient{Client: c}, plan, owner)
			r.Copier = testStorageCopier(func(context.Context, *nodemigrate.State, *nodemigrate.Workload) error {
				return errors.New("copy attempted on unsafe storage")
			})
			v := &plan.Volumes[0]
			temp, err := r.prepareClaim(ctx, v)
			require.NoError(t, err)
			var target corev1.PersistentVolume
			require.NoError(t, c.Get(ctx, client.ObjectKey{Name: temp.Spec.VolumeName}, &target))
			require.NotEqual(t, source.UID, target.UID)
			// Different PV objects and mount options can still refer to the same data.
			switch change {
			case "same-csi-handle":
				target.Spec.CSI.VolumeHandle = source.Spec.CSI.VolumeHandle
				target.Spec.CSI.VolumeAttributes = map[string]string{"class": "fast"}
			case "same-nfs-export":
				target.Spec.CSI = nil
				target.Spec.NFS = source.Spec.NFS.DeepCopy()
				target.Spec.NFS.ReadOnly = true
			case "wrong-claim":
				target.Spec.ClaimRef.UID = "unrelated"
			case "wrong-provisioner":
				target.Annotations[provisionedBy] = "other.test/driver"
			}
			require.NoError(t, c.Update(ctx, &target))
			err = r.run(ctx)
			var live appsv1.Deployment
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(owner), &live))
			require.Equal(t, int32(1), *live.Spec.Replicas)
			require.Empty(t, live.Annotations[storageHoldKey])
			var original corev1.PersistentVolumeClaim
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &original))
			require.Equal(t, v.PVC.UID, original.UID)
			require.Equal(t, source.Name, original.Spec.VolumeName)
			require.Nil(t, v.TargetPV)
			require.False(t, v.CopySucceeded)
			require.ErrorContains(t, err, "目标 PV 不是本次 PVC 新供给的独立卷")
		})
	}
}

func cutoverBeforeRestart(t *testing.T, r *storageRunner) {
	t.Helper()
	r.Copier = testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
		w.Volume.CopySucceeded = true
		return nil
	})
	require.NoError(t, r.prepareStorage(t.Context()))
	require.NoError(t, r.setPhase(phaseStopping))
	require.NoError(t, r.cutoverStorage(t.Context()))
	require.NoError(t, r.verifyStorageClaims(t.Context()))
}

func TestStorageRechecksBindingsBeforeRestart(t *testing.T) {
	for _, tc := range []struct{ change, want string }{
		{"replaced-pvc", "迁移后 PVC data 的身份或绑定改变"},
		{"wrong-claim-ref", "迁移后 PV "},
		{"resized-pvc", "请求的容量 3Gi 与计划 2Gi 不符"},
		{"undersized-pv", "容量 1Gi 小于请求的 2Gi"},
		{"controller-changed", "恢复前工作负载 generation 改变"},
	} {
		t.Run(tc.change, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			options.TargetSize = pointer(resource.MustParse("2Gi"))
			plan, err := PlanStorage(ctx, c, options)
			require.NoError(t, err)
			r := testStorageRunner(&simulatedStorageClient{Client: c}, plan, owner)
			cutoverBeforeRestart(t, r)
			require.Equal(t, phaseStarting, plan.Phase)

			v := &plan.Volumes[0]
			var claim corev1.PersistentVolumeClaim
			var pv corev1.PersistentVolume
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim))
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(v.TargetPV), &pv))
			switch tc.change {
			case "replaced-pvc":
				require.NoError(t, c.Delete(ctx, &claim))
				claim.UID, claim.ResourceVersion = "replacement", ""
				require.NoError(t, c.Create(ctx, &claim))
				pv.Spec.ClaimRef.UID = claim.UID
				require.NoError(t, c.Update(ctx, &pv))
			case "wrong-claim-ref":
				pv.Spec.ClaimRef.UID = "someone-else"
				require.NoError(t, c.Update(ctx, &pv))
			case "resized-pvc":
				claim.Spec.Resources.Requests[corev1.ResourceStorage] = resource.MustParse("3Gi")
				require.NoError(t, c.Update(ctx, &claim))
			case "undersized-pv":
				pv.Spec.Capacity[corev1.ResourceStorage] = resource.MustParse("1Gi")
				require.NoError(t, c.Update(ctx, &pv))
			case "controller-changed":
				var changed appsv1.Deployment
				require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(owner), &changed))
				changed.Generation++
				require.NoError(t, c.Update(ctx, &changed))
			}
			require.ErrorContains(t, r.run(ctx), tc.want)
			var live appsv1.Deployment
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(owner), &live))
			require.Zero(t, *live.Spec.Replicas)
			require.Equal(t, plan.ID, live.Annotations[storageHoldKey])
			var source corev1.PersistentVolume
			require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&v.PV), &source))
			require.Equal(t, v.PV.UID, source.UID)
			require.Equal(t, corev1.PersistentVolumeReclaimRetain, source.Spec.PersistentVolumeReclaimPolicy)
		})
	}
}

func TestStorageRecreationProtectsClaimsOutsideMigration(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindStatefulSet)
	plan, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	sim := &simulatedStorageClient{Client: c}
	r := testStorageRunner(sim, plan, owner)
	cutoverBeforeRestart(t, r)
	require.Equal(t, phaseRecreating, plan.Phase)

	// A claim outside the migration could be garbage-collected with the old controller.
	var extra corev1.PersistentVolumeClaim
	key := client.ObjectKey{Namespace: options.Namespace, Name: "already-fast"}
	require.NoError(t, c.Get(ctx, key, &extra))
	extra.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: "apps/v1", Kind: kindStatefulSet, Name: owner.GetName(), UID: owner.GetUID(),
	}}
	require.NoError(t, c.Update(ctx, &extra))
	require.ErrorContains(t, r.run(ctx), "PVC already-fast 仍归属于待删除的 StatefulSet")
	var live appsv1.StatefulSet
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(owner), &live))
	require.Equal(t, owner.GetUID(), live.UID)
	require.Zero(t, *live.Spec.Replicas)
	saved, err := LoadStorageMigration(options.StatePath)
	require.NoError(t, err)
	require.False(t, saved.RecreateStarted)

	extra.OwnerReferences = nil
	require.NoError(t, c.Update(ctx, &extra))
	require.NoError(t, testStorageRunner(sim, saved, owner).run(ctx))
	require.NoError(t, VerifyStorage(ctx, c, saved))
	var kept corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(ctx, key, &kept))
	require.Equal(t, extra.UID, kept.UID)
	require.Equal(t, extra.Spec.VolumeName, kept.Spec.VolumeName)
}
