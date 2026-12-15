package nodemigrate

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// deploymentFixture 把 STS 夹具改造成单副本 Deployment + 独占 PVC 场景：
// 原 Pod 改由 ReplicaSet 拥有，模板保持挂载原有两块 claim，控制器快照
// 换成 Deployment/RS。镜像常驻备份服务（单副本、无 owner 的 PVC）的形态。
func deploymentFixture(t *testing.T, mutate func(d *appsv1.Deployment, rs *appsv1.ReplicaSet)) (*Engine, *Workload) {
	t.Helper()
	e, w := instanceFixture(t)
	ctx := context.Background()
	template := w.Template.DeepCopy()
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: w.Name, Namespace: w.Namespace, UID: types.UID(w.Name + "-deployment-uid")}, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(1)), Template: *template.DeepCopy()}}
	rs := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: w.Name + "-rs", Namespace: w.Namespace, UID: types.UID(w.Name + "-rs-uid"), OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kindDeployment, Name: d.Name, UID: d.UID, Controller: pointer(true)}}}, Spec: appsv1.ReplicaSetSpec{Replicas: pointer(int32(1)), Template: *template.DeepCopy()}}
	if mutate != nil {
		mutate(d, rs)
	}
	var pod corev1.Pod
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Instance.Pod.Name}, &pod))
	pod.OwnerReferences = []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: rs.Name, UID: rs.UID, Controller: pointer(true)}}
	require.NoError(t, e.Client.Update(ctx, &pod))
	require.NoError(t, e.Client.Create(ctx, d))
	require.NoError(t, e.Client.Create(ctx, rs))
	w.Kind, w.UID, w.Replicas, w.Owner = kindDeployment, d.UID, 1, nil
	w.Template = *d.Spec.Template.DeepCopy()
	w.Instance.StatefulSetSpec = nil
	w.Instance.ReplicaSet = rs.DeepCopy()
	w.Instance.DeploymentSpec = d.Spec.DeepCopy()
	w.Instance.Pod = *pod.DeepCopy()
	return e, w
}

func TestPlanIncludesSingleReplicaDeploymentVolumes(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	state, err := e.Plan(t.Context(), e.State.Options)
	require.NoError(t, err)
	require.Len(t, state.Workloads, 1)
	got := state.Workloads[0]
	require.Equal(t, kindDeployment, got.Kind)
	require.NotNil(t, got.Instance.DeploymentSpec)
	require.NotNil(t, got.Instance.ReplicaSet)
	require.Len(t, got.Volumes, 2)
	require.Equal(t, w.Volumes[0].PVC.UID, got.Volumes[0].PVC.UID)
	require.Equal(t, w.Volumes[1].PVC.UID, got.Volumes[1].PVC.UID)
	// 带卷的 Deployment 检查点本身合法，档位默认归档。
	require.NoError(t, validateState(state))
	require.Equal(t, "strict", state.Options.VerificationMode)
}

func TestPlanRejectsMultiReplicaDeploymentWithPVC(t *testing.T) {
	e, _ := deploymentFixture(t, func(d *appsv1.Deployment, rs *appsv1.ReplicaSet) {
		two := int32(2)
		d.Spec.Replicas, rs.Spec.Replicas = &two, &two
	})
	_, err := e.Plan(t.Context(), e.State.Options)
	require.ErrorContains(t, err, "带 PVC 的 Deployment 仅支持单副本")
}

func TestPlanRejectsDeploymentTemplateClaimMismatch(t *testing.T) {
	e, _ := deploymentFixture(t, func(d *appsv1.Deployment, rs *appsv1.ReplicaSet) {
		// 模板不再挂载 logs claim，但原 Pod 仍挂载两块——目标 Pod 按
		// 模板创建，会迁移一块它根本不会挂载的卷。
		d.Spec.Template.Spec.Volumes = d.Spec.Template.Spec.Volumes[:1]
		rs.Spec.Template.Spec.Volumes = rs.Spec.Template.Spec.Volumes[:1]
	})
	_, err := e.Plan(t.Context(), e.State.Options)
	require.ErrorContains(t, err, "Pod 与 Deployment 模板的 PVC 清单不一致")
}

func TestPlanRejectsDeploymentTemplateHostPath(t *testing.T) {
	e, _ := deploymentFixture(t, func(d *appsv1.Deployment, rs *appsv1.ReplicaSet) {
		// webhook 在原 Pod 创建时剥掉了模板里的 hostPath 卷：原 Pod 干净，
		// 但目标 Pod 按模板创建会挂载这个从未检查过的路径。
		host := corev1.Volume{Name: "host-leak", VolumeSource: corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/var/run/leak"}}}
		d.Spec.Template.Spec.Volumes = append(d.Spec.Template.Spec.Volumes, host)
		rs.Spec.Template.Spec.Volumes = append(rs.Spec.Template.Spec.Volumes, host)
	})
	_, err := e.Plan(t.Context(), e.State.Options)
	require.ErrorContains(t, err, "Deployment 模板含 hostPath/ephemeral 卷")
}

func TestPlanRejectsDeploymentClaimOwnedByForeignOwner(t *testing.T) {
	e, _ := deploymentFixture(t, nil)
	var claim corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: e.State.Workloads[0].Namespace, Name: "logs-db-0"}, &claim))
	claim.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "Pod", Name: "db-0", UID: "db-0-uid", Controller: pointer(true)}}
	require.NoError(t, e.Client.Update(t.Context(), &claim))
	_, err := e.Plan(t.Context(), e.State.Options)
	require.ErrorContains(t, err, "PVC owner 不是原 Deployment")
}

func TestApplyMigratesSingleReplicaDeploymentWithVolumes(t *testing.T) {
	e, w := deploymentFixture(t, nil)
	ctx := t.Context()
	require.NoError(t, e.Apply(ctx, true))
	require.NoError(t, e.Verify(ctx))
	// 替换 Pod 归原 ReplicaSet、调度到目标节点、按模板挂载原 claim 名。
	var replacement corev1.Pod
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Instance.ReplacementName}, &replacement))
	require.True(t, ownedBy(&replacement, w.Instance.ReplicaSet.UID))
	require.Equal(t, e.State.Target.Name, replacement.Spec.NodeName)
	require.Len(t, replacement.Spec.Volumes, 2)
	for _, volume := range w.Volumes {
		require.Equal(t, phaseStarted, volume.Phase)
		require.NotEqual(t, volume.PVC.UID, volume.NewPVCUID)
		require.Equal(t, volume.SourceDigest, volume.TargetDigest)
		var claim corev1.PersistentVolumeClaim
		require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: volume.PVC.Name}, &claim))
		require.Equal(t, volume.NewPVCUID, claim.UID)
		require.Equal(t, volume.TargetPV.Name, claim.Spec.VolumeName)
	}
	// Deployment 本体不发生任何模板或副本改动。
	var after appsv1.Deployment
	require.NoError(t, e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: w.Name}, &after))
	require.Equal(t, w.Instance.DeploymentSpec, &after.Spec)
	require.NoError(t, validateState(e.State))
}
