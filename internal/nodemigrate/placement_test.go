package nodemigrate

import (
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestPlanRejectsMissingHostnameAndApplyRejectsDriftBeforeEviction(t *testing.T) {
	for _, node := range []string{"old", "new"} {
		t.Run(node, func(t *testing.T) {
			e, w := singleVolumeInstanceFixture(t)
			var current corev1.Node
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Name: node}, &current))
			delete(current.Labels, hostnameLabel)
			require.NoError(t, e.Client.Update(t.Context(), &current))
			_, err := e.Plan(t.Context(), e.State.Options)
			require.Error(t, err)

			current.Labels = map[string]string{hostnameLabel: "changed.example"}
			require.NoError(t, e.Client.Update(t.Context(), &current))
			require.ErrorContains(t, e.Apply(t.Context(), true), "hostname")
			require.True(t, w.Instance.EvictionRequestedAt.IsZero())
			var original corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &original))
			require.Equal(t, w.Instance.Pod.UID, original.UID)
			require.Nil(t, original.DeletionTimestamp)
		})
	}
}

func TestDeploymentRewritesOnlyReplacementHostnameAndPreservesOwner(t *testing.T) {
	selector := map[string]string{hostnameLabel: "old", "example.com/disk": "ssd"}
	e, w := deploymentFixture(t, func(d *appsv1.Deployment, rs *appsv1.ReplicaSet) {
		d.Spec.Template.Spec.NodeSelector = selector
		rs.Spec.Template.Spec.NodeSelector = selector
	})
	var target corev1.Node
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Name: e.State.Target.Name}, &target))
	target.Labels["example.com/disk"] = "ssd"
	require.NoError(t, e.Client.Update(t.Context(), &target))
	require.NoError(t, e.Apply(t.Context(), true))
	var replacement corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: w.Instance.ReplacementName}, &replacement))
	require.Equal(t, w.Instance.ReplicaSet.UID, metav1.GetControllerOf(&replacement).UID)
	require.Equal(t, map[string]string{hostnameLabel: "new", "example.com/disk": "ssd"}, replacement.Spec.NodeSelector)
	var d appsv1.Deployment
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Namespace: w.Namespace, Name: w.Name}, &d))
	require.Equal(t, *w.Instance.DeploymentSpec, d.Spec)
	require.Equal(t, selector, d.Spec.Template.Spec.NodeSelector)
}

func TestReplacementOnUnplannedNodeIsNotAdopted(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	pod := w.Instance.Pod.DeepCopy()
	require.NoError(t, e.Client.Delete(t.Context(), pod))
	pod.UID, pod.ResourceVersion, pod.Spec.NodeName = "replacement", "", "third"
	require.NoError(t, e.Client.Create(t.Context(), pod))
	require.ErrorContains(t, e.waitTargetInstance(t.Context(), w, pod.Name, w.UID), "目标实例身份/节点不符")
	require.Empty(t, w.Instance.ReplacementUID)
	require.True(t, w.Instance.ReadyAt.IsZero())
}
