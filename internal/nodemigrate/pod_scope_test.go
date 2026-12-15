package nodemigrate

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func addPodScopeDeployment(t *testing.T, e *Engine, namespace, name string) *corev1.Pod {
	t.Helper()
	template := corev1.PodTemplateSpec{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "db:v1"}}}}
	deployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace, UID: types.UID(name + "-deployment")}, Spec: appsv1.DeploymentSpec{Replicas: pointer(int32(1)), Template: template}}
	replicaSet := &appsv1.ReplicaSet{ObjectMeta: metav1.ObjectMeta{Name: name + "-rs", Namespace: namespace, UID: types.UID(name + "-rs"), OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: kindDeployment, Name: name, UID: deployment.UID, Controller: pointer(true)}}}, Spec: appsv1.ReplicaSetSpec{Replicas: pointer(int32(1)), Template: template}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-pod", Namespace: namespace, UID: types.UID(name + "-pod"), OwnerReferences: []metav1.OwnerReference{{APIVersion: "apps/v1", Kind: "ReplicaSet", Name: replicaSet.Name, UID: replicaSet.UID, Controller: pointer(true)}}}, Spec: *template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	pod.Spec.NodeName = e.State.Source.Name
	for _, object := range []client.Object{deployment, replicaSet, pod} {
		require.NoError(t, e.Client.Create(t.Context(), object))
	}
	return pod
}

func TestPodScopeSelectsOneInstanceAndEveryVolume(t *testing.T) {
	e, w := instanceFixture(t)
	other := addPodScopeDeployment(t, e, w.Namespace, "another")
	options := e.State.Options
	options.Pod = w.Instance.Pod.Name
	options.Source = ""
	require.NoError(t, ValidatePlanOptions(options))
	require.ErrorContains(t, ValidateOptions(options), "--source")
	state, err := e.Plan(t.Context(), options)
	require.NoError(t, err)
	require.Equal(t, w.Instance.Pod.Spec.NodeName, state.Options.Source)
	require.Len(t, state.Workloads, 1)
	require.Equal(t, options.Pod, state.Options.Pod)
	require.Equal(t, w.Instance.Pod.UID, state.Workloads[0].Instance.Pod.UID)
	require.Len(t, state.Workloads[0].Volumes, 2)
	require.Equal(t, w.Volumes[0].PVC.UID, state.Workloads[0].Volumes[0].PVC.UID)
	require.Equal(t, w.Volumes[1].PVC.UID, state.Workloads[0].Volumes[1].PVC.UID)
	incoming := state.Capacity.Incoming[corev1.ResourcePods]
	require.Equal(t, int64(1), incoming.Value())
	var unchanged corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(other), &unchanged))
	require.Equal(t, other.UID, unchanged.UID)
	require.NoError(t, validateState(state))
}

func TestPodScopeIgnoresUnrelatedUnsafeInstances(t *testing.T) {
	for _, kind := range []string{"ownerless", "not-ready", "unsupported-controller"} {
		t.Run(kind, func(t *testing.T) {
			e, w := instanceFixture(t)
			other := w.Instance.Pod.DeepCopy()
			other.Name, other.UID, other.ResourceVersion = "a-unrelated", "unrelated-uid", ""
			other.Spec.Volumes = nil
			switch kind {
			case "ownerless":
				other.OwnerReferences = nil
			case "not-ready":
				other.Status.Conditions[0].Status = corev1.ConditionFalse
			case "unsupported-controller":
				other.OwnerReferences[0].Kind = "Job"
			}
			require.NoError(t, e.Client.Create(t.Context(), other))
			options := e.State.Options
			options.Pod = w.Instance.Pod.Name
			state, err := e.Plan(t.Context(), options)
			require.NoError(t, err)
			require.Len(t, state.Workloads, 1)
			require.Equal(t, w.Instance.Pod.UID, state.Workloads[0].Instance.Pod.UID)
		})
	}
}

func TestPodScopeStillRejectsPVCReferencedByUnselectedPod(t *testing.T) {
	for _, node := range []string{"old", "new"} {
		t.Run(node, func(t *testing.T) {
			e, w := instanceFixture(t)
			other := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unselected-consumer", Namespace: w.Namespace, UID: "unselected-consumer"}, Spec: corev1.PodSpec{NodeName: node, Volumes: []corev1.Volume{w.Instance.Pod.Spec.Volumes[0]}}}
			require.NoError(t, e.Client.Create(t.Context(), other))
			options := e.State.Options
			options.Pod = w.Instance.Pod.Name
			state, err := e.Plan(t.Context(), options)
			require.ErrorContains(t, err, "PVC 被其他 Pod 引用")
			require.Nil(t, state)
		})
	}
}

func TestPodScopeRejectsInvalidExplicitTargetWithoutFallingBack(t *testing.T) {
	for _, tc := range []struct {
		name      string
		pod       string
		namespace string
		change    func(*corev1.Pod)
		deleting  bool
	}{
		{name: "missing", pod: "missing"},
		{name: "other-namespace", namespace: "other"},
		{name: "other-node", change: func(p *corev1.Pod) { p.Spec.NodeName = "new" }},
		{name: "unscheduled", change: func(p *corev1.Pod) { p.Spec.NodeName = "" }},
		{name: "succeeded", change: func(p *corev1.Pod) { p.Status.Phase = corev1.PodSucceeded }},
		{name: "failed", change: func(p *corev1.Pod) { p.Status.Phase = corev1.PodFailed }},
		{name: "deleting", deleting: true},
		{name: "daemonset", change: func(p *corev1.Pod) { p.OwnerReferences[0].Kind = kindDaemonSet }},
		{name: "static", change: func(p *corev1.Pod) { p.Annotations = map[string]string{corev1.MirrorPodAnnotationKey: "mirror"} }},
		{name: "ownerless", change: func(p *corev1.Pod) { p.OwnerReferences = nil }},
		{name: "unsupported-controller", change: func(p *corev1.Pod) { p.OwnerReferences[0].Kind = "Job" }},
		{name: "not-ready", change: func(p *corev1.Pod) { p.Status.Conditions[0].Status = corev1.ConditionFalse }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w := instanceFixture(t)
			addPodScopeDeployment(t, e, w.Namespace, "valid-fallback")
			options := e.State.Options
			options.Pod = w.Instance.Pod.Name
			if tc.pod != "" {
				options.Pod = tc.pod
			}
			if tc.namespace != "" {
				options.Namespaces = []string{tc.namespace}
			}
			if tc.change != nil {
				var selected corev1.Pod
				require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &selected))
				tc.change(&selected)
				status := selected.Status.DeepCopy()
				require.NoError(t, e.Client.Update(t.Context(), &selected))
				selected.Status = *status
				require.NoError(t, e.Client.Status().Update(t.Context(), &selected))
			}
			if tc.deleting {
				var selected corev1.Pod
				require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &selected))
				selected.Finalizers = []string{"test/keep-terminating"}
				require.NoError(t, e.Client.Update(t.Context(), &selected))
				require.NoError(t, e.Client.Delete(t.Context(), &selected))
			}
			state, err := e.Plan(t.Context(), options)
			require.Error(t, err)
			require.Nil(t, state)
		})
	}
}

func TestPodScopeOmittedKeepsNamespaceSelection(t *testing.T) {
	e, w := instanceFixture(t)
	other := addPodScopeDeployment(t, e, w.Namespace, "another")
	state, err := e.Plan(t.Context(), e.State.Options)
	require.NoError(t, err)
	require.Len(t, state.Workloads, 2)
	var selected []types.UID
	for _, workload := range state.Workloads {
		selected = append(selected, workload.Instance.Pod.UID)
	}
	require.ElementsMatch(t, []types.UID{w.Instance.Pod.UID, other.UID}, selected)

	e, w = instanceFixture(t)
	unrelated := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "ownerless", Namespace: w.Namespace, UID: "ownerless"}, Spec: corev1.PodSpec{NodeName: e.State.Source.Name}}
	require.NoError(t, e.Client.Create(t.Context(), unrelated))
	_, err = e.Plan(t.Context(), e.State.Options)
	require.Error(t, err)
}

// Controllers, hosts and copy execution use the existing simulated HA fixture.
// This exercises persisted selection and multi-volume recovery, not real rsync.
func TestPodScopeResumeKeepsSnapshotAndVolumeTransaction(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.Pod = w.Instance.Pod.Name
	unselected := addPodScopeDeployment(t, e, w.Namespace, "untouched")
	path := filepath.Join(t.TempDir(), "state.json")
	e.Save = func(s *State) error { return SaveState(path, s) }
	finalCopies := map[types.UID]int{}
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		if view.Volume.Phase != phaseCopying {
			return nil
		}
		uid := view.Volume.PVC.UID
		finalCopies[uid]++
		if uid == w.Volumes[1].PVC.UID && finalCopies[uid] == 1 {
			return errors.New("second volume interrupted")
		}
		return nil
	})
	require.ErrorContains(t, e.Apply(t.Context(), true), "second volume interrupted")
	require.Equal(t, phaseStopped, w.Phase)
	for _, volume := range w.Volumes {
		var original corev1.PersistentVolumeClaim
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&volume.PVC), &original))
		require.Equal(t, volume.PVC.UID, original.UID, "no volume may rebind before every volume verifies")
	}
	var stopped corev1.Pod
	require.True(t, apierrors.IsNotFound(e.Client.Get(t.Context(), client.ObjectKeyFromObject(&w.Instance.Pod), &stopped)))
	newlyArrived := addPodScopeDeployment(t, e, w.Namespace, "arrived-later")
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Equal(t, w.Instance.Pod.UID, loaded.Workloads[0].Instance.Pod.UID)
	e.State = loaded
	w = loaded.Workloads[0]
	require.Equal(t, phaseVerified, w.Volumes[0].Phase)
	require.Equal(t, phaseCopying, w.Volumes[1].Phase)
	require.NoError(t, e.Apply(t.Context(), true))
	require.NoError(t, e.Verify(t.Context()))
	require.Equal(t, map[types.UID]int{w.Volumes[0].PVC.UID: 1, w.Volumes[1].PVC.UID: 2}, finalCopies)
	require.Len(t, e.State.Workloads, 1)
	require.Equal(t, w.Instance.Pod.Name, e.State.Options.Pod)
	for _, volume := range w.Volumes {
		require.Equal(t, phaseStarted, volume.Phase)
		require.NotEqual(t, volume.PVC.UID, volume.NewPVCUID)
		require.NotNil(t, volume.SourceDigest)
		require.Equal(t, volume.SourceDigest, volume.TargetDigest)
	}
	for _, original := range []*corev1.Pod{unselected, newlyArrived} {
		var unchanged corev1.Pod
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(original), &unchanged))
		require.Equal(t, original.UID, unchanged.UID)
		require.Equal(t, e.State.Source.Name, unchanged.Spec.NodeName)
	}
}
