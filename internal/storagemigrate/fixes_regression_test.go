package storagemigrate

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestStorageWatchMarkerPodSetsResources(t *testing.T) {
	c, options, owner := storageFixture(t, kindDeployment)
	state, err := PlanStorage(t.Context(), c, options)
	require.NoError(t, err)
	sim := &simulatedStorageClient{Client: c}
	r := testStorageRunner(sim, state, owner)
	obs := &sourceObservation{runner: r, client: sim}
	require.NoError(t, obs.ensureMarker(t.Context()))
	require.Len(t, obs.marker.Spec.Containers, 1)
	res := obs.marker.Spec.Containers[0].Resources
	require.NotEmpty(t, res.Requests)
	require.NotEmpty(t, res.Limits)
}

func TestDaemonSetVerifyRunningAllowsDesiredCountChange(t *testing.T) {
	c, options, owner := storageFixture(t, kindDaemonSet)
	ds := owner.(*appsv1.DaemonSet)
	ds.Generation = 2
	ds.Status.ObservedGeneration = 2
	ds.Status.DesiredNumberScheduled = 3
	ds.Status.NumberReady = 3
	require.NoError(t, c.Status().Update(t.Context(), ds))

	state, err := PlanStorage(t.Context(), c, options)
	require.NoError(t, err)

	// Mark volume switched so verifyStorageClaims passes and simulate cluster node count changing 3 -> 2.
	state.Volumes[0].Phase = phaseSwitched
	state.Volumes[0].TargetPV = &state.Volumes[0].PV
	state.Volumes[0].NewPVCUID = state.Volumes[0].PVC.UID
	var claim corev1.PersistentVolumeClaim
	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(&state.Volumes[0].PVC), &claim))
	claim.Spec.StorageClassName = &state.Selection.To
	require.NoError(t, c.Update(t.Context(), &claim))

	require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(ds), ds))
	ds.Status.DesiredNumberScheduled = 2
	ds.Status.NumberReady = 2
	require.NoError(t, c.Status().Update(t.Context(), ds))

	r := newStorageRunner(c, state, owner)
	r.Output = &bytes.Buffer{}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, r.verifyRunning(ctx))
}

func TestStorageBindingPodUsesDirectSleepArgv(t *testing.T) {
	c, options, owner := storageFixture(t, kindDeployment)
	state, err := PlanStorage(t.Context(), c, options)
	require.NoError(t, err)
	r := newStorageRunner(c, state, owner)
	r.Output = &bytes.Buffer{}
	pod, err := r.storageBindingPod(t.Context(), &state.Volumes[0])
	require.NoError(t, err)
	require.Equal(t, []string{"sleep", "86400"}, pod.Spec.Containers[0].Command)
}

func TestStoragePVCreationClockSkewTolerance(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	dest := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(now)}}
	pvSkewed := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Second))},
		Spec:       corev1.PersistentVolumeSpec{Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}},
	}
	pvStale := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Second))},
	}
	const creationClockSkew = 5 * time.Second
	require.False(t, dest.CreationTimestamp.Time.Sub(pvSkewed.CreationTimestamp.Time) > creationClockSkew)
	require.True(t, dest.CreationTimestamp.Time.Sub(pvStale.CreationTimestamp.Time) > creationClockSkew)
}
