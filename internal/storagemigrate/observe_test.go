package storagemigrate

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestStorageResumeRecopiesOnlyVolumeWithTransientWriters(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	var deployment appsv1.Deployment
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(owner), &deployment))
	spec := &deployment.Spec.Template.Spec
	spec.Volumes = append(spec.Volumes, testClaimVolume("unrelated"))
	require.NoError(t, c.Update(ctx, &deployment))
	s, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	require.Len(t, s.Volumes, 2)
	sim := &simulatedStorageClient{Client: c}
	r := testStorageRunner(sim, s, &deployment)
	copies := map[string]int{}
	r.Copier = testStorageCopier(func(ctx context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
		name := w.Volume.PVC.Name
		copies[name]++
		w.Volume.CopySucceeded = true
		if name != "data" || copies[name] > 2 {
			return nil
		}
		// The main container is read-only. A writer appears and exits entirely
		// between checks, first in an init container and then in a debug container.
		ro := corev1.VolumeMount{Name: name, MountPath: "/data", ReadOnly: true}
		rw := []corev1.VolumeMount{{Name: name, MountPath: "/data"}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "transient"},
			Spec: corev1.PodSpec{
				Volumes:    []corev1.Volume{testClaimVolume(name)},
				Containers: []corev1.Container{{Name: "reader", VolumeMounts: []corev1.VolumeMount{ro}}},
			},
		}
		if copies[name] == 1 {
			pod.Spec.InitContainers = []corev1.Container{{Name: "init", VolumeMounts: rw}}
		} else {
			pod.Spec.EphemeralContainers = []corev1.EphemeralContainer{{
				EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "debug", VolumeMounts: rw},
			}}
		}
		if err := c.Create(ctx, pod); err != nil {
			return err
		}
		return c.Delete(ctx, pod)
	})
	require.ErrorContains(t, r.run(ctx), "最终同步期间再次发现可能的 PVC 写入")
	require.Equal(t, map[string]int{"data": 2, "unrelated": 1}, copies)
	saved, err := LoadStorageMigration(options.StatePath)
	require.NoError(t, err)
	for _, v := range saved.Volumes {
		var live corev1.PersistentVolumeClaim
		require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &live))
		require.Equal(t, v.PVC.UID, live.UID)
		require.Equal(t, v.PVC.Name != "data", v.CopySucceeded)
	}
	resume := testStorageRunner(sim, saved, &deployment)
	resume.Copier = r.Copier
	require.NoError(t, resume.run(ctx))
	require.Equal(t, map[string]int{"data": 3, "unrelated": 1}, copies)
	require.NoError(t, VerifyStorage(ctx, c, saved))
}

func TestStorageWatchExpiresDuringReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c, options, owner := storageFixture(t, kindDeployment)
	s, err := PlanStorage(ctx, c, options)
	require.NoError(t, err)
	s.PodResourceVersion = "old-checkpoint"
	sim := &simulatedStorageClient{Client: c}
	first := true
	watcher := interceptor.NewClient(sim, interceptor.Funcs{
		Watch: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
			if first {
				first = false
				// The initial request succeeds but the stream breaks before any events.
				stream := watch.NewRaceFreeFake()
				stream.Stop()
				return stream, nil
			}
			if (&client.ListOptions{}).ApplyOptions(opts).Raw.ResourceVersion == "old-checkpoint" {
				return nil, apierrors.NewResourceExpired("watch history compacted")
			}
			return c.Watch(ctx, list, opts...)
		},
	})
	r := testStorageRunner(watcher, s, owner)
	v := &s.Volumes[0]
	v.Phase, v.CopySucceeded = phaseVerified, true
	o, err := r.newSourceObservation(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, o.close()) }()
	require.NoError(t, o.check(ctx))
	require.Equal(t, phasePrepared, v.Phase)
	require.False(t, v.CopySucceeded)
	require.NotEmpty(t, s.PodResourceVersion)
	require.NotEqual(t, "old-checkpoint", s.PodResourceVersion)
}

func TestStorageTracksShortLivedSourceConsumer(t *testing.T) {
	for _, readOnly := range []bool{true, false} {
		name := "writable"
		if readOnly {
			name = "read-only"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			s, err := PlanStorage(ctx, c, options)
			if err != nil {
				t.Fatal(err)
			}
			r := testStorageRunner(&simulatedStorageClient{Client: c}, s, owner)
			copies := 0
			r.Copier = testStorageCopier(func(ctx context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
				copies++
				w.Volume.CopySucceeded = true
				if copies != 1 {
					return nil
				}
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: "transient-writer", UID: "transient-writer"},
					Spec: corev1.PodSpec{
						Volumes: []corev1.Volume{testClaimVolume(w.Volume.PVC.Name)},
						Containers: []corev1.Container{{Name: "consumer", VolumeMounts: []corev1.VolumeMount{
							{Name: w.Volume.PVC.Name, MountPath: "/source", ReadOnly: readOnly},
						}}},
					},
				}
				if err := c.Create(ctx, pod); err != nil {
					return err
				}
				return c.Delete(ctx, pod)
			})
			if err := r.run(ctx); err != nil {
				t.Fatal(err)
			}
			want := 2
			if readOnly {
				want = 1
			}
			if copies != want || s.Phase != phaseValidated {
				t.Fatalf("copies = %d, want %d, final phase = %s", copies, want, s.Phase)
			}
			marker := client.ObjectKey{Namespace: options.Namespace, Name: "storage-watch-" + s.ID}
			if err := c.Get(ctx, marker, &corev1.Pod{}); !apierrors.IsNotFound(err) {
				t.Fatalf("watch marker was not removed: %v", err)
			}
		})
	}
}

func TestStorageMissingPodHistoryInvalidatesCopies(t *testing.T) {
	for _, afterSwitch := range []bool{false, true} {
		name := "before switch"
		if afterSwitch {
			name = "after switch"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			c, options, owner := storageFixture(t, kindDeployment)
			s, err := PlanStorage(ctx, c, options)
			if err != nil {
				t.Fatal(err)
			}
			s.PodResourceVersion = "expired"
			watchClient := &expiredPodHistoryClient{simulatedStorageClient: &simulatedStorageClient{Client: c}, expired: s.PodResourceVersion}
			r := testStorageRunner(watchClient, s, owner)
			v := &s.Volumes[0]
			v.Phase, v.CopySucceeded = phaseVerified, true
			if afterSwitch {
				v.Phase = phaseSwitched
			}
			o, err := r.newSourceObservation(ctx)
			if afterSwitch {
				if err == nil || v.Phase != phaseSwitched {
					t.Fatalf("expected missing history to halt the cutover: phase %s, error %v", v.Phase, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := o.close(); err != nil {
					t.Error(err)
				}
			})
			if v.Phase != phasePrepared || v.CopySucceeded || s.PodResourceVersion == "" || s.PodResourceVersion == "expired" {
				t.Fatalf("old copy was trusted without history: phase %s, succeeded %t", v.Phase, v.CopySucceeded)
			}
		})
	}
}

func TestStorageRechecksWatchBeforeDeletingSourcePVC(t *testing.T) {
	ctx := t.Context()
	c, options, owner := storageFixture(t, kindDeployment)
	s, err := PlanStorage(ctx, c, options)
	if err != nil {
		t.Fatal(err)
	}
	sim := &simulatedStorageClient{Client: c}
	binder := &writeAfterReservationClient{simulatedStorageClient: sim, claim: s.Volumes[0].PVC.Name}
	r := testStorageRunner(binder, s, owner)
	r.Copier = testStorageCopier(func(_ context.Context, _ *nodemigrate.State, w *nodemigrate.Workload) error {
		w.Volume.CopySucceeded = true
		return nil
	})
	err = r.run(ctx)
	if err == nil || !strings.Contains(err.Error(), "改绑期间发现可能写入的 Pod") {
		t.Fatalf("expected late writer to interrupt cutover: %v", err)
	}
	v := &s.Volumes[0]
	var claim corev1.PersistentVolumeClaim
	if err := c.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim); err != nil || claim.UID != v.PVC.UID {
		t.Fatalf("original PVC did not survive the interrupted cutover: %v", err)
	}
}

type writeAfterReservationClient struct {
	*simulatedStorageClient
	claim string
}

func (c *writeAfterReservationClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	if err := c.simulatedStorageClient.Update(ctx, obj, opts...); err != nil {
		return err
	}
	pv, ok := obj.(*corev1.PersistentVolume)
	if !ok || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.Name != c.claim || pv.Spec.ClaimRef.UID != "" {
		return nil
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: pv.Spec.ClaimRef.Namespace, Name: "late-writer", UID: "late-writer"},
		Spec:       corev1.PodSpec{Volumes: []corev1.Volume{testClaimVolume(c.claim)}},
	}
	if err := c.Client.Create(ctx, pod); err != nil {
		return err
	}
	return c.Client.Delete(ctx, pod)
}

type expiredPodHistoryClient struct {
	*simulatedStorageClient
	expired string
}

func (c *expiredPodHistoryClient) Watch(ctx context.Context, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
	var options client.ListOptions
	options.ApplyOptions(opts)
	if options.Raw.ResourceVersion == c.expired {
		return nil, apierrors.NewResourceExpired("expired pod watch checkpoint")
	}
	return c.simulatedStorageClient.Watch(ctx, list, opts...)
}
