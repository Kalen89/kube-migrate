package storagemigrate

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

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
