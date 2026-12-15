package nodemigrate

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/Kalen89/kube-migrate/internal/progress"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

type testProgressSink func(progress.Event)

func (f testProgressSink) Emit(ev progress.Event) { f(ev) }

func TestGenerateEphemeralTLSMaterial(t *testing.T) {
	const host = "km-abc123-deadbeef-src"
	data, err := generateEphemeralTLSMaterial(host)
	require.NoError(t, err)
	require.Len(t, data, 5)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(data["ca.crt"]))
	for _, tc := range []struct {
		role, host string
		usage      x509.ExtKeyUsage
	}{
		{"server", host, x509.ExtKeyUsageServerAuth}, {"client", "", x509.ExtKeyUsageClientAuth},
	} {
		pair, err := tls.X509KeyPair(data[tc.role+".crt"], data[tc.role+".key"])
		require.NoError(t, err)
		require.Equal(t, x509.Ed25519, pair.Leaf.PublicKeyAlgorithm)
		require.Equal(t, []x509.ExtKeyUsage{tc.usage}, pair.Leaf.ExtKeyUsage)
		_, err = pair.Leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: tc.host, KeyUsages: []x509.ExtKeyUsage{tc.usage}})
		require.NoError(t, err)
	}
}

func TestNativeSyncCommandFlags(t *testing.T) {
	state := &State{
		Options: Options{
			Precopy:             true,
			RsyncBandwidthLimit: 51200,
			MoverImage:          "example.com/kube-migrate-mover:v1",
		},
	}
	w := &Workload{
		Volume: &Volume{
			Phase: phasePrecopying,
		},
	}
	precopyCmd := nativeSyncCommand(state, w, "km-id1-aaaa1111-src", false)
	require.Contains(t, precopyCmd, "--compress=false")
	require.Contains(t, precopyCmd, "--whole-file")
	require.Contains(t, precopyCmd, "--allow-vanished")
	require.Contains(t, precopyCmd, "--bwlimit=51200")
	require.Contains(t, precopyCmd, "--delete")
	require.NotContains(t, precopyCmd, "--checksum")
	require.NotContains(t, precopyCmd, "--fsync")

	state.Options.RsyncCompress = true
	w.Volume.Phase = phaseCopying
	finalCmd := nativeSyncCommand(state, w, "km-id1-bbbb2222-src", false)
	require.Contains(t, finalCmd, "--compress=true")
	require.NotContains(t, finalCmd, "--bwlimit=51200")
	require.NotContains(t, finalCmd, "--whole-file")
	require.NotContains(t, finalCmd, "--allow-vanished")
	require.Contains(t, finalCmd, "--checksum")
	require.Contains(t, finalCmd, "--fsync")
	require.Contains(t, finalCmd, "--delete")

	manifestCmd := nativeSyncCommand(state, w, "km-id1-bbbb2222-src", true)
	require.Contains(t, manifestCmd, "--manifest-excludes")
	require.Contains(t, manifestCmd, "--fsync")
	require.Contains(t, manifestCmd, "--delete")
	require.NotContains(t, manifestCmd, "--checksum")
	require.NotContains(t, manifestCmd, "--allow-vanished")
	state.Options.Precopy = false
	require.NotContains(t, nativeSyncCommand(state, w, "source", false), "--bwlimit=51200")
	w.Volume.Precopy = &PrecopyProgress{}
	require.NotContains(t, nativeSyncCommand(state, w, "source", false), "--bwlimit=51200")
}

func TestNativeCopierLifecycleSingleWriterSecretSplitAndTerminationSummary(t *testing.T) {
	testNativeCopierLifecycle(t, false)
}

func TestNativeCopierRecordsOOMAndReleasesHelpersBeforeResume(t *testing.T) {
	testNativeCopierLifecycle(t, true)
}

func testNativeCopierLifecycle(t *testing.T, failFirst bool) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))

	ns := "app"
	copyID := "copy123"
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}}
	srcPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-0", Namespace: ns, UID: "src-pvc-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-src"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	dstPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "km-migrate-copy123", Namespace: ns, UID: "dst-pvc-uid", Labels: map[string]string{labelKey: "op-1"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-dst"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	srcPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-src", UID: "pv-src-uid"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: "data-0", UID: "src-pvc-uid"},
		},
	}
	dstPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-dst", UID: "pv-dst-uid"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: "km-migrate-copy123", UID: "dst-pvc-uid"},
		},
	}

	var createdSecret *corev1.Secret
	var createdSrcPod *corev1.Pod
	var createdDstPod *corev1.Pod
	var createdSvc *corev1.Service
	var attemptPersistedBeforeFirstCreate bool
	var w *Workload
	var detail bytes.Buffer
	shouldFail := failFirst
	var createdAttempts int

	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(sa, srcPVC, dstPVC, srcPV, dstPV).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if createdSecret == nil && w.Volume.CopyAttempt != nil && w.Volume.CopyAttempt.ID != "" {
					attemptPersistedBeforeFirstCreate = true
				}
				if obj.GetUID() == "" {
					obj.SetUID(types.UID("uid-" + obj.GetName()))
				}
				if err := cl.Create(ctx, obj, opts...); err != nil {
					return err
				}
				switch o := obj.(type) {
				case *corev1.Secret:
					createdSecret = o.DeepCopy()
				case *corev1.Service:
					createdSvc = o.DeepCopy()
				case *corev1.Pod:
					if o.Labels[nativeRoleLabel] == "source" {
						createdSrcPod = o.DeepCopy()
					} else if o.Labels[nativeRoleLabel] == "target" {
						createdAttempts++
						createdDstPod = o.DeepCopy()
						o.Status.Phase = corev1.PodSucceeded
						o.Status.ContainerStatuses = []corev1.ContainerStatus{{
							Name: "rsync",
							State: corev1.ContainerState{
								Terminated: &corev1.ContainerStateTerminated{
									ExitCode: 0,
									Message:  `{"kind":"summary","bytes":2097152,"syncMs":4321}`,
								},
							},
						}}
						if shouldFail {
							o.Status.Phase = corev1.PodFailed
							o.Status.ContainerStatuses[0].State.Terminated = &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"}
						}
						return cl.Status().Update(ctx, o)
					}
				}
				return nil
			},
			Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if shouldFail {
					require.Contains(t, detail.String(), "OOMKilled", "failure is recorded before helper deletion")
				}
				return cl.Delete(ctx, obj, opts...)
			},
		}).Build()

	var events []progress.Event
	state := &State{
		ID: "op-1",
		Options: Options{
			MoverImage: toolassets.DefaultMoverImage,
			Precopy:    true,
		},
	}
	w = &Workload{
		Kind:      kindStatefulSet,
		Namespace: ns,
		Name:      "app",
		Volume: &Volume{
			PVC:          *srcPVC,
			PV:           *srcPV,
			TemporaryPVC: dstPVC.Name,
			TemporaryUID: dstPVC.UID,
			TargetPV:     dstPV,
			CopyID:       copyID,
			Phase:        phaseCopying,
		},
	}
	e := &Engine{
		Client: c,
		State:  state,
		Output: &detail,
		Save:   func(*State) error { return nil },
		Progress: testProgressSink(func(ev progress.Event) {
			events = append(events, ev)
		}),
		LogStream: func(_ context.Context, _, _, _ string, _ *metav1.Time) (io.ReadCloser, error) {
			logs := `{"kind":"progress","bytes":1048576,"percent":50,"rateBps":524288,"elapsedMs":2000}` + "\n"
			return io.NopCloser(strings.NewReader(logs)), nil
		},
	}
	e.UseNativeCopier()
	_, isNative := e.Copier.(*nativeCopier)
	require.True(t, isNative)

	if failFirst {
		err := e.Copier.Copy(t.Context(), state, w)
		require.ErrorContains(t, err, "OOMKilled")
		require.ErrorContains(t, err, "2Gi")
		require.Equal(t, 1, createdAttempts, "OOM must end the failed execution")
		require.False(t, w.Volume.CopySucceeded)
		require.Nil(t, w.Volume.CopyAttempt)
		require.Nil(t, w.Volume.CopyCleanup)
		var pods corev1.PodList
		require.NoError(t, c.List(t.Context(), &pods))
		require.Empty(t, pods.Items)
		var claim corev1.PersistentVolumeClaim
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(srcPVC), &claim))
		require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(dstPVC), &claim))
		shouldFail = false
	}
	require.NoError(t, e.Copier.Copy(t.Context(), state, w))
	if failFirst {
		require.Equal(t, 2, createdAttempts, "resume must start one fresh copy attempt")
	}

	// 1. Attempt identity must be persisted BEFORE creating any K8s object.
	require.True(t, attemptPersistedBeforeFirstCreate)

	// 2. Verify security hardening: SA token disabled, source PVC RO, Secret split via items.
	require.NotNil(t, createdSecret)
	require.NotNil(t, createdSrcPod)
	require.NotNil(t, createdDstPod)
	require.NotNil(t, createdSvc)
	require.NotNil(t, createdSrcPod.Spec.AutomountServiceAccountToken)
	require.False(t, *createdSrcPod.Spec.AutomountServiceAccountToken)
	require.NotNil(t, createdDstPod.Spec.AutomountServiceAccountToken)
	require.False(t, *createdDstPod.Spec.AutomountServiceAccountToken)
	require.Equal(t, corev1.RestartPolicyNever, createdDstPod.Spec.RestartPolicy)
	require.True(t, createdSrcPod.Spec.Volumes[0].PersistentVolumeClaim.ReadOnly)

	require.True(t, strings.HasSuffix(createdSecret.Name, "-tls"))
	require.Equal(t, int32(8730), createdSvc.Spec.Ports[0].Port)
	require.Equal(t, int32(8730), createdSrcPod.Spec.Containers[0].ReadinessProbe.TCPSocket.Port.IntVal)
	var srcKeys []string
	for _, it := range createdSrcPod.Spec.Volumes[1].Secret.Items {
		srcKeys = append(srcKeys, it.Key)
	}
	require.ElementsMatch(t, []string{"server.crt", "ca.crt", "server.key"}, srcKeys)

	// The target receives its client identity and the trust root.
	var dstKeys []string
	for _, it := range createdDstPod.Spec.Volumes[1].Secret.Items {
		dstKeys = append(dstKeys, it.Key)
	}
	require.ElementsMatch(t, []string{"ca.crt", "client.crt", "client.key"}, dstKeys)

	// 3. Verify termination message SyncMs readback and state cleared after cleanup.
	require.True(t, w.Volume.CopySucceeded)
	require.NotNil(t, w.Volume.CopyRuntimeMillis)
	require.Equal(t, int64(4321), *w.Volume.CopyRuntimeMillis)
	require.Nil(t, w.Volume.CopyCleanup)
	require.Nil(t, w.Volume.CopyAttempt)

	// 4. Verify all 4 objects were cleaned up.
	var checkPod corev1.Pod
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: createdSrcPod.Name}, &checkPod)))
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: createdDstPod.Name}, &checkPod)))
	var checkSvc corev1.Service
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: createdSvc.Name}, &checkSvc)))
	var checkSecret corev1.Secret
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: createdSecret.Name}, &checkSecret)))
}

func TestNativeCopierResumesPartialAttemptAndReadsTerminationLog(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))

	ns := "app"
	copyID := "c2"
	attemptID := "a1b2c3d4"
	prefix := "km-" + copyID + "-" + attemptID
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: ns}}
	srcPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "data-0", Namespace: ns, UID: "src-uid"},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-src"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	dstPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "km-migrate-c2", Namespace: ns, UID: "dst-uid", Labels: map[string]string{labelKey: "op-2"}},
		Spec:       corev1.PersistentVolumeClaimSpec{VolumeName: "pv-dst"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	srcPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-src", UID: "src-pv-uid"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: srcPVC.Name, UID: srcPVC.UID},
		},
	}
	dstPV := &corev1.PersistentVolume{
		ObjectMeta: metav1.ObjectMeta{Name: "pv-dst", UID: "dst-pv-uid"},
		Spec: corev1.PersistentVolumeSpec{
			ClaimRef: &corev1.ObjectReference{Namespace: ns, Name: dstPVC.Name, UID: dstPVC.UID},
		},
	}
	// Simulate crash after Secret was created in API server before SecretUID was saved.
	existingSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      prefix + "-tls",
			Namespace: ns,
			UID:       "uid-existing-secret",
			Labels: map[string]string{
				nativeManagedByLabel: nativeManagedByValue,
				nativeOpLabel:        "op-2",
				nativeCopyIDLabel:    copyID,
				nativeAttemptLabel:   attemptID,
				nativeRoleLabel:      "secret",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(sa, srcPVC, dstPVC, srcPV, dstPV, existingSecret).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				if obj.GetUID() == "" {
					obj.SetUID(types.UID("uid-" + obj.GetName()))
				}
				if err := cl.Create(ctx, obj, opts...); err != nil {
					return err
				}
				if p, ok := obj.(*corev1.Pod); ok && p.Labels[nativeRoleLabel] == "target" {
					secret := p.Spec.Volumes[1].Secret.SecretName
					require.True(t, strings.HasSuffix(secret, "-tls"))
					require.Equal(t, existingSecret.Name, secret)
					p.Status.Phase = corev1.PodSucceeded
					p.Status.ContainerStatuses = []corev1.ContainerStatus{{
						Name: "rsync",
						State: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{
								ExitCode: 0,
								Message:  `{"kind":"summary","bytes":512,"syncMs":987}`,
							},
						},
					}}
					return cl.Status().Update(ctx, p)
				}
				return nil
			},
		}).Build()

	state := &State{
		ID:      "op-2",
		Options: Options{MoverImage: "example.com/mover:v1"},
	}
	w := &Workload{
		Kind:      kindStatefulSet,
		Namespace: ns,
		Name:      "app",
		Volume: &Volume{
			PVC:          *srcPVC,
			PV:           *srcPV,
			TemporaryPVC: dstPVC.Name,
			TemporaryUID: dstPVC.UID,
			TargetPV:     dstPV,
			CopyID:       copyID,
			Phase:        phaseCopying,
			CopyAttempt: &CopyAttempt{
				ID:           attemptID,
				SecretName:   prefix + "-tls",
				SourceName:   prefix + "-src",
				ServiceName:  prefix + "-src",
				TargetName:   prefix + "-dst",
				SourcePVCUID: srcPVC.UID,
				TargetPVCUID: dstPVC.UID,
			},
		},
	}
	// No LogStream set: SyncMs must still be recovered from termination message.
	e := &Engine{Client: c, State: state, Save: func(*State) error { return nil }}
	e.UseNativeCopier()
	require.NoError(t, e.Copier.Copy(t.Context(), state, w))
	require.True(t, w.Volume.CopySucceeded)
	require.NotNil(t, w.Volume.CopyRuntimeMillis)
	require.Equal(t, int64(987), *w.Volume.CopyRuntimeMillis)
}

func TestNativeCopierRejectsForeignOwnershipOnCleanup(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))

	foreignSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "km-c1-deadbeef-tls",
			Namespace: "app",
			UID:       "uid-foreign",
			Labels: map[string]string{
				nativeManagedByLabel: nativeManagedByValue,
				nativeOpLabel:        "other-op",
				nativeCopyIDLabel:    "c1",
				nativeAttemptLabel:   "deadbeef",
			},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(foreignSecret).Build()
	e := &Engine{
		Client: c,
		State:  &State{ID: "op-1", Options: Options{MoverImage: "img:v1"}},
		Save:   func(*State) error { return nil },
	}
	w := &Workload{
		Namespace: "app",
		Volume: &Volume{
			CopyID: "c1",
			CopyAttempt: &CopyAttempt{
				ID:          "deadbeef",
				SecretName:  "km-c1-deadbeef-tls",
				SourceName:  "km-c1-deadbeef-src",
				ServiceName: "km-c1-deadbeef-src",
				TargetName:  "km-c1-deadbeef-dst",
			},
		},
	}
	err := (&nativeCopier{engine: e}).cleanup(t.Context(), e.State, w)
	require.ErrorContains(t, err, "归属不匹配")
}

func TestMissingRecordedTargetStopsCopyAndStorageReset(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	e := &Engine{
		Client: c,
		State:  &State{ID: "op-1", Options: Options{MoverImage: "example.com/mover:v1"}},
		Save:   func(*State) error { t.Fatal("missing target must not advance checkpoint"); return nil },
	}
	target := &CopyAttempt{TargetName: "km-copy-attempt-dst", TargetUID: "recorded"}
	w := &Workload{Namespace: "app", Volume: &Volume{CopyID: "copy", CopyAttempt: target}}
	e.UseNativeCopier()

	require.ErrorContains(t, e.Copier.Copy(t.Context(), e.State, w), "无法确认旧写入进程退出")
	require.ErrorContains(t, e.ResetStorageCopy(t.Context(), w), "无法确认旧写入进程退出")
	require.Same(t, target, w.Volume.CopyAttempt)
	var pods corev1.PodList
	require.NoError(t, c.List(t.Context(), &pods))
	require.Empty(t, pods.Items)
}

func TestNativeProgressReconnectsWithoutReplayingEvents(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, corev1.AddToScheme(scheme))
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "mover", UID: "target"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	const firstProgress = "2026-11-30T03:00:00.123456Z {\"kind\":\"progress\",\"percent\":10}\n"
	var attempts int
	var percentages []string
	e := &Engine{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build(),
		Progress: testProgressSink(func(ev progress.Event) {
			percentages = append(percentages, ev.Fields["percent"])
		}),
		LogStream: func(_ context.Context, _, _, _ string, since *metav1.Time) (io.ReadCloser, error) {
			attempts++
			if attempts == 1 {
				require.Nil(t, since)
				return io.NopCloser(strings.NewReader(firstProgress)), nil
			}
			require.Equal(t, "2026-11-30T03:00:00.123456Z", since.Format(time.RFC3339Nano))
			logs := firstProgress +
				"2026-11-30T03:00:00.223456Z {\"kind\":\"progress\",\"percent\":20}\n" +
				"2026-11-30T03:00:00.323456Z {\"kind\":\"summary\",\"syncMs\":800}\n"
			return io.NopCloser(strings.NewReader(logs)), nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var syncMs atomic.Int64
	w := &Workload{Namespace: pod.Namespace, Volume: &Volume{}}
	(&nativeCopier{engine: e}).streamProgress(ctx, w, pod.Name, pod.UID, "final-sync", &syncMs)
	require.Equal(t, int64(800), syncMs.Load())
	require.Equal(t, 2, attempts)
	require.Equal(t, []string{"10", "20"}, percentages)
}

func TestValidateMoverImage(t *testing.T) {
	require.Equal(t, "docker.io/hardys99/kube-migrate-mover:v0.4.0", toolassets.DefaultMoverImage)
	require.NoError(t, ValidateMoverImage(toolassets.DefaultMoverImage))
	for _, image := range []string{"", " ", "bad image"} {
		require.ErrorContains(t, ValidateMoverImage(image), "--mover-image")
	}
}

func TestApplyRejectsMissingMoverBeforeAnyClusterOperation(t *testing.T) {
	e, _ := instanceFixture(t)
	e.State.Options.MoverImage = ""
	e.Client = nil
	require.ErrorContains(t, e.Apply(t.Context(), true), "缺少 moverImage")
}
