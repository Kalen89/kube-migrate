package nodemigrate

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestApplyResumesFinalSyncAfterRepeatedDigestMismatch(t *testing.T) {
	e, w := instanceFixture(t)
	baseHosts := e.Hosts
	copies, sourceScans := 0, 0
	e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
		if strings.Contains(command, "--mode 'digest'") {
			if host.Name == e.State.Source.Name {
				sourceScans++
			}
			if host.Name == e.State.Target.Name && copies < 3 {
				return `{"version":2,"sha256":"` + strings.Repeat("b", 64) + `","entries":2,"bytes":8}`, nil
			}
		}
		return testRun(baseHosts, ctx, host, command)
	})
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		if view.Volume == w.Volumes[0] && view.Volume.Phase == phaseCopying {
			copies++
		}
		return nil
	})
	var checkpoint []byte
	e.Save = func(s *State) error {
		var err error
		checkpoint, err = json.Marshal(s)
		return err
	}
	for attempt := 1; attempt <= 2; attempt++ {
		require.ErrorContains(t, e.Apply(t.Context(), true), "摘要不一致")
		require.Equal(t, attempt, copies)
		require.Equal(t, attempt, sourceScans)
		require.True(t, w.Volumes[0].FinalSyncRetry)
		require.Equal(t, phaseStopped, w.Phase)
		require.Empty(t, w.Volumes[0].NewPVCUID)
		require.NoError(t, validateCopyRecoveryState(e.State, volumeView(w, w.Volumes[0])))
		// Resume the serialized checkpoint, including the failed validation intent.
		var resumed State
		require.NoError(t, json.Unmarshal(checkpoint, &resumed))
		e.State, w = &resumed, resumed.Workloads[0]
	}
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, 3, copies)
	require.Equal(t, 4, sourceScans) // First PVC rescanned each retry, then the second PVC.
	require.False(t, w.Volumes[0].FinalSyncRetry)
	require.NoError(t, e.Verify(t.Context()))
}

func TestLoadStateRejectsUnsafeFinalSyncRetry(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.Precopy = false
	w.Phase = phaseStopped
	v := w.Volumes[0]
	v.Phase, v.CopySucceeded, v.FinalSyncRetry = phaseCopied, true, true
	v.SourceDigest = &Digest{SHA256: strings.Repeat("a", 64), Entries: 2, Bytes: 8}
	v.TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
	path := filepath.Join(t.TempDir(), "retry.json")
	require.NoError(t, SaveState(path, e.State))
	for _, tc := range []struct{ change, want string }{
		{"matching-digests", "最终同步重试意图与卷状态不符"},
		{"rebound", "最终同步重试意图与卷状态不符"},
		{"replacement-started", "最终同步重试实例已经进入切换或启动阶段"},
		{"sibling-switching", "最终同步重试的同实例卷已经进入切换"},
		{"sibling-rebound", "最终同步重试的同实例卷已经进入切换"},
	} {
		t.Run(tc.change, func(t *testing.T) {
			s, err := LoadState(path)
			require.NoError(t, err)
			w := s.Workloads[0]
			switch tc.change {
			case "matching-digests":
				w.Volumes[0].TargetDigest = w.Volumes[0].SourceDigest
			case "rebound":
				w.Volumes[0].NewPVCUID = "rebound"
			case "replacement-started":
				w.Instance.ReplacementUID = "running"
			case "sibling-switching":
				sibling := w.Volumes[1]
				sibling.Phase, sibling.CopySucceeded = phaseSwitching, true
				sibling.SourceDigest = &Digest{SHA256: strings.Repeat("c", 64), Entries: 1, Bytes: 4}
				sibling.TargetDigest = sibling.SourceDigest
			case "sibling-rebound":
				w.Volumes[1].NewPVCUID = "sibling"
			}
			corrupt := filepath.Join(t.TempDir(), "unsafe.json")
			require.NoError(t, SaveState(corrupt, s))
			_, err = LoadState(corrupt)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestFinalSyncRetryRefusesTargetWritesAndConsumers(t *testing.T) {
	for _, change := range []string{"replacement", "sibling-rebound", "consumer", "source-running"} {
		t.Run(change, func(t *testing.T) {
			e, w := instanceFixture(t)
			e.State.Options.Precopy = false
			require.NoError(t, e.ensureHold(t.Context(), w))
			require.NoError(t, e.Client.Delete(t.Context(), &w.Instance.Pod))
			w.Phase = phaseStopped
			v := w.Volumes[0]
			v.Phase, v.CopySucceeded, v.FinalSyncRetry = phaseCopied, true, true
			v.SourceDigest = &Digest{SHA256: strings.Repeat("a", 64), Entries: 2, Bytes: 8}
			v.TargetDigest = &Digest{SHA256: strings.Repeat("b", 64), Entries: 2, Bytes: 8}
			switch change {
			case "replacement":
				w.Instance.ReplacementUID = "already-started"
			case "sibling-rebound":
				w.Volumes[1].NewPVCUID = "already-rebound"
			case "consumer":
				require.NoError(t, e.Client.Create(t.Context(), &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "unexpected", Namespace: w.Namespace}, Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "target", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: v.TemporaryPVC}}}}}}))
			case "source-running":
				baseHosts := e.Hosts
				e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
					if strings.HasPrefix(command, "cri-query ") {
						return "true", nil
					}
					return testRun(baseHosts, ctx, host, command)
				})
			}
			calls := 0
			e.Copier = copierFunc(func(context.Context, *State, *Workload) error { calls++; return nil })
			require.Error(t, e.copyVolume(t.Context(), volumeView(w, v)))
			require.Zero(t, calls)
			require.True(t, v.FinalSyncRetry)
		})
	}
}

func TestCopyResumesPersistedCleanupAfterTargetPodDeletion(t *testing.T) {
	for _, failure := range []string{"api-error", "resource-version-conflict"} {
		t.Run(failure, func(t *testing.T) {
			e, w, _ := fixture(t)
			enableTestPrecopy(e)
			e.State.Options.MoverImage = "example.com/mover:v1"
			w.Volume.Phase = phasePrecopying
			attemptID := "aaaa1111"
			prefix := "km-" + w.Volume.CopyID + "-" + attemptID
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: prefix + "-dst", Namespace: w.Namespace, UID: "dst-pod-uid",
					Labels: nativeLabels(e.State, w.Volume.CopyID, attemptID, "target"),
				},
				Spec: corev1.PodSpec{
					Volumes: []corev1.Volume{{Name: "dest", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.TemporaryPVC}}}},
				},
				Status: corev1.PodStatus{Phase: corev1.PodFailed},
			}
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name: prefix + "-tls", Namespace: w.Namespace, UID: "own-secret",
					Labels: nativeLabels(e.State, w.Volume.CopyID, attemptID, "secret"),
				},
			}
			require.NoError(t, e.Client.Create(t.Context(), pod))
			require.NoError(t, e.Client.Create(t.Context(), secret))
			w.Volume.CopyAttempt = &CopyAttempt{
				ID: attemptID, SecretName: secret.Name, SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: pod.Name,
				SourcePVCUID: w.Volume.PVC.UID, TargetPVCUID: w.Volume.TemporaryUID, SecretUID: secret.UID, TargetUID: pod.UID,
			}
			var checkpoint []byte
			e.Save = func(s *State) error {
				var err error
				checkpoint, err = json.Marshal(s)
				return err
			}
			blocked := true
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if _, ok := obj.(*corev1.Secret); ok && blocked {
					if failure == "resource-version-conflict" {
						var updated corev1.Secret
						require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), &updated))
						updated.Annotations = map[string]string{"controller-update": "changed"}
						require.NoError(t, c.Update(ctx, &updated))
						return apierrors.NewConflict(schema.GroupResource{Resource: "secrets"}, obj.GetName(), errors.New("controller changed RV"))
					}
					return errors.New("cleanup temporarily unavailable")
				}
				return c.Delete(ctx, obj, opts...)
			}})
			c := &nativeCopier{engine: e}
			require.Error(t, c.Copy(t.Context(), e.State, w))
			require.True(t, apierrors.IsNotFound(e.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), &corev1.Pod{})))
			require.NotNil(t, w.Volume.CopyCleanup)
			var resumed State
			require.NoError(t, json.Unmarshal(checkpoint, &resumed))
			e.State, w = &resumed, volumeView(resumed.Workloads[0], resumed.Workloads[0].Volumes[0])
			blocked = false
			require.NoError(t, c.cleanup(t.Context(), e.State, w))
			require.Nil(t, w.Volume.CopyCleanup)
			require.Nil(t, w.Volume.CopyAttempt)
			require.True(t, apierrors.IsNotFound(e.Client.Get(t.Context(), client.ObjectKeyFromObject(secret), &corev1.Secret{})))
		})
	}
}

func TestCopyCleanupRefusesReplacementAndOwnershipDrift(t *testing.T) {
	for _, change := range []string{"uid", "ownership"} {
		t.Run(change, func(t *testing.T) {
			e, w, _ := fixture(t)
			e.State.Options.MoverImage = "example.com/mover:v1"
			w.Volume.Phase = phaseCopying
			attemptID := "bbbb2222"
			prefix := "km-" + w.Volume.CopyID + "-" + attemptID
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name: prefix + "-dst", Namespace: w.Namespace, UID: "dst-uid",
					Labels: nativeLabels(e.State, w.Volume.CopyID, attemptID, "target"),
				},
			}
			require.NoError(t, e.Client.Create(t.Context(), pod))
			w.Volume.CopyAttempt = &CopyAttempt{
				ID: attemptID, SecretName: prefix + "-tls", SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: pod.Name,
				SourcePVCUID: w.Volume.PVC.UID, TargetPVCUID: w.Volume.TemporaryUID, TargetUID: pod.UID,
			}
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Delete: func(context.Context, client.WithWatch, client.Object, ...client.DeleteOption) error {
				return errors.New("interrupted")
			}})
			c := &nativeCopier{engine: e}
			require.ErrorContains(t, c.cleanup(t.Context(), e.State, w), "interrupted")
			var changed corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), &changed))
			if change == "uid" {
				changed.UID = "replacement"
			} else {
				changed.Labels[nativeOpLabel] = "foreign"
			}
			require.NoError(t, e.Client.Update(t.Context(), &changed))
			require.Error(t, c.Copy(t.Context(), e.State, w))
			require.NotNil(t, w.Volume.CopyCleanup)
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(pod), &corev1.Pod{}))
		})
	}
}

func TestCopyNeverCleansUnknownHelperWithoutAttempt(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.MoverImage = "example.com/mover:v1"
	w.Volume.Phase = phasePrecopying
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "km-" + w.Volume.CopyID + "-unknown-tls", Namespace: w.Namespace, UID: "unknown-secret",
			Labels: nativeLabels(e.State, w.Volume.CopyID, "unknown", "secret"),
		},
	}
	require.NoError(t, e.Client.Create(t.Context(), secret))
	c := &nativeCopier{engine: e}
	require.ErrorContains(t, c.Copy(t.Context(), e.State, w), "被已有辅助资源占用")
	require.Nil(t, w.Volume.CopyCleanup)
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(secret), &corev1.Secret{}))
}
