package nodemigrate

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func enableTestPrecopy(e *Engine) {
	e.State.Options.Precopy = true
	e.State.Options.PrecopyRounds = 1
	e.State.Options.PrecopyThreshold = 0
}

func TestPrecopyRunsBeforeStopAndAlwaysRepeatsCopyAfterStop(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	e.Save = validateState
	var phases []string
	e.Copier = copierFunc(func(ctx context.Context, _ *State, current *Workload) error {
		phases = append(phases, current.Volume.Phase)
		require.Nil(t, current.Volume.SourceDigest)
		require.Nil(t, current.Volume.TargetDigest)
		if current.Volume.Phase == phasePrecopying {
			uid, err := e.liveInstance(ctx, w)
			require.NoError(t, err)
			require.Equal(t, w.Instance.Pod.UID, uid)
			current.Volume.CopySucceeded = true // Online success must not skip offline rsync.
		} else {
			require.NoError(t, e.instanceStopped(ctx, w))
			require.False(t, current.Volume.CopySucceeded)
		}
		return nil
	})
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, []string{phasePrecopying, phaseCopying}, phases)
	v := w.Volumes[0]
	require.Equal(t, phaseStarted, v.Phase)
	require.True(t, v.Precopy.Ready)
	require.Len(t, v.Precopy.Rounds, 1)
	require.NotNil(t, v.SourceDigest)
	require.Equal(t, v.SourceDigest, v.TargetDigest)
	require.NoError(t, validateState(e.State))
}

func TestPrecopyFailureKeepsOriginalPodRunningAndCanResume(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	path := filepath.Join(t.TempDir(), "state.json")
	e.Save = func(s *State) error { return SaveState(path, s) }
	e.Copier = copierFunc(func(context.Context, *State, *Workload) error { return errors.New("online network failure") })
	require.ErrorContains(t, e.Apply(t.Context(), true), "online network failure")
	uid, err := e.liveInstance(t.Context(), w)
	require.NoError(t, err)
	require.Equal(t, w.Instance.Pod.UID, uid)
	require.True(t, w.Instance.EvictionRequestedAt.IsZero())
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Nil(t, loaded.Workloads[0].Volumes[0].SourceDigest)
	require.Equal(t, phasePrecopying, loaded.Workloads[0].Volumes[0].Phase)
	e.State = loaded
	e.Save = validateState
	var phases []string
	e.Copier = copierFunc(func(_ context.Context, _ *State, current *Workload) error {
		phases = append(phases, current.Volume.Phase)
		return nil
	})
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, []string{phasePrecopying, phaseCopying}, phases)
	require.NoError(t, e.Verify(t.Context()))
}

func TestPrecopyThresholdMissPreservesServiceAndResumeGetsAnotherBudget(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.PrecopyThreshold = time.Second
	e.State.Options.PrecopyRounds = 2
	e.Copier = copierFunc(func(_ context.Context, _ *State, current *Workload) error {
		current.Volume.Precopy.RoundStartedAt = time.Now().UTC().Add(-time.Minute)
		millis := int64(60000)
		current.Volume.CopyRuntimeMillis = &millis
		return nil
	})
	require.ErrorContains(t, e.precopyVolume(t.Context(), w), "仍未达到")
	require.Equal(t, phasePrecopying, w.Volume.Phase)
	require.Len(t, w.Volume.Precopy.Rounds, 2)
	var sts appsv1.StatefulSet
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: w.Name}, &sts))
	require.Equal(t, int32(1), *sts.Spec.Replicas)
	require.NoError(t, validateState(e.State))
	e.Copier = copierFunc(func(_ context.Context, _ *State, current *Workload) error {
		millis := int64(0)
		current.Volume.CopyRuntimeMillis = &millis
		return nil
	})
	require.NoError(t, e.precopyVolume(t.Context(), w))
	require.Equal(t, phasePrecopyReady, w.Volume.Phase)
	require.Len(t, w.Volume.Precopy.Rounds, 3)
	require.NoError(t, validateState(e.State))
	// A saved ready estimate becomes stale while the source keeps writing.
	require.NoError(t, e.precopyVolume(t.Context(), w))
	require.Len(t, w.Volume.Precopy.Rounds, 4)
	require.NoError(t, validateState(e.State))
}

func TestPrecopyRejectsReplacedSourcePodAndForeignDestination(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *Engine, *Workload)
		want   string
	}{
		{"source-replaced", func(t *testing.T, e *Engine, w *Workload) {
			var p corev1.Pod
			require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: "db-0"}, &p))
			p.UID = "replacement-uid"
			require.NoError(t, e.Client.Update(t.Context(), &p))
		}, "原实例身份/位置改变"},
		{"foreign-destination", func(t *testing.T, e *Engine, w *Workload) {
			var pvc corev1.PersistentVolumeClaim
			require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: w.Volume.TemporaryPVC}, &pvc))
			pvc.Labels[labelKey] = "another-migration"
			require.NoError(t, e.Client.Update(t.Context(), &pvc))
		}, "不属于本次迁移"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w, _ := fixture(t)
			enableTestPrecopy(e)
			tc.change(t, e, w)
			called := false
			e.Copier = copierFunc(func(context.Context, *State, *Workload) error { called = true; return nil })
			require.ErrorContains(t, e.precopyVolume(t.Context(), w), tc.want)
			require.False(t, called)
		})
	}
}

func TestPrecopyFinishedMoverAllowsOnlyOriginalSourceConsumer(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.MoverImage = "example.com/mover:v1"
	w.Volume.Phase = phasePrecopying
	w.Volume.Precopy = &PrecopyProgress{RoundStartedAt: time.Now().UTC()}
	attemptID := "aaaa1111"
	prefix := "km-" + w.Volume.CopyID + "-" + attemptID
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: w.Namespace, Name: prefix + "-dst", UID: "native-dst-uid",
			Labels: nativeLabels(e.State, w.Volume.CopyID, attemptID, "target"),
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{Name: "dest", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.TemporaryPVC}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	w.Volume.CopyAttempt = &CopyAttempt{
		ID: attemptID, SecretName: prefix + "-tls", SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: prefix + "-dst",
		SourcePVCUID: w.Volume.PVC.UID, TargetPVCUID: w.Volume.TemporaryUID, TargetUID: pod.UID,
	}
	require.NoError(t, e.Client.Create(t.Context(), pod))
	c := &nativeCopier{engine: e}
	require.NoError(t, c.Copy(t.Context(), e.State, w))
	require.True(t, w.Volume.CopySucceeded)
	var original corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: w.Name + "-0"}, &original))
	blockers, err := e.copyMountBlockers(t.Context(), w)
	require.NoError(t, err)
	require.Empty(t, blockers)
	extra := businessPod(w, "new")
	extra.Name, extra.UID = "unexpected-target", "unexpected-target-uid"
	extra.OwnerReferences = nil
	extra.Spec.Volumes = []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.TemporaryPVC}}}}
	require.NoError(t, e.Client.Create(t.Context(), extra))
	blockers, err = e.copyMountBlockers(t.Context(), w)
	require.NoError(t, err)
	require.Len(t, blockers, 1)
	require.Contains(t, blockers[0], extra.Name)
}

func TestPrecopyCannotSkipReadinessOrFinalDigest(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	require.ErrorContains(t, e.stopInstance(t.Context(), w), "全部 PVC 预同步")
	require.True(t, w.Instance.EvictionRequestedAt.IsZero())
	wanted := e.Hosts
	e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
		result, err := testRun(wanted, ctx, host, command)
		if host.Name == "new" && strings.Contains(command, "'digest'") {
			return strings.ReplaceAll(result, strings.Repeat("a", 64), strings.Repeat("b", 64)), err
		}
		return result, err
	})
	require.ErrorContains(t, e.Apply(t.Context(), true), "摘要不一致")
	v := w.Volumes[0]
	require.True(t, v.FinalSyncRetry)
	var original corev1.PersistentVolumeClaim
	require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&v.PVC), &original))
	require.Equal(t, v.PVC.UID, original.UID)
	require.NoError(t, e.instanceStopped(t.Context(), w))
}

func TestCopyArgumentsSeparateOnlineAndFinalCopy(t *testing.T) {
	for _, tc := range []struct {
		name, phase     string
		online, precopy bool
	}{
		{"ordinary", phaseCopying, false, false},
		{"online", phasePrecopying, true, true},
		{"final", phaseCopying, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w, _ := fixture(t)
			e.State.Options.Precopy = tc.precopy
			w.Volume.Phase = tc.phase
			args := nativeSyncCommand(e.State, w, "km-src", false)
			require.Contains(t, args, "--delete")
			require.Contains(t, args, "--tls-dir="+nativeMoverTLSDir)
			if tc.online {
				require.Contains(t, args, "--allow-vanished")
				require.NotContains(t, args, "--checksum")
				require.NotContains(t, args, "--fsync")
			} else {
				require.NotContains(t, args, "--allow-vanished")
				require.Contains(t, args, "--checksum")
				require.Contains(t, args, "--fsync")
			}
		})
	}
}

func TestRsyncBandwidthOnlyDuringOnlineRounds(t *testing.T) {
	for _, tc := range []struct {
		name, onlineArg string
		limit           int64
	}{
		{"default", "--bwlimit=51200", 51200},
		{"saved limit", "--bwlimit=20480", 20480},
		{"unlimited", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := &State{Options: Options{Precopy: true, RsyncBandwidthLimit: tc.limit}}
			v := &Volume{Phase: phasePrecopying, Precopy: &PrecopyProgress{}}
			w := &Workload{Volume: v}
			check := func(want string) {
				t.Helper()
				args := nativeSyncCommand(state, w, "source", false)
				if want == "" {
					require.NotContains(t, strings.Join(args, " "), "--bwlimit")
				} else {
					require.Contains(t, args, want)
				}
			}
			for range 3 {
				check(tc.onlineArg)
				v.Precopy.Rounds = append(v.Precopy.Rounds, PrecopyRound{})
			}
			v.Phase = phaseCopying
			check("")
			v.FinalSyncRetry = true
			check("")
			state.Options.Precopy = false
			w.Volume = &Volume{Phase: phaseCopying}
			check("")
			w.Volume.FinalSyncRetry = true
			check("")
		})
	}
}

func TestRsyncBandwidthValidation(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bandwidth int64
		valid     bool
	}{
		{"unlimited", 0, true}, {"limited", 51200, true}, {"max", 1 << 30, true},
		{"negative", -1, false}, {"excess", 1<<30 + 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testState().Options
			o.RsyncBandwidthLimit = tc.bandwidth
			err := ValidateOptions(o)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "rsync-bandwidth-limit")
			}
		})
	}
}

func TestPrecopyStateRequiresEvidenceOfReadiness(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.PrecopyThreshold = time.Minute
	w.Volume.Phase = phasePrecopyReady
	p := &PrecopyProgress{Ready: true}
	w.Volume.Precopy = p
	require.Error(t, validateState(e.State))
	start := time.Now().UTC().Add(-2 * time.Minute)
	p.Rounds = []PrecopyRound{{StartedAt: start, FinishedAt: start.Add(2 * time.Minute), ElapsedMillis: 120000}}
	require.ErrorContains(t, validateState(e.State), "未满足切换条件")
	p.Rounds[0].SyncMillis = pointer(int64(60001))
	require.ErrorContains(t, validateState(e.State), "未满足切换条件")
	p.Rounds[0].SyncMillis = pointer(int64(60000))
	require.NoError(t, validateState(e.State))
	p.Ready = false
	require.ErrorContains(t, validateState(e.State), "未完成")
	p.Ready = true
	e.State.Options.PrecopyThreshold = 0
	e.State.Options.PrecopyRounds = 2
	require.ErrorContains(t, validateState(e.State), "成功轮数不足")
	e.State.Options.Precopy = false
	require.Error(t, validateState(e.State))
}

func TestPrecopyOptionsRejectInvalidRoundBudgetAndThreshold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rounds    int
		threshold time.Duration
		valid     bool
	}{
		{"valid", 3, 30 * time.Second, true}, {"zero-rounds", 0, time.Second, false},
		{"excess-rounds", 21, time.Second, false}, {"no-threshold", 3, 0, true}, {"negative-threshold", 3, -time.Second, false},
		{"excess-threshold", 3, 2 * time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testState().Options
			o.Precopy, o.PrecopyRounds, o.PrecopyThreshold = true, tc.rounds, tc.threshold
			err := ValidateOptions(o)
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "precopy")
			}
		})
	}
}

func TestPrecopyCompletesTwoConfiguredRoundsDespiteLongDuration(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	e.State.Options.PrecopyRounds = 2
	var phases []string
	e.Copier = copierFunc(func(_ context.Context, _ *State, current *Workload) error {
		phases = append(phases, current.Volume.Phase)
		if current.Volume.Phase == phasePrecopying {
			// 未指定耗时阈值时，只要完成指定轮数就可以停写。
			current.Volume.Precopy.RoundStartedAt = time.Now().UTC().Add(-time.Minute)
		}
		return nil
	})
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, []string{phasePrecopying, phasePrecopying, phaseCopying}, phases)
	v := w.Volumes[0]
	require.True(t, v.Precopy.Ready)
	require.Len(t, v.Precopy.Rounds, 2)
	require.NotNil(t, v.SourceDigest)
	require.Equal(t, v.SourceDigest, v.TargetDigest)
	require.NoError(t, validateState(e.State))
}

func TestPrecopyThresholdUsesSyncRuntimeAndRejectsUnknownRuntime(t *testing.T) {
	for _, tc := range []struct {
		name    string
		runtime *int64
		ready   bool
	}{
		{"short-sync-long-overhead", pointer(int64(1000)), true},
		{"long-sync", pointer(int64(60000)), false},
		{"unknown-sync", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w, _ := fixture(t)
			enableTestPrecopy(e)
			e.State.Options.PrecopyThreshold = 5 * time.Second
			e.Copier = copierFunc(func(_ context.Context, _ *State, current *Workload) error {
				current.Volume.Precopy.RoundStartedAt = time.Now().UTC().Add(-time.Minute)
				current.Volume.CopyRuntimeMillis = tc.runtime
				return nil
			})
			err := e.precopyVolume(t.Context(), w)
			if tc.ready {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, "显式阈值")
			}
			require.Equal(t, tc.ready, w.Volume.Precopy.Ready)
			require.NoError(t, validateState(e.State))
			var sts appsv1.StatefulSet
			require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: w.Name}, &sts))
			require.Equal(t, int32(1), *sts.Spec.Replicas)
		})
	}
}

func TestPrecopyReadyStillChecksSourceBeforeStop(t *testing.T) {
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	require.NoError(t, e.precopyVolume(t.Context(), volumeView(w, w.Volumes[0])))
	var pod corev1.Pod
	key := client.ObjectKeyFromObject(&w.Instance.Pod)
	require.NoError(t, e.Client.Get(t.Context(), key, &pod))
	pod.UID = "replacement-after-precopy"
	require.NoError(t, e.Client.Update(t.Context(), &pod))
	require.Error(t, e.stopInstance(t.Context(), w))
	require.True(t, w.Instance.EvictionRequestedAt.IsZero())
	require.NoError(t, e.Client.Get(t.Context(), key, &pod))
	require.Equal(t, types.UID("replacement-after-precopy"), pod.UID)
	require.Nil(t, pod.DeletionTimestamp)
}
