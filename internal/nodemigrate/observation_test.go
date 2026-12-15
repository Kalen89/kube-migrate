package nodemigrate

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"
	"github.com/stretchr/testify/require"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type observationRecorder struct {
	mu     sync.Mutex
	events []progress.Event
}

func (r *observationRecorder) Emit(event progress.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

func (r *observationRecorder) snapshot() []progress.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]progress.Event(nil), r.events...)
}

func TestObservationLeaseFailureAfterGracePreservesActualCancellationCause(t *testing.T) {
	restoreLeaseTiming(t)
	leaseRenewInterval, leaseRenewGrace = time.Millisecond, 0
	for _, ending := range []string{"business-failed", "parent-canceled", "renewal-failed"} {
		t.Run(ending, func(t *testing.T) {
			e, _, _ := fixture(t)
			recorder := &observationRecorder{}
			e.Progress = recorder
			renewalStarted := make(chan struct{})
			var reads atomic.Int32
			renewalFailure := errors.New("renewal API unavailable")
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, lease := obj.(*coordinationv1.Lease); lease && key.Name == leaseName && reads.Add(1) == 2 {
						close(renewalStarted)
						if ending == "renewal-failed" {
							return renewalFailure
						}
						<-ctx.Done()
						return ctx.Err()
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			businessFailure := errors.New("business stage failed")
			err := e.WithLease(ctx, func(runCtx context.Context) error {
				select {
				case <-renewalStarted:
				case <-runCtx.Done():
					return runCtx.Err()
				}
				if ending == "business-failed" {
					return businessFailure
				}
				if ending == "parent-canceled" {
					cancel()
				}
				<-runCtx.Done()
				return runCtx.Err()
			})
			require.ErrorContains(t, err, "迁移锁续租失败", "observation classification must not change the existing error join")
			require.ErrorIs(t, err, context.Canceled)
			wantReason := "execution-canceled"
			if ending == "business-failed" {
				require.ErrorIs(t, err, businessFailure)
			}
			if ending == "renewal-failed" {
				wantReason = "lease-lost"
				require.ErrorIs(t, err, renewalFailure)
			}
			events := recorder.snapshot()
			require.Len(t, events, 1)
			require.Equal(t, "cause", events[0].Kind)
			require.Equal(t, progress.Debug, events[0].Level)
			require.Equal(t, wantReason, events[0].Fields["reason"])
		})
	}
}

func TestObservationLeaseAndReleaseSharedTimeoutKeepIndependentErrorsVisible(t *testing.T) {
	restoreLeaseTiming(t)
	leaseRenewInterval, leaseRenewGrace = time.Millisecond, 0
	e, _, _ := fixture(t)
	var console, detail bytes.Buffer
	reporter, err := progress.New(progress.Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	e.Progress = reporter
	reporter.Emit(progress.Event{Kind: "operation-start", Fields: map[string]string{"action": "resume"}})
	var reads atomic.Int32
	releaseFailure := fmt.Errorf("release cleanup failed: %w", context.DeadlineExceeded)
	e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, lease := obj.(*coordinationv1.Lease); lease && key.Name == leaseName {
				switch reads.Add(1) {
				case 2:
					return context.DeadlineExceeded
				case 3:
					return releaseFailure
				}
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err = e.WithLease(ctx, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, err, releaseFailure)
	require.Equal(t, int32(3), reads.Load(), "release must still run after renewal canceled execution")
	reporter.Emit(progress.Event{Kind: "operation-failed", Err: err})
	require.NoError(t, reporter.Close())
	text := console.String()
	require.Equal(t, 1, strings.Count(text, "迁移锁续租失败: context deadline exceeded"))
	require.Contains(t, text, "其他错误：release cleanup failed: context deadline exceeded")
}

func TestObservationStagePersistenceFailureDoesNotReportSuccess(t *testing.T) {
	e, _, _ := fixture(t)
	recorder := &observationRecorder{}
	e.Progress = recorder
	saves, ran := 0, false
	e.Save = func(*State) error { saves++; return errors.New("checkpoint unavailable") }
	err := e.stage(t.Context(), "stop-writes", "app/StatefulSet/db/db-0", func(context.Context) error { ran = true; return nil })
	require.ErrorContains(t, err, "checkpoint unavailable")
	require.False(t, ran)
	require.Equal(t, 2, saves, "observations must not introduce checkpoint calls")
	require.Nil(t, e.State.ActiveStage)
	require.Equal(t, "failed", e.State.Events[0].Status)
	events := recorder.snapshot()
	require.Len(t, events, 2)
	require.Equal(t, "stage-start", events[0].Kind)
	require.Equal(t, "stage-failed", events[1].Kind)
	require.Equal(t, progress.Debug, events[1].Level)
	require.ErrorContains(t, events[1].Err, "checkpoint unavailable")
}

func TestObservationDisabledPrecopyMarksOnlyProcessLocalStageEvents(t *testing.T) {
	for _, tc := range []struct {
		name, stage string
		precopy     bool
		failSave    bool
		skipped     bool
	}{
		{name: "disabled", stage: "online-precopy", skipped: true},
		{name: "disabled-checkpoint-failure", stage: "online-precopy", failSave: true, skipped: true},
		{name: "enabled", stage: "online-precopy", precopy: true},
		{name: "other-stage", stage: "stop-writes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, _ := fixture(t)
			e.State.Options.Precopy = tc.precopy
			recorder := &observationRecorder{}
			e.Progress = recorder
			saves, ran := 0, false
			e.Save = func(*State) error {
				saves++
				if tc.failSave {
					return errors.New("checkpoint unavailable")
				}
				return nil
			}
			err := e.stage(t.Context(), tc.stage, "app/StatefulSet/db/db-0", func(context.Context) error { ran = true; return nil })
			require.Equal(t, tc.failSave, err != nil)
			require.Equal(t, !tc.failSave, ran, "the observation marker must not alter execution")
			require.Equal(t, 2, saves)
			events := recorder.snapshot()
			require.Len(t, events, 2)
			require.Equal(t, "stage-start", events[0].Kind)
			terminalKind := "stage-complete"
			if tc.failSave {
				terminalKind = "stage-failed"
			}
			require.Equal(t, terminalKind, events[1].Kind)
			for _, event := range events {
				if tc.skipped {
					require.Equal(t, "true", event.Fields["skipped"])
				} else {
					require.NotContains(t, event.Fields, "skipped")
				}
			}
			savedEvents, err := json.Marshal(e.State.Events)
			require.NoError(t, err)
			require.NotContains(t, string(savedEvents), "skipped", "checkpoint event schema must remain unchanged")
		})
	}
}

func TestObservationWaitKeepsFullResourceAndDoesNotPersistHeartbeats(t *testing.T) {
	e, _, _ := fixture(t)
	recorder := &observationRecorder{}
	e.Progress = recorder
	saves := 0
	e.Save = func(*State) error { saves++; return nil }
	before, err := json.Marshal(e.State)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	what := "目标 Pod Ready database-0"
	require.ErrorIs(t, e.Wait(ctx, what, func(context.Context) (bool, error) { return false, nil }), context.DeadlineExceeded)
	events := recorder.snapshot()
	require.Len(t, events, 1)
	require.Equal(t, what, events[0].Message)
	require.Equal(t, "wait", events[0].Kind)
	require.False(t, events[0].Time.IsZero())
	require.Zero(t, saves)
	after, err := json.Marshal(e.State)
	require.NoError(t, err)
	require.JSONEq(t, string(before), string(after))
}

func TestObservationCopyReusesSucceededTargetPod(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.MoverImage = "example.com/mover:v1"
	w.Volume.Phase = phasePrecopying
	attemptID := "cccc3333"
	prefix := "km-" + w.Volume.CopyID + "-" + attemptID
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: prefix + "-dst", Namespace: w.Namespace, UID: "dst-ok-uid",
			Labels: nativeLabels(e.State, w.Volume.CopyID, attemptID, "target"),
		},
		Spec: corev1.PodSpec{
			Volumes: []corev1.Volume{{Name: "dest", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: w.Volume.TemporaryPVC}}}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	w.Volume.CopyAttempt = &CopyAttempt{
		ID: attemptID, SecretName: prefix + "-tls", SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: pod.Name,
		SourcePVCUID: w.Volume.PVC.UID, TargetPVCUID: w.Volume.TemporaryUID, TargetUID: pod.UID,
	}
	require.NoError(t, e.Client.Create(t.Context(), pod))
	recorder := &observationRecorder{}
	e.Progress = recorder
	require.NoError(t, (&nativeCopier{engine: e}).Copy(t.Context(), e.State, w))
	reused := false
	for _, event := range recorder.snapshot() {
		if event.Fields["reason"] == "reuse-success" {
			reused = true
			require.Equal(t, "online-precopy", event.Stage)
			require.Equal(t, pod.Name, event.Fields["pod"])
		}
		require.NotEqual(t, "instance-complete", event.Kind)
	}
	require.True(t, reused)
	require.True(t, w.Volume.CopySucceeded)
}

func TestObservationPrecopyResumeDoesNotCountPauseAsCleanup(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	w.Volume.Phase = phasePrecopying
	w.Volume.Precopy = &PrecopyProgress{RoundStartedAt: time.Now().UTC().Add(-24 * time.Hour)}
	e.Copier = copierFunc(func(context.Context, *State, *Workload) error {
		runtime := int64(2000)
		w.Volume.CopyRuntimeMillis = &runtime
		return nil
	})
	recorder := &observationRecorder{}
	e.Progress = recorder
	require.NoError(t, e.precopyVolume(t.Context(), w))
	var found bool
	for _, event := range recorder.snapshot() {
		if event.Fields["containerRuntime"] != "" {
			found = true
			require.Equal(t, "2s", event.Fields["containerRuntime"])
			elapsed, err := time.ParseDuration(event.Fields["elapsed"])
			require.NoError(t, err)
			require.Less(t, elapsed, time.Minute, "this invocation must not include the historical pause")
			require.NotContains(t, event.Fields, "setupCleanup")
			require.Contains(t, event.Message, "最终一致性待停写后校验")
		}
	}
	require.True(t, found)
	require.Greater(t, w.Volume.Precopy.Rounds[0].ElapsedMillis, int64((23 * time.Hour).Milliseconds()), "persisted historical round timing must remain unchanged")
}

func TestObservationWarmPodReportsPullFailureWithoutExecutingEntrypoint(t *testing.T) {
	for _, tc := range []struct {
		reason string
		level  progress.Level
	}{{"ErrImagePull", progress.Warn}, {"ImagePullBackOff", progress.Warn}, {"RunContainerError", progress.Debug}, {"ContainerCreating", progress.Wait}} {
		t.Run(tc.reason, func(t *testing.T) {
			e, _, _ := fixture(t)
			recorder := &observationRecorder{}
			e.Progress = recorder
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "warm-only", Namespace: "app", UID: "warm-uid", Labels: map[string]string{labelKey: e.State.ID}}, Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: "cache-0", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: tc.reason}}}}}}
			require.NoError(t, e.Client.Create(t.Context(), pod))
			last := ""
			e.observeWarmPod(t.Context(), pod, "new", []string{"app:v1"}, &last)
			e.observeWarmPod(t.Context(), pod, "new", []string{"app:v1"}, &last)
			events := recorder.snapshot()
			require.Len(t, events, 1, "unchanged diagnostic reasons must not spam progress")
			require.Equal(t, tc.level, events[0].Level)
			require.Equal(t, tc.reason, events[0].Fields["reason"])
			require.Equal(t, "app:v1", events[0].Fields["image"])
		})
	}
}

func TestObservationWarmPodHintsDoNotExposeRuntimeMessages(t *testing.T) {
	for _, tc := range []struct {
		message, hint string
		scheduling    bool
	}{
		{message: "pull https://user:SECRET@registry/v2/app?token=SECRET: 401 Unauthorized", hint: "镜像仓库认证或访问权限被拒绝"},
		{message: "manifest unknown: app:missing", hint: "镜像名称或标签不存在"},
		{message: "x509: certificate signed by unknown authority", hint: "镜像仓库证书校验失败"},
		{message: "dial tcp: i/o timeout", hint: "镜像仓库网络连接失败或超时"},
		{message: "0/3 nodes are available: Insufficient cpu", hint: "节点可分配的 CPU 或内存不足", scheduling: true},
		{message: "nodes had untolerated taint", hint: "节点污点没有对应容忍配置", scheduling: true},
		{message: "nodes did not match node affinity", hint: "节点选择或亲和性约束未满足", scheduling: true},
		{message: "unexpected backend error token=SECRET"},
	} {
		t.Run(tc.message, func(t *testing.T) {
			e, _, _ := fixture(t)
			recorder := &observationRecorder{}
			e.Progress = recorder
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "warm-only", Namespace: "app", UID: "warm-uid", Labels: map[string]string{labelKey: e.State.ID}}, Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "cache-0", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: tc.message}}}}}}
			if tc.scheduling {
				pod.Status.ContainerStatuses = nil
				pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable", Message: tc.message}}
			}
			require.NoError(t, e.Client.Create(t.Context(), pod))
			last := ""
			e.observeWarmPod(t.Context(), pod, "new", []string{"app:v1"}, &last)
			events := recorder.snapshot()
			require.Len(t, events, 1)
			require.Equal(t, progress.Warn, events[0].Level)
			require.Equal(t, tc.hint, events[0].Fields["hint"])
			encoded, err := json.Marshal(events)
			require.NoError(t, err)
			require.NotContains(t, string(encoded), "SECRET")
			require.NotContains(t, string(encoded), "https://")
		})
	}
}

func TestObservationWarmPodIgnoresUnconfirmedIdentity(t *testing.T) {
	for _, changed := range []string{"uid", "operation", "missing-original-uid"} {
		t.Run(changed, func(t *testing.T) {
			e, _, _ := fixture(t)
			recorder := &observationRecorder{}
			e.Progress = recorder
			expected := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "warm-only", Namespace: "app", UID: "warm-uid", Labels: map[string]string{labelKey: e.State.ID}}}
			actual := expected.DeepCopy()
			actual.Status.ContainerStatuses = []corev1.ContainerStatus{{State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImagePull", Message: "unauthorized"}}}}
			switch changed {
			case "uid":
				actual.UID = "same-name-replacement"
			case "operation":
				actual.Labels[labelKey] = "other-operation"
			case "missing-original-uid":
				expected.UID = ""
			}
			require.NoError(t, e.Client.Create(t.Context(), actual))
			last := ""
			e.observeWarmPod(t.Context(), expected, "new", []string{"app:v1"}, &last)
			events := recorder.snapshot()
			require.Len(t, events, 1)
			require.Equal(t, progress.Debug, events[0].Level)
			require.Equal(t, "identity-changed", events[0].Fields["reason"])
			require.NotContains(t, events[0].Fields, "hint")
		})
	}
}
