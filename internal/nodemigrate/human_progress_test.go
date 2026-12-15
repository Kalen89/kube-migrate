package nodemigrate

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/progress"
)

type recordingHumanProgress struct {
	reporter *progress.Reporter
	mu       sync.Mutex
	events   []progress.Event
}

func (r *recordingHumanProgress) Emit(event progress.Event) {
	r.mu.Lock()
	r.events = append(r.events, event)
	r.mu.Unlock()
	r.reporter.Emit(event)
}

func (r *recordingHumanProgress) snapshot() []progress.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]progress.Event(nil), r.events...)
}

func attachHumanProgress(t *testing.T, e *Engine) (*recordingHumanProgress, *bytes.Buffer, *bytes.Buffer) {
	t.Helper()
	var console, detail bytes.Buffer
	reporter, err := progress.New(progress.Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reporter.Close()) })
	sink := &recordingHumanProgress{reporter: reporter}
	e.Progress = sink
	e.Output = reporter.DetailWriter("engine")
	return sink, &console, &detail
}

func TestHumanProgressReportsOneCompletedInstanceForTwoVerifiedVolumes(t *testing.T) {
	e, w := instanceFixture(t)
	sink, console, detail := attachHumanProgress(t, e)
	require.NoError(t, e.Apply(t.Context(), true))
	require.NoError(t, sink.reporter.Close())
	require.Equal(t, phaseValidated, e.State.Phase)
	require.Len(t, w.Volumes, 2)
	completed := 0
	for _, event := range sink.snapshot() {
		if event.Kind == "instance-complete" {
			completed++
		}
	}
	require.Equal(t, 1, completed, "PVC count must not inflate the instance completion count")
	for _, volume := range w.Volumes {
		require.Equal(t, phaseStarted, volume.Phase)
		require.NotNil(t, volume.SourceDigest)
		require.NotNil(t, volume.TargetDigest)
		require.Contains(t, console.String(), volume.PVC.Name)
	}
	require.Contains(t, console.String(), "db-0")
	require.Contains(t, detail.String(), "stage=parallel-digests")
	require.NotContains(t, console.String(), "totalBytes=0")
	require.NotContains(t, detail.String(), "\x1b")
	require.NotContains(t, detail.String(), "\r")
}

func TestHumanProgressDoesNotReportCompletionWhenSecondVolumeFails(t *testing.T) {
	e, w := instanceFixture(t)
	sink, console, detail := attachHumanProgress(t, e)
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		if view.Volume == w.Volumes[1] && view.Volume.Phase == phaseCopying {
			return errors.New("second volume read failed")
		}
		return nil
	})
	err := e.Apply(t.Context(), true)
	require.ErrorContains(t, err, "second volume read failed")
	sink.Emit(progress.Event{Kind: "operation-failed", Level: progress.Error,
		Message: "本次执行失败", Err: err, Fields: map[string]string{
			"action": "apply", "state": "/work/state.json", "executable": "/work/kube-migrate",
		}})
	require.NoError(t, sink.reporter.Close())
	for _, event := range sink.snapshot() {
		require.NotEqual(t, "instance-complete", event.Kind)
	}
	require.Equal(t, phaseStopped, w.Phase)
	for _, volume := range w.Volumes {
		var original corev1.PersistentVolumeClaim
		require.NoError(t, e.Client.Get(t.Context(), client.ObjectKeyFromObject(&volume.PVC), &original))
		require.Equal(t, volume.PVC.UID, original.UID, "observations must not bypass the all-volume switch barrier")
	}
	require.Contains(t, console.String(), "second volume read failed")
	require.Contains(t, console.String(), "resume")
	require.Contains(t, detail.String(), "stage=final-sync")
}
