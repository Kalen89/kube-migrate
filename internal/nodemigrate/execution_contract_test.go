package nodemigrate

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNodeCheckpointRequiresCurrentVersionBeforeClusterAccess(t *testing.T) {
	require.Equal(t, 14, StateVersion())
	e, _ := instanceFixture(t)
	require.NoError(t, validateState(e.State))
	for version := 0; version <= StateVersion()+1; version++ {
		if version == StateVersion() {
			continue
		}
		t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
			// Keep the rest of the snapshot valid so the version alone decides.
			s := *e.State
			s.Version = version
			path := filepath.Join(t.TempDir(), "state.json")
			require.NoError(t, writePrivateJSON(path, &s))
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			loaded, err := LoadState(path)
			require.ErrorContains(t, err, "检查点版本")
			require.Nil(t, loaded)
			after, err := os.ReadFile(path)
			require.NoError(t, err)
			require.Equal(t, before, after)

			// A caller passing an in-memory state cannot bypass the file check.
			engine := &Engine{State: &s}
			require.ErrorContains(t, CheckExecutionState(&s), "检查点版本")
			require.ErrorContains(t, engine.Preflight(t.Context()), "检查点版本")
			require.ErrorContains(t, engine.Apply(t.Context(), true), "检查点版本")
			require.ErrorContains(t, engine.Validate(t.Context()), "检查点版本")
			require.ErrorContains(t, engine.Verify(t.Context()), "检查点版本")
			require.Equal(t, version, s.Version)
		})
	}
}

func TestExecutionRejectsIncompleteInstanceBeforeTakingLease(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*State)
	}{
		{"missing-source-hostname", func(s *State) { s.Source.Hostname = "" }},
		{"missing-target-hostname", func(s *State) { s.Target.Hostname = "" }},
		{"missing-workload", func(s *State) { s.Workloads[0] = nil }},
		{"missing-instance", func(s *State) { s.Workloads[0].Instance = nil }},
		{"missing-volume", func(s *State) { s.Workloads[0].Volumes[0] = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, _ := fixture(t)
			require.NoError(t, CheckExecutionState(e.State))
			tc.alter(e.State)
			engine := &Engine{State: e.State}
			require.Error(t, engine.Apply(t.Context(), true))
		})
	}
}

func TestNodeCheckpointPreservesNativeAttemptAndPodSelection(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.Pod = w.Instance.Pod.Name
	v := w.Volumes[0]
	v.Phase = phasePrecopying
	v.Precopy = &PrecopyProgress{RoundStartedAt: time.Now().UTC()}
	const attemptID = "aabb0011"
	prefix := "km-" + v.CopyID + "-" + attemptID
	v.CopyAttempt = &CopyAttempt{
		ID: attemptID, SecretName: prefix + "-tls", SourceName: prefix + "-src", ServiceName: prefix + "-src", TargetName: prefix + "-dst",
		SourcePVCUID: v.PVC.UID, TargetPVCUID: v.TemporaryUID, TargetUID: "copy-dst-uid",
	}
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, SaveState(path, e.State))
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Equal(t, StateVersion(), loaded.Version)
	require.Equal(t, w.Instance.Pod.Name, loaded.Options.Pod)
	require.Equal(t, e.State.Options.MoverImage, loaded.Options.MoverImage)
	require.Equal(t, v.CopyAttempt, loaded.Workloads[0].Volumes[0].CopyAttempt)
	require.NoError(t, CheckExecutionState(loaded))
	loaded.Options.MoverImage = ""
	require.NoError(t, writePrivateJSON(path, loaded))
	_, err = LoadState(path)
	require.ErrorContains(t, err, "mover")
	require.ErrorContains(t, CheckExecutionState(loaded), "mover")
}
