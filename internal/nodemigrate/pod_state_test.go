package nodemigrate

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPodStateRoundTripPreservesSelectedIdentity(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.Pod = w.Instance.Pod.Name
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, SaveState(path, e.State))
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Equal(t, e.State.Options.Pod, loaded.Options.Pod)
	require.Equal(t, e.State.Options.Namespaces, loaded.Options.Namespaces)
	require.Len(t, loaded.Workloads, 1)
	require.Equal(t, w.Instance.Pod.UID, loaded.Workloads[0].Instance.Pod.UID)
	for i, volume := range w.Volumes {
		require.Equal(t, volume.PVC.UID, loaded.Workloads[0].Volumes[i].PVC.UID)
		require.Equal(t, volume.PV.UID, loaded.Workloads[0].Volumes[i].PV.UID)
	}
}

func TestPodStateRejectsSelectionMismatch(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*State)
	}{
		{"wrong-pod", func(s *State) { s.Options.Pod = "another-pod" }},
		{"wrong-namespace", func(s *State) { s.Options.Namespaces = []string{"another-namespace"} }},
		{"zero-instances", func(s *State) { s.Workloads = nil }},
		{"multiple-instances", func(s *State) { s.Workloads = append(s.Workloads, s.Workloads[0]) }},
		{"missing-pod-uid", func(s *State) { s.Workloads[0].Instance.Pod.UID = "" }},
		{"missing-volume", func(s *State) { s.Workloads[0].Volumes = s.Workloads[0].Volumes[:1] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, w := instanceFixture(t)
			e.State.Options.Pod = w.Instance.Pod.Name
			tc.alter(e.State)
			path := filepath.Join(t.TempDir(), "state.json")
			require.NoError(t, SaveState(path, e.State))
			_, err := LoadState(path)
			require.Error(t, err)
		})
	}
}

func TestLoadStateRejectsInvalidPullSecretNames(t *testing.T) {
	for _, tc := range []struct{ field, helper, mover string }{
		{field: "helper.pullSecret", helper: "app/secret", mover: "existing.mover"},
		{field: "mover.pullSecret", helper: "existing-helper", mover: "INVALID"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			e, _ := instanceFixture(t)
			e.State.Options.HelperPullSecret, e.State.Options.MoverPullSecret = tc.helper, tc.mover
			path := filepath.Join(t.TempDir(), "state.json")
			require.NoError(t, SaveState(path, e.State))
			_, err := LoadState(path)
			require.ErrorContains(t, err, tc.field)
		})
	}
}
