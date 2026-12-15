package nodemigrate

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStatePrivateAtomicCheckpointAndLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "migration", "state.json")
	lock, err := OpenState(path)
	require.NoError(t, err)
	_, err = OpenState(path)
	require.ErrorContains(t, err, "另一个进程")
	e, _, _ := fixture(t)
	s := e.State
	require.NoError(t, SaveState(path, s))
	info, err := os.Stat(path)
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o600), info.Mode().Perm())
	got, err := LoadState(path)
	require.NoError(t, err)
	require.Equal(t, s.ID, got.ID)
	require.NoError(t, lock.Close())
	lock, err = OpenState(path)
	require.NoError(t, err)
	require.NoError(t, lock.Close())
	require.NoError(t, os.Chmod(path, 0o644))
	_, err = LoadState(path)
	require.ErrorContains(t, err, "0600")
}

func TestStateRejectsMalformedOrIncompleteCheckpoints(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*State)
	}{
		{"missing-source-hostname", func(s *State) { s.Source.Hostname = "" }},
		{"missing-target-hostname", func(s *State) { s.Target.Hostname = "" }},
		{"missing-namespace-snapshot", func(s *State) { s.Options.Namespaces = nil }},
		{"missing-instance", func(s *State) { s.Workloads[0].Instance = nil }},
		{"missing-verification-mode", func(s *State) { s.Options.VerificationMode = "" }},
		{"unresolved-verification-mode", func(s *State) { s.Options.VerificationMode = "auto" }},
		{"node-disposition", func(s *State) { s.Phase = "isolating" }},
		{"node-uid", func(s *State) { s.Target.UID = "" }},
		{"same-host", func(s *State) { s.TargetConfig.IP = s.SourceConfig.IP }},
		{"unknown-phase", func(s *State) { s.Phase = "complete" }},
		{"nil-workload", func(s *State) { s.Workloads = []*Workload{nil} }},
		{"nil-volume", func(s *State) { s.Workloads[0].Volumes[0] = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			e, _, _ := fixture(t)
			require.NoError(t, validateState(e.State))
			tc.alter(e.State)
			require.NoError(t, writePrivateJSON(path, e.State))
			_, err := LoadState(path)
			require.Error(t, err)
		})
	}
}

func TestStateRefusesSymlinksAndPublicDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	require.NoError(t, SaveState(path, testState()))
	link := filepath.Join(dir, "link.json")
	require.NoError(t, os.Symlink(path, link))
	_, err := LoadState(link)
	require.Error(t, err)
	require.NoError(t, os.Symlink(path, path+".lock"))
	_, err = OpenState(path)
	require.Error(t, err)
	require.NoError(t, os.Chmod(dir, 0o755))
	_, err = OpenState(filepath.Join(dir, "other.json"))
	require.ErrorContains(t, err, "0700")
}
