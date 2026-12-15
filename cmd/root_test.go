package cmd

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPlanDefaultsScopeAndStateWithoutConnecting(t *testing.T) {
	plan, _, err := New("test").Find([]string{"node", "plan"})
	require.NoError(t, err)
	namespaces, err := plan.Flags().GetStringSlice("namespace")
	require.NoError(t, err)
	require.Empty(t, namespaces)
	require.Equal(t, ".kube-migrate/state.json", plan.Flags().Lookup("state").DefValue)
	require.NoError(t, plan.Flags().Parse([]string{"-n", "app,infra", "--exclude-namespace", "monitoring"}))
	namespaces, err = plan.Flags().GetStringSlice("namespace")
	require.NoError(t, err)
	require.Equal(t, []string{"app", "infra"}, namespaces)
}

func TestCLIExposesSeparateMigrationCommands(t *testing.T) {
	root := New("test")
	var commands []string
	for _, cmd := range root.Commands() {
		commands = append(commands, cmd.Name())
		require.False(t, cmd.Hidden)
	}
	require.ElementsMatch(t, []string{"node", "pod", "config", "storage", "images"}, commands)
	node, _, err := root.Find([]string{"node"})
	require.NoError(t, err)
	var nodeCommands []string
	for _, cmd := range node.Commands() {
		nodeCommands = append(nodeCommands, cmd.Name())
		require.False(t, cmd.Hidden)
	}
	require.ElementsMatch(t, []string{"plan", "apply", "resume", "status", "verify"}, nodeCommands)
	storage, _, err := root.Find([]string{"storage"})
	require.NoError(t, err)
	var storageCommands []string
	for _, cmd := range storage.Commands() {
		storageCommands = append(storageCommands, cmd.Name())
	}
	require.ElementsMatch(t, []string{"plan", "apply", "resume", "status", "verify"}, storageCommands)
	require.Equal(t, ".kube-migrate/storage.json", storage.PersistentFlags().Lookup("state").DefValue)
}

func TestNodePlanReachesKubeconfigWithoutRetirementFlags(t *testing.T) {
	dir := t.TempDir()
	kubeconfig := filepath.Join(dir, "missing-kubeconfig")
	path := filepath.Join(dir, "private", "state.json")
	root := New("test")
	var stderr bytes.Buffer
	root.SetErr(&stderr)
	root.SetArgs([]string{"node", "plan", "--namespace", "app", "--source", "old", "--target", "new", "--kubeconfig", kubeconfig, "--state", path})
	require.ErrorContains(t, root.Execute(), kubeconfig)
	require.NoFileExists(t, path)
}

func TestRootRejectsUngroupedMigrationActions(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, action := range []string{"plan", "apply", "resume", "status", "verify"} {
		t.Run(action, func(t *testing.T) {
			root := New("test")
			var out bytes.Buffer
			root.SetOut(&out)
			root.SetArgs([]string{action})
			require.ErrorContains(t, root.Execute(), "unknown command \""+action+"\"")
			require.Empty(t, out.String())
		})
	}
	require.NoDirExists(t, ".kube-migrate")
}

func TestStoragePlanPrecopyFlags(t *testing.T) {
	plan, _, err := New("test").Find([]string{"storage", "plan"})
	require.NoError(t, err)
	for name, value := range map[string]string{"precopy": "true", "precopy-rounds": "1", "precopy-threshold": "0s", "rsync-bandwidth-limit": "262144"} {
		require.Equal(t, value, plan.Flags().Lookup(name).DefValue)
	}
	for _, flag := range []string{"--precopy-rounds=0", "--precopy-rounds=21", "--precopy-threshold=-1s", "--precopy-threshold=61m"} {
		t.Run(flag, func(t *testing.T) {
			root := New("test")
			root.SetArgs([]string{"storage", "plan", "-n", "app", "--workload", "sts/db", "--from", "slow", "--to", "fast", flag})
			require.ErrorContains(t, root.Execute(), "--precopy")
		})
	}
}

func TestStoragePlanRejectsInvalidTargetSizeBeforeConnecting(t *testing.T) {
	for _, size := range []string{"", "0Gi", "-50Gi", "fifty"} {
		t.Run("size="+size, func(t *testing.T) {
			root := New("test")
			path := filepath.Join(t.TempDir(), "private", "storage.json")
			root.SetArgs([]string{
				"storage", "plan", "-n", "app", "--workload", "sts/db", "--from", "slow", "--to", "fast",
				"--target-size", size, "--state", path, "--kubeconfig", "/no-such-kubeconfig",
			})
			require.ErrorContains(t, root.Execute(), "--target-size")
			require.NoFileExists(t, path+".lock")
		})
	}
}

func TestPlansRejectRemovedFlags(t *testing.T) {
	for _, group := range []string{"node", "pod", "storage"} {
		t.Run(group, func(t *testing.T) {
			for _, flag := range []string{
				"mode", "source-policy", "target-label", "pv-migrate", "pv-migrate-archive",
				"sshd-image", "rsync-image", "pv-concurrency", "parallel-digest", "manifest-final-sync",
			} {
				t.Run(flag, func(t *testing.T) {
					root := New("test")
					root.SetArgs([]string{group, "plan", "--" + flag})
					require.ErrorContains(t, root.Execute(), "unknown flag: --"+flag)
				})
			}
		})
	}
}

func TestStatusIgnoresOldDefaultDirectory(t *testing.T) {
	for _, group := range []string{"node", "pod", "storage"} {
		t.Run(group, func(t *testing.T) {
			t.Chdir(t.TempDir())
			file := "state.json"
			if group == "storage" {
				file = "storage.json"
			}
			current, err := filepath.Abs(filepath.Join(".kube-migrate", file))
			require.NoError(t, err)
			old := filepath.Join(".legacy-state", file)
			require.NoError(t, os.Mkdir(filepath.Dir(old), 0o700))
			require.NoError(t, os.WriteFile(old, []byte("old checkpoint"), 0600))
			var out, stderr bytes.Buffer
			cmd := New("test")
			cmd.SetOut(&out)
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{group, "status"})
			err = cmd.Execute()
			require.ErrorIs(t, err, os.ErrNotExist)
			require.ErrorContains(t, err, current)
			require.Empty(t, out.String())
			require.Empty(t, stderr.String())
			require.NoDirExists(t, filepath.Dir(current))

			missing, err := filepath.Abs(filepath.Join("private", file))
			require.NoError(t, err)
			cmd = New("test")
			cmd.SetOut(&out)
			cmd.SetErr(&stderr)
			cmd.SetArgs([]string{group, "status", "--state", missing})
			err = cmd.Execute()
			require.ErrorIs(t, err, os.ErrNotExist)
			require.ErrorContains(t, err, missing)
			require.Empty(t, out.String())
			require.Empty(t, stderr.String())

		})
	}
}
