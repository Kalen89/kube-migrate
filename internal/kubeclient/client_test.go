package kubeclient

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDetectKubeconfigPreservesCredentialPriority(t *testing.T) {
	dir := t.TempDir()
	userPath, k3sPath := filepath.Join(dir, "user-config"), filepath.Join(dir, "k3s-config")
	require.NoError(t, os.WriteFile(k3sPath, []byte("test"), 0o600))
	got, err := DetectKubeconfig("", userPath, k3sPath)
	require.NoError(t, err)
	require.Equal(t, k3sPath, got)
	require.NoError(t, os.WriteFile(userPath, []byte("test"), 0o600))
	got, err = DetectKubeconfig("", userPath, k3sPath)
	require.NoError(t, err)
	require.Equal(t, userPath, got)
	got, err = DetectKubeconfig("explicit-env", userPath, k3sPath)
	require.NoError(t, err)
	require.Equal(t, "explicit-env", got)
	_, err = DetectKubeconfig(userPath+string(os.PathListSeparator)+k3sPath, userPath, k3sPath)
	require.ErrorContains(t, err, "多个文件")
	_, err = DetectKubeconfig("", filepath.Join(dir, "missing"), filepath.Join(dir, "missing-k3s"))
	require.ErrorContains(t, err, "未找到 kubeconfig")

	kubeadmPath := filepath.Join(dir, "admin.conf")
	require.NoError(t, os.WriteFile(kubeadmPath, []byte("kubeadm"), 0o600))
	got, err = DetectKubeconfig("", filepath.Join(dir, "missing-user"), kubeadmPath, k3sPath)
	require.NoError(t, err)
	require.Equal(t, kubeadmPath, got)
}

func TestResolveKubeconfigNormalizesSelectedPath(t *testing.T) {
	t.Setenv("KUBECONFIG", "relative/env-config")
	for explicit, selected := range map[string]string{"": "relative/env-config", "relative/flag-config": "relative/flag-config"} {
		want, err := filepath.Abs(selected)
		require.NoError(t, err)
		got, err := ResolveKubeconfig(explicit)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}
