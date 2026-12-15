package config_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"

	"github.com/Kalen89/kube-migrate/cmd"
	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

func TestPrintDefaultsIsLocalAndRoundTripsToPlanDefaults(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("KUBECONFIG", "missing-a"+string(os.PathListSeparator)+"missing-b")
	var out, stderr bytes.Buffer
	root := cmd.New("test")
	root.SetOut(&out)
	root.SetErr(&stderr)
	root.SetArgs([]string{"config", "print", "defaults"})
	require.NoError(t, root.Execute())
	require.Empty(t, stderr.String())
	files, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, files)
	var document map[string]any
	require.NoError(t, yaml.UnmarshalStrict(out.Bytes(), &document))
	require.Equal(t, map[string]any{"hostPath": ""}, document["nodes"])
	require.NotContains(t, document, "ssh")
	require.Equal(t, map[string]any{"repository": "", "auth": nil, "insecureSkipVerify": false}, document["registry"])
	helper, ok := document["helper"].(map[string]any)
	require.True(t, ok)
	require.Len(t, helper, 3)
	require.Equal(t, "", helper["pullSecret"])
	require.Equal(t, "docker.io/library/busybox:1.36.1", helper["image"])
	require.Contains(t, helper, "resources")
	mover, ok := document["mover"].(map[string]any)
	require.True(t, ok)
	require.Len(t, mover, 4)
	require.Equal(t, "", mover["pullSecret"])
	require.Equal(t, toolassets.DefaultMoverImage, mover["image"])
	require.Contains(t, mover, "sourceResources")
	require.Contains(t, mover, "targetResources")
	reserve, ok := document["reserve"].(map[string]any)
	require.True(t, ok)
	require.Len(t, reserve, 3)
	for _, key := range []string{"cpu", "memory", "pods"} {
		require.Contains(t, reserve, key)
	}
	require.Equal(t, map[string]any{
		"enabled": true, "rounds": float64(1), "threshold": "0s",
		"minBytes": "2Gi", "minFiles": float64(20000),
	}, document["precopy"])
	for _, key := range []string{
		"precopyRounds", "precopyThreshold", "precopyMinBytes", "precopyMinFiles",
		"reserveCPU", "reserveMemory", "reservePods", "images", "helperImage", "sshdImage", "rsyncImage", "moverImage",
		"sshUser", "sshPort", "sshKey", "sshKnownHosts", "pvMigrate", "pvMigrateArchive", "filesystemHelper", "pod", "sshd", "rsync",
		"pvConcurrency", "parallelDigest", "manifestFinalSync", "mode", "sourcePolicy", "targetLabels",
	} {
		require.NotContains(t, document, key)
	}
	path := filepath.Join(dir, "migration.yaml")
	require.NoError(t, os.WriteFile(path, out.Bytes(), 0o600))
	plan, _, err := cmd.New("test").Find([]string{"node", "plan"})
	require.NoError(t, err)
	var o nodemigrate.Options
	require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
	require.Empty(t, o.Namespaces)
	require.Empty(t, o.Pod)
	require.Equal(t, []string{"kube-system"}, o.ExcludeNamespaces)
	require.Equal(t, int64(262144), o.RsyncBandwidthLimit)
	require.Equal(t, 1, o.PrecopyRounds)
	require.NoError(t, nodemigrate.ValidateMoverImage(o.MoverImage))
	require.Equal(t, toolassets.DefaultMoverImage, o.MoverImage)
	require.Equal(t, nodemigrate.DefaultPrecopyMinBytes, o.PrecopyMinBytes)
	require.Equal(t, nodemigrate.DefaultPrecopyMinFiles, o.PrecopyMinFiles)
	defaults := nodemigrate.DefaultServiceResources()
	require.Equal(t, &defaults, o.HelperResources)
	require.Equal(t, &defaults, o.SourceResources)
	targetDefaults := nodemigrate.DefaultTargetResources()
	require.Equal(t, &targetDefaults, o.TargetResources)
	for _, flag := range []string{"ssh-user", "ssh-key", "ssh-port", "ssh-known-hosts", "source-cri-endpoint", "target-containerd-endpoint"} {
		require.Nil(t, plan.Flags().Lookup(flag))
	}
	for flag, value := range map[string]any{
		"helper-image": o.HelperImage, "mover-image": o.MoverImage,
		"reserve-cpu": o.ReserveCPU, "reserve-memory": o.ReserveMemory, "reserve-pods": o.ReservePods,
		"rsync-bandwidth-limit": o.RsyncBandwidthLimit,
		"precopy":               o.Precopy, "precopy-rounds": o.PrecopyRounds, "precopy-threshold": o.PrecopyThreshold,
	} {
		require.Equal(t, plan.Flags().Lookup(flag).DefValue, fmt.Sprint(value), flag)
	}
}

func TestPrintDefaultsRejectsArgumentsAndPropagatesOutputErrors(t *testing.T) {
	root := cmd.New("test")
	root.SetArgs([]string{"config", "print", "defaults", "extra"})
	require.Error(t, root.Execute())
	root = cmd.New("test")
	root.SetOut(failingConfigWriter{})
	root.SetArgs([]string{"config", "print", "defaults"})
	require.ErrorContains(t, root.Execute(), "output failed")
}

type failingConfigWriter struct{}

func (failingConfigWriter) Write([]byte) (int, error) {
	return 0, errors.New("output failed")
}
