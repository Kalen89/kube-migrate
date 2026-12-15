//go:build integration

package nodemigrate

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/stretchr/testify/require"
)

type localFilesystemHosts struct {
	hostFunc
	source, target string
}

func (h localFilesystemHosts) Filesystem(ctx context.Context, node Host, pvPath, mode string) (string, error) {
	if mode == "check-mounts" {
		return h.hostFunc.Filesystem(ctx, node, pvPath, mode)
	}
	path := h.source
	if node.Name == "new" {
		path = h.target
	}
	summary, err := filesystem.Scan(ctx, path, mode)
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(summary)
	return string(data), err
}

// This uses real rsync with Kubernetes controllers simulated. Linux additionally
// uses real directory digests; macOS keeps the host mock because its provenance
// attributes are outside the supported Linux volume contract.
func TestPrecopyFinalSyncRepairsSameMetadataAndDeletesStaleFiles(t *testing.T) {
	rsync, err := exec.LookPath("rsync")
	if err != nil {
		t.Skip("integration test requires rsync")
	}
	e, w := singleVolumeInstanceFixture(t)
	enableTestPrecopy(e)
	e.Save = validateState
	// --fsync 需要 rsync >= 3.2.0。生产链路在 kube-migrate-mover 镜像内的 rsync 执行，
	// 宿主 rsync 可能更旧；垫片仅在宿主支持时透传该参数，参数路径由单测断言。
	supportsFsync := false
	if version, err := exec.Command(rsync, "--version").CombinedOutput(); err == nil {
		var major, minor int
		if n, _ := fmt.Sscanf(string(version), "rsync version %d.%d", &major, &minor); n == 2 {
			supportsFsync = major > 3 || (major == 3 && minor >= 2)
		}
	}
	source, target := t.TempDir(), t.TempDir()
	write := func(name, contents string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(source, name), []byte(contents), 0o600))
	}
	write("data", "AAAA")
	write("deleted", "obsolete")
	write("old-name", "renamed")
	// rsync can preserve whole-second timestamps even on older implementations.
	stamp := time.Unix(1700000000, 0)
	require.NoError(t, os.Chtimes(filepath.Join(source, "data"), stamp, stamp))
	if runtime.GOOS == "linux" {
		e.Hosts = localFilesystemHosts{hostFunc: e.Hosts.(hostFunc), source: source, target: target}
	}
	var phases []string
	e.Copier = copierFunc(func(ctx context.Context, state *State, current *Workload) error {
		phases = append(phases, current.Volume.Phase)
		if current.Volume.Phase == phasePrecopying {
			uid, err := e.liveInstance(ctx, w)
			require.NoError(t, err)
			require.Equal(t, w.Instance.Pod.UID, uid)
		} else {
			require.NoError(t, e.instanceStopped(ctx, w))
		}
		flags := nativeSyncCommand(state, current, "unused-for-local-rsync", false)
		args := []string{"-a"}
		for _, flag := range flags {
			switch {
			case flag == "--fsync" && supportsFsync:
				args = append(args, "--fsync")
			case flag == "--checksum", flag == "--delete", flag == "--whole-file", strings.HasPrefix(flag, "--bwlimit="):
				args = append(args, flag)
			}
		}
		args = append(args, source+"/", target+"/")
		out, err := exec.CommandContext(ctx, rsync, args...).CombinedOutput()
		if err != nil {
			return fmt.Errorf("rsync: %w: %s", err, out)
		}
		if current.Volume.Phase == phasePrecopying {
			// The online copy now contains stale bytes with identical size/mtime.
			write("data", "BBBB")
			require.NoError(t, os.Chtimes(filepath.Join(source, "data"), stamp, stamp))
			require.NoError(t, os.Remove(filepath.Join(source, "deleted")))
			require.NoError(t, os.Rename(filepath.Join(source, "old-name"), filepath.Join(source, "new-name")))
			write("created", "new data")
		}
		return nil
	})
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, []string{phasePrecopying, phaseCopying}, phases)
	contents, err := os.ReadFile(filepath.Join(target, "data"))
	require.NoError(t, err)
	require.Equal(t, "BBBB", string(contents))
	for _, name := range []string{"deleted", "old-name"} {
		_, err := os.Stat(filepath.Join(target, name))
		require.True(t, os.IsNotExist(err))
	}
	for _, name := range []string{"created", "new-name"} {
		_, err := os.Stat(filepath.Join(target, name))
		require.NoError(t, err)
	}
	v := w.Volumes[0]
	require.NotNil(t, v.SourceDigest)
	require.Equal(t, v.SourceDigest, v.TargetDigest)
	require.Equal(t, phaseStarted, v.Phase)
	require.NoError(t, e.Verify(t.Context()))
}
