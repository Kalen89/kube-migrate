//go:build integration

package nodemigrate

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// Production scans reject macOS provenance xattrs. For this flat test directory
// only, use the actual file sizes and allocation counts with a simulated root
// if those attributes prevent the Linux inventory helper from running.
func rsyncFixtureInventory(t *testing.T, dir string) *filesystem.Summary {
	t.Helper()
	summary, err := filesystem.Scan(t.Context(), dir, "inventory")
	if err == nil || runtime.GOOS != "darwin" || !strings.Contains(err.Error(), "extended attributes") {
		require.NoError(t, err)
		return summary
	}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	summary = spaceInventory(0, 0, 0, 0, 0)
	for _, entry := range entries {
		var stat unix.Stat_t
		require.NoError(t, unix.Lstat(filepath.Join(dir, entry.Name()), &stat))
		require.True(t, entry.Type().IsRegular())
		summary.Inventory = append(summary.Inventory, filesystem.FileMetadata{
			Path: []byte(entry.Name()), Type: filesystem.TypeRegular, Size: uint64(stat.Size), AllocatedBytes: uint64(stat.Blocks) * 512,
		})
		summary.Entries++
		summary.Bytes += uint64(stat.Size)
	}
	return summary
}

func TestSpacePreflightAfterRealRsyncUsesLargestReplacement(t *testing.T) {
	rsync, err := exec.LookPath("rsync")
	if err != nil {
		t.Skip("integration test requires rsync")
	}
	for _, tc := range []struct {
		name        string
		files, size int
		wantError   bool
	}{
		{"many-precopied-files", 8, 64 << 10, false},
		{"one-large-precopied-file", 1, 512 << 10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, target := t.TempDir(), t.TempDir()
			for i := range tc.files {
				require.NoError(t, os.WriteFile(filepath.Join(source, string(rune('a'+i))), []byte(strings.Repeat("x", tc.size)), 0o600))
			}
			e, w, _ := fixture(t)
			enableTestPrecopy(e)
			e.Save = validateState
			e.Copier = copierFunc(func(ctx context.Context, _ *State, view *Workload) error {
				require.Equal(t, phasePrecopying, view.Volume.Phase)
				output, err := exec.CommandContext(ctx, rsync, "-a", source+"/", target+"/").CombinedOutput()
				if err != nil {
					return fmt.Errorf("rsync: %w: %s", err, output)
				}
				return nil
			})
			require.NoError(t, e.precopyVolume(t.Context(), w))
			require.Equal(t, phasePrecopyReady, w.Volume.Phase)
			src, dst := rsyncFixtureInventory(t, source), rsyncFixtureInventory(t, target)
			require.Equal(t, uint64(tc.files*tc.size), dst.Bytes)
			require.Equal(t, src.Entries, dst.Entries)
			dst.FreeBytes, dst.FreeInodes = 128<<10, 2
			inventoryHosts(t, e, src, dst)
			err := e.checkSpace(t.Context())
			if tc.wantError {
				require.ErrorContains(t, err, "空间/inode 不足")
			} else {
				require.NoError(t, err)
			}
		})
	}
}
