//go:build linux

package filesystem

import (
	"bytes"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestWriteMetaManifestReportsEntriesWithoutReadingFileContents(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "data")
	require.NoError(t, os.WriteFile(file, []byte("payload"), 0o600))
	require.NoError(t, os.Chmod(file, 0))
	require.NoError(t, os.WriteFile(filepath.Join(root, "empty"), nil, 0o600))
	require.NoError(t, os.Symlink("missing", filepath.Join(root, "link")))
	var raw bytes.Buffer
	var last ScanProgress
	start := time.Now().UnixNano()
	require.NoError(t, WriteMetaManifest(t.Context(), root, &raw, func(p ScanProgress) { last = p }))
	entries := make(map[string]metaEntry)
	footer, err := readMetaManifest(t.Context(), &raw, func(name string, e metaEntry) { entries[name] = e })
	require.NoError(t, err)
	require.GreaterOrEqual(t, footer.StartedAtUnixNano, start)
	require.GreaterOrEqual(t, footer.FinishedAtUnixNano, footer.StartedAtUnixNano)
	require.Equal(t, uint64(4), footer.Entries)
	require.Equal(t, uint64(7), footer.Bytes)
	require.Equal(t, footer.Entries, last.Entries)
	require.Zero(t, last.ReadBytes)
	require.Equal(t, []byte("missing"), entries["link"].Link)
	require.Equal(t, uint32(unix.S_IFREG), entries["empty"].Type)
	require.Zero(t, entries["empty"].Size)
	var stat unix.Stat_t
	require.NoError(t, unix.Lstat(file, &stat))
	require.Equal(t, uint64(stat.Dev), footer.Device)
	require.Equal(t, metaIdentity{Type: unix.S_IFREG, UID: stat.Uid, GID: stat.Gid, Size: 7, Ino: stat.Ino,
		MtimeSec: stat.Mtim.Sec, MtimeNsec: stat.Mtim.Nsec, CtimeSec: stat.Ctim.Sec, CtimeNsec: stat.Ctim.Nsec}, entries["data"].metaIdentity)
}

func TestWriteMetaManifestRejectsUnsupportedEntries(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		setup      func(*testing.T, string) string
	}{
		{"symlink root", "not a symlink", func(t *testing.T, root string) string {
			link := filepath.Join(root, "root")
			require.NoError(t, os.Symlink(root, link))
			return link
		}},
		{"hard link", "hard links", func(t *testing.T, root string) string {
			file := filepath.Join(root, "data")
			require.NoError(t, os.WriteFile(file, nil, 0o600))
			require.NoError(t, os.Link(file, filepath.Join(root, "alias")))
			return root
		}},
		{"FIFO", "special files", func(t *testing.T, root string) string {
			require.NoError(t, unix.Mkfifo(filepath.Join(root, "fifo"), 0o600))
			return root
		}},
		{"extended attributes", "extended attributes", func(t *testing.T, root string) string {
			require.NoError(t, unix.Setxattr(root, "user.custom", []byte("value"), 0))
			return root
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorContains(t, WriteMetaManifest(t.Context(), tc.setup(t, t.TempDir()), io.Discard, nil), tc.want)
		})
	}
}

func TestMetaManifestScanHandlesVanishedEntries(t *testing.T) {
	for _, tc := range []struct {
		name      string
		directory bool
		removeOn  string
		wantPaths []string
	}{
		{
			name: "file before stat", removeOn: "a-first",
			wantPaths: []string{".", "a-first", "c-last"},
		},
		{
			name: "directory before stat", directory: true, removeOn: "a-first",
			wantPaths: []string{".", "a-first", "c-last"},
		},
		{
			name: "directory before readdir", directory: true, removeOn: "b-transient",
			wantPaths: []string{".", "a-first", "b-transient", "c-last"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []string{"meta-manifest", "final-meta-manifest"} {
				t.Run(mode, func(t *testing.T) {
					root := t.TempDir()
					transient := filepath.Join(root, "b-transient")
					writeFile(t, filepath.Join(root, "a-first"), "first")
					writeFile(t, filepath.Join(root, "c-last"), "last")
					if tc.directory {
						require.NoError(t, os.Mkdir(transient, 0o700))
					} else {
						writeFile(t, transient, "transient")
					}

					// WalkDir has listed the parent's children before visiting a-first.
					var paths []string
					summary, err := scan(t.Context(), root, mode, nil, func(e entry, _ *unix.Stat_t) error {
						name := string(e.Path)
						paths = append(paths, name)
						if name == tc.removeOn {
							require.NoError(t, os.Remove(transient))
						}
						return nil
					})
					if mode == "final-meta-manifest" {
						require.ErrorIs(t, err, fs.ErrNotExist)
						require.NotContains(t, paths, "c-last")
						return
					}
					require.NoError(t, err)
					require.Equal(t, tc.wantPaths, paths)
					require.Equal(t, uint64(len(tc.wantPaths)), summary.Entries)
					require.Equal(t, uint64(len("firstlast")), summary.Bytes)
				})
			}
		})
	}
}

func TestWriteMetaManifestRejectsMissingRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	require.ErrorIs(t, WriteMetaManifest(t.Context(), root, io.Discard, nil), fs.ErrNotExist)
	require.ErrorIs(t, WriteFinalMetaManifest(t.Context(), root, io.Discard, nil), fs.ErrNotExist)
}
