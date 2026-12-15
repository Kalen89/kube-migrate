//go:build integration

package main

import (
	"context"
	"crypto/tls"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/stretchr/testify/require"
)

// Exercise both rsync processes over the mover's authenticated stream. The
// unprivileged test module serves only the temporary source directory.
func TestRealRsyncFinalSyncOverMutualTLS(t *testing.T) {
	rsync, err := exec.LookPath("rsync")
	if err != nil {
		t.Skip("integration test requires rsync")
	}
	source, dest, dir := t.TempDir(), t.TempDir(), testTLSDir(t)
	write := func(root, name, data string) {
		t.Helper()
		require.NoError(t, os.WriteFile(filepath.Join(root, name), []byte(data), 0o600))
	}
	write(source, "data", "new-data")
	write(dest, "data", "old-data")
	// Size and timestamps agree despite changed contents, as can happen after precopy.
	stamp := time.Unix(1700000000, 0)
	for _, root := range []string{source, dest} {
		require.NoError(t, os.Chtimes(filepath.Join(root, "data"), stamp, stamp))
	}
	write(source, "original", "hard-linked")
	require.NoError(t, os.Link(filepath.Join(source, "original"), filepath.Join(source, "alias")))
	require.NoError(t, os.Symlink("data", filepath.Join(source, "link")))
	write(dest, "removed", "stale")
	write(source, "keep", "unchanged")
	write(dest, "keep", "unchanged")
	kept, err := os.Stat(filepath.Join(dest, "keep"))
	require.NoError(t, err)
	write(dir, moverproto.ManifestExcludeKey, "/keep\x00")

	module := strings.Replace(sourceModuleConfig, "path = /source", "path = "+source, 1)
	if os.Geteuid() != 0 {
		module = strings.NewReplacer("use chroot = yes", "use chroot = no", "uid = 0", "", "gid = 0", "").Replace(module)
	}
	write(dir, "rsyncd.conf", module)
	cfg, err := loadTLSConfig(dir, moverproto.ServerCertKey, moverproto.ServerKeyKey)
	require.NoError(t, err)
	cfg.ClientAuth, cfg.ClientCAs = tls.RequireAndVerifyClientCert, cfg.RootCAs
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- acceptConnections(ctx, listener, func(ctx context.Context, raw net.Conn) {
			if err := serveConnection(ctx, raw, cfg, rsync, filepath.Join(dir, "rsyncd.conf")); err != nil {
				t.Errorf("source rsync: %v", err)
			}
		})
	}()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()
	log := filepath.Join(dir, "summary")
	err = runSync(ctx, []string{
		"--host=127.0.0.1", "--port=" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port), "--server-name=source.test",
		"--tls-dir=" + dir, "--work-dir=" + t.TempDir(), "--rsync-bin=" + rsync, "--dest=" + dest + "/",
		"--termination-log=" + log, "--delete", "--manifest-excludes", "--fsync", "--compress", "--bwlimit=1024",
	})
	require.NoError(t, err)
	contents, err := os.ReadFile(filepath.Join(dest, "data"))
	require.NoError(t, err)
	require.Equal(t, "new-data", string(contents))
	info := func(name string) os.FileInfo {
		t.Helper()
		st, err := os.Stat(filepath.Join(dest, name))
		require.NoError(t, err)
		return st
	}
	require.True(t, os.SameFile(info("original"), info("alias")))
	link, err := os.Readlink(filepath.Join(dest, "link"))
	require.NoError(t, err)
	require.Equal(t, "data", link)
	require.NoFileExists(t, filepath.Join(dest, "removed"))
	require.True(t, os.SameFile(kept, info("keep")), "verified file was recopied")
	raw, err := os.ReadFile(log)
	require.NoError(t, err)
	event, ok := moverproto.ParseLine(string(raw))
	require.True(t, ok)
	require.Equal(t, moverproto.KindSummary, event.Kind)
	require.Positive(t, event.Bytes)
}
