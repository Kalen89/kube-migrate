//go:build linux

package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

func TestMetaScanBase64(t *testing.T) {
	// macOS adds com.apple.provenance to temporary directories.
	root := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(root, "empty"), nil, 0o600))
	for _, mode := range []string{"meta-manifest", "final-meta-manifest"} {
		t.Run(mode, func(t *testing.T) {
			var stdout bytes.Buffer
			require.NoError(t, runMetaScan(t.Context(), []string{"--path", root, "--mode", mode, "--base64"}, &stdout))
			line, ok := strings.CutSuffix(stdout.String(), "\n")
			require.True(t, ok)
			require.NotContains(t, line, "\n")
			encoded, ok := strings.CutPrefix(line, moverproto.MetaScanPrefix)
			require.True(t, ok)
			raw, err := base64.StdEncoding.DecodeString(encoded)
			require.NoError(t, err)
			manifest, err := gzip.NewReader(bytes.NewReader(raw))
			require.NoError(t, err)
			data, err := io.ReadAll(manifest)
			require.NoError(t, err)
			require.NoError(t, manifest.Close())
			require.Contains(t, string(data), `"path":"ZW1wdHk="`)
			require.Contains(t, string(data), `"entries":2,"bytes":0`)
		})
	}
}

func TestVerifyTerminationMessage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "payload")
	msg := filepath.Join(t.TempDir(), "result")
	scan := func(mode string) filesystem.Digest {
		require.NoError(t, runVerify(t.Context(), []string{"--path=" + dir, "--mode=" + mode}, msg))
		b, err := os.ReadFile(msg)
		require.NoError(t, err)
		require.Less(t, len(b), 4096)
		var summary filesystem.Summary
		require.NoError(t, json.Unmarshal(b, &summary))
		require.Equal(t, filesystem.Version, summary.Version)
		require.EqualValues(t, 2, summary.Entries)
		return summary.Digest
	}
	require.NoError(t, os.WriteFile(path, []byte("abc"), 0600))
	tree, digest := scan("tree"), scan("digest")
	require.NoError(t, os.WriteFile(path, []byte("xyz"), 0600))
	require.Equal(t, tree, scan("tree"))
	require.NotEqual(t, digest, scan("digest"))
	require.Error(t, runVerify(t.Context(), []string{"--path=" + dir, "--mode=probe"}, msg))
}
