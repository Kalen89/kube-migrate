package main

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Kalen89/kube-migrate/internal/moverproto"
	"github.com/Kalen89/kube-migrate/internal/toolassets"

	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/stretchr/testify/require"
)

func TestStageImageRejectsChangedArchiveWithoutReplacingAsset(t *testing.T) {
	dir := t.TempDir()
	source, destination := filepath.Join(dir, "source.tar"), filepath.Join(dir, "embedded.tar")
	pinned := []byte("original image archive")
	expected := fmt.Sprintf("%x", sha256.Sum256(pinned))
	require.NoError(t, os.WriteFile(source, pinned, 0o600))
	require.NoError(t, stageImage(source, destination, expected))
	require.NoError(t, os.WriteFile(source, []byte("tampered archive"), 0o600))
	require.ErrorContains(t, stageImage(source, destination, expected), "SHA-256")
	data, err := os.ReadFile(destination)
	require.NoError(t, err)
	require.Equal(t, pinned, data)
}

func TestReadMoverArchiveRejectsOldImageUnderDefaultTag(t *testing.T) {
	tag, err := name.NewTag(toolassets.DefaultMoverImage)
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		labels  map[string]string
		wantErr string
	}{
		{"no capabilities", nil, "mTLS"},
		{"wrong protocol", map[string]string{moverproto.TransportLabel: "mtls", moverproto.ProtocolLabel: "2"}, "当前协议"},
		{"current", map[string]string{moverproto.ProtocolLabel: moverproto.ProtocolVersion, moverproto.TransportLabel: "mtls"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			img, err := mutate.ConfigFile(empty.Image, &v1.ConfigFile{OS: "linux", Architecture: "amd64", Config: v1.Config{Entrypoint: []string{"/usr/local/bin/kube-migrate-mover"}, Labels: tc.labels}})
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "mover.tar")
			require.NoError(t, tarball.WriteToFile(path, tag, img))
			_, err = readMoverArchive(path, "amd64")
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
