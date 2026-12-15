//go:build linux

package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

func TestDirectInspection(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	const size = 1<<32 + 17
	file := filepath.Join(root, "sparse")
	require.NoError(t, os.WriteFile(file, nil, 0600))
	require.NoError(t, os.Truncate(file, size))

	for _, tc := range []struct {
		name string
		args []string
	}{
		{"protocol", nil},
		{"check-mounts", []string{"--path", root}},
		{"inventory", []string{"--path=" + root}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := filepath.Join(t.TempDir(), "termination-log")
			var stdout bytes.Buffer
			require.NoError(t, runInspection(t.Context(), tc.name, tc.args, &stdout, result))
			message, err := os.ReadFile(result)
			require.NoError(t, err)
			require.Less(t, len(message), 4096)
			if tc.name == "check-mounts" {
				require.Equal(t, "ok", string(message))
			} else {
				require.NoError(t, moverproto.ValidateRuntime(string(message)))
			}
			if tc.name != "inventory" {
				require.Zero(t, stdout.Len())
				return
			}
			raw, err := moverproto.ReadInventory(&stdout)
			require.NoError(t, err)
			var summary filesystem.Summary
			require.NoError(t, json.Unmarshal([]byte(raw), &summary))
			require.NoError(t, filesystem.ValidateInventory(&summary))
			require.EqualValues(t, 2, summary.Entries)
			require.EqualValues(t, size, summary.Bytes)
			require.Equal(t, "sparse", string(summary.Inventory[1].Path))
			require.EqualValues(t, size, summary.Inventory[1].Size)
			require.Less(t, summary.Inventory[1].AllocatedBytes, summary.Inventory[1].Size)
		})
	}
}

func TestInspectionRejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	link := filepath.Join(t.TempDir(), "linked-volume")
	require.NoError(t, os.Symlink(root, link))
	for _, tc := range []struct {
		name, op string
		args     []string
	}{
		{"missing path", "inventory", nil},
		{"root directory", "check-mounts", []string{"--path", "/"}},
		{"relative directory", "inventory", []string{"--path", "."}},
		{"symlink mount", "check-mounts", []string{"--path", link}},
		{"symlink inventory", "inventory", []string{"--path", link}},
		{"extra argument", "inventory", []string{"--path", root, "extra"}},
		{"protocol with path", "protocol", []string{"--path", root}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := filepath.Join(t.TempDir(), "termination-log")
			var stdout bytes.Buffer
			require.Error(t, runInspection(t.Context(), tc.op, tc.args, &stdout, result))
			require.Zero(t, stdout.Len())
			require.NoFileExists(t, result)
		})
	}
}

func TestInventoryLogFailureDoesNotPublishSuccess(t *testing.T) {
	t.Parallel()
	reader, writer := io.Pipe()
	require.NoError(t, reader.Close())
	defer writer.Close()
	result := filepath.Join(t.TempDir(), "termination-log")
	err := runInspection(t.Context(), "inventory", []string{"--path", t.TempDir()}, writer, result)
	require.ErrorIs(t, err, io.ErrClosedPipe)
	require.NoFileExists(t, result)
}
