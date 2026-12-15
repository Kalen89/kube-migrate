package moverproto_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
)

func TestInspectionRuntimeProtocol(t *testing.T) {
	t.Parallel()
	const current = `{"io.kube-migrate.protocol":"4","io.kube-migrate.transport":"mtls"}`
	require.JSONEq(t, current, string(moverproto.RuntimeInfo()))
	require.NoError(t, moverproto.ValidateRuntime(current))
	for _, tc := range []struct{ name, message string }{
		{"previous protocol", strings.Replace(current, `"4"`, `"3"`, 1)},
		{"missing protocol", `{"io.kube-migrate.transport":"mtls"}`},
		{"missing transport", `{"io.kube-migrate.protocol":"4"}`},
		{"wrong transport", strings.Replace(current, "mtls", "plain", 1)},
		{"truncated result", current[:len(current)-1]},
		{"no result", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Error(t, moverproto.ValidateRuntime(tc.message))
		})
	}
}

func TestInventoryLogFragments(t *testing.T) {
	t.Parallel()
	want := filesystem.Summary{Version: filesystem.Version, BlockSize: 4096,
		Inventory: []filesystem.FileMetadata{{Path: []byte("."), Type: filesystem.TypeDirectory}}}
	// Use distinct names so gzip cannot collapse a large inventory into one log record.
	for i := range 2048 {
		name := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(i))))
		size := uint64(i) + 1
		want.Inventory = append(want.Inventory, filesystem.FileMetadata{
			Path: []byte(name), Type: filesystem.TypeRegular, Size: size, AllocatedBytes: 4096,
		})
		want.Bytes += size
	}
	want.Entries = uint64(len(want.Inventory))
	var logs bytes.Buffer
	require.NoError(t, moverproto.WriteInventory(&logs, want))
	payload := strings.TrimSuffix(logs.String(), "\n")
	lines := strings.Split(payload, "\n")
	require.GreaterOrEqual(t, len(lines), 3)
	var timestamped strings.Builder
	for i, line := range lines {
		require.True(t, strings.HasPrefix(line, fmt.Sprintf("KM_INVENTORY:%d:", i)))
		const stamp = "2026-12-14T04:52:46.672917573Z "
		require.Less(t, len(stamp)+len(line)+1, 16<<10)
		timestamped.WriteString(stamp + line + "\n")
	}
	for _, tc := range []struct{ name, input string }{
		{"stdout", logs.String()},
		{"Kubernetes timestamps", timestamped.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := moverproto.ReadInventory(strings.NewReader(tc.input))
			require.NoError(t, err)
			var got filesystem.Summary
			require.NoError(t, json.Unmarshal([]byte(raw), &got))
			require.NoError(t, filesystem.ValidateInventory(&got))
			require.Equal(t, want, got)
		})
	}

	last := len(lines) - 1
	for _, tc := range []struct{ name, input string }{
		{"empty log", ""},
		{"rotated log", strings.Join(lines[1:], "\n")},
		{"missing middle", lines[0] + "\n" + strings.Join(lines[2:], "\n")},
		{"duplicate", lines[0] + "\n" + logs.String()},
		{"missing last", strings.Join(lines[:last], "\n")},
		{"truncated gzip trailer", payload[:len(payload)-4]},
		{"corrupt gzip header", strings.Replace(payload, ":0:", ":0:AAAA", 1)},
		{"invalid base64", strings.Replace(logs.String(), ":0:", ":0:!", 1)},
		{"malformed timestamp", "not-a-time " + logs.String()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := moverproto.ReadInventory(strings.NewReader(tc.input))
			require.Error(t, err)
			require.Empty(t, raw, "partial inventory must not reach the capacity check")
		})
	}
}
