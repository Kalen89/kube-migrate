package moverproto

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseRsyncProgress2(t *testing.T) {
	ev, ok := ParseRsyncProgress2("  1,234,567  42%  120.50MB/s    0:00:08 (xfr#12, to-chk=5/20)")
	require.True(t, ok)
	require.Equal(t, KindProgress, ev.Kind)
	require.Equal(t, int64(1234567), ev.Bytes)
	require.Equal(t, 42, ev.Percent)
	require.Equal(t, int64(120500000), ev.RateBps)

	ev2, ok := ParseRsyncProgress2("0   0%    0.00kB/s    0:00:00")
	require.True(t, ok)
	require.Equal(t, int64(0), ev2.Bytes)
	require.Equal(t, 0, ev2.Percent)
	require.Equal(t, int64(0), ev2.RateBps)

	_, ok = ParseRsyncProgress2("sending incremental file list")
	require.False(t, ok)
}

func TestEncodeAndParseLine(t *testing.T) {
	want := Event{Kind: KindSummary, Bytes: 4096, SyncMs: 1234}
	raw, err := want.Encode()
	require.NoError(t, err)

	got, ok := ParseLine(string(raw))
	require.True(t, ok)
	require.Equal(t, want, got)

	_, ok = ParseLine("not json")
	require.False(t, ok)
	_, ok = ParseLine(`{"kind":"other"}`)
	require.False(t, ok)
}
