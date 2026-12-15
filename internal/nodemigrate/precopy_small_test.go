package nodemigrate

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrecopyThresholdsAreIndependentOfBandwidth(t *testing.T) {
	u64 := func(v uint64) *uint64 { return &v }

	// Default 2GiB + 20000 entries, unlimited bandwidth: 100MiB / 500 entries skips precopy.
	o := Options{Precopy: true, PrecopyMinBytes: DefaultPrecopyMinBytes, PrecopyMinFiles: DefaultPrecopyMinFiles}
	require.True(t, shouldSkipPrecopy(o, &Volume{SourceBytes: u64(100 << 20), SourceEntries: u64(500)}))

	// >= 2GiB does not skip.
	require.False(t, shouldSkipPrecopy(o, &Volume{SourceBytes: u64(2 << 30), SourceEntries: u64(500)}))

	// Many small files (>= 20000 entries) does not skip even when bytes < 2GiB.
	require.False(t, shouldSkipPrecopy(o, &Volume{SourceBytes: u64(100 << 20), SourceEntries: u64(20000)}))

	// PrecopyMinBytes == 0 disables skipping.
	oZero := Options{Precopy: true, PrecopyMinBytes: 0, PrecopyMinFiles: DefaultPrecopyMinFiles}
	require.False(t, shouldSkipPrecopy(oZero, &Volume{SourceBytes: u64(1024), SourceEntries: u64(2)}))

	// The bandwidth limit applies only to online rsync, independently of
	// the small-volume decision. Unknown source sizes must never skip it.
	o.RsyncBandwidthLimit = 10240
	require.True(t, shouldSkipPrecopy(o, &Volume{SourceBytes: u64(250 << 20), SourceEntries: u64(100)}))
	require.False(t, shouldSkipPrecopy(o, &Volume{SourceBytes: u64(250 << 20)}))
	require.False(t, shouldSkipPrecopy(o, &Volume{SourceEntries: u64(100)}))
}

func TestPrecopyVolumeSkipsSmallPVCAndUsesWholeFileOnOfflineSync(t *testing.T) {
	e, w, _ := fixture(t)
	enableTestPrecopy(e)
	e.State.Options.PrecopyMinBytes = DefaultPrecopyMinBytes
	e.State.Options.PrecopyMinFiles = DefaultPrecopyMinFiles
	usedBytes, usedEntries := uint64(99<<20), uint64(300)
	w.Volume.SourceBytes = &usedBytes
	w.Volume.SourceEntries = &usedEntries
	w.Volume.Phase = phasePrepared

	copierCalls := 0
	e.Copier = copierFunc(func(_ context.Context, _ *State, _ *Workload) error {
		copierCalls++
		return nil
	})
	require.NoError(t, e.precopyVolume(t.Context(), w))
	require.Zero(t, copierCalls, "small PVC must skip online precopy copier calls")
	require.True(t, w.Volume.PrecopySkipped)
	require.Equal(t, phasePrecopyReady, w.Volume.Phase)
	require.Nil(t, w.Volume.Precopy)
	require.NoError(t, ValidatePrecopyState(e.State.Options, w.Volume))

	// When entering offline final sync with empty target, --whole-file must be enabled.
	w.Volume.Phase = phaseCopying
	cmd := nativeSyncCommand(e.State, w, "km-src", false)
	require.Contains(t, cmd, "--whole-file")
	require.Contains(t, cmd, "--checksum")
	require.Contains(t, cmd, "--fsync")
}

func TestInstanceMigrationStopsWritesForSkippedPrecopyVolumes(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.PrecopyMinBytes = DefaultPrecopyMinBytes
	e.Save = validateState
	var copies int
	e.Copier = copierFunc(func(_ context.Context, _ *State, view *Workload) error {
		require.Equal(t, phaseCopying, view.Volume.Phase)
		copies++
		return nil
	})

	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, phaseValidated, e.State.Phase)
	require.Equal(t, len(w.Volumes), copies)
	for _, v := range w.Volumes {
		require.True(t, v.PrecopySkipped)
		require.Nil(t, v.Precopy)
		require.True(t, verifiedRecord(e.State, v))
	}
}
