package nodemigrate

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestVerifyTreeScansSourceAndTargetInParallel(t *testing.T) {
	e, w := instanceFixture(t)
	e.State.Options.VerificationMode = "fast"
	e.State.Options.Precopy = false
	base := e.Hosts
	var active, peak, calls atomic.Int32
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
		if strings.Contains(command, "--mode 'tree'") {
			cur := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); cur > old && !peak.CompareAndSwap(old, cur); old = peak.Load() {
			}
			n := calls.Add(1)
			gate := gates[(n-1)/2]
			if n%2 == 0 {
				close(gate)
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return testRun(base, ctx, host, command)
	})
	require.NoError(t, e.Apply(t.Context(), true))
	require.Equal(t, int32(4), calls.Load())
	require.Equal(t, int32(2), peak.Load(), "source and target tree scans should overlap concurrently")
	require.Zero(t, active.Load())
	require.Equal(t, phaseStarted, w.Phase)
}

func TestCheckSpaceInventoriesSourceAndTargetInParallel(t *testing.T) {
	e, w := instanceFixture(t)
	for _, v := range w.Volumes {
		v.Phase = phasePrepared
		pv := v.PV.DeepCopy()
		pv.Name = "target-" + v.PV.Name
		pv.UID = "target-" + v.PV.UID
		v.TargetPV = pv
	}
	base := e.Hosts
	var active, peak, calls atomic.Int32
	gates := []chan struct{}{make(chan struct{}), make(chan struct{})}
	e.Hosts = hostFunc(func(ctx context.Context, host Host, command string) (string, error) {
		if strings.Contains(command, "--mode 'inventory'") {
			cur := active.Add(1)
			defer active.Add(-1)
			for old := peak.Load(); cur > old && !peak.CompareAndSwap(old, cur); old = peak.Load() {
			}
			n := calls.Add(1)
			gate := gates[(n-1)/2]
			if n%2 == 0 {
				close(gate)
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return testRun(base, ctx, host, command)
	})
	require.NoError(t, e.checkSpace(t.Context()))
	require.Equal(t, int32(4), calls.Load())
	require.Equal(t, int32(2), peak.Load(), "source and target inventory scans should overlap concurrently")
	require.Zero(t, active.Load())
}

func TestCopyArgsUsesWholeFileOnlyOnEmptyTarget(t *testing.T) {
	t.Run("first precopy round uses whole-file", func(t *testing.T) {
		e, w, _ := fixture(t)
		e.State.Options.Precopy = true
		w.Volume.Phase = phasePrecopying
		w.Volume.Precopy = &PrecopyProgress{}
		require.Contains(t, nativeSyncCommand(e.State, w, "src", false), "--whole-file")
	})
	t.Run("second precopy round uses delta", func(t *testing.T) {
		e, w, _ := fixture(t)
		e.State.Options.Precopy = true
		w.Volume.Phase = phasePrecopying
		w.Volume.Precopy = &PrecopyProgress{Rounds: []PrecopyRound{{StartedAt: time.Now(), FinishedAt: time.Now()}}}
		require.NotContains(t, nativeSyncCommand(e.State, w, "src", false), "--whole-file")
	})
	t.Run("final sync after precopy uses delta and checksum", func(t *testing.T) {
		e, w, _ := fixture(t)
		e.State.Options.Precopy = true
		w.Volume.Phase = phaseCopying
		cmd := nativeSyncCommand(e.State, w, "src", false)
		require.NotContains(t, cmd, "--whole-file")
		require.Contains(t, cmd, "--checksum")
	})
	t.Run("first offline copy without precopy uses whole-file", func(t *testing.T) {
		e, w, _ := fixture(t)
		e.State.Options.Precopy = false
		w.Volume.Phase = phaseCopying
		require.Contains(t, nativeSyncCommand(e.State, w, "src", false), "--whole-file")
	})
	t.Run("retry after mismatch omits whole-file", func(t *testing.T) {
		e, w, _ := fixture(t)
		e.State.Options.Precopy = false
		w.Volume.Phase = phaseCopying
		w.Volume.FinalSyncRetry = true
		require.NotContains(t, nativeSyncCommand(e.State, w, "src", false), "--whole-file")
	})
}

func TestPollWithBackoffDetectsFastTransitionsQuickly(t *testing.T) {
	started := time.Now()
	attempts := 0
	err := pollWithBackoff(t.Context(), 5*time.Second, func(context.Context) (bool, error) {
		attempts++
		return time.Since(started) >= 60*time.Millisecond, nil
	})
	require.NoError(t, err)
	require.GreaterOrEqual(t, attempts, 2)
	require.Less(t, time.Since(started), 600*time.Millisecond)

	sentinel := errors.New("stop immediately")
	err = pollWithBackoff(t.Context(), 5*time.Second, func(context.Context) (bool, error) {
		return false, sentinel
	})
	require.ErrorIs(t, err, sentinel)
}
