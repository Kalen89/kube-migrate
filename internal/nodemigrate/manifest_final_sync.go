package nodemigrate

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
)

func (e *Engine) readFinalManifests(ctx context.Context, w *Workload, source, target, stage, mode string) (string, string, error) {
	timeout := e.State.Options.CopyTimeout
	if timeout <= 0 {
		timeout = 12 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var outputs [2]string
	var errs [2]error
	var scans sync.WaitGroup
	for index, volume := range []struct {
		host       Host
		path, side string
	}{
		{e.State.SourceConfig, source, "source"},
		{e.State.TargetConfig, target, "target"},
	} {
		scans.Go(func() {
			if mode == "final-meta-manifest" && e.MetaManifestReader != nil {
				outputs[index], errs[index] = e.MetaManifestReader(ctx, w, volume.side, mode)
			} else {
				outputs[index], errs[index] = e.readVolumeManifest(ctx, w, volume.host, volume.path, stage, volume.side, mode)
			}
			if errs[index] != nil {
				cancel()
			}
		})
	}
	scans.Wait()
	for _, err := range errs {
		if err != nil && !errors.Is(err, filesystem.ErrManifestLimit) && !errors.Is(err, context.Canceled) {
			return "", "", err
		}
	}
	return outputs[0], outputs[1], errors.Join(errs[:]...)
}

func (e *Engine) readVolumeManifest(ctx context.Context, w *Workload, host Host, path, stage, side, mode string) (string, error) {
	runner := e.Hosts
	if runner == nil {
		return "", errors.New("卷扫描器未初始化")
	}
	report := e.volumeScanProgress(w, host, stage, side)
	if streaming, ok := runner.(filesystemProgressHost); ok && report != nil {
		return streaming.FilesystemWithProgress(ctx, host, path, mode, report)
	}
	return runner.Filesystem(ctx, host, path, mode)
}
