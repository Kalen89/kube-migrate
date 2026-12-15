package nodemigrate

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

// Observations never authorize work or update a checkpoint. Callers supply
// snapshots instead of letting renderers inspect the mutable migration State.
func emitObservation(sink progress.Sink, event progress.Event) {
	if sink == nil {
		return
	}
	if event.Time.IsZero() {
		event.Time = time.Now().UTC()
	}
	sink.Emit(event)
}

func (e *Engine) observe(event progress.Event) { emitObservation(e.Progress, event) }

func (e *Engine) scanVolumeDigest(ctx context.Context, w *Workload, node Host, path, stage, side string) (*diskSummary, error) {
	return e.scanFilesystem(ctx, node, path, "digest", e.volumeScanProgress(w, node, stage, side))
}

func (e *Engine) volumeScanProgress(w *Workload, node Host, stage, side string) func(filesystem.ScanProgress) {
	if e.Progress == nil {
		return nil
	}
	sink := e.Progress
	resource := workloadKey(w) + "/" + w.Volume.PVC.Name
	pvc := w.Namespace + "/" + w.Volume.PVC.Name
	label := "源端"
	if side == "target" {
		label = "目标端"
	}
	return func(scan filesystem.ScanProgress) {
		unit, divisor := "MiB", float64(1<<20)
		if scan.ReadBytes >= 1<<30 {
			unit, divisor = "GiB", 1<<30
		}
		emitObservation(sink, progress.Event{
			Level: progress.Wait, Kind: "scan", Stage: stage, Resource: resource,
			Message: fmt.Sprintf("%s已读 %.1f %s · %.1f MiB/s", label, float64(scan.ReadBytes)/divisor, unit, float64(scan.RateBPS)/(1<<20)),
			Fields: map[string]string{
				"side": side, "node": node.Name, "pvc": pvc,
				"readBytes": strconv.FormatUint(scan.ReadBytes, 10),
				"entries":   strconv.FormatUint(scan.Entries, 10),
				"rateBps":   strconv.FormatUint(scan.RateBPS, 10),
			},
		})
	}
}

func (e *Engine) observeBlockingStage(ctx context.Context, stage, resource string, started time.Time) func() {
	if e.Progress == nil || !oneOf(stage, "parallel-digests", "manifest-diff", "verify-tree", "disk-preflight", "final-sync") {
		return func() {}
	}
	sink, message := e.Progress, stageTitle(stage)+"仍在进行"
	if stage == "final-sync" {
		message = "最终同步仍在进行，rsync 仅在传输阶段报告文件进度"
	}
	stop, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case <-ticker.C:
				emitObservation(sink, progress.Event{Level: progress.Wait, Kind: "wait", Stage: stage, Resource: resource, Message: message, Fields: map[string]string{"elapsed": time.Since(started).Round(time.Second).String()}})
			}
		}
	}()
	return func() { close(stop); <-finished }
}
