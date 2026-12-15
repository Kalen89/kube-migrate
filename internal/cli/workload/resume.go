package workload

import (
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

func saveResumeCopyOptions(engine *nodemigrate.Engine, bandwidth *int64, memory *string) error {
	if bandwidth == nil && memory == nil {
		return nil
	}
	options := engine.State.Options
	var events []progress.Event
	var changed bool
	if bandwidth != nil {
		previous := options.RsyncBandwidthLimit
		options.RsyncBandwidthLimit = *bandwidth
		status := "值相同，沿用已保存配置"
		if previous != *bandwidth {
			changed = true
			status = "已保存"
		}
		events = append(events, progress.Event{
			Message: fmt.Sprintf("恢复复制限速 old=%d KiB/s new=%d KiB/s %s，仅对后续新建的在线预同步轮次生效，运行中的复制沿用原限速", previous, *bandwidth, status),
			Fields:  map[string]string{"old": fmt.Sprint(previous), "limit": fmt.Sprint(*bandwidth)},
		})
	}
	if memory != nil {
		limit, err := resource.ParseQuantity(*memory)
		if err != nil {
			return fmt.Errorf("--rsync-memory-limit 必须为有效的内存数量: %w", err)
		}
		previous := options.TargetResources.Limits.Memory()
		status := "值相同，沿用已保存配置"
		if !previous.Equal(limit) {
			options.TargetResources = options.TargetResources.DeepCopy()
			options.TargetResources.Limits[corev1.ResourceMemory] = limit
			changed = true
			status = "已保存"
		}
		events = append(events, progress.Event{
			Message: fmt.Sprintf("恢复 rsync 内存上限 old=%s new=%s %s，仅对后续新建的复制轮次生效", previous, limit.String(), status),
			Fields:  map[string]string{"oldMemoryLimit": previous.String(), "memoryLimit": limit.String()},
		})
	}
	if err := nodemigrate.ValidateOptions(options); err != nil {
		return err
	}
	if changed {
		engine.State.Options = options
		if err := engine.Save(engine.State); err != nil {
			if memory == nil {
				return fmt.Errorf("保存恢复复制限速失败，未继续迁移: %w", err)
			}
			return fmt.Errorf("保存恢复复制配置失败，未继续迁移: %w", err)
		}
	}
	for _, event := range events {
		event.Time, event.Level, event.Kind = time.Now().UTC(), progress.Info, "configuration"
		if engine.Progress != nil {
			engine.Progress.Emit(event)
		} else if engine.Output != nil {
			if _, err := fmt.Fprintf(engine.Output, "[%s] %s\n", event.Time.Format(time.RFC3339), event.Message); err != nil {
				return err
			}
		}
	}
	if output, ok := engine.Progress.(interface{ Sync() error }); ok {
		return output.Sync()
	}
	return nil
}
