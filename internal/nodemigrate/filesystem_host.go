package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Kalen89/kube-migrate/internal/filesystem"

	corev1 "k8s.io/api/core/v1"
)

type filesystemProgressHost interface {
	FilesystemWithProgress(context.Context, Host, string, string, func(filesystem.ScanProgress)) (string, error)
}

func (e *Engine) checkVolumeMounts(ctx context.Context, w *Workload) error {
	if w.Instance == nil {
		return nil
	}
	if w.Volume.TargetPV == nil {
		return errors.New("检查挂载边界前缺少已绑定的目标 PV")
	}
	runner := e.Hosts
	if runner == nil {
		return errors.New("卷扫描器未初始化")
	}
	ctx, cancel := context.WithTimeout(ctx, e.State.Options.WaitTimeout)
	defer cancel()
	for _, volume := range []struct {
		host Host
		pv   *corev1.PersistentVolume
	}{
		{e.State.SourceConfig, &w.Volume.PV},
		{e.State.TargetConfig, w.Volume.TargetPV},
	} {
		path, err := volumePath(volume.pv)
		if err != nil {
			return err
		}
		status, err := runner.Filesystem(ctx, volume.host, path, "check-mounts")
		if err != nil {
			return fmt.Errorf("检查节点 %s 上的 PV %s 挂载边界: %w", volume.host.Name, volume.pv.Name, err)
		}
		if strings.TrimSpace(status) != "ok" {
			return fmt.Errorf("节点 %s 上的 PV %s 挂载检查返回异常，请检查 mover 版本", volume.host.Name, volume.pv.Name)
		}
	}
	return nil
}
