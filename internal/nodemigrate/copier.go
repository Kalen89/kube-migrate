package nodemigrate

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
)

// UseNativeCopier configures the in-cluster mTLS mover.
func (e *Engine) UseNativeCopier() {
	e.Copier = &nativeCopier{engine: e}
}

func (e *Engine) logCopyFailure(w *Workload, err error) error {
	e.logf("回收前记录复制失败 pvc=%s/%s error=%v", w.Namespace, w.Volume.PVC.Name, err)
	if output, ok := e.Progress.(interface{ Sync() error }); ok {
		return output.Sync()
	}
	return nil
}

// ValidateMoverImage checks the image before preparing a volume or stopping writes.
func ValidateMoverImage(image string) error {
	if strings.TrimSpace(image) == "" {
		return errors.New("--mover-image 不能为空")
	}
	if _, err := name.ParseReference(image, name.WeakValidation); err != nil {
		return fmt.Errorf("--mover-image 无效: %w", err)
	}
	return nil
}
