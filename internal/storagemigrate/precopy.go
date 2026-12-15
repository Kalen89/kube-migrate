package storagemigrate

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

// The copier rechecks controller ownership before creating helpers and after
// releasing their mounts. A workload Pod may use only the source claim.
func (r *storageRunner) allowPrecopyUsers(ctx context.Context, w *nodemigrate.Workload) (map[types.UID]bool, error) {
	if _, err := r.liveStorageController(ctx); err != nil {
		return nil, err
	}
	pods, err := r.WorkloadPods(ctx, w)
	if err != nil {
		return nil, err
	}
	owned := make(map[types.UID]bool, len(pods))
	for _, pod := range pods {
		owned[pod.UID] = true
	}
	return owned, nil
}

func (r *storageRunner) precopyStorage(ctx context.Context) error {
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		if oneOf(v.Phase, phaseCopying, phaseVerified, phaseSwitching, phaseSwitched) {
			continue
		}
		if !oneOf(v.Phase, phasePrepared, phasePrecopying, phasePrecopyReady) {
			return fmt.Errorf("PVC %s 尚未准备好在线预同步", v.PVC.Name)
		}
		modes := v.PVC.Spec.AccessModes
		reason := ""
		if len(v.Nodes) == 0 {
			reason = "没有挂载源卷的运行节点"
		} else if slices.Contains(modes, corev1.ReadWriteOncePod) && !slices.Contains(modes, corev1.ReadWriteOnce) && !slices.Contains(modes, corev1.ReadWriteMany) {
			reason = "ReadWriteOncePod 不允许第二个 Pod 同时挂载"
		}
		if reason != "" {
			v.PrecopySkipped, v.Phase = true, phasePrecopyReady
			if err := r.state.save(); err != nil {
				return err
			}
			r.log("PVC %s 跳过在线预同步（%s），停写后执行最终同步", v.PVC.Name, reason)
			continue
		}
		w := r.volumeWorkload(v)
		if err := r.RunPrecopyRounds(ctx, w, func(ctx context.Context) error {
			obj, err := r.liveStorageController(ctx)
			if err != nil {
				return err
			}
			if err := r.checkSourceInventory(ctx, obj, true); err != nil {
				return err
			}
			if err := r.checkStorageSource(ctx, v); err != nil {
				return err
			}
			if err := r.ValidateBindings(ctx, w); err != nil {
				return err
			}
			return r.copyPlacement(ctx, v, w, true)
		}); err != nil {
			return fmt.Errorf("PVC %s: %w", v.PVC.Name, err)
		}
	}
	return nil
}
