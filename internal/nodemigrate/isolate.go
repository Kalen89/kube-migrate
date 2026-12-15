package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/Kalen89/kube-migrate/internal/progress"
)

// CheckExecutionState validates the current execution contract before taking a lease.
func CheckExecutionState(s *State) error {
	if s == nil {
		return errors.New("未加载迁移状态")
	}
	if s.Version != stateVersion {
		return fmt.Errorf("不支持的节点迁移检查点版本 %d，仅支持 %d", s.Version, stateVersion)
	}
	if s.Source.Hostname == "" || s.Target.Hostname == "" {
		return errors.New("检查点缺少节点 kubernetes.io/hostname")
	}
	for _, w := range s.Workloads {
		if w == nil || w.Instance == nil {
			return errors.New("检查点缺少迁移实例")
		}
		for _, v := range w.Volumes {
			if v == nil {
				return errors.New("检查点缺少迁移卷")
			}
		}
	}
	if HasPendingVolumes(s) && s.Options.MoverImage == "" {
		return errors.New("检查点缺少 moverImage，无法继续复制，请使用创建该任务的版本处理")
	}
	return validateReplacementNames(s)
}

// Verify checks the selected target instances; it does not require the old
// machine to stay online after a completed migration or check its node role.
func (e *Engine) Verify(ctx context.Context) error {
	if err := CheckExecutionState(e.State); err != nil {
		return err
	}
	if err := e.validateInstances(ctx); err != nil {
		return err
	}
	if e.State.Phase != phaseValidated {
		return errors.New("迁移未完成，请使用 resume")
	}
	if err := e.verifyInstanceCompletion(ctx); err != nil {
		return err
	}
	if err := e.checkHealth(ctx); err != nil {
		return err
	}
	e.warnRemainingSourcePods(ctx)
	return nil
}

// warnRemainingSourcePods emits a warning when unplanned Running workload Pods
// still exist on the source node (for example, Pods scheduled after plan),
// reminding operators not to power off the source node before migrating them.
func (e *Engine) warnRemainingSourcePods(ctx context.Context) {
	if e.Client == nil || e.State == nil || e.State.Source.Name == "" {
		return
	}
	var pods corev1.PodList
	if err := e.Client.List(ctx, &pods); err != nil {
		return
	}
	var remaining []string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Spec.NodeName != e.State.Source.Name || p.Status.Phase != corev1.PodRunning {
			continue
		}
		if p.Annotations[corev1.MirrorPodAnnotationKey] != "" {
			continue
		}
		if owner := metav1.GetControllerOf(p); owner != nil && owner.Kind == kindDaemonSet {
			continue
		}
		if !e.namespaceSelected(p.Namespace) {
			continue
		}
		remaining = append(remaining, p.Namespace+"/"+p.Name)
	}
	if len(remaining) == 0 {
		return
	}
	sort.Strings(remaining)
	joined := strings.Join(remaining, ", ")
	e.logf("警告：源节点 %s 上仍有未在本次计划内的 Running 业务 Pod（%s），退服或关机前请确认并另行迁移", e.State.Source.Name, joined)
	e.observe(progress.Event{
		Level:   progress.Warn,
		Kind:    "message",
		Stage:   "verify",
		Message: "源节点上仍有计划外 Running 业务 Pod，退服前请另行迁移: " + joined,
		Fields:  map[string]string{"source": e.State.Source.Name, "remainingPods": joined},
	})
}

func (e *Engine) namespaceSelected(ns string) bool {
	if len(e.State.Options.Namespaces) > 0 {
		for _, allowed := range e.State.Options.Namespaces {
			if allowed == ns {
				return true
			}
		}
		return false
	}
	if ns == systemNamespace {
		return false
	}
	for _, excluded := range e.State.Options.ExcludeNamespaces {
		if excluded == ns {
			return false
		}
	}
	return true
}
