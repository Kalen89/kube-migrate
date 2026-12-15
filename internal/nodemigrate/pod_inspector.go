package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const scanLabel = "kube-migrate.io/volume-scan"

type podInspector struct{ e *Engine }

func (e *Engine) UsePodInspector() { e.Hosts = &podInspector{e: e} }

func hasPendingScans(s *State) bool {
	for _, w := range volumeViews(s) {
		if needsScan(w.Volume) {
			return true
		}
	}
	return false
}

func needsScan(v *Volume) bool {
	return !oneOf(v.Phase, phaseStarted, phaseStarting, phaseSwitched, phaseSwitching)
}

func (r *podInspector) preflight(ctx context.Context) error {
	s := r.e.State
	if !hasPendingScans(s) {
		return nil
	}
	if r.e.LogStream == nil {
		return errors.New("缺少卷扫描 Pod 日志读取器")
	}
	for _, w := range volumeViews(s) {
		if !needsScan(w.Volume) {
			continue
		}
		pod, err := r.scanPod(ctx, w, s.SourceConfig, "inventory")
		if err != nil {
			return err
		}
		if err := r.e.Client.Create(ctx, pod, client.DryRunAll); err != nil {
			return fmt.Errorf("扫描 Pod 准入预检失败: %w", err)
		}
	}
	return nil
}

func (r *podInspector) scanPod(ctx context.Context, w *Workload, h Host, mode string) (*corev1.Pod, error) {
	s := r.e.State
	v := w.Volume
	side, claim, pv, taints := "source", v.PVC.Name, &v.PV, s.SourceTaints
	if h == s.TargetConfig {
		side, claim, pv, taints = "target", v.TemporaryPVC, v.TargetPV, s.TargetTaints
	} else if h != s.SourceConfig {
		return nil, errors.New("扫描节点不属于本次计划")
	}
	if pv == nil || claim == "" || !pvOnNode(pv, r.e.hostHostnameLabel(h)) {
		return nil, errors.New("扫描卷未绑定到计划节点")
	}
	path, err := h.checkedPath(pv)
	if err != nil {
		return nil, err
	}
	data := corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim, ReadOnly: true}}
	if s.Options.Pod == "" && h.HostPath != "" {
		data = corev1.VolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: path, Type: pointer(corev1.HostPathDirectory)}}
	}
	secrets, err := r.e.PullSecrets(ctx, w.Namespace, &w.Template.Spec, r.e.State.Options.MoverPullSecret)
	if err != nil {
		return nil, err
	}
	tolerations := helperTolerations(taints)
	if side == "source" {
		tolerations = append(tolerations, corev1.Toleration{Key: "node.kubernetes.io/unschedulable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule})
	}
	limit := s.Options.CopyTimeout
	if limit <= 0 {
		limit = 12 * time.Hour
	}
	deadline := int64(limit/time.Second) + 60
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "km-scan-" + v.CopyID + "-" + side,
			Namespace: w.Namespace,
			Labels:    map[string]string{labelKey: s.ID, scanLabel: side},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  pointer(false),
			TerminationGracePeriodSeconds: pointer(int64(0)),
			ActiveDeadlineSeconds:         &deadline,
			NodeSelector:                  map[string]string{hostnameLabel: r.e.hostHostnameLabel(h)},
			Tolerations:                   tolerations,
			ImagePullSecrets:              secrets,
			Volumes: []corev1.Volume{
				{Name: "data", VolumeSource: data},
			},
			Containers: []corev1.Container{{
				Name:            "scan",
				Image:           s.Options.MoverImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         ScanCommand(mode),
				Resources:       serviceResourceFor("helper", s.Options.HelperResources),
				SecurityContext: &corev1.SecurityContext{
					Privileged:               pointer(false),
					AllowPrivilegeEscalation: pointer(false),
					ReadOnlyRootFilesystem:   pointer(true),
				},
				VolumeMounts: []corev1.VolumeMount{
					{Name: "data", MountPath: "/volume", ReadOnly: true},
				},
			}},
		},
	}, nil
}

func (r *podInspector) cleanup(ctx context.Context) error {
	var list corev1.PodList
	if err := r.e.Client.List(ctx, &list, client.MatchingLabels{labelKey: r.e.State.ID}); err != nil {
		return err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if p.Labels[scanLabel] == "" {
			continue
		}
		owned := false
		for _, w := range volumeViews(r.e.State) {
			side := p.Labels[scanLabel]
			if w.Namespace != p.Namespace || p.Name != "km-scan-"+w.Volume.CopyID+"-"+side {
				continue
			}
			h := r.e.State.SourceConfig
			if side == "target" {
				h = r.e.State.TargetConfig
			}
			if len(p.Spec.Containers) != 1 {
				break
			}
			mode := scanMode(p.Spec.Containers[0].Command)
			if mode == "" {
				break
			}
			want, err := r.scanPod(ctx, w, h, mode)
			if err != nil {
				return err
			}
			owned = SameScanPod(p, want) && (p.Spec.NodeName == "" || p.Spec.NodeName == h.Name)
			break
		}
		if !owned {
			return errors.New("遗留扫描 Pod 与计划不符，拒绝删除")
		}
		if err := r.e.removeScanPod(ctx, p); err != nil {
			return err
		}
	}
	return nil
}

func (r *podInspector) Filesystem(ctx context.Context, h Host, path, mode string) (string, error) {
	return r.FilesystemWithProgress(ctx, h, path, mode, nil)
}

func (r *podInspector) FilesystemWithProgress(ctx context.Context, h Host, path, mode string, report func(filesystem.ScanProgress)) (out string, resultErr error) {
	var view *Workload
	for _, w := range volumeViews(r.e.State) {
		pv := &w.Volume.PV
		if h.Name == r.e.State.Target.Name {
			pv = w.Volume.TargetPV
		}
		if pv == nil {
			continue
		}
		if p, err := h.checkedPath(pv); err == nil && p == path {
			if view != nil {
				return "", errors.New("多个 PV 路径重复，拒绝扫描")
			}
			view = w
		}
	}
	if view == nil {
		return "", errors.New("扫描路径不属于本次迁移")
	}
	if err := r.e.ValidateBindings(ctx, view); err != nil {
		return "", err
	}
	want, err := r.scanPod(ctx, view, h, mode)
	if err != nil {
		return "", err
	}
	return r.e.RunScanPod(ctx, want, mode, h.Name, report)
}
