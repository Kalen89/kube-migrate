package storagemigrate

import (
	"context"
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

const (
	storageMetaLabel     = "kube-migrate.io/storage-meta"
	storageMetaContainer = "meta-scan"
)

func (r *storageRunner) runStorageScan(ctx context.Context, w *nodemigrate.Workload, side, mode string) (result string, resultErr error) {
	pod, err := r.storageMetaPod(ctx, w, side, mode)
	if err != nil {
		return "", err
	}
	return r.RunScanPod(ctx, pod, mode, "", nil)
}

func (r *storageRunner) storageMetaPod(
	ctx context.Context,
	w *nodemigrate.Workload,
	side, mode string,
) (*corev1.Pod, error) {
	var claim string
	var selector map[string]string
	tolerations := slices.Clone(w.Template.Spec.Tolerations)
	switch side {
	case "source":
		claim = w.Volume.PVC.Name
		selector = maps.Clone(w.SourceNodeSelector)
		tolerations = append(tolerations, corev1.Toleration{
			Key: "node.kubernetes.io/unschedulable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		})
	case "target":
		claim = w.Volume.TemporaryPVC
		selector = maps.Clone(w.TargetNodeSelector)
	default:
		return nil, fmt.Errorf("未知的元数据扫描卷 %q", side)
	}
	secrets, err := r.PullSecrets(ctx, w.Namespace, &w.Template.Spec, r.State.Options.MoverPullSecret)
	if err != nil {
		return nil, err
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "meta-" + w.Volume.CopyID + "-" + side, Namespace: w.Namespace,
			Labels: map[string]string{nodemigrate.OperationLabel: r.state.ID, storageMetaLabel: "true"},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			AutomountServiceAccountToken:  pointer(false),
			TerminationGracePeriodSeconds: pointer(int64(0)),
			NodeSelector:                  selector,
			Tolerations:                   tolerations,
			ImagePullSecrets:              secrets,
			Containers: []corev1.Container{{
				Name:            storageMetaContainer,
				Image:           r.State.Options.MoverImage,
				ImagePullPolicy: corev1.PullIfNotPresent,
				Command:         nodemigrate.ScanCommand(mode),
				Resources:       nodemigrate.DefaultServiceResources(),
				SecurityContext: &corev1.SecurityContext{
					Privileged: pointer(false), AllowPrivilegeEscalation: pointer(false), ReadOnlyRootFilesystem: pointer(true),
				},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/volume", ReadOnly: true}},
			}},
			Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claim, ReadOnly: true},
			}}},
		},
	}
	if mode == "protocol" {
		pod.Name = "protocol-" + w.Volume.CopyID
		pod.Spec.Volumes = nil
		pod.Spec.Containers[0].VolumeMounts = nil
	}
	return pod, nil
}

// A process interrupted before its deferred cleanup can leave a scan Pod behind.
func (r *storageRunner) removeStaleStorageMetaPods(ctx context.Context) error {
	var pods corev1.PodList
	if err := r.Client.List(ctx, &pods, client.InNamespace(r.state.Selection.Namespace), client.MatchingLabels{
		nodemigrate.OperationLabel: r.state.ID, storageMetaLabel: "true",
	}); err != nil {
		return err
	}
	for _, pod := range pods.Items {
		if !r.matchesStorageScan(ctx, &pod) {
			return fmt.Errorf("遗留扫描 Pod %s 与计划不符，拒绝删除", pod.Name)
		}
		if err := r.removeStorageHelper(ctx, &pod); err != nil {
			return fmt.Errorf("清理上次中断的卷扫描 Pod %s: %w", pod.Name, err)
		}
	}
	return nil
}

// Reconstruct the expected command, image and read-only mounts from the plan.
// A previous run may have set a hostname selector for a live RWO consumer.
func (r *storageRunner) matchesStorageScan(ctx context.Context, p *corev1.Pod) bool {
	if len(p.Spec.Containers) != 1 {
		return false
	}
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		side := "source"
		modes := []string{"digest", "tree", "meta-manifest", "final-meta-manifest"}
		switch p.Name {
		case "protocol-" + v.CopyID:
			modes = []string{"protocol"}
		case "meta-" + v.CopyID + "-source":
		case "meta-" + v.CopyID + "-target":
			side = "target"
		default:
			continue
		}
		for _, mode := range modes {
			if !slices.Equal(p.Spec.Containers[0].Command, nodemigrate.ScanCommand(mode)) {
				continue
			}
			want, err := r.storageMetaPod(ctx, r.volumeWorkload(v), side, mode)
			if err != nil {
				return false
			}
			if host := p.Spec.NodeSelector[hostnameLabel]; host != "" {
				want.Spec.NodeSelector = map[string]string{hostnameLabel: host}
			}
			return nodemigrate.SameScanPod(p, want)
		}
	}
	return false
}

// Probe each known consumer and binding node without mounting a live RWO/RWOP
// claim. Never treat a cached tag or a successful rsync as protocol evidence.
func (r *storageRunner) checkMoverProtocol(ctx context.Context) error {
	checked := map[string]bool{}
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		if len(v.Nodes) == 0 {
			if err := r.probeIdleSource(ctx, v); err != nil {
				return err
			}
		}
		for _, name := range append(slices.Clone(v.Nodes), v.BindingNode) {
			if checked[name] {
				continue
			}
			var node corev1.Node
			if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
				return err
			}
			hostname := node.Labels[hostnameLabel]
			if hostname == "" {
				return fmt.Errorf("mover 预检节点 %s 缺少 hostname 标签", name)
			}
			pod, err := r.storageMetaPod(ctx, r.volumeWorkload(v), "source", "protocol")
			if err != nil {
				return err
			}
			pod.Spec.NodeSelector = map[string]string{hostnameLabel: hostname}
			if _, err = r.RunScanPod(ctx, pod, "protocol", name, nil); err != nil {
				return fmt.Errorf("节点 %s 的 mover 协议预检失败，禁止停写: %w", name, err)
			}
			checked[name] = true
		}
	}
	return nil
}

// An idle source has no consumer to identify its node. Reuse the checked
// binding node when possible, otherwise let the scheduler apply the PV's
// topology to a volume-free probe before committing to a source node.
func (r *storageRunner) probeIdleSource(ctx context.Context, v *StorageVolume) error {
	affinity := v.PV.Spec.NodeAffinity
	if affinity == nil || affinity.Required == nil {
		v.idleSourceNode = v.BindingNode
		return nil
	}
	pod, err := r.storageMetaPod(ctx, r.volumeWorkload(v), "source", "protocol")
	if err != nil {
		return err
	}
	pod.Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: affinity.Required.DeepCopy()}}
	name, err := r.RunScanPod(ctx, pod, "protocol", "", nil)
	if err != nil {
		return fmt.Errorf("源卷 %s 的 mover 协议预检失败，禁止停写: %w", v.PVC.Name, err)
	}
	var node corev1.Node
	if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
		return err
	}
	if node.Labels[hostnameLabel] == "" {
		return fmt.Errorf("mover 预检节点 %s 缺少 hostname 标签", name)
	}
	v.idleSourceNode = name
	return nil
}
