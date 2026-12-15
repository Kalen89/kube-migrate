package storagemigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

const sourceSpaceProbe = `set -eo pipefail
export LC_ALL=C
allocated=$(du -sk /source | awk '{print $1}')
logical_and_inodes=$(find /source -mindepth 1 -exec stat -c '%s %F' {} + | awk '$2 == "regular" {sum += $1} END {printf "%.0f %.0f", sum, NR}')
printf '%s %s\n' "$allocated" "$logical_and_inodes" > /dev/termination-log
`

const targetSpaceProbe = `set -eo pipefail
export LC_ALL=C
used_inodes=$(find /target -mindepth 1 -exec stat -c '%s' {} + | awk 'END {print NR}')
allocated=0
if [ "$used_inodes" != "0" ]; then
  allocated=$(du -sk /target | awk '{print $1}')
fi
available=$(df -Pk /target | awk 'NR == 2 {print $4}')
inodes=$(df -Pi /target | awk 'NR == 2 {if ($2 == "0" || $2 == "-") print "unknown"; else print $4}')
printf '%s %s %s %s\n' "$allocated" "$used_inodes" "$available" "$inodes" > /dev/termination-log
`

type spaceProbeMount struct{ name, claim string }

func (r *storageRunner) clearSpaceProbes(ctx context.Context, v *StorageVolume) error {
	source := spaceProbeMount{name: "source", claim: v.PVC.Name}
	target := spaceProbeMount{name: "target", claim: v.TemporaryPVC}
	targetProbe := r.spaceProbePod(v, "-target", targetSpaceProbe, target)
	probes := []*corev1.Pod{
		r.spaceProbePod(v, "-source", sourceSpaceProbe, source),
		targetProbe,
	}
	for _, expected := range probes {
		var pod corev1.Pod
		err := r.Client.Get(ctx, client.ObjectKeyFromObject(expected), &pod)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		// A stale probe may have used a different consumer node.
		expected.Spec.NodeSelector = pod.Spec.NodeSelector
		if !nodemigrate.SameScanPod(&pod, expected) {
			return fmt.Errorf("同名容量检查 Pod %s 不属于本次迁移或规格已改变", pod.Name)
		}
		if err := r.removeStorageHelper(ctx, &pod); err != nil {
			return err
		}
	}
	return nil
}

func (r *storageRunner) checkVolumeSpace(ctx context.Context, v *StorageVolume) error {
	selector, err := r.sourceProbeSelector(ctx, v)
	if err != nil {
		return err
	}
	template := &storageTemplate(r.original).Spec
	secrets, err := r.PullSecrets(ctx, v.PVC.Namespace, template, r.State.Options.HelperPullSecret)
	if err != nil {
		return err
	}
	sourcePod := r.spaceProbePod(v, "-source", sourceSpaceProbe, spaceProbeMount{name: "source", claim: v.PVC.Name})
	sourcePod.Spec.NodeSelector = selector
	sourcePod.Spec.ImagePullSecrets = secrets
	source, err := r.measureSpace(ctx, sourcePod)
	if err != nil {
		return err
	}
	targetPod := r.spaceProbePod(v, "-target", targetSpaceProbe, spaceProbeMount{name: "target", claim: v.TemporaryPVC})
	targetPod.Spec.ImagePullSecrets = secrets
	target, err := r.measureSpace(ctx, targetPod)
	if err != nil {
		return err
	}
	if err := checkMeasuredSpace(source, target); err != nil {
		return err
	}
	if strings.HasSuffix(strings.TrimSpace(target), " unknown") {
		r.log("目标 PVC %s 没有可用的 inode 统计，本次仅比较字节空间", v.TemporaryPVC)
	}
	return nil
}

func (r *storageRunner) sourceProbeSelector(ctx context.Context, v *StorageVolume) (map[string]string, error) {
	modes := v.PVC.Spec.AccessModes
	if slices.Contains(modes, corev1.ReadWriteMany) && !slices.Contains(modes, corev1.ReadWriteOncePod) {
		return nil, nil
	}
	users, err := r.ClaimUsers(ctx, v.PVC.Namespace, v.PVC.Name)
	if err != nil {
		return nil, err
	}
	active := slices.DeleteFunc(users, func(pod corev1.Pod) bool {
		return pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	})
	if slices.Contains(modes, corev1.ReadWriteOncePod) && len(active) > 0 {
		return nil, errors.New("ReadWriteOncePod 源卷仍被业务 Pod 使用，无法在线测量容量")
	}
	nodes := workloadClaimNodes(active, v.PVC.Name)
	if len(nodes) == 0 {
		return nil, nil
	}
	if len(nodes) > 1 {
		return nil, errors.New("单节点挂载的源 PVC 出现在多个节点，无法安全选择测量节点")
	}
	var node corev1.Node
	if err := r.Client.Get(ctx, client.ObjectKey{Name: nodes[0]}, &node); err != nil {
		return nil, err
	}
	hostname := node.Labels[hostnameLabel]
	if hostname == "" {
		return nil, errors.New("源 PVC 消费节点缺少 hostname 标签")
	}
	return map[string]string{hostnameLabel: hostname}, nil
}

func (r *storageRunner) spaceProbePod(v *StorageVolume, suffix, script string, mounts ...spaceProbeMount) *corev1.Pod {
	ct := corev1.Container{
		Name: "space", Image: r.State.Options.HelperImage, Command: []string{"sh", "-c", script},
		Resources: nodemigrate.DefaultServiceResources(),
		SecurityContext: &corev1.SecurityContext{
			Privileged: pointer(false), AllowPrivilegeEscalation: pointer(false), ReadOnlyRootFilesystem: pointer(true),
		},
	}
	volumes := make([]corev1.Volume, 0, len(mounts))
	for _, m := range mounts {
		ct.VolumeMounts = append(ct.VolumeMounts, corev1.VolumeMount{Name: m.name, MountPath: "/" + m.name, ReadOnly: true})
		volumes = append(volumes, corev1.Volume{
			Name: m.name, VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: m.claim, ReadOnly: true},
			},
		})
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "space-" + v.TemporaryPVC + suffix, Namespace: v.PVC.Namespace, Labels: map[string]string{labelKey: r.state.ID},
		},
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: pointer(false),
			TerminationGracePeriodSeconds: pointer(int64(0)),
			Tolerations:                   storageTemplate(r.original).Spec.Tolerations,
			Containers:                    []corev1.Container{ct},
			Volumes:                       volumes,
		},
	}
}

func (r *storageRunner) measureSpace(ctx context.Context, pod *corev1.Pod) (string, error) {
	cmd := pod.Spec.Containers[0].Command
	if len(cmd) != 3 || cmd[0] != "sh" || cmd[1] != "-c" || !oneOf(cmd[2], sourceSpaceProbe, targetSpaceProbe) {
		return "", errors.New("容量检查命令不符")
	}
	return r.RunScanPod(ctx, pod, "space", "", nil)
}

func checkMeasuredSpace(source, target string) error {
	src, dst := strings.Fields(source), strings.Fields(target)
	if len(src) != 3 || len(dst) != 4 {
		return errors.New("容量检查结果缺少测量值")
	}
	var values [6]uint64
	for i, field := range []string{src[0], src[1], src[2], dst[0], dst[1], dst[2]} {
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return errors.New("容量检查结果包含无效数值")
		}
		values[i] = value
	}
	allocatedKiB, logicalBytes, neededInodes := values[0], values[1], values[2]
	targetUsedKiB, targetUsedInodes, availableKiB := values[3], values[4], values[5]
	logicalKiB := logicalBytes / 1024
	if logicalBytes%1024 != 0 {
		logicalKiB++
	}
	requiredKiB := max(allocatedKiB, logicalKiB)
	// Subtract what is already in the target to avoid overflowing used + available.
	if requiredKiB-min(requiredKiB, targetUsedKiB) > availableKiB {
		return fmt.Errorf("目标可用空间 %d KiB（另有已用 %d KiB）不足以容纳源数据估算 %d KiB，增大 --target-size 后重新生成计划",
			availableKiB, targetUsedKiB, requiredKiB)
	}
	if dst[3] != "unknown" {
		availableInodes, err := strconv.ParseUint(dst[3], 10, 64)
		if err != nil {
			return errors.New("容量检查结果包含无效 inode 数")
		}
		if neededInodes-min(neededInodes, targetUsedInodes) > availableInodes {
			return fmt.Errorf("目标可用 inode %d（另有已用 %d）不足以容纳源数据估算 %d，需要增大容量或使用 inode 更多的文件系统",
				availableInodes, targetUsedInodes, neededInodes)
		}
	}
	return nil
}
