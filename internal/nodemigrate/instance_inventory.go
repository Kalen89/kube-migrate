package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/Kalen89/kube-migrate/internal/progress"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func workloadVolumes(w *Workload) []*Volume {
	if w.Volume != nil {
		return []*Volume{w.Volume}
	}
	return w.Volumes
}

// A view reuses the existing, checkpointed per-volume copier without changing
// the instance's ownership or creating a second persisted copy of a Volume.
func volumeView(w *Workload, v *Volume) *Workload {
	view := *w
	view.Volume = v
	return &view
}

func claimNames(spec corev1.PodSpec) map[string]bool {
	names := map[string]bool{}
	for _, mount := range spec.Volumes {
		if mount.PersistentVolumeClaim != nil {
			names[mount.PersistentVolumeClaim.ClaimName] = true
		}
	}
	return names
}

func sameClaimNames(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for name := range a {
		if !b[name] {
			return false
		}
	}
	return true
}

func volumeViews(s *State) []*Workload {
	var result []*Workload
	for _, w := range s.Workloads {
		for _, v := range workloadVolumes(w) {
			result = append(result, volumeView(w, v))
		}
	}
	return result
}

func selectedNamespace(o Options, ns string) bool {
	if len(o.Namespaces) > 0 {
		return slices.Contains(o.Namespaces, ns)
	}
	return ns != systemNamespace && !slices.Contains(o.ExcludeNamespaces, ns)
}

func validatePlanNodes(source, target *corev1.Node) error {
	for _, n := range []*corev1.Node{source, target} {
		if n.UID == "" || n.Labels[hostnameLabel] == "" || !nodeReady(n) || n.DeletionTimestamp != nil {
			return errors.New("源和目标节点必须具有稳定身份且 Ready")
		}
		if n.Annotations[labelKey] != "" {
			return errors.New("节点有未完成的迁移，请使用原状态文件续跑")
		}
	}
	if target.Spec.Unschedulable {
		return errors.New("目标节点不可调度")
	}
	if source.Status.NodeInfo.Architecture == "" || source.Status.NodeInfo.Architecture != target.Status.NodeInfo.Architecture || source.Status.NodeInfo.OperatingSystem != linuxOS || target.Status.NodeInfo.OperatingSystem != linuxOS {
		return errors.New("源和目标必须是相同 CPU 架构的 Linux 节点")
	}
	return nil
}

func (e *Engine) inventoryInstances(ctx context.Context, state *State, source, target *corev1.Node) error {
	var pods corev1.PodList
	if err := e.Client.List(ctx, &pods); err != nil {
		return err
	}
	sort.Slice(pods.Items, func(i, j int) bool {
		return pods.Items[i].Namespace+"/"+pods.Items[i].Name < pods.Items[j].Namespace+"/"+pods.Items[j].Name
	})
	candidates := pods.Items
	if state.Options.Pod != "" {
		candidates = nil
		for i := range pods.Items {
			p := &pods.Items[i]
			if p.Namespace == state.Options.Namespaces[0] && p.Name == state.Options.Pod {
				candidates = pods.Items[i : i+1]
				break
			}
		}
		key := state.Options.Namespaces[0] + "/" + state.Options.Pod
		if len(candidates) == 0 {
			return fmt.Errorf("指定 Pod %s 不存在，未生成迁移计划", key)
		}
		p := &candidates[0]
		if p.Spec.NodeName != source.Name {
			return fmt.Errorf("指定 Pod %s 不在源节点 %s，实际节点为 %q", key, source.Name, p.Spec.NodeName)
		}
		if terminalPod(p) || p.DeletionTimestamp != nil {
			return fmt.Errorf("指定 Pod %s 已结束或正在删除，不能迁移", key)
		}
		owner := metav1.GetControllerOf(p)
		if p.Annotations[corev1.MirrorPodAnnotationKey] != "" || (owner != nil && owner.Kind == kindDaemonSet) {
			return fmt.Errorf("指定 Pod %s 是静态 Pod 或 DaemonSet 实例，不支持迁移", key)
		}
	}
	seenClaims := map[types.UID]bool{}
	selected := map[string]bool{}
	labelPatches := map[string]string{}
	for i := range candidates {
		p := &candidates[i]
		if p.Spec.NodeName != source.Name || terminalPod(p) || !selectedNamespace(state.Options, p.Namespace) {
			continue
		}
		owner := metav1.GetControllerOf(p)
		if p.Annotations[corev1.MirrorPodAnnotationKey] != "" {
			continue
		}
		if owner != nil && owner.Kind == kindDaemonSet {
			continue
		}
		if owner == nil {
			return fmt.Errorf("源实例 %s/%s 必须有控制器", p.Namespace, p.Name)
		}
		if !podReady(p) {
			// 实例未 Ready 常是源节点本身的问题，迁移正是处置手段。只有
			// 在线预同步依赖运行中的源；无卷替换与停机先停后拷都不需要。
			if state.Options.Precopy && len(claimNames(p.Spec)) > 0 {
				return fmt.Errorf("源实例 %s/%s 未 Ready，无法在线预同步；改用 --precopy=false 停机迁移，或先恢复该实例", p.Namespace, p.Name)
			}
			e.logf("警告：源实例 %s/%s 未 Ready，按现状迁移（替换 Pod 就绪后恢复服务）", p.Namespace, p.Name)
			e.observe(progress.Event{Level: progress.Warn, Kind: "message", Message: "源实例当前未 Ready，按现状迁移；替换实例就绪后恢复服务", Fields: map[string]string{"pod": p.Namespace + "/" + p.Name}})
		}
		w := &Workload{Namespace: p.Namespace, Phase: phasePlanned, Instance: &Instance{Pod: *p.DeepCopy()}}
		var stsUpdateRevision, stsCurrentRevision string
		switch owner.Kind {
		case kindStatefulSet:
			var s appsv1.StatefulSet
			if err := e.Client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: owner.Name}, &s); err != nil {
				return err
			}
			if s.UID != owner.UID || s.DeletionTimestamp != nil {
				return errors.New("源 StatefulSet 身份改变")
			}
			if policy := s.Spec.PersistentVolumeClaimRetentionPolicy; policy != nil && (policy.WhenDeleted != appsv1.RetainPersistentVolumeClaimRetentionPolicyType || policy.WhenScaled != appsv1.RetainPersistentVolumeClaimRetentionPolicyType) {
				return errors.New("StatefulSet PVC 策略必须为 Retain")
			}
			w.Kind, w.Name, w.UID, w.Replicas, w.Template, w.Owner = kindStatefulSet, s.Name, s.UID, replicas(s.Spec.Replicas), *s.Spec.Template.DeepCopy(), metav1.GetControllerOf(&s)
			w.Instance.StatefulSetSpec = s.Spec.DeepCopy()
			stsCurrentRevision, stsUpdateRevision = s.Status.CurrentRevision, s.Status.UpdateRevision
		case "ReplicaSet":
			var rs appsv1.ReplicaSet
			if err := e.Client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: owner.Name}, &rs); err != nil {
				return err
			}
			if rs.UID != owner.UID || rs.DeletionTimestamp != nil {
				return errors.New("源 ReplicaSet 身份改变")
			}
			dOwner := metav1.GetControllerOf(&rs)
			if dOwner == nil || dOwner.Kind != kindDeployment {
				return errors.New("实例必须由 Deployment/ReplicaSet 或 StatefulSet 管理")
			}
			var d appsv1.Deployment
			if err := e.Client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: dOwner.Name}, &d); err != nil {
				return err
			}
			if d.UID != dOwner.UID || d.DeletionTimestamp != nil || replicas(rs.Spec.Replicas) != replicas(d.Spec.Replicas) || !equality.Semantic.DeepEqual(rs.Spec.Template.Spec, d.Spec.Template.Spec) {
				return errors.New("Deployment 正在滚动更新或身份改变")
			}
			w.Kind, w.Name, w.UID, w.Replicas, w.Template, w.Owner = kindDeployment, d.Name, d.UID, replicas(d.Spec.Replicas), *d.Spec.Template.DeepCopy(), metav1.GetControllerOf(&d)
			w.Instance.ReplicaSet, w.Instance.DeploymentSpec = rs.DeepCopy(), d.Spec.DeepCopy()
		default:
			return fmt.Errorf("不支持实例的控制器 %s", owner.Kind)
		}
		if w.Replicas < 1 {
			return errors.New("源控制器副本数无效")
		}
		if w.Owner != nil && !supportedOwner(w.Owner) && !(w.Owner.Kind == "NebulaCluster" && w.Owner.APIVersion == "apps.nebula-graph.io/v1alpha1") {
			return errors.New("未支持的控制器父资源")
		}
		placement := w.Template.Spec.DeepCopy()
		if w.Kind == kindDeployment && placement.NodeSelector[hostnameLabel] == nodeHostname(source) {
			placement.NodeSelector[hostnameLabel] = nodeHostname(target)
		}
		if placement.NodeName != "" {
			return errors.New("控制器固定 nodeName 不支持逐实例迁移")
		}
		if err := planSelectorPatches(placement, target, labelPatches); err != nil {
			return fmt.Errorf("%s: %w", workloadKey(w), err)
		}
		if err := validatePlacement(placement, projectLabels(target, labelPatches)); err != nil {
			return fmt.Errorf("%s: %w", workloadKey(w), err)
		}
		podClaims := map[string]bool{}
		for _, mount := range p.Spec.Volumes {
			if mount.HostPath != nil || mount.Ephemeral != nil {
				return errors.New("直接 hostPath/ephemeral 不支持逐实例迁移")
			}
			if mount.PersistentVolumeClaim == nil {
				continue
			}
			if w.Kind == kindDeployment && w.Replicas != 1 {
				// 多副本 Deployment 共用同一模板 PVC，属共享消费者场景，
				// 由后续全量消费者检查兜底；这里给出明确原因。
				return errors.New("带 PVC 的 Deployment 仅支持单副本实例迁移")
			}
			var claim corev1.PersistentVolumeClaim
			if err := e.Client.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: mount.PersistentVolumeClaim.ClaimName}, &claim); err != nil {
				return err
			}
			if seenClaims[claim.UID] {
				return errors.New("多个实例或挂载共享 PVC，需单独迁移方案")
			}
			seenClaims[claim.UID] = true
			podClaims[claim.Name] = true
			for _, o := range claim.OwnerReferences {
				if o.UID != w.UID && (w.Owner == nil || o.UID != w.Owner.UID) {
					return fmt.Errorf("PVC owner 不是原 %s 或其父资源", w.Kind)
				}
			}
			// Reuse the claim checks; the validated owners are preserved on rebind.
			checked := claim.DeepCopy()
			checked.OwnerReferences = nil
			pv, err := e.inspectClaim(ctx, checked, source)
			if err != nil {
				return err
			}
			for _, other := range pods.Items {
				if other.Namespace != p.Namespace || other.UID == p.UID {
					continue
				}
				for _, v := range other.Spec.Volumes {
					if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim.Name {
						return errors.New("PVC 被其他 Pod 引用")
					}
				}
			}
			id := "km-" + state.ID + "-" + strconv.FormatInt(int64(volumeCount(state)+len(w.Volumes)), 36)
			if len(id) > 24 {
				return errors.New("卷数量超过复制操作 ID 长度上限")
			}
			w.Volumes = append(w.Volumes, &Volume{PVC: claim, PV: *pv, CopyID: id, TemporaryPVC: "km-migrate-" + strings.TrimPrefix(id, "km-"), Phase: phasePlanned})
		}
		if w.Kind == kindStatefulSet && len(w.Volumes) == 0 {
			if len(w.Instance.StatefulSetSpec.VolumeClaimTemplates) > 0 || len(claimNames(w.Template.Spec)) > 0 {
				return errors.New("StatefulSet 模板声明了 PVC，但原 Pod 未挂载 PVC，不支持逐实例迁移")
			}
			for _, mount := range w.Template.Spec.Volumes {
				if mount.HostPath != nil || mount.Ephemeral != nil {
					return errors.New("StatefulSet 模板含 hostPath/ephemeral 卷，不支持逐实例迁移")
				}
			}
			if stsUpdateRevision != "" && ((stsCurrentRevision != "" && stsCurrentRevision != stsUpdateRevision) ||
				(p.Labels[appsv1.ControllerRevisionHashLabelKey] != "" && p.Labels[appsv1.ControllerRevisionHashLabelKey] != stsUpdateRevision)) {
				return errors.New("无 PVC 的 StatefulSet 正在滚动更新，不支持逐实例迁移")
			}
			e.logf("提示：无 PVC 的 StatefulSet 实例 %s/%s 将按模板在目标节点原地重建（不迁移 emptyDir 等临时数据）", p.Namespace, p.Name)
			e.observe(progress.Event{Level: progress.Info, Kind: "message", Message: "无 PVC 的 StatefulSet 实例将按模板在目标节点原地重建（不迁移临时目录数据）", Fields: map[string]string{"pod": p.Namespace + "/" + p.Name}})
		}
		if w.Kind == kindDeployment {
			// 目标 Pod 按保存的 Deployment 模板创建；原 Pod 的 PVC 清单必须
			// 与模板一致，否则会迁移一块目标 Pod 不会挂载的卷（如 webhook
			// 仅向原 Pod 注入 PVC 的形态）。模板自身携带的 hostPath/ephemeral
			// 也必须拒绝——替换 Pod 会原样挂载这些未经过检查的来源，而上面
			// 的逐卷检查只看得到原 Pod 实际挂载的卷。
			for _, mount := range w.Template.Spec.Volumes {
				if mount.HostPath != nil || mount.Ephemeral != nil {
					return errors.New("Deployment 模板含 hostPath/ephemeral 卷，不支持逐实例迁移")
				}
			}
			if !sameClaimNames(claimNames(w.Template.Spec), podClaims) {
				return errors.New("Pod 与 Deployment 模板的 PVC 清单不一致")
			}
		}
		state.Workloads = append(state.Workloads, w)
		selected[w.Namespace] = true
	}
	if len(state.Workloads) == 0 {
		return errors.New("按命名空间规则筛选后，源节点没有可迁移的业务实例")
	}
	// Persist the resolved snapshot. Resume must not discover new namespaces
	// or expand the confirmed workload set after planning.
	if len(state.Options.Namespaces) == 0 {
		for ns := range selected {
			state.Options.Namespaces = append(state.Options.Namespaces, ns)
		}
		sort.Strings(state.Options.Namespaces)
	}
	if len(labelPatches) > 0 {
		state.TargetLabelPatches = labelPatches
		for _, k := range sortedLabelKeys(labelPatches) {
			e.logf("警告：目标节点 %s 缺少工作负载要求的标签 %s=%s；apply 开始时自动补齐，等价 kubectl label node %s %s=%s", state.Target.Name, k, labelPatches[k], state.Target.Name, k, labelPatches[k])
			e.observe(progress.Event{Level: progress.Warn, Kind: "message", Message: "目标缺少工作负载所需标签，执行迁移时按计划补齐", Fields: map[string]string{"node": state.Target.Name, "label": k + "=" + labelPatches[k]}})
		}
	}
	if err := e.rejectHPA(ctx, state.Workloads); err != nil {
		return err
	}
	return nil
}

func (e *Engine) instanceController(ctx context.Context, w *Workload) error {
	obj, count, err := e.getWorkload(ctx, w, true)
	if err != nil {
		return err
	}
	if count != w.Replicas {
		return errors.New("控制器副本数改变")
	}
	if s, ok := obj.(*appsv1.StatefulSet); ok {
		if w.Instance.StatefulSetSpec == nil || !equality.Semantic.DeepEqual(s.Spec, *w.Instance.StatefulSetSpec) {
			return errors.New("StatefulSet spec 改变")
		}
		return nil
	}
	d := obj.(*appsv1.Deployment)
	if w.Instance.DeploymentSpec == nil || !equality.Semantic.DeepEqual(d.Spec, *w.Instance.DeploymentSpec) {
		return errors.New("Deployment spec 改变")
	}
	if w.Instance.ReplicaSet == nil {
		return errors.New("ReplicaSet 快照缺失")
	}
	var rs appsv1.ReplicaSet
	if err := e.Client.Get(ctx, client.ObjectKeyFromObject(w.Instance.ReplicaSet), &rs); err != nil {
		return err
	}
	if rs.UID != w.Instance.ReplicaSet.UID || rs.DeletionTimestamp != nil || !ownedBy(&rs, w.UID) || !equality.Semantic.DeepEqual(rs.Spec, w.Instance.ReplicaSet.Spec) {
		return errors.New("ReplicaSet 身份/spec 改变")
	}
	return nil
}

func (e *Engine) liveInstance(ctx context.Context, w *Workload) (types.UID, error) {
	if err := e.instanceController(ctx, w); err != nil {
		return "", err
	}
	var pod corev1.Pod
	if err := e.Client.Get(ctx, client.ObjectKeyFromObject(&w.Instance.Pod), &pod); err != nil {
		return "", err
	}
	if pod.UID != w.Instance.Pod.UID || pod.Spec.NodeName != e.State.Source.Name {
		return "", errors.New("原实例身份/位置改变")
	}
	// 在线预同步要从运行中的源实时同步，未 Ready 无法继续；无卷替换与
	// 停机先停后拷（--precopy=false）不受源就绪状态影响。
	if e.State.Options.Precopy && len(workloadVolumes(w)) > 0 && !podReady(&pod) {
		return "", errors.New("原实例未 Ready，无法在线预同步；改用 --precopy=false 停机迁移，或先恢复该实例")
	}
	return pod.UID, nil
}
