package nodemigrate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"

	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const operationRandomBytes = 8

// Plan inventories every active source Pod. Unsupported objects block the plan.
func (e *Engine) Plan(ctx context.Context, options Options) (*State, error) {
	if err := ValidatePlanOptions(options); err != nil {
		return nil, err
	}
	if options.Pod != "" && options.Source == "" {
		if err := options.InferPodSource(ctx, e.Client); err != nil {
			return nil, err
		}
	}
	options.ExcludeNamespaces = append([]string{systemNamespace}, options.ExcludeNamespaces...)
	sort.Strings(options.ExcludeNamespaces)
	options.ExcludeNamespaces = slices.Compact(options.ExcludeNamespaces)
	normalizeServiceResources(&options)
	var source, target corev1.Node
	if err := e.Client.Get(ctx, types.NamespacedName{Name: options.Source}, &source); err != nil {
		return nil, err
	}
	if err := e.Client.Get(ctx, types.NamespacedName{Name: options.Target}, &target); err != nil {
		return nil, fmt.Errorf("目标节点必须先通过 join 加入集群: %w", err)
	}
	if err := validatePlanNodes(&source, &target); err != nil {
		return nil, err
	}
	oldConfig, err := nodeHost(&source, options)
	if err != nil {
		return nil, err
	}
	newConfig, err := nodeHost(&target, options)
	if err != nil {
		return nil, err
	}
	if oldConfig.Addr() == newConfig.Addr() {
		return nil, errors.New("源和目标指向同一主机")
	}
	var system corev1.Namespace
	if err := e.Client.Get(ctx, types.NamespacedName{Name: systemNamespace}, &system); err != nil {
		return nil, err
	}
	var random [operationRandomBytes]byte
	if _, err := rand.Read(random[:]); err != nil {
		return nil, err
	}
	state := &State{Version: stateVersion, ID: hex.EncodeToString(random[:]), ClusterUID: system.UID,
		CreatedAt: time.Now().UTC(), Source: NodeIdentity{Name: source.Name, UID: source.UID, Hostname: nodeHostname(&source)},
		Target: NodeIdentity{Name: target.Name, UID: target.UID, Hostname: nodeHostname(&target)}, SourceConfig: oldConfig, TargetConfig: newConfig,
		SourceTaints: source.Spec.Taints, TargetTaints: target.Spec.Taints, Options: options, Phase: phasePlanned}
	state.SourceUnschedulable = source.Spec.Unschedulable
	e.State = state
	if err := e.inventoryInstances(ctx, state, &source, &target); err != nil {
		return nil, err
	}
	if err := validateReplacementNames(state); err != nil {
		return nil, err
	}
	if err := e.inventoryDaemonSetCoverage(ctx, state, &source, &target); err != nil {
		return nil, err
	}
	// auto/空值必须在首次持久化前归档，resume 与 status 看到的都是确定档位。
	if state.Options.VerificationMode == "" || state.Options.VerificationMode == "auto" {
		state.Options.VerificationMode = resolveVerificationMode(state)
	}
	if err := e.checkCapacity(ctx); err != nil {
		return nil, err
	}
	e.logf("迁移计划 source=%s target=%s workloads=%d volumes=%d labelPatches=%d daemonSetGaps=%d", source.Name, target.Name, len(state.Workloads), volumeCount(state), len(state.TargetLabelPatches), len(state.DaemonSets))
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Message: "迁移计划已整理", Fields: map[string]string{"source": source.Name, "target": target.Name, "total": strconv.Itoa(len(state.Workloads)), "volumes": strconv.Itoa(volumeCount(state))}})
	e.logf("校验档位 verificationMode=%s；fast=最终同步后比对结构元数据，strict=全量内容摘要", state.Options.VerificationMode)
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Message: "校验范围：fast 为最终同步后比较结构元数据；strict 为全量内容摘要", Fields: map[string]string{"verificationMode": state.Options.VerificationMode}})
	if volumeCount(state) > 0 && (!state.Options.Precopy || state.Options.RsyncBandwidthLimit == 0) && controlPlaneNode(&target) {
		e.logf("警告：目标节点 %s 为 control-plane，数据复制未限速。etcd 与存储同盘时全速写入可能拖慢 API 甚至触发续租超时中止。--rsync-bandwidth-limit 仅限制在线预同步", target.Name)
		e.observe(progress.Event{Level: progress.Warn, Kind: "message", Message: "复制目标为控制平面，数据复制未限速。与 etcd 共用存储时复制可能拖慢 API", Fields: map[string]string{"node": target.Name}})
	}
	return state, nil
}

func controlPlaneNode(n *corev1.Node) bool {
	_, cp := n.Labels["node-role.kubernetes.io/control-plane"]
	_, master := n.Labels["node-role.kubernetes.io/master"]
	return cp || master
}

func volumeCount(s *State) int {
	n := 0
	for _, w := range s.Workloads {
		n += len(workloadVolumes(w))
	}
	return n
}

func nodeHostname(n *corev1.Node) string {
	if h := n.Labels[hostnameLabel]; h != "" {
		return h
	}
	return n.Name
}

func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func configAddressMatches(entry Host, n *corev1.Node) bool {
	for _, a := range n.Status.Addresses {
		if a.Type != corev1.NodeInternalIP {
			continue
		}
		for _, address := range []string{entry.IP, entry.IPV6} {
			actual, wanted := net.ParseIP(a.Address), net.ParseIP(address)
			if actual != nil && wanted != nil && actual.Equal(wanted) {
				return true
			}
		}
	}
	return false
}

func terminalPod(p *corev1.Pod) bool {
	return p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed
}

func workloadKey(w *Workload) string {
	key := w.Namespace + "/" + w.Kind + "/" + w.Name
	if w.Instance != nil {
		key += "/" + w.Instance.Pod.Name
	}
	return key
}

func replicas(value *int32) int32 {
	if value == nil {
		return 1
	}
	return *value
}

func supportedOwner(owner *metav1.OwnerReference) bool {
	return (owner.Kind == "Prometheus" || owner.Kind == kindAlertmanager) && owner.APIVersion == "monitoring.coreos.com/v1"
}

func (e *Engine) rejectHPA(ctx context.Context, workloads []*Workload) error {
	var hpas autoscalingv2.HorizontalPodAutoscalerList
	if err := e.Client.List(ctx, &hpas); err != nil {
		return err
	}
	for _, hpa := range hpas.Items {
		for _, w := range workloads {
			ref := hpa.Spec.ScaleTargetRef
			if hpa.Namespace == w.Namespace && ref.Kind == w.Kind && ref.Name == w.Name {
				return fmt.Errorf("%s 由 HPA 管理，须先暂停协调", workloadKey(w))
			}
		}
	}
	return nil
}

func (e *Engine) inspectClaim(ctx context.Context, pvc *corev1.PersistentVolumeClaim, source *corev1.Node) (*corev1.PersistentVolume, error) {
	if pvc.Status.Phase != corev1.ClaimBound || len(pvc.Spec.AccessModes) != 1 || pvc.Spec.AccessModes[0] != corev1.ReadWriteOnce ||
		(pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem) {
		return nil, errors.New("要求已绑定的 RWO Filesystem PVC")
	}
	if pvc.Spec.Selector != nil || pvc.Spec.DataSource != nil || pvc.Spec.DataSourceRef != nil || len(pvc.OwnerReferences) != 0 {
		return nil, errors.New("带 selector、克隆来源或 owner 的 PVC 需要单独迁移策略")
	}
	var pv corev1.PersistentVolume
	if err := e.Client.Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		return nil, err
	}
	if pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != pvc.UID || !pvOnNode(&pv, nodeHostname(source)) {
		return nil, errors.New("PV 节点或绑定 UID 不匹配")
	}
	if len(pv.OwnerReferences) != 0 {
		return nil, errors.New("带 owner 的 PV 需要单独迁移策略")
	}
	if _, err := e.State.SourceConfig.checkedPath(&pv); err != nil {
		return nil, err
	}
	if pvc.Spec.StorageClassName == nil {
		return nil, errors.New("PVC 未指定 StorageClass")
	}
	if err := e.localPathClass(ctx, *pvc.Spec.StorageClassName); err != nil {
		return nil, err
	}
	return &pv, nil
}

// InferPodSource fills the source node for a validated, single-Pod plan.
func (o *Options) InferPodSource(ctx context.Context, c client.Client) error {
	source, err := ResolvePodSource(ctx, c, o.Namespaces[0], o.Pod)
	if err != nil {
		return err
	}
	if source == o.Target {
		return fmt.Errorf("指定 Pod %s/%s 已在目标节点 %s", o.Namespaces[0], o.Pod, o.Target)
	}
	o.Source = source
	return nil
}

// ResolvePodSource returns the node of a scheduled, active Pod.
func ResolvePodSource(ctx context.Context, c client.Client, namespace, podName string) (string, error) {
	key := types.NamespacedName{Namespace: namespace, Name: podName}
	var pod corev1.Pod
	if err := c.Get(ctx, key, &pod); apierrors.IsNotFound(err) {
		return "", fmt.Errorf("指定 Pod %s 不存在，未生成迁移计划: %w", key, err)
	} else if err != nil {
		return "", fmt.Errorf("读取指定 Pod %s: %w", key, err)
	}
	if pod.DeletionTimestamp != nil || terminalPod(&pod) {
		return "", fmt.Errorf("指定 Pod %s 已结束或正在删除，不能迁移", key)
	}
	if pod.Spec.NodeName == "" {
		return "", fmt.Errorf("指定 Pod %s 尚未调度到节点，不能迁移", key)
	}
	return pod.Spec.NodeName, nil
}
