package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/Kalen89/kube-migrate/internal/progress"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func sortedLabelKeys(values map[string]string) []string {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// planSelectorPatches 汇总模板 nodeSelector 要求而目标节点缺失的标签。
// 只允许补缺失键：键已有不同值是真实冲突，系统身份/角色前缀键不允许
// 迁移工具写入，两种情况都交由人工处理。
func planSelectorPatches(spec *corev1.PodSpec, target *corev1.Node, patches map[string]string) error {
	for _, k := range sortedLabelKeys(spec.NodeSelector) {
		v := spec.NodeSelector[k]
		if target.Labels[k] == v {
			continue
		}
		if existing, exists := target.Labels[k]; exists {
			return fmt.Errorf("目标节点标签 %s=%s 与模板要求 %s=%s 冲突，需人工处理", k, existing, k, v)
		}
		if err := validateTargetLabels(map[string]string{k: v}); err != nil {
			return fmt.Errorf("模板要求标签 %s=%s 而目标节点缺失，该键不允许迁移工具自动写入，需人工处理: %w", k, v, err)
		}
		if existing, ok := patches[k]; ok && existing != v {
			return fmt.Errorf("多个实例对标签 %s 的要求冲突: %s / %s", k, v, existing)
		}
		patches[k] = v
	}
	return nil
}

// projectLabels 返回叠加补丁后的节点视图；无补丁时原样返回，避免多余拷贝。
func projectLabels(target *corev1.Node, patches map[string]string) *corev1.Node {
	if len(patches) == 0 {
		return target
	}
	projected := target.DeepCopy()
	if projected.Labels == nil {
		projected.Labels = make(map[string]string, len(patches))
	}
	for k, v := range patches {
		projected.Labels[k] = v
	}
	return projected
}

// pendingLabelPatches 只保留目标节点当前不满足的补齐项，与 applyTargetLabels
// 的写入判定口径一致（已满足的键不再视为待补）。
func pendingLabelPatches(target *corev1.Node, patches map[string]string) map[string]string {
	if len(patches) == 0 {
		return nil
	}
	pending := map[string]string{}
	for k, v := range patches {
		if target.Labels[k] != v {
			pending[k] = v
		}
	}
	return pending
}

// applyTargetLabels 幂等补齐计划期汇总的目标节点标签：只补缺失键，不覆盖
// 已有值；节点上出现冲突值时停下交由人工处理。
func (e *Engine) applyTargetLabels(ctx context.Context) error {
	var node corev1.Node
	if err := e.Client.Get(ctx, types.NamespacedName{Name: e.State.Target.Name}, &node); err != nil {
		return err
	}
	if node.UID != e.State.Target.UID {
		return errors.New("目标节点 UID 改变")
	}
	added := map[string]string{}
	for _, k := range sortedLabelKeys(e.State.TargetLabelPatches) {
		v := e.State.TargetLabelPatches[k]
		if existing, exists := node.Labels[k]; exists {
			if existing == v {
				continue
			}
			return fmt.Errorf("目标节点已有标签 %s=%s，与迁移要求 %s=%s 冲突，需人工处理", k, existing, k, v)
		}
		if node.Labels == nil {
			node.Labels = make(map[string]string, len(e.State.TargetLabelPatches))
		}
		node.Labels[k] = v
		added[k] = v
	}
	if len(added) == 0 {
		e.logf("目标节点标签已满足要求 labels=%d", len(e.State.TargetLabelPatches))
		return nil
	}
	if err := e.Client.Update(ctx, &node); err != nil {
		return err
	}
	for _, k := range sortedLabelKeys(added) {
		e.logf("已补齐目标节点标签 %s=%s", k, added[k])
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "target-labels", Message: "已补齐目标节点标签", Fields: map[string]string{"node": node.Name, "label": k + "=" + added[k]}})
	}
	e.State.TargetLabelsApplied = true
	return nil
}

// inventoryDaemonSetCoverage 核对按节点标签选择的 DaemonSet 覆盖：选择器
// 命中源节点而不命中目标节点的 DS 迁移后不会铺到目标节点，逐个警告并记录；
// 因 nodeSelector 键缺失造成的缺口同时给出等价 kubectl label 命令。
func (e *Engine) inventoryDaemonSetCoverage(ctx context.Context, state *State, source, target *corev1.Node) error {
	var sets appsv1.DaemonSetList
	if err := e.Client.List(ctx, &sets); err != nil {
		return err
	}
	state.DaemonSets = nil
	for i := range sets.Items {
		ds := &sets.Items[i]
		spec := &ds.Spec.Template.Spec
		if !placementSelectsNode(spec, source.Labels, source.Name) || placementSelectsNode(spec, target.Labels, target.Name) {
			continue
		}
		state.DaemonSets = append(state.DaemonSets, WorkloadIdentity{Namespace: ds.Namespace, Name: ds.Name, UID: ds.UID})
		missing := map[string]string{}
		for k, v := range spec.NodeSelector {
			if _, exists := target.Labels[k]; !exists {
				missing[k] = v
			}
		}
		if len(missing) > 0 && placementSelectsNode(spec, mergeLabels(target.Labels, missing), target.Name) {
			pairs := make([]string, 0, len(missing))
			for _, k := range sortedLabelKeys(missing) {
				pairs = append(pairs, k+"="+missing[k])
			}
			e.logf("警告：DaemonSet %s/%s 按节点标签选择实例，目标节点 %s 缺少 %s，迁移后该守护进程不会在目标节点运行；如需覆盖可执行 kubectl label node %s %s", ds.Namespace, ds.Name, target.Name, strings.Join(pairs, ","), target.Name, strings.Join(pairs, " "))
			e.observe(progress.Event{Level: progress.Warn, Kind: "message", Resource: ds.Namespace + "/DaemonSet/" + ds.Name, Message: "目标缺少标签，当前条件下守护进程不会在目标运行", Fields: map[string]string{"node": target.Name, "label": strings.Join(pairs, ",")}})
			continue
		}
		e.logf("警告：DaemonSet %s/%s 的节点选择条件命中源节点而不命中目标节点 %s，迁移后该守护进程不会在目标节点运行", ds.Namespace, ds.Name, target.Name)
		e.observe(progress.Event{Level: progress.Warn, Kind: "message", Resource: ds.Namespace + "/DaemonSet/" + ds.Name, Message: "守护进程的节点选择条件不匹配目标节点", Fields: map[string]string{"node": target.Name}})
	}
	return nil
}

func mergeLabels(base, extra map[string]string) map[string]string {
	merged := make(map[string]string, len(base)+len(extra))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range extra {
		merged[k] = v
	}
	return merged
}

// placementSelectsNode 判断 nodeSelector 与必需 NodeAffinity 是否选中给定
// 标签集的节点；matchFields 仅支持 metadata.name。
func placementSelectsNode(spec *corev1.PodSpec, labels map[string]string, name string) bool {
	for k, v := range spec.NodeSelector {
		if labels[k] != v {
			return false
		}
	}
	return nodeAffinitySelects(spec.Affinity, labels, name)
}

func nodeAffinitySelects(a *corev1.Affinity, labels map[string]string, name string) bool {
	if a == nil || a.NodeAffinity == nil || a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return true
	}
	for _, term := range a.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		matches := len(term.MatchExpressions)+len(term.MatchFields) > 0
		for _, r := range term.MatchExpressions {
			matches = matches && matchRequirement(r, labels)
		}
		for _, r := range term.MatchFields {
			matches = matches && matchRequirement(r, map[string]string{"metadata.name": name})
		}
		if matches {
			return true
		}
	}
	return false
}
