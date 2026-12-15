package workload

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/spf13/cobra"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func printState(cmd *cobra.Command, s *nodemigrate.State, asJSON bool) error {
	if asJSON {
		return json.NewEncoder(cmd.OutOrStdout()).Encode(nodemigrate.Summary(s))
	}
	var out strings.Builder
	fmt.Fprintf(&out, "迁移任务：%s\n来源：%s → 目标：%s\n状态：%s\n", humanText(s.ID), humanText(s.Source.Name), humanText(s.Target.Name), overallPhase(s.Phase))
	fmt.Fprintf(&out, "快照更新时间：%s\n状态文件：%s\n", snapshotTime(s.UpdatedAt), humanText(s.Options.StatePath))
	out.WriteString("这是本地检查点快照，不表示进程仍在运行或集群当前健康；更多阶段记录见报告和日志，它们同样以记录时间为准。\n")
	fmt.Fprintf(&out, "范围：%s\n", namespaceScope(s.Options))
	if s.Options.Pod != "" {
		namespace := "未知命名空间"
		if len(s.Options.Namespaces) > 0 {
			namespace = s.Options.Namespaces[0]
		}
		fmt.Fprintf(&out, "选定 Pod：%s/%s\n", humanText(namespace), humanText(s.Options.Pod))
	}
	total, volumes := stateCounts(s)
	completed, completedVolumes := completedCounts(s)
	fmt.Fprintf(&out, "实例：%d/%d 已完成；PVC：%d/%d 已完成（检查点记录）\n", completed, total, completedVolumes, volumes)
	fmt.Fprintf(&out, "复制：在线预同步每路限速 %s，停写复制不限速\n", bandwidthText(s.Options.RsyncBandwidthLimit))
	fmt.Fprintf(&out, "在线预同步：%s；每次最多 %d 轮；阈值 %s\n", enabledText(s.Options.Precopy), s.Options.PrecopyRounds, s.Options.PrecopyThreshold)
	fmt.Fprintf(&out, "校验：%s\n", verificationText(s))
	fmt.Fprintf(&out, "HTTP 覆盖：%s\n", httpCoverage(s))
	if len(s.TargetLabelPatches) > 0 {
		pairs := make([]string, 0, len(s.TargetLabelPatches))
		for key, value := range s.TargetLabelPatches {
			pairs = append(pairs, humanText(key)+"="+humanText(value))
		}
		sort.Strings(pairs)
		fmt.Fprintf(&out, "目标标签补齐：%s（已执行：%s）\n", strings.Join(pairs, ", "), enabledText(s.TargetLabelsApplied))
	}
	if s.Capacity != nil {
		data, err := json.Marshal(s.Capacity.Required)
		if err != nil {
			return err
		}
		fmt.Fprintf(&out, "目标资源需求（含保留量）：%s\n", data)
	}
	if s.SourceRestored {
		out.WriteString("源节点调度策略：已恢复原值（检查点记录）\n")
	}
	out.WriteString("\n实例与数据卷：\n")
	for _, w := range s.Workloads {
		if w == nil {
			continue
		}
		identity := w.Namespace + "/" + w.Kind + "/" + w.Name
		if w.Instance != nil {
			identity += "/" + w.Instance.Pod.Name
		}
		vs := w.Volumes
		fmt.Fprintf(&out, "  [%s] %s  PVC=%d\n", phaseText(w.Phase), humanText(identity), len(vs))
		if w.Instance != nil && w.Instance.ReplacementName != "" && w.Instance.ReplacementName != w.Instance.Pod.Name {
			fmt.Fprintf(&out, "    目标实例：%s\n", humanText(w.Instance.ReplacementName))
		}
		if w.Instance != nil && !w.Instance.ReadyAt.IsZero() {
			fmt.Fprintf(&out, "    目标就绪记录：%s\n", snapshotTime(w.Instance.ReadyAt))
		}
		for _, v := range vs {
			fmt.Fprintf(&out, "    PVC %s  [%s]\n", humanText(v.PVC.Name), volumePhaseText(v.Phase))
		}
	}
	_, err := io.WriteString(cmd.OutOrStdout(), out.String())
	return err
}

func stateCounts(s *nodemigrate.State) (int, int) {
	var instances, volumes int
	for _, w := range s.Workloads {
		if w != nil {
			instances++
			volumes += len(w.Volumes)
		}
	}
	return instances, volumes
}

func completedCounts(s *nodemigrate.State) (int, int) {
	var instances, volumes int
	for _, w := range s.Workloads {
		if w == nil {
			continue
		}
		if w.Phase == "started" {
			instances++
		}
		for _, volume := range w.Volumes {
			if volume.Phase == "started" {
				volumes++
			}
		}
	}
	return instances, volumes
}

func overallPhase(phase string) string {
	if phase == "validated" {
		return "整批迁移验证通过"
	}
	if phase == "planned" {
		return "计划已保存，整批尚未验证通过"
	}
	return phaseText(phase)
}

func phaseText(phase string) string {
	labels := map[string]string{
		"planned": "待执行", "preparing": "卷准备阶段", "prepared": "准备已完成",
		"precopying": "在线预同步阶段", "precopy-ready": "在线预同步策略已完成",
		"stopping": "源实例停止阶段", "stopped": "源实例已停止", "moving": "迁移阶段",
		"copying": "数据同步阶段", "copied": "数据已同步", "verified": "数据校验通过",
		"switching": "PVC 绑定切换阶段", "switched": "PVC 绑定已切换",
		"starting": "目标启动阶段", "started": "目标已就绪", "validated": "验证通过",
	}
	if text := labels[phase]; text != "" {
		return text
	}
	if phase == "" {
		return "未知"
	}
	return humanText(phase)
}

func volumePhaseText(phase string) string {
	switch phase {
	case "planned":
		return "待处理"
	case "prepared":
		return "目标卷已准备"
	case "stopped":
		return "源停写后待同步"
	case "started":
		return "卷迁移完成"
	default:
		return phaseText(phase)
	}
}

func verificationText(s *nodemigrate.State) string {
	mode := s.Options.VerificationMode
	switch mode {
	case "fast":
		return "fast（快速元数据守卫 + 结构元数据比对，不满足条件回退 checksum）"
	case "strict":
		return "strict（源目标完整内容摘要）"
	default:
		return humanText(mode)
	}
}

func httpCoverage(s *nodemigrate.State) string {
	if len(s.Options.HealthChecks) == 0 {
		return "内置就绪验证；未配置额外 HTTP 健康检查"
	}
	return fmt.Sprintf("已配置 %d 项额外 HTTP 健康检查（此摘要不重新探测）", len(s.Options.HealthChecks))
}

func namespaceScope(o nodemigrate.Options) string {
	if len(o.Namespaces) > 0 {
		return "命名空间 " + humanText(strings.Join(o.Namespaces, ", "))
	}
	if len(o.ExcludeNamespaces) > 0 {
		return "全部允许的命名空间，排除 " + humanText(strings.Join(o.ExcludeNamespaces, ", "))
	}
	return "全部允许的命名空间"
}

func bandwidthText(limit int64) string {
	if limit == 0 {
		return "不限速（0 KiB/s）"
	}
	return strconv.FormatFloat(float64(limit)/1024, 'f', -1, 64) + " MiB/s（" + strconv.FormatInt(limit, 10) + " KiB/s）"
}

func enabledText(enabled bool) string {
	if enabled {
		return "是"
	}
	return "否"
}

func snapshotTime(t time.Time) string {
	if t.IsZero() {
		return "未知"
	}
	return t.UTC().Format("2006-01-02 15:04:05 UTC")
}

func humanText(value string) string {
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, value)
}
