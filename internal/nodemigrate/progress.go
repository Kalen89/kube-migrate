package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"
)

// StageEvent contains resource identities and timings, never controller snapshots.
type StageEvent struct {
	Stage         string    `json:"stage"`
	Resource      string    `json:"resource,omitempty"`
	StartedAt     time.Time `json:"startedAt"`
	FinishedAt    time.Time `json:"finishedAt"`
	Status        string    `json:"status"`
	ElapsedMillis int64     `json:"elapsedMillis"`
}

func (e *Engine) stage(ctx context.Context, stage, resource string, run func(context.Context) error) error {
	started := time.Now().UTC()
	skipped := stage == "online-precopy" && !e.State.Options.Precopy
	fields := map[string]string{}
	if skipped {
		fields["skipped"] = "true"
	}
	previous := e.State.ActiveStage
	e.State.ActiveStage = &StageEvent{Stage: stage, Resource: resource, StartedAt: started, Status: "running"}
	e.logf("阶段开始 stage=%s resource=%s action=%s", stage, resource, stageTitle(stage))
	e.observe(progress.Event{Time: started, Level: progress.Info, Kind: "stage-start", Stage: stage, Resource: resource, Message: stageTitle(stage), Fields: fields})
	err := e.checkpoint()
	if err == nil {
		stopObservation := e.observeBlockingStage(ctx, stage, resource, started)
		err = run(ctx)
		stopObservation()
	} else {
		e.logf("保存阶段开始检查点失败 stage=%s resource=%s；不执行该阶段: %v", stage, resource, err)
	}
	event := StageEvent{Stage: stage, Resource: resource, StartedAt: started, FinishedAt: time.Now().UTC(), Status: "succeeded"}
	event.ElapsedMillis = event.FinishedAt.Sub(started).Milliseconds()
	if err != nil {
		event.Status = "failed"
	}
	e.State.ActiveStage = previous
	e.State.Events = append(e.State.Events, event)
	saved := e.checkpoint()
	if saved != nil {
		e.State.Events[len(e.State.Events)-1].Status = "failed"
		e.logf("保存阶段检查点失败 stage=%s resource=%s；不进入下一阶段: %v", stage, resource, saved)
	}
	err = errors.Join(err, saved)
	fields = map[string]string{"elapsed": time.Since(started).Round(time.Millisecond).String()}
	if skipped {
		fields["skipped"] = "true"
	}
	if err != nil {
		e.logf("阶段失败 stage=%s resource=%s elapsed=%s error=%v；修复后使用 resume，状态=%s", stage, resource, time.Since(started).Round(time.Millisecond), err, e.State.Phase)
		e.observe(progress.Event{Level: progress.Debug, Kind: "stage-failed", Stage: stage, Resource: resource, Message: stageTitle(stage), Fields: fields, Err: err})
	} else {
		e.logf("阶段完成 stage=%s resource=%s elapsed=%s", stage, resource, time.Since(started).Round(time.Millisecond))
		e.observe(progress.Event{Level: progress.Info, Kind: "stage-complete", Stage: stage, Resource: resource, Message: stageTitle(stage), Fields: fields})
	}
	return err
}

func stageTitle(stage string) string {
	titles := map[string]string{
		"node-preflight":         "检查节点和 Pod 观测权限",
		"instance-preflight":     "检查迁移实例和准入保护",
		"target-labels":          "准备目标标签",
		"target-daemonsets":      "等待目标系统 DaemonSet 就绪",
		"capacity-preflight":     "检查目标资源容量",
		"health-before":          "迁移前健康检查",
		"image-prewarm":          "预热源目标所需镜像",
		"prepare-volume":         "准备目标数据卷",
		"disk-preflight":         "检查磁盘空间与 inode",
		"online-precopy":         "在线预同步，源服务保持运行",
		"stop-writes":            "停止服务写入",
		"copy-and-verify":        "复制并校验数据",
		"switch-pvc":             "切换 PVC 绑定",
		"start-workload":         "启动目标服务",
		"final-sync":             "执行停写后的最终同步并释放复制助手",
		"parallel-digests":       "并发读取源目标完整摘要并比较内容",
		"manifest-diff":          "扫描停写后的双端文件清单并判差",
		"verify-tree":            "比较源目标卷结构（快速档，只统计元数据不读内容）",
		"statefulset-reconcile":  "解除保护后触发 StatefulSet 协调",
		"wait-pod-created":       "等待目标 Pod 创建",
		"wait-pod-scheduled":     "等待目标 Pod 调度",
		"wait-container-started": "等待目标容器启动",
		"wait-pod-ready":         "等待目标 Pod Ready",
		"move-workload":          "迁移工作负载",
		"validate-workloads":     "验证全部工作负载",
		"health-after":           "迁移后健康检查",
	}
	if title := titles[stage]; title != "" {
		return title
	}
	return stage
}

// Summary is safe to share: it intentionally excludes Options and pod templates.
func Summary(s *State) any {
	type volume struct {
		PVC, Phase             string
		Source, Target         *Digest
		Match                  bool
		TreeSource, TreeTarget *Digest
		TreeMatch              bool
		Precopy                *PrecopyProgress `json:"precopy,omitempty"`
	}
	newVolume := func(v *Volume) *volume {
		treeMatch := v.SourceTree != nil && v.TargetTree != nil && *v.SourceTree == *v.TargetTree
		return &volume{PVC: v.PVC.Name, Phase: v.Phase, Source: v.SourceDigest, Target: v.TargetDigest,
			Match:      verifiedRecord(s, v),
			TreeSource: v.SourceTree, TreeTarget: v.TargetTree,
			TreeMatch: treeMatch,
			Precopy:   v.Precopy}
	}
	type workload struct {
		Kind, Namespace, Name, Phase  string
		Instance                      string `json:"instance,omitempty"`
		EvictedAt, StoppedAt, ReadyAt time.Time
		Volumes                       []*volume `json:"volumes,omitempty"`
	}
	items := make([]workload, 0, len(s.Workloads))
	for _, w := range s.Workloads {
		if w == nil {
			continue
		}
		item := workload{Kind: w.Kind, Namespace: w.Namespace, Name: w.Name, Phase: w.Phase}
		if i := w.Instance; i != nil {
			item.Instance, item.EvictedAt, item.StoppedAt, item.ReadyAt = i.Pod.Name, i.EvictedAt, i.StoppedAt, i.ReadyAt
			for _, v := range w.Volumes {
				if v == nil {
					continue
				}
				item.Volumes = append(item.Volumes, newVolume(v))
			}
		}
		items = append(items, item)
	}
	return struct {
		ID, Source, Target, Phase string
		UpdatedAt                 time.Time
		Capacity                  *CapacityReport
		Workloads                 []workload
		Events                    []StageEvent
		ActiveStage               *StageEvent
		RsyncBandwidthLimit       int64
		Precopy                   bool
		PrecopyRounds             int
		PrecopyThreshold          time.Duration
		VerificationMode          string
		Namespaces                []string
		Pod                       string            `json:"pod,omitempty"`
		TargetLabelPatches        map[string]string `json:"targetLabelPatches,omitempty"`
		TargetLabelsApplied       bool
		SourceRestored            bool
	}{s.ID, s.Source.Name, s.Target.Name, s.Phase, s.UpdatedAt, s.Capacity, items, s.Events, s.ActiveStage, s.Options.RsyncBandwidthLimit, s.Options.Precopy, s.Options.PrecopyRounds, s.Options.PrecopyThreshold, s.Options.VerificationMode, s.Options.Namespaces, s.Options.Pod, s.TargetLabelPatches, s.TargetLabelsApplied, s.SourceRestored}
}

// SaveReport atomically replaces a redacted, rebuildable observation report.
// It does not fsync: only the private checkpoint authorizes resumed execution.
func SaveReport(path string, s *State) error {
	if s == nil {
		return fmt.Errorf("迁移状态未初始化")
	}
	return writeAtomicJSON(path+".report.json", Summary(s), false)
}
