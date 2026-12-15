package progress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

type waitRecord struct {
	time      time.Time
	signature string
}

type warningRecord struct {
	text  string
	count int
}

type view struct {
	options                   Options
	probe                     func(io.Writer) terminalSize
	dynamic, color, busy      bool
	columns, displayed        int
	consoleError, detailError error
	streams                   map[*lineWriter]*lineBuffer
	streamOrder               []*lineWriter
	waits                     map[string]waitRecord
	operation                 Event
	instance                  Event
	stages                    []Event
	failed                    *Event
	cause                     *Event
	observation               *Event
	waiting                   *Event
	scans                     map[scanKey]string
	completed                 string
	sourceStopped             bool
	warnings                  map[string]*warningRecord
	warningOrder              []string
	warningCount              int
}

type scanKey struct{ stage, resource, side string }

func (v *view) console(text string) {
	if err := writeText(v.options.Console, text); err != nil && v.consoleError == nil {
		v.consoleError = err
	}
}

func (v *view) detail(text string) error {
	err := writeText(v.options.Detail, text)
	if err != nil && v.detailError == nil {
		v.detailError = err
	}
	return err
}

func (v *view) detailEvent(event Event) {
	var text strings.Builder
	fmt.Fprintf(&text, "[%s] [%s] kind=%s", event.Time.UTC().Format(time.RFC3339Nano), event.Level, inline(event.Kind))
	if event.Stage != "" {
		fmt.Fprintf(&text, " stage=%s", inline(event.Stage))
	}
	if event.Resource != "" {
		fmt.Fprintf(&text, " resource=%s", inline(event.Resource))
	}
	keys := make([]string, 0, len(event.Fields))
	for key := range event.Fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := inline(event.Fields[key])
		if strings.ContainsAny(value, " \t\"\\") {
			value = strconv.Quote(value)
		}
		fmt.Fprintf(&text, " %s=%s", inline(key), value)
	}
	if event.Message != "" {
		fmt.Fprintf(&text, " message=%s", inline(event.Message))
	}
	text.WriteByte('\n')
	if event.Err != nil {
		for _, line := range strings.Split(stripControls(event.Err.Error()), "\n") {
			fmt.Fprintf(&text, "[%s] [%s] kind=%s cause=%s\n", event.Time.UTC().Format(time.RFC3339Nano), event.Level, inline(event.Kind), line)
		}
	}
	_ = v.detail(text.String())
}

func (v *view) emit(event Event) {
	if event.Kind == "operation-complete" || event.Kind == "operation-failed" {
		for _, stream := range v.streamOrder {
			_ = v.flushLine(stream)
		}
	}
	v.detailEvent(event)
	if event.Level == Warn {
		key := event.Resource + "/" + event.Message + "/" + event.Fields["reason"]
		if event.Err != nil {
			key += "/" + inline(event.Err.Error())
		}
		v.addWarning(key, messageText(event))
	}
	switch event.Kind {
	case "operation-start":
		v.clearDynamic()
		v.operation, v.instance = event, Event{}
		v.stages, v.failed, v.cause, v.observation, v.waiting = nil, nil, nil, nil, nil
		v.scans = nil
		v.waits = make(map[string]waitRecord)
		v.completed = event.Fields["completed"]
		v.sourceStopped = false
		v.warnings, v.warningOrder, v.warningCount = nil, nil, 0
		v.busy = true
		v.history(event.Time, Info, operationText(event, false))
		v.history(event.Time, Info, "本次执行时间 "+event.Time.Local().Format("2006-01-02 15:04:05 -07:00"))
	case "operation-complete":
		v.busy = false
		v.history(event.Time, Info, operationText(event, true))
		v.warningSummary(event.Time)
		v.paths(event)
	case "operation-failed":
		v.busy = false
		v.failure(event)
	case "stage-start":
		v.stages = append(v.stages, event)
		v.waiting = nil
		if !v.dynamic && !skippedPrecopy(event) && (visibleStage(event.Stage) || v.options.Verbose) {
			v.history(event.Time, Info, subject(event)+stageTitle(event.Stage))
		}
	case "stage-complete":
		v.removeStage(event)
		v.waiting = nil
		if (event.Stage == "online-precopy" || event.Stage == "final-sync") && v.observation != nil && v.observation.Stage == event.Stage {
			observation := v.observation
			pvc := observation.Fields["pvc"]
			if index := strings.LastIndexByte(pvc, '/'); index >= 0 {
				pvc = pvc[index+1:]
			}
			if event.Resource == observation.Resource || pvc != "" && event.Resource == observation.Resource+"/"+pvc {
				v.observation = nil
			}
		}
		if skippedPrecopy(event) {
			v.history(event.Time, Info, subject(event)+"在线预同步已关闭，跳过此阶段；最终停写同步仍必需")
		} else if visibleStage(event.Stage) || v.options.Verbose {
			text := subject(event) + "阶段完成：" + stageTitle(event.Stage)
			if elapsed := event.Fields["elapsed"]; elapsed != "" {
				text += " · 本次阶段 " + inline(elapsed)
			}
			v.history(event.Time, Info, text)
		}
	case "stage-failed":
		if v.failed == nil {
			copy := event
			v.failed = &copy
		}
		v.removeStage(event)
		return // The operation failure owns the terminal diagnostic.
	case "instance-start":
		v.instance = event
		v.observation, v.waiting = nil, nil
		v.failed = nil
		v.sourceStopped = false
		v.history(event.Time, Info, instanceText(event, false))
	case "instance-complete":
		v.completed = event.Fields["completed"]
		v.history(event.Time, Info, instanceText(event, true))
		v.instance, v.waiting, v.observation = Event{}, nil, nil
		v.scans = nil
		v.sourceStopped = false
	case "scan":
		if v.dynamic {
			if v.scans == nil {
				v.scans = make(map[scanKey]string)
			}
			v.scans[scanKey{event.Stage, event.Resource, event.Fields["side"]}] = event.Message
		} else if v.showWait(event) {
			v.history(event.Time, Wait, waitText(event))
		}
	case "wait", "copy":
		if event.Kind == "copy" && event.Fields["pod"] != "" {
			v.observation = &event
		}
		if event.Level == Debug {
			if v.options.Verbose && v.showWait(event) {
				v.history(event.Time, Debug, waitText(event))
			}
			return
		}
		v.waiting = &event
		if (event.Level == Warn || event.Level == Error || !v.dynamic) && v.showWait(event) {
			level := Wait
			if event.Level == Warn || event.Level == Error {
				level = event.Level
			}
			v.history(event.Time, level, waitText(event))
		}
	case "cause":
		if event.Fields["reason"] == "lease-lost" {
			v.cause = &event
		}
	case "message":
		if event.Fields["sourceStopped"] == "true" && event.Resource == v.instance.Resource {
			v.sourceStopped = true
		}
		if event.Level != Debug || v.options.Verbose {
			v.history(event.Time, event.Level, messageText(event))
		}
	default:
		if event.Message != "" && (event.Level != Debug || v.options.Verbose) {
			v.history(event.Time, event.Level, inline(event.Message))
		}
	}
	v.drawDynamic(event.Time)
}

func (v *view) removeStage(event Event) {
	delete(v.scans, scanKey{event.Stage, event.Resource, "source"})
	delete(v.scans, scanKey{event.Stage, event.Resource, "target"})
	for i := len(v.stages) - 1; i >= 0; i-- {
		if v.stages[i].Stage == event.Stage && v.stages[i].Resource == event.Resource {
			v.stages = append(v.stages[:i], v.stages[i+1:]...)
			return
		}
	}
}

func (v *view) showWait(event Event) bool {
	key := event.Kind + "/" + event.Stage + "/" + event.Resource + "/" + event.Fields["pvc"] + "/" + event.Fields["side"]
	signature := string(event.Level) + "/" + event.Message
	if event.Err != nil {
		signature += "/" + event.Err.Error()
	}
	keys := make([]string, 0, len(event.Fields))
	for key := range event.Fields {
		if key != "elapsed" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		signature += "/" + key + "=" + event.Fields[key]
	}
	previous, seen := v.waits[key]
	if seen && previous.signature == signature && event.Time.Sub(previous.time) < waitInterval {
		return false
	}
	// Immediate wait messages duplicate stage-start; a heartbeat becomes useful
	// once a transition is actually taking time. Copy progress remains visible.
	if !seen && event.Kind == "wait" && event.Level != Warn && event.Level != Error {
		if elapsed, err := time.ParseDuration(event.Fields["elapsed"]); err == nil && elapsed < 5*time.Second {
			return false
		}
	}
	v.waits[key] = waitRecord{time: event.Time, signature: signature}
	return true
}

func (v *view) history(now time.Time, level Level, message string) {
	v.clearDynamic()
	message = strings.TrimSpace(strings.ReplaceAll(stripControls(message), "\n", " "))
	if text := []rune(message); len(text) > 2048 {
		message = string(text[:2048]) + "…（完整内容见详细日志）"
	}
	text := fmt.Sprintf("[%s] %-5s %s", now.Local().Format("01-02 15:04:05"), level, message)
	if v.color {
		color := "36"
		if level == Warn {
			color = "33"
		} else if level == Error {
			color = "31"
		}
		text = "\x1b[" + color + "m" + text + "\x1b[0m"
	}
	v.console(text + "\n")
}

func (v *view) failure(event Event) {
	var reasons []string
	if v.cause != nil {
		prefix := inline(v.cause.Message)
		for _, message := range errorMessages(v.cause.Err) {
			if prefix != "" {
				message = prefix + "：" + message
			}
			reasons = append(reasons, message)
		}
	}
	for _, branch := range errorBranches(event.Err) {
		if v.cause != nil && (branch == context.Canceled || v.cause.Err != nil && errors.Is(branch, v.cause.Err)) {
			continue
		}
		reasons = append(reasons, inline(branch.Error()))
	}
	reasons = uniqueErrors(reasons)
	if len(reasons) == 0 {
		reason := inline(event.Message)
		if reason == "" {
			reason = "操作未完成"
		}
		reasons = []string{reason}
	}
	v.history(event.Time, Error, "操作已停止："+reasons[0])
	for _, reason := range reasons[1:] {
		v.history(event.Time, Error, "其他错误："+reason)
	}
	context := v.failed
	if context == nil && len(v.stages) > 0 {
		context = &v.stages[len(v.stages)-1]
	}
	if context != nil {
		v.history(event.Time, Error, "失败位置："+subject(*context)+stageTitle(context.Stage))
	} else if v.instance.Resource != "" {
		v.history(event.Time, Error, "当前实例："+displayResource(v.instance.Resource))
	}
	if v.sourceStopped {
		v.history(event.Time, Warn, "执行边界：本实例源容器已确认退出，目标恢复情况请按当前失败阶段核对")
	} else if context != nil && context.Stage == "online-precopy" {
		v.history(event.Time, Info, "执行边界：本轮在线预同步尚未进入源实例停写阶段")
	}
	if v.observation != nil {
		v.history(event.Time, Wait, "最近复制进度 "+v.observation.Time.Format(time.RFC3339)+" · "+waitText(*v.observation))
		v.history(event.Time, Warn, "本地等待已结束，远程复制 Pod 可能仍在运行")
	}
	if phase := event.Fields["phase"]; phase != "" && event.Fields["checkpoint"] != "unavailable" {
		text := "已保存检查点阶段=" + phase
		if updated := event.Fields["updated"]; updated != "" {
			text += " · 更新于 " + updated
		}
		v.history(event.Time, Info, text)
	}
	v.warningSummary(event.Time)
	v.paths(event)
	state := event.Fields["state"]
	if state == "" {
		state = v.operation.Fields["state"]
	}
	action := event.Fields["action"]
	if action == "" {
		action = v.operation.Fields["action"]
	}
	if action == "plan" {
		v.history(event.Time, Info, "计划未完成；先核查状态文件，修复后重新执行原 plan 命令")
	} else if event.Fields["checkpoint"] == "unavailable" {
		v.history(event.Time, Info, "无法读取可用检查点，请先核查状态文件和详细日志，保留原文件")
	} else if state != "" {
		executable := event.Fields["executable"]
		if executable == "" || stripControls(executable) != executable || stripControls(state) != state || strings.ContainsAny(executable+state, "\r\n") {
			v.history(event.Time, Info, "修复失败原因后使用原检查点续跑")
			return
		}
		command := shellQuote(executable)
		if group := event.Fields["commandGroup"]; group == "node" || group == "pod" {
			command += " " + group
		}
		v.history(event.Time, Info, "修复后继续："+command+" resume --state "+shellQuote(state)+" --allow-downtime")
	}
}

func (v *view) addWarning(key, text string) {
	if v.warnings == nil {
		v.warnings = make(map[string]*warningRecord)
	}
	v.warningCount++
	if previous := v.warnings[key]; previous != nil {
		previous.count++
		return
	}
	v.warnings[key] = &warningRecord{text: text, count: 1}
	v.warningOrder = append(v.warningOrder, key)
}

func (v *view) warningSummary(now time.Time) {
	if v.warningCount == 0 {
		return
	}
	v.history(now, Warn, fmt.Sprintf("本次执行曾出现 %d 条告警（去重后 %d 类；发生过不代表当前仍未解决）", v.warningCount, len(v.warningOrder)))
	for i, key := range v.warningOrder {
		if i == 10 {
			v.history(now, Warn, "其余告警请查看详细日志")
			break
		}
		warning := v.warnings[key]
		v.history(now, Warn, fmt.Sprintf("告警回顾：%s（出现 %d 次）", warning.text, warning.count))
	}
}

func errorMessages(err error) []string {
	var messages []string
	for _, branch := range errorBranches(err) {
		messages = append(messages, inline(branch.Error()))
	}
	return messages
}

func errorBranches(err error) []error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var branches []error
		for _, child := range joined.Unwrap() {
			branches = append(branches, errorBranches(child)...)
		}
		return branches
	}
	// Preserve useful wrappers around individual failures, but separate a
	// wrapped errors.Join so independent cleanup failures do not disappear.
	for child := errors.Unwrap(err); child != nil; child = errors.Unwrap(child) {
		if _, ok := child.(interface{ Unwrap() []error }); ok {
			return errorBranches(child)
		}
	}
	return []error{err}
}

func uniqueErrors(messages []string) []string {
	var unique []string
	for _, message := range messages {
		duplicate := message == ""
		for _, old := range unique {
			if message == old {
				duplicate = true
				break
			}
		}
		if !duplicate {
			unique = append(unique, message)
		}
	}
	return unique
}

func (v *view) paths(event Event) {
	for _, field := range []struct{ key, title string }{{"state", "状态"}, {"log", "详细日志"}, {"report", "报告"}} {
		value := event.Fields[field.key]
		if value == "" {
			value = v.operation.Fields[field.key]
		}
		if value != "" {
			v.history(event.Time, Info, field.title+"："+value)
		}
	}
}

func operationText(event Event, complete bool) string {
	text := inline(event.Message)
	if text == "" {
		text = "开始操作"
		if complete {
			text = "操作完成"
		}
	}
	var extras []string
	if event.Fields["action"] != "" {
		extras = append(extras, "action="+event.Fields["action"])
	}
	if source, target := event.Fields["source"], event.Fields["target"]; source != "" && target != "" {
		extras = append(extras, source+" → "+target)
	}
	if total := event.Fields["total"]; total != "" {
		count := "实例 " + total
		if done := event.Fields["completed"]; done != "" {
			count = "实例 " + done + "/" + total
		}
		extras = append(extras, count)
	}
	if volumes := event.Fields["volumes"]; volumes != "" {
		extras = append(extras, "PVC "+volumes)
	}
	if !complete && event.Fields["limit"] != "" {
		limit := event.Fields["limit"]
		if _, err := strconv.ParseInt(limit, 10, 64); err == nil {
			limit += " KiB/s"
		}
		if event.Fields["limit"] == "0" {
			limit = "不限速"
		}
		extras = append(extras, "在线预同步 "+limit)
	}
	if len(extras) > 0 {
		text += " · " + strings.Join(extras, " · ")
	}
	return text
}

func instanceText(event Event, complete bool) string {
	status := "开始迁移"
	if complete {
		status = "迁移完成"
	}
	if event.Message != "" {
		status = inline(event.Message)
	}
	text := status + " " + displayResource(event.Resource)
	if event.Fields["index"] != "" && event.Fields["total"] != "" {
		text = "[" + event.Fields["index"] + "/" + event.Fields["total"] + "] " + text
	}
	if volumes := event.Fields["volumes"]; volumes != "" {
		text += " · " + volumes + " 卷"
	}
	if complete {
		if done, total := event.Fields["completed"], event.Fields["total"]; done != "" && total != "" {
			text += " · 已完成 " + done + "/" + total
		}
		if elapsed := event.Fields["elapsed"]; elapsed != "" {
			text += " · 本次处理 " + elapsed
		}
	}
	return text
}

func messageText(event Event) string {
	text := subject(event) + inline(event.Message)
	fields := make(map[string]string, len(event.Fields))
	for key, value := range event.Fields {
		fields[key] = value
	}
	if round := fields["round"]; round != "" {
		text += " · 累计第" + round + "轮"
		if rounds := fields["rounds"]; rounds != "" {
			if attempt := fields["attempt"]; attempt != "" {
				text += " · 本次 " + attempt + "/" + rounds
				delete(fields, "attempt")
			} else {
				text += " · 本次轮数上限 " + rounds
			}
		}
		delete(fields, "round")
		delete(fields, "rounds")
	}
	labels := map[string]string{"pvc": "PVC", "attempt": "本次尝试", "elapsed": "本次轮次等待", "containerRuntime": "容器耗时（含连接/扫描/传输）", "image": "镜像", "node": "节点", "pod": "Pod", "reason": "原因", "hint": "定位提示"}
	keys := make([]string, 0, len(fields))
	for key := range fields {
		if key != "sourceStopped" && key != "run" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		value := inline(fields[key])
		if value == "" || key == "pvc" && strings.Contains(text, value) {
			continue
		}
		if key == "ready" {
			if value == "true" {
				text += " · 预同步策略就绪"
			} else {
				text += " · 预同步尚需后续轮次"
			}
			continue
		}
		label := labels[key]
		if label == "" {
			label = key
		}
		text += " · " + label + "=" + value
	}
	for _, reason := range uniqueErrors(errorMessages(event.Err)) {
		text += " · " + reason
	}
	return text
}

func subject(event Event) string {
	if event.Resource == "" {
		return ""
	}
	return displayResource(event.Resource) + " · "
}

func displayResource(resource string) string {
	parts := strings.Split(resource, "/")
	if len(parts) >= 4 && (parts[1] == "Deployment" || parts[1] == "StatefulSet") {
		result := parts[0] + "/" + parts[3]
		if len(parts) > 4 {
			result += " · PVC " + strings.Join(parts[4:], "/")
		}
		return inline(result)
	}
	return inline(resource)
}

func waitText(event Event) string {
	text := subject(event)
	if event.Message != "" {
		text += inline(event.Message)
	} else {
		text += stageTitle(event.Stage)
	}
	if pvc := event.Fields["pvc"]; pvc != "" && !strings.Contains(text, pvc) {
		text += " · PVC " + pvc
	}
	if elapsed := event.Fields["elapsed"]; elapsed != "" {
		text += " · 已等待 " + elapsed
	}
	if timeout := event.Fields["timeout"]; timeout != "" {
		text += " / 超时 " + timeout
	}
	for _, key := range []string{"name", "image", "node", "pod", "reason", "hint", "phase", "round", "rounds", "attempt"} {
		if value := event.Fields[key]; value != "" {
			text += " · " + key + "=" + inline(value)
		}
	}
	for _, reason := range uniqueErrors(errorMessages(event.Err)) {
		text += " · " + reason
	}
	return text
}

func visibleStage(stage string) bool {
	switch stage {
	case "image-prewarm", "online-precopy", "stop-writes", "final-sync", "verify-tree", "parallel-digests", "manifest-diff", "start-workload":
		return true
	}
	return false
}

func skippedPrecopy(event Event) bool {
	return event.Stage == "online-precopy" && event.Fields["skipped"] == "true"
}

func stageTitle(stage string) string {
	switch stage {
	case "node-preflight":
		return "检查节点和 Pod 观测权限"
	case "manifest-diff":
		return "扫描停写后的双端文件清单并判差"
	case "instance-preflight":
		return "检查迁移实例"
	case "target-labels":
		return "准备目标节点标签"
	case "target-daemonsets":
		return "等待目标系统 DaemonSet 就绪"
	case "capacity-preflight", "disk-preflight":
		return "检查迁移容量"
	case "health-before":
		return "检查迁移前健康"
	case "health-after":
		return "检查迁移后健康"
	case "image-prewarm":
		return "准备迁移所需镜像"
	case "prepare-volume":
		return "准备目标数据卷"
	case "online-precopy":
		return "在线预同步（源实例仍运行）"
	case "stop-writes":
		return "停止源实例写入"
	case "copy-and-verify":
		return "复制并校验数据"
	case "final-sync":
		return "执行最终同步"
	case "verify-tree":
		return "核对源目标卷结构"
	case "parallel-digests":
		return "校验卷内容摘要"
	case "switch-pvc":
		return "切换 PVC 绑定"
	case "start-workload", "wait-pod-created", "statefulset-reconcile":
		return "创建目标实例"
	case "wait-pod-scheduled":
		return "等待目标实例调度"
	case "wait-container-started":
		return "等待目标容器启动"
	case "wait-pod-ready":
		return "等待目标实例 Ready"
	case "move-workload":
		return "迁移工作负载"
	case "validate-workloads":
		return "复核全部工作负载"
	}
	if stage == "" {
		return "等待状态更新"
	}
	return inline(stage)
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func (v *view) refresh(now time.Time) {
	if !v.dynamic {
		return
	}
	size := v.probe(v.options.Console)
	if !usableTerminal(size) {
		v.clearDynamic()
		v.dynamic, v.color = false, false
		return
	}
	v.columns = size.columns
	v.drawDynamic(now)
}

func (v *view) clearDynamic() {
	if v.displayed == 0 {
		return
	}
	v.console(strings.Repeat("\x1b[1A\r\x1b[2K", v.displayed))
	v.displayed = 0
}

func (v *view) drawDynamic(now time.Time) {
	if !v.dynamic || !v.busy {
		return
	}
	v.clearDynamic()
	first := "当前操作 " + v.operation.Fields["action"]
	if total := v.operation.Fields["total"]; total != "" {
		first += " · 实例 "
		if v.completed != "" {
			first += v.completed + "/"
		}
		first += total
	}
	if total := v.operation.Fields["volumes"]; total != "" {
		first += " · PVC总数 " + total
	}
	rows := []string{first}
	if v.instance.Resource != "" {
		rows = append(rows, "当前实例 "+displayResource(v.instance.Resource))
	}
	var scanLine string
	if len(v.stages) > 0 {
		stage := v.stages[len(v.stages)-1]
		title := stageTitle(stage.Stage)
		if skippedPrecopy(stage) {
			title = "跳过在线预同步"
		}
		rows = append(rows, "当前阶段 "+title)
		samples := make([]string, 0, 2)
		for _, side := range []string{"source", "target"} {
			if sample := v.scans[scanKey{stage.Stage, stage.Resource, side}]; sample != "" {
				samples = append(samples, sample)
			}
		}
		scanLine = strings.Join(samples, " / ")
	}
	if scanLine != "" {
		rows = append(rows, scanLine)
	} else if v.waiting != nil {
		waiting := *v.waiting
		if elapsed, err := time.ParseDuration(waiting.Fields["elapsed"]); err == nil {
			fields := make(map[string]string, len(waiting.Fields))
			for key, value := range waiting.Fields {
				fields[key] = value
			}
			if delta := now.Sub(waiting.Time); delta > 0 {
				elapsed += delta
			}
			fields["elapsed"] = elapsed.Round(time.Second).String()
			waiting.Fields = fields
		}
		rows = append(rows, waitText(waiting))
	}
	if len(rows) > 4 {
		rows = rows[:4]
	}
	for _, row := range rows {
		v.console(truncateColumns(inline(row), v.columns-2) + "\n")
	}
	v.displayed = len(rows)
}

func truncateColumns(text string, columns int) string {
	used := 0
	for i, value := range text {
		width := runeColumns(value)
		if used+width > columns {
			return text[:i] + "…"
		}
		used += width
	}
	return text
}

func runeColumns(value rune) int {
	if unicode.Is(unicode.Mn, value) || unicode.Is(unicode.Me, value) || value == 0x200d {
		return 0
	}
	if value >= 0x1100 && (value <= 0x115f || value >= 0x2e80 && value <= 0xa4cf || value >= 0xac00 && value <= 0xd7a3 || value >= 0xf900 && value <= 0xfaff || value >= 0xfe10 && value <= 0xfe6f || value >= 0xff00 && value <= 0xff60 || value >= 0xffe0 && value <= 0xffe6 || value >= 0x1f300 && value <= 0x1faff || value >= 0x20000 && value <= 0x3fffd) {
		return 2
	}
	return 1
}
