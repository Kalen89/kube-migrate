package progress

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestParallelDigestShowsBothNodesWhileHeartbeatRuns(t *testing.T) {
	t.Setenv("TERM", "xterm")
	var console bytes.Buffer
	r, err := newReporter(Options{Console: &console}, func(io.Writer) terminalSize {
		return terminalSize{120, 30, true}
	})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start"})
	const stage, resource = "parallel-digests", "app/StatefulSet/db/db-0/data-db-0"
	r.Emit(Event{Kind: "stage-start", Stage: stage, Resource: resource})
	for _, side := range []string{"source", "target"} {
		r.Emit(Event{Kind: "scan", Stage: stage, Resource: resource, Message: side + " 50 GiB",
			Fields: map[string]string{"side": side}})
	}
	r.Emit(Event{Kind: "wait", Stage: stage, Resource: resource, Message: "checking"})
	require.NoError(t, r.Close())
	require.GreaterOrEqual(t, strings.Count(console.String(), "source 50 GiB / target 50 GiB"), 2)
}

func TestFailurePreservesIndependentCausesAndLastObservation(t *testing.T) {
	var console, detail bytes.Buffer
	r, err := New(Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	now := time.Now()
	resource := "app/StatefulSet/db/db-0/data-db-0"
	r.Emit(Event{Kind: "operation-start", Fields: map[string]string{"action": "resume", "state": "/work/task's state.json"}})
	r.Emit(Event{Kind: "instance-start", Resource: "app/StatefulSet/db/db-0", Fields: map[string]string{"volumes": "2"}})
	r.Emit(Event{Kind: "stage-start", Stage: "online-precopy", Resource: resource})
	r.Emit(Event{Time: now, Kind: "copy", Stage: "online-precopy", Resource: resource,
		Fields: map[string]string{"pod": "owned-mover", "elapsed": "15s"}})
	leaseErr := errors.New("API lease request timed out")
	r.Emit(Event{Kind: "stage-failed", Stage: "online-precopy", Resource: resource, Err: context.Canceled})
	require.NoError(t, r.Sync())
	require.NotContains(t, console.String(), "失败位置")
	r.Emit(Event{Kind: "cause", Level: Debug, Stage: "lease", Err: context.Canceled, Fields: map[string]string{"reason": "execution-canceled"}})
	r.Emit(Event{Kind: "cause", Level: Debug, Stage: "lease", Err: leaseErr, Fields: map[string]string{"reason": "lease-lost"}})
	r.Emit(Event{Kind: "operation-failed", Err: fmt.Errorf("outer: %w", errors.Join(context.Canceled, fmt.Errorf("renew: %w", leaseErr), errors.New("independent cleanup failure"))),
		Fields: map[string]string{"action": "resume", "phase": "planned", "updated": "2026-11-16T10:00:00Z", "executable": "/work/kube-migrate"}})
	require.NoError(t, r.Close())
	output := console.String()
	require.Equal(t, 1, strings.Count(output, leaseErr.Error()))
	require.Contains(t, output, "其他错误：independent cleanup failure")
	require.Contains(t, output, "失败位置：app/db-0 · PVC data-db-0")
	require.Contains(t, output, "本轮在线预同步尚未进入源实例停写阶段")
	require.Contains(t, output, "最近复制进度 "+now.Format(time.RFC3339))
	require.Contains(t, output, "pod=owned-mover")
	require.Contains(t, output, "本地等待已结束，远程复制 Pod 可能仍在运行")
	require.Contains(t, output, "已保存检查点阶段=planned")
	require.Contains(t, output, "resume --state '/work/task'\"'\"'s state.json'")
	require.NotContains(t, output, context.Canceled.Error())
	require.Contains(t, detail.String(), context.Canceled.Error())
	require.Contains(t, detail.String(), "stage=online-precopy")
}

func TestFailureNeverBlamesCompletedStageOrInventsCheckpoint(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start", Fields: map[string]string{"action": "plan", "state": "/missing/state.json"}})
	r.Emit(Event{Kind: "stage-start", Stage: "image-prewarm"})
	r.Emit(Event{Kind: "stage-complete", Stage: "image-prewarm"})
	r.Emit(Event{Kind: "cause", Level: Debug, Err: context.Canceled})
	r.Emit(Event{Kind: "operation-failed", Err: errors.New("cannot save plan"), Fields: map[string]string{"action": "plan", "checkpoint": "unavailable"}})
	require.NoError(t, r.Close())
	require.Contains(t, console.String(), "cannot save plan")
	require.NotContains(t, console.String(), "失败位置")
	require.NotContains(t, console.String(), "resume --state")
	require.Contains(t, console.String(), "重新执行原 plan")
}

func TestIndependentCleanupWithSameUnderlyingTextIsNotDeduplicated(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-failed", Err: errors.Join(errors.New("disk full"), fmt.Errorf("cleanup failed: %w", errors.New("disk full")))})
	require.NoError(t, r.Close())
	require.Contains(t, console.String(), "操作已停止：disk full")
	require.Contains(t, console.String(), "其他错误：cleanup failed: disk full")
}

func TestCompletedInstanceDoesNotBecomeFailureBoundary(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "instance-start", Resource: "app/StatefulSet/db/db-0"})
	r.Emit(Event{Kind: "copy", Resource: "app/StatefulSet/db/db-0/data-db-0", Fields: map[string]string{"pod": "completed-mover"}})
	r.Emit(Event{Kind: "message", Level: Debug, Resource: "app/StatefulSet/db/db-0", Fields: map[string]string{"sourceStopped": "true"}})
	r.Emit(Event{Kind: "instance-complete", Resource: "app/StatefulSet/db/db-0", Message: "目标实例已 Ready", Fields: map[string]string{"index": "3", "total": "5", "completed": "4", "elapsed": "12s"}})
	r.Emit(Event{Kind: "operation-failed", Err: errors.New("global health check failed")})
	require.NoError(t, r.Close())
	require.Contains(t, console.String(), "[3/5] 目标实例已 Ready app/db-0 · 已完成 4/5 · 本次处理 12s")
	require.NotContains(t, console.String(), "失败位置")
	require.NotContains(t, console.String(), "执行边界")
	require.NotContains(t, console.String(), "最近复制进度")
	require.NotContains(t, console.String(), "远程复制 Pod 可能仍在运行")
}

func TestDisabledPrecopyDoesNotClaimCopyStartedOrCompleted(t *testing.T) {
	t.Setenv("TERM", "xterm")
	t.Setenv("NO_COLOR", "1")
	for _, dynamic := range []bool{false, true} {
		t.Run(fmt.Sprintf("dynamic=%t", dynamic), func(t *testing.T) {
			var console, detail bytes.Buffer
			r, err := newReporter(Options{Console: &console, Detail: &detail, Mode: "auto"},
				func(io.Writer) terminalSize { return terminalSize{120, 30, dynamic} })
			require.NoError(t, err)
			r.Emit(Event{Kind: "operation-start"})
			r.Emit(Event{Kind: "stage-start", Stage: "online-precopy", Fields: map[string]string{"skipped": "true"}})
			require.NoError(t, r.Sync())
			if dynamic {
				require.Contains(t, console.String(), "当前阶段 跳过在线预同步")
			}
			r.Emit(Event{Kind: "stage-complete", Stage: "online-precopy", Fields: map[string]string{"skipped": "true", "elapsed": "0s"}})
			require.NoError(t, r.Close())
			require.Equal(t, 1, strings.Count(console.String(), "在线预同步已关闭，跳过此阶段；最终停写同步仍必需"))
			require.NotContains(t, console.String(), "在线预同步（源实例仍运行）")
			require.NotContains(t, console.String(), "阶段完成：")
			require.NotContains(t, console.String(), "实例迁移完成")
			require.Contains(t, detail.String(), "kind=stage-start stage=online-precopy skipped=true")
			require.Contains(t, detail.String(), "kind=stage-complete stage=online-precopy elapsed=0s skipped=true")
		})
	}
}

func TestStageCompletionPersistsDurationWithoutCompletingInstance(t *testing.T) {
	t.Setenv("TERM", "xterm")
	t.Setenv("NO_COLOR", "1")
	for _, dynamic := range []bool{false, true} {
		for _, verbose := range []bool{false, true} {
			t.Run(fmt.Sprintf("dynamic=%t/verbose=%t", dynamic, verbose), func(t *testing.T) {
				var console bytes.Buffer
				r, err := newReporter(Options{Console: &console, Mode: "auto", Verbose: verbose},
					func(io.Writer) terminalSize { return terminalSize{120, 30, dynamic} })
				require.NoError(t, err)
				resource := "app/StatefulSet/db/db-0"
				r.Emit(Event{Kind: "operation-start"})
				r.Emit(Event{Kind: "instance-start", Resource: resource})
				r.Emit(Event{Kind: "stage-start", Stage: "image-prewarm", Resource: resource})
				r.Emit(Event{Kind: "stage-complete", Stage: "image-prewarm", Resource: resource, Fields: map[string]string{"elapsed": "37.25s"}})
				r.Emit(Event{Kind: "stage-start", Stage: "instance-preflight", Resource: resource})
				r.Emit(Event{Kind: "stage-complete", Stage: "instance-preflight", Resource: resource, Fields: map[string]string{"elapsed": "2s"}})
				require.NoError(t, r.Close())
				require.Equal(t, 1, strings.Count(console.String(), "阶段完成：准备迁移所需镜像 · 本次阶段 37.25s"))
				if verbose {
					require.Contains(t, console.String(), "阶段完成：检查迁移实例 · 本次阶段 2s")
				} else {
					require.NotContains(t, console.String(), "阶段完成：检查迁移实例")
				}
				require.NotContains(t, console.String(), "已完成 ")
				require.NotContains(t, console.String(), "实例迁移完成")
				require.NotContains(t, console.String(), "目标已就绪")
			})
		}
	}
}

func TestCompletedCopyStageDoesNotLeaveRemotePodWarning(t *testing.T) {
	resource := "app/StatefulSet/db/db-0"
	for _, test := range []struct {
		name, copyStage, completedStage, completedResource string
		retained                                           bool
	}{
		{"final-sync", "final-sync", "final-sync", resource + "/data-db-0", false},
		{"online-precopy", "online-precopy", "online-precopy", resource + "/data-db-0", false},
		{"same-resource", "final-sync", "final-sync", resource, false},
		{"different-volume", "final-sync", "final-sync", resource + "/other-data", true},
		{"different-instance", "final-sync", "final-sync", "app/StatefulSet/db/db-1/data-db-0", true},
		{"different-stage", "final-sync", "online-precopy", resource + "/data-db-0", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var console bytes.Buffer
			r, err := New(Options{Console: &console, Mode: "plain"})
			require.NoError(t, err)
			r.Emit(Event{Kind: "instance-start", Resource: resource})
			r.Emit(Event{Kind: "copy", Stage: test.copyStage, Resource: resource, Fields: map[string]string{"pod": "observed-mover", "pvc": "app/data-db-0"}})
			r.Emit(Event{Kind: "stage-complete", Stage: test.completedStage, Resource: test.completedResource})
			r.Emit(Event{Kind: "stage-failed", Stage: "verify-tree", Resource: resource + "/data-db-0", Err: errors.New("tree mismatch")})
			r.Emit(Event{Kind: "operation-failed", Err: errors.New("tree mismatch")})
			require.NoError(t, r.Close())
			if test.retained {
				require.Contains(t, console.String(), "最近复制进度")
			} else {
				require.NotContains(t, console.String(), "最近复制进度")
				require.NotContains(t, console.String(), "远程复制 Pod 可能仍在运行")
			}
		})
	}
}

func TestResumePathPreservesSpacesAndQuotation(t *testing.T) {
	for _, group := range []string{"node", "pod"} {
		t.Run(group, func(t *testing.T) {
			var console bytes.Buffer
			r, err := New(Options{Console: &console, Mode: "plain"})
			require.NoError(t, err)
			r.Emit(Event{Kind: "operation-failed", Err: errors.New("copy failed"), Fields: map[string]string{
				"state": "/work/two  spaces/task's state.json", "executable": "/work/tool's build/kube-migrate-arm64", "commandGroup": group,
			}})
			require.NoError(t, r.Close())
			require.Contains(t, console.String(), "状态：/work/two  spaces/task's state.json")
			require.Contains(t, console.String(), "'/work/tool'\"'\"'s build/kube-migrate-arm64' "+group+" resume --state '/work/two  spaces/task'\"'\"'s state.json'")
		})
	}
}

func TestWarningsSummarizeCurrentRun(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start"})
	for i := 0; i < 2; i++ {
		r.Emit(Event{Kind: "message", Level: Warn, Resource: "app/db-0", Message: "lease retry", Fields: map[string]string{"elapsed": fmt.Sprintf("%ds", i)}})
		r.Emit(Event{Kind: "message", Level: Warn, Resource: "app/db-0", Message: "watch recovered"})
	}
	r.Emit(Event{Kind: "operation-complete"})
	r.Emit(Event{Kind: "operation-start"})
	r.Emit(Event{Kind: "operation-complete"})
	require.NoError(t, r.Close())
	require.Contains(t, console.String(), "4 条告警（去重后 2 类")
	require.Equal(t, 1, strings.Count(console.String(), "本次执行曾出现"))
	require.Contains(t, console.String(), "发生过不代表当前仍未解决")
}

func TestMessageRetainsVolumeRoundsImageAndErrorContext(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start", Fields: map[string]string{"limit": "50 MiB/s (51200 KiB/s)"}})
	r.Emit(Event{Kind: "message", Resource: "app/StatefulSet/db/db-0", Message: "在线预同步本轮完成",
		Fields: map[string]string{"pvc": "data-db-0", "round": "2", "rounds": "3", "attempt": "1", "containerRuntime": "12s", "ready": "false"}})
	r.Emit(Event{Kind: "message", Resource: "app/StatefulSet/db/db-0", Message: "接续预同步",
		Fields: map[string]string{"round": "4", "rounds": "3", "attempt": "1", "elapsed": "30s"}})
	r.Emit(Event{Kind: "message", Level: Warn, Message: "镜像尚未就绪", Err: errors.New("registry denied"),
		Fields: map[string]string{"image": "registry/app:v1", "node": "node-1", "pod": "warm-1", "reason": "ImagePullBackOff"}})
	require.NoError(t, r.Close())
	for _, text := range []string{"app/db-0", "data-db-0", "累计第2轮", "本次 1/3", "容器耗时（含连接/扫描/传输）=12s", "预同步尚需后续轮次", "registry/app:v1", "node-1", "warm-1", "ImagePullBackOff", "registry denied"} {
		require.Contains(t, console.String(), text)
	}
	require.NotContains(t, console.String(), "KiB/s) KiB/s")
	require.Contains(t, console.String(), "累计第4轮 · 本次 1/3")
	require.NotContains(t, console.String(), "4/3")
	require.Contains(t, console.String(), "本次轮次等待=30s")
}

func TestPlainWaitThrottlesUnchangedStateButShowsChangedReason(t *testing.T) {
	var console, detail bytes.Buffer
	r, err := New(Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	start := time.Now()
	for _, seconds := range []int{0, 5, 15, 25, 35} {
		r.Emit(Event{Time: start.Add(time.Duration(seconds) * time.Second), Kind: "wait", Stage: "wait-pod-ready", Resource: "app/db-0", Message: "等待 Ready", Fields: map[string]string{"elapsed": fmt.Sprintf("%ds", seconds)}})
	}
	r.Emit(Event{Time: start.Add(36 * time.Second), Kind: "wait", Stage: "wait-pod-ready", Resource: "app/db-0", Message: "ImagePullBackOff", Fields: map[string]string{"elapsed": "36s"}})
	require.NoError(t, r.Close())
	require.Equal(t, 2, strings.Count(console.String(), "等待 Ready"))
	require.Contains(t, console.String(), "ImagePullBackOff")
	require.Equal(t, 6, strings.Count(detail.String(), "kind=wait"))
}

func TestWarmPodWaitPreservesSeverityAndHidesDebug(t *testing.T) {
	t.Setenv("TERM", "xterm")
	t.Setenv("NO_COLOR", "1")
	for _, dynamic := range []bool{false, true} {
		for _, verbose := range []bool{false, true} {
			t.Run(fmt.Sprintf("dynamic=%t/verbose=%t", dynamic, verbose), func(t *testing.T) {
				var console, detail bytes.Buffer
				r, err := newReporter(Options{Console: &console, Detail: &detail, Mode: "auto", Verbose: verbose},
					func(io.Writer) terminalSize { return terminalSize{100, 30, dynamic} })
				require.NoError(t, err)
				now := time.Now()
				r.Emit(Event{Time: now, Kind: "operation-start"})
				r.Emit(Event{Time: now, Kind: "wait", Level: Debug, Stage: "image-prewarm", Resource: "app/warm-0", Message: "预热容器预期退出",
					Fields: map[string]string{"elapsed": "6s", "reason": "RunContainerError"}})
				require.NoError(t, r.Sync())
				if verbose {
					require.Contains(t, console.String(), "DEBUG app/warm-0")
					require.Contains(t, console.String(), "RunContainerError")
				} else {
					require.NotContains(t, console.String(), "RunContainerError")
				}
				for _, seconds := range []int{0, 1} {
					r.Emit(Event{Time: now.Add(time.Duration(seconds) * time.Second), Kind: "wait", Level: Warn, Stage: "image-prewarm", Resource: "app/warm-0", Message: "镜像尚未就绪",
						Fields: map[string]string{"elapsed": "1s", "reason": "ErrImagePull", "hint": "认证失败"}})
				}
				// A severity change must remain visible even when the reason is unchanged.
				r.Emit(Event{Time: now.Add(2 * time.Second), Kind: "wait", Level: Error, Stage: "image-prewarm", Resource: "app/warm-0", Message: "镜像尚未就绪",
					Fields: map[string]string{"elapsed": "1s", "reason": "ErrImagePull", "hint": "认证失败"}})
				require.NoError(t, r.Close())
				require.Equal(t, 1, strings.Count(console.String(), "WARN  app/warm-0"))
				require.Contains(t, console.String(), "ERROR app/warm-0")
				require.Contains(t, console.String(), "hint=认证失败")
				require.Contains(t, detail.String(), "reason=RunContainerError")
			})
		}
	}
}

func TestHealthWaitShowsCheckNameAndChangedRequestError(t *testing.T) {
	var console bytes.Buffer
	r, err := New(Options{Console: &console, Mode: "plain"})
	require.NoError(t, err)
	now := time.Now()
	for index, cause := range []string{"connection refused", "connection refused", "request timed out"} {
		r.Emit(Event{Time: now.Add(time.Duration(index) * time.Second), Kind: "wait", Level: Wait, Stage: "health-before", Message: "等待健康检查",
			Fields: map[string]string{"name": "platform-api", "elapsed": "6s"}, Err: errors.New(cause)})
	}
	require.NoError(t, r.Close())
	require.Equal(t, 2, strings.Count(console.String(), "name=platform-api"))
	require.Equal(t, 1, strings.Count(console.String(), "connection refused"))
	require.Contains(t, console.String(), "request timed out")
}

func TestSplitDetailWritesRemainCompleteAndUncolored(t *testing.T) {
	var console, detail bytes.Buffer
	r, err := New(Options{Console: &console, Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	mover, engine := r.DetailWriter("mover"), r.DetailWriter("engine")
	for _, fragment := range []string{"\x1b[3", "2mnormal output\x1b[0m\r", "\n", "\x1b]0;secret title", "\x1b\\"} {
		_, err := io.WriteString(mover, fragment)
		require.NoError(t, err)
	}
	_, err = io.WriteString(engine, "action=resume stage=disk-preflight\nunterminated tail")
	require.NoError(t, err)
	long := strings.Repeat("界", maximumLineBytes)
	_, err = io.WriteString(mover, long)
	require.NoError(t, err)
	require.NoError(t, r.Close())
	require.NoError(t, r.Close())
	require.NotContains(t, console.String(), "normal output")
	require.NotContains(t, console.String(), "action=resume")
	for _, text := range []string{"normal output", "action=resume stage=disk-preflight", "unterminated tail"} {
		require.Contains(t, detail.String(), text)
	}
	require.Equal(t, maximumLineBytes, strings.Count(detail.String(), "界"))
	require.True(t, utf8.Valid(detail.Bytes()))
	require.NotContains(t, detail.String(), "secret title")
	require.NotContains(t, detail.String(), "\x1b")
	require.NotContains(t, detail.String(), "\r")
	_, err = mover.Write([]byte("after close"))
	require.ErrorIs(t, err, io.ErrClosedPipe)
}

func TestAutoRedirectDumbAndSmallTerminalsFallBackToPlain(t *testing.T) {
	for _, test := range []struct {
		name, mode, term string
		size             terminalSize
	}{
		{"redirected", "auto", "xterm", terminalSize{}},
		{"forced redirected", "tty", "xterm", terminalSize{}},
		{"dumb", "auto", "dumb", terminalSize{100, 30, true}},
		{"narrow", "auto", "xterm", terminalSize{40, 30, true}},
		{"short", "tty", "xterm", terminalSize{100, 5, true}},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Setenv("TERM", test.term)
			var console bytes.Buffer
			r, err := newReporter(Options{Console: &console, Mode: test.mode}, func(io.Writer) terminalSize { return test.size })
			require.NoError(t, err)
			r.Emit(Event{Kind: "operation-start", Message: "开始"})
			require.NoError(t, r.Close())
			require.NotContains(t, console.String(), "\x1b")
		})
	}
}

func TestNoColorKeepsDynamicDisplayAndCloseStopsUpdates(t *testing.T) {
	t.Setenv("TERM", "xterm")
	t.Setenv("NO_COLOR", "1")
	var console bytes.Buffer
	r, err := newReporter(Options{Console: &console, Mode: "auto"}, func(io.Writer) terminalSize { return terminalSize{100, 30, true} })
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start", Fields: map[string]string{"action": "resume", "total": "11", "completed": "8", "volumes": "12"}})
	r.Emit(Event{Kind: "instance-start", Resource: "app/StatefulSet/db/db-0"})
	r.Emit(Event{Kind: "stage-start", Stage: "online-precopy"})
	require.NoError(t, r.Close())
	output := console.String()
	require.Contains(t, output, "\x1b[1A\r\x1b[2K")
	require.NotContains(t, output, "\x1b[36m")
	require.Contains(t, output, "实例 8/11")
	select {
	case <-r.done:
	default:
		t.Fatal("Close returned before the output goroutine stopped")
	}
	r.Emit(Event{Kind: "message", Message: "must not render"})
	require.NoError(t, r.Sync())
	require.Equal(t, output, console.String())
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }

func TestSyncReportsInitialWriteErrorsBeforeClose(t *testing.T) {
	errDisk := errors.New("detail disk full")
	r, err := New(Options{Detail: failingWriter{errDisk}, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start"})
	require.ErrorIs(t, r.Sync(), errDisk)
	require.ErrorIs(t, r.Close(), errDisk)
}

func TestSyncFlushesRawTailAndVerboseMirrorsSources(t *testing.T) {
	var console, detail bytes.Buffer
	r, err := New(Options{Console: &console, Detail: &detail, Mode: "plain", Verbose: true})
	require.NoError(t, err)
	_, err = io.WriteString(r.DetailWriter("engine"), "action=resume stage=preflight")
	require.NoError(t, err)
	require.NoError(t, r.Sync())
	require.Contains(t, detail.String(), "action=resume stage=preflight")
	require.Contains(t, console.String(), "engine: action=resume stage=preflight")
	require.NoError(t, r.Close())
}

type callbackWriter struct {
	once     sync.Once
	callback func()
}

func (w *callbackWriter) Write(data []byte) (int, error) {
	w.once.Do(w.callback)
	return len(data), nil
}

func TestExternalWriterCanEnqueueWithoutReporterLock(t *testing.T) {
	var r *Reporter
	writer := &callbackWriter{callback: func() { r.Emit(Event{Kind: "message", Message: "callback observation"}) }}
	var err error
	r, err = New(Options{Detail: writer, Mode: "plain"})
	require.NoError(t, err)
	r.Emit(Event{Kind: "operation-start"})
	require.NoError(t, r.Sync())
	require.NoError(t, r.Close())
}

func TestConcurrentSourcesAndEmitDrainBeforeClose(t *testing.T) {
	var detail bytes.Buffer
	r, err := New(Options{Detail: &detail, Mode: "plain"})
	require.NoError(t, err)
	var workers sync.WaitGroup
	for i := 0; i < 20; i++ {
		workers.Add(1)
		go func(i int) {
			defer workers.Done()
			writer := r.DetailWriter(fmt.Sprintf("source-%d", i))
			for j := 0; j < 10; j++ {
				r.Emit(Event{Kind: "message", Fields: map[string]string{"source": fmt.Sprint(i)}, Message: "concurrent event"})
				_, err := fmt.Fprintf(writer, "action=resume stage=test item=%d-%d\n", i, j)
				if err != nil {
					t.Errorf("write source: %v", err)
				}
			}
		}(i)
	}
	workers.Wait()
	require.NoError(t, r.Close())
	require.Equal(t, 200, strings.Count(detail.String(), "action=resume stage=test"))
	require.Equal(t, 200, strings.Count(detail.String(), "message=concurrent event"))
}
