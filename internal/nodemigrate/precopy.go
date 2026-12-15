package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"

	"k8s.io/apimachinery/pkg/types"
)

const (
	// DefaultPrecopyMinBytes skips online precopy when actual source usage is below 2 GiB.
	DefaultPrecopyMinBytes int64 = 2 << 30
	// DefaultPrecopyMinFiles ensures volumes with many small files still use online precopy.
	DefaultPrecopyMinFiles int64 = 20000
)

func (v *Volume) precopyBandwidthArg(limitKiB int64) string {
	if v.Phase == phasePrecopying && limitKiB > 0 {
		return "--bwlimit=" + strconv.FormatInt(limitKiB, 10)
	}
	return ""
}

func shouldSkipPrecopy(o Options, v *Volume) bool {
	if !o.Precopy || o.PrecopyMinBytes <= 0 || v == nil || v.SourceBytes == nil || v.SourceEntries == nil {
		return false
	}
	minBytes := o.PrecopyMinBytes
	minFiles := o.PrecopyMinFiles
	if minFiles <= 0 {
		minFiles = DefaultPrecopyMinFiles
	}
	return *v.SourceBytes < uint64(minBytes) && *v.SourceEntries < uint64(minFiles)
}

// ValidatePrecopyState checks the volume evidence against the plan's online policy.
func ValidatePrecopyState(o Options, v *Volume) error {
	p := v.Precopy
	if !o.Precopy {
		if p != nil || v.PrecopySkipped || oneOf(v.Phase, phasePrecopying, phasePrecopyReady) {
			return errors.New("未启用在线预同步却存在预同步状态")
		}
		return nil
	}
	if v.PrecopySkipped {
		if p != nil || v.Phase == phasePrecopying {
			return errors.New("已跳过在线预同步的卷不应包含预同步轮次记录")
		}
		return nil
	}
	if oneOf(v.Phase, phasePlanned, phasePreparing, phasePrepared) {
		if p != nil {
			return errors.New("准备阶段含不匹配的预同步记录")
		}
		return nil
	}
	if p == nil {
		return errors.New("缺少在线预同步记录")
	}
	for _, r := range p.Rounds {
		if r.StartedAt.IsZero() || r.FinishedAt.Before(r.StartedAt) || r.ElapsedMillis < 0 || r.ElapsedMillis != r.FinishedAt.Sub(r.StartedAt).Milliseconds() {
			return errors.New("在线预同步轮次耗时无效")
		}
		if r.SyncMillis != nil && (*r.SyncMillis < 0 || *r.SyncMillis > r.ElapsedMillis) {
			return errors.New("在线预同步实际同步耗时无效")
		}
	}
	if p.Ready {
		if len(p.Rounds) == 0 || !p.RoundStartedAt.IsZero() {
			return errors.New("在线预同步收敛记录不完整")
		}
		last := p.Rounds[len(p.Rounds)-1]
		if o.PrecopyThreshold == 0 {
			if len(p.Rounds) < o.PrecopyRounds {
				return errors.New("在线预同步成功轮数不足")
			}
		} else if last.SyncMillis == nil || time.Duration(*last.SyncMillis)*time.Millisecond > o.PrecopyThreshold {
			return errors.New("在线预同步实际同步耗时未满足切换条件")
		}
	}
	if v.Phase != phasePrecopying && !p.Ready {
		return errors.New("在线预同步未完成，不能进入停写及切换阶段")
	}
	if oneOf(v.Phase, phasePrecopying, phasePrecopyReady) && (v.SourceDigest != nil || v.TargetDigest != nil || v.SourceTree != nil || v.TargetTree != nil) {
		return errors.New("在线预同步不能保存停写后的校验记录")
	}
	return nil
}

func (e *Engine) precopyVolume(ctx context.Context, w *Workload) error {
	v, o := w.Volume, e.State.Options
	if !o.Precopy || !oneOf(v.Phase, phasePrepared, phasePrecopying, phasePrecopyReady) {
		return nil
	}
	if err := e.guard(ctx, true); err != nil {
		return err
	}
	if err := e.ValidateBindings(ctx, w); err != nil {
		return err
	}
	if _, err := e.liveInstance(ctx, w); err != nil {
		return err
	}
	if v.Phase == phasePrepared && v.Precopy == nil && shouldSkipPrecopy(o, v) {
		minBytes := o.PrecopyMinBytes
		minFiles := o.PrecopyMinFiles
		if minFiles <= 0 {
			minFiles = DefaultPrecopyMinFiles
		}
		v.PrecopySkipped = true
		v.Phase = phasePrecopyReady
		if err := e.checkpoint(); err != nil {
			return err
		}
		e.logf("小卷跳过在线预同步 pvc=%s/%s usedBytes=%d usedEntries=%d thresholdBytes=%d thresholdFiles=%d；停写后直接一次同步",
			w.Namespace, v.PVC.Name, *v.SourceBytes, *v.SourceEntries, minBytes, minFiles)
		e.observe(progress.Event{
			Level: progress.Info, Kind: "message", Stage: "online-precopy", Resource: workloadKey(w),
			Message: "小卷跳过在线预同步，停写后直接一次同步",
			Fields: map[string]string{
				"pvc":         w.Namespace + "/" + v.PVC.Name,
				"usedBytes":   strconv.FormatUint(*v.SourceBytes, 10),
				"usedEntries": strconv.FormatUint(*v.SourceEntries, 10),
				"reason":      "below-precopy-threshold",
			},
		})
		return nil
	}
	return e.RunPrecopyRounds(ctx, w, nil)
}

// RunPrecopyRounds refreshes a ready volume on resume and checkpoints each
// completed round together with the reset of the copier's success evidence.
func (e *Engine) RunPrecopyRounds(ctx context.Context, w *Workload, beforeRound func(context.Context) error) error {
	v, o := w.Volume, e.State.Options
	if v.Phase == phasePrecopyReady && v.PrecopySkipped {
		return nil
	}
	if v.Phase == phasePrecopyReady {
		// Re-entering here means execution stopped before stop-writes. The source
		// may have run for hours since the old estimate, so refresh it on resume.
		v.Phase = phasePrecopying
		v.Precopy.Ready = false
		if err := e.checkpoint(); err != nil {
			return err
		}
	}
	if e.Copier == nil {
		return errors.New("复制执行器未初始化")
	}
	if v.Precopy == nil {
		v.Precopy = &PrecopyProgress{}
		v.Phase = phasePrecopying
		if err := e.checkpoint(); err != nil {
			return err
		}
	}
	p := v.Precopy
	for attempt := 1; attempt <= o.PrecopyRounds; attempt++ {
		attemptStarted := time.Now()
		if err := ctx.Err(); err != nil {
			return err
		}
		if beforeRound != nil {
			if err := beforeRound(ctx); err != nil {
				return err
			}
		}
		copier, clean, srcBefore := e.preparePrecopyMeta(ctx, w)
		if err := ctx.Err(); err != nil {
			return err
		}
		if p.RoundStartedAt.IsZero() {
			p.RoundStartedAt = time.Now().UTC()
			if err := e.checkpoint(); err != nil {
				return err
			}
		}
		e.logf("在线预同步开始 pvc=%s/%s round=%d attempt=%d/%d threshold=%s；源 Pod 保持运行，目标副本不启动", w.Namespace, v.PVC.Name, len(p.Rounds)+1, attempt, o.PrecopyRounds, o.PrecopyThreshold)
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "online-precopy", Resource: workloadKey(w), Message: "开始在线预同步，本轮未停写", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name, "round": strconv.Itoa(len(p.Rounds) + 1), "attempt": strconv.Itoa(attempt), "rounds": strconv.Itoa(o.PrecopyRounds)}})
		if err := copier.Copy(ctx, e.State, w); err != nil {
			return fmt.Errorf("在线预同步失败，未执行源服务停写: %w", err)
		}
		if err := e.waitCopyReleased(ctx, w); err != nil {
			return err
		}
		round := PrecopyRound{StartedAt: p.RoundStartedAt, FinishedAt: time.Now().UTC()}
		round.ElapsedMillis = round.FinishedAt.Sub(round.StartedAt).Milliseconds()
		p.Rounds = append(p.Rounds, round)
		p.RoundStartedAt = time.Time{}
		round.SyncMillis = v.CopyRuntimeMillis
		if round.SyncMillis != nil && (*round.SyncMillis < 0 || *round.SyncMillis > round.ElapsedMillis) {
			round.SyncMillis = nil // 时钟异常时不使用该测量判断阈值。
		}
		p.Rounds[len(p.Rounds)-1] = round
		// 持续写入时，成功轮次只说明本轮 rsync 正常完成，不代表副本一致。
		// 默认按成功轮数结束预同步；只有用户显式设置阈值才要求达标。
		// 达标仍只是停机成本参考，不表示脏数据为零或数据库已可启动。
		thresholdMet := o.PrecopyThreshold > 0 && round.SyncMillis != nil && time.Duration(*round.SyncMillis)*time.Millisecond <= o.PrecopyThreshold
		p.Ready = thresholdMet || (o.PrecopyThreshold == 0 && attempt == o.PrecopyRounds)
		// Save this reset with the completed round so resume never mistakes
		// a pre-copy success for the final offline copy.
		v.CopySucceeded = false
		v.CopyRuntimeMillis = nil
		if p.Ready {
			v.Phase = phasePrecopyReady
		}
		if err := e.checkpoint(); err != nil {
			return err
		}
		if srcBefore != "" {
			e.recordFastMeta(ctx, w, clean, srcBefore)
		}
		syncTime, overhead := "unknown", "unknown"
		if round.SyncMillis != nil {
			syncTime = (time.Duration(*round.SyncMillis) * time.Millisecond).String()
			overhead = (time.Duration(round.ElapsedMillis-*round.SyncMillis) * time.Millisecond).String()
		}
		e.logf("在线预同步本轮成功 pvc=%s/%s round=%d elapsed=%s sync=%s setupCleanup=%s ready=%t thresholdMet=%t；源仍在写入，尚未证明副本一致", w.Namespace, v.PVC.Name, len(p.Rounds), round.FinishedAt.Sub(round.StartedAt).Round(time.Millisecond), syncTime, overhead, p.Ready, thresholdMet)
		containerTime := "未知"
		if round.SyncMillis != nil {
			containerTime = (time.Duration(*round.SyncMillis) * time.Millisecond).String()
		}
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "online-precopy", Resource: workloadKey(w), Message: "本轮复制成功；容器时间含连接、扫描和传输，最终一致性待停写后校验", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name, "round": strconv.Itoa(len(p.Rounds)), "elapsed": time.Since(attemptStarted).Round(time.Millisecond).String(), "containerRuntime": containerTime, "ready": strconv.FormatBool(p.Ready)}})
		if p.Ready {
			e.logf("预同步策略完成；允许进入停写阶段，禁止跳过源进程退出、最终同步和摘要校验")
			e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "online-precopy", Resource: workloadKey(w), Message: "预同步策略已满足，随后确认源退出、执行最终同步和校验", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name}})
			return nil
		}
	}
	return fmt.Errorf("在线预同步 %d 轮后仍未达到显式阈值 %s，或缺少实际同步耗时；源服务保持运行，后续批次不启动，可使用 resume 再尝试", o.PrecopyRounds, o.PrecopyThreshold)
}

// copyMountBlockers permits only live source workload Pods during precopy.
func (e *Engine) copyMountBlockers(ctx context.Context, w *Workload) ([]string, error) {
	var allowed map[types.UID]bool
	if oneOf(w.Volume.Phase, phasePrecopying, phasePrecopyReady) {
		var err error
		if e.AllowPrecopyUsers != nil {
			allowed, err = e.AllowPrecopyUsers(ctx, w)
		} else {
			var uid types.UID
			uid, err = e.liveInstance(ctx, w)
			allowed = map[types.UID]bool{uid: true}
		}
		if err != nil {
			return nil, err
		}
	}
	return e.copyConsumers(ctx, w, allowed)
}

func (e *Engine) copyConsumers(ctx context.Context, w *Workload, allowed map[types.UID]bool) ([]string, error) {
	users, err := e.ClaimUsers(ctx, w.Namespace, w.Volume.PVC.Name, w.Volume.TemporaryPVC)
	if err != nil {
		return nil, err
	}
	var blockers []string
	for _, p := range users {
		if p.UID == "" || !allowed[p.UID] {
			detail := fmt.Sprintf("%s/%s phase=%s uid=%s", p.Namespace, p.Name, p.Status.Phase, p.UID)
			if p.Labels[nativeOpLabel] == e.State.ID && p.Labels[nativeCopyIDLabel] == w.Volume.CopyID && w.Volume.CopyAttempt == nil {
				detail += "（本任务原生复制轮次缺少检查点记录）"
			}
			blockers = append(blockers, detail)
			continue
		}
		for _, vol := range p.Spec.Volumes {
			if vol.PersistentVolumeClaim != nil && vol.PersistentVolumeClaim.ClaimName == w.Volume.TemporaryPVC {
				return nil, errors.New("源业务 Pod 不得挂载预同步目标卷")
			}
		}
	}
	slices.Sort(blockers)
	return blockers, nil
}

func copyBlockerMessage(w *Workload, blockers []string) string {
	return fmt.Sprintf("PVC %s/%s 或目标 PVC %s 仍被 Pod 引用: %s", w.Namespace, w.Volume.PVC.Name, w.Volume.TemporaryPVC, strings.Join(blockers, ", "))
}

func (e *Engine) waitCopyReleased(ctx context.Context, w *Workload) error {
	var blockers []string
	err := e.Wait(ctx, "复制助手释放卷", func(ctx context.Context) (bool, error) {
		var err error
		blockers, err = e.copyMountBlockers(ctx, w)
		return len(blockers) == 0, err
	})
	if err != nil && len(blockers) > 0 {
		return fmt.Errorf("%s: %w", copyBlockerMessage(w, blockers), err)
	}
	return err
}
