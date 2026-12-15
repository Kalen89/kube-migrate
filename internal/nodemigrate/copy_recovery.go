package nodemigrate

import (
	"context"
	"errors"
)

func (e *Engine) retryFinalSync(ctx context.Context, w *Workload) error {
	v := w.Volume
	if v.Phase != phaseCopied || v.NewPVCUID != "" || (w.Instance != nil && (w.Phase != phaseStopped || w.Instance.ReplacementUID != "")) {
		return errors.New("目标卷已经进入切换或启动阶段，禁止重新同步")
	}
	for _, other := range w.Volumes {
		if other.NewPVCUID != "" || !oneOf(other.Phase, phasePrepared, phasePrecopyReady, phaseStopped, phaseCopying, phaseCopied, phaseVerified) {
			return errors.New("同一实例已有卷进入切换，禁止重新同步")
		}
		view := volumeView(w, other)
		if err := e.ValidateBindings(ctx, view); err != nil {
			return err
		}
		if err := e.RequireUnmounted(ctx, view); err != nil {
			return err
		}
	}
	if err := e.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	if v.CopyCleanup != nil {
		return errors.New("复制清理尚未完成，禁止重新同步")
	}
	e.ClearFastMeta(w)
	v.FinalSyncRetry = false
	v.CopySucceeded = false
	v.CopyRuntimeMillis, v.CopyAttempt = nil, nil
	v.SourceDigest, v.TargetDigest = nil, nil
	v.SourceTree, v.TargetTree = nil, nil
	v.Phase = phaseCopying
	return e.checkpoint()
}

// validateCopyRecoveryState checks persisted retry/cleanup authorization.
func validateCopyRecoveryState(s *State, w *Workload) error {
	v := w.Volume
	if v.CopyAttempt != nil && s.Options.MoverImage == "" {
		return errors.New("检查点记录了原生复制轮次但缺少 moverImage，请恢复原检查点后再续跑")
	}
	if v.CopyCleanup != nil {
		if !oneOf(v.Phase, phasePrecopying, phaseCopying, phaseCopied) {
			return errors.New("复制清理意图阶段无效")
		}
		if err := validateNativeCopyCleanup(v.CopyAttempt, v.CopyCleanup); err != nil {
			return err
		}
	}
	if v.FinalSyncRetry {
		if v.Phase != phaseCopied || !retryMismatch(s, v) || v.NewPVCUID != "" {
			return errors.New("最终同步重试意图与卷状态不符")
		}
		if w.Instance != nil && (w.Phase != phaseStopped || w.Instance.ReplacementUID != "") {
			return errors.New("最终同步重试实例已经进入切换或启动阶段")
		}
		for _, other := range w.Volumes {
			if other.NewPVCUID != "" || !oneOf(other.Phase, phasePrepared, phasePrecopyReady, phaseStopped, phaseCopying, phaseCopied, phaseVerified) {
				return errors.New("最终同步重试的同实例卷已经进入切换")
			}
		}
	}
	return nil
}
