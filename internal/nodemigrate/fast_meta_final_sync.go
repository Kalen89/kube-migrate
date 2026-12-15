package nodemigrate

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

func fastMetaKey(w *Workload) string { return w.Namespace + "/" + w.Volume.PVC.Name }

func (e *Engine) fastMetaPath(w *Workload) string {
	path := e.State.Options.StatePath
	if path == "" {
		return ""
	}
	hash := sha256.Sum256([]byte(fastMetaKey(w)))
	return fmt.Sprintf("%s.fast-meta.%x.gz", path, hash[:8])
}

// ClearFastMeta discards the online copy evidence for this volume.
func (e *Engine) ClearFastMeta(w *Workload) {
	e.fastMetaMu.Lock()
	delete(e.fastMetaClean, fastMetaKey(w))
	e.fastMetaMu.Unlock()
	if path := e.fastMetaPath(w); path != "" {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			e.logf("清理预同步元数据旁路文件失败 pvc=%s: %v", fastMetaKey(w), err)
		}
	}
}

func (e *Engine) loadFastMeta(w *Workload) *filesystem.CleanMetaSet {
	e.fastMetaMu.Lock()
	artifact := e.fastMetaClean[fastMetaKey(w)]
	e.fastMetaMu.Unlock()
	path := e.fastMetaPath(w)
	if artifact == nil && path != "" {
		var err error
		artifact, err = filesystem.LoadCleanMetaArtifact(path)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				_ = os.Remove(path)
			}
			return nil
		}
	}
	if artifact == nil {
		return nil
	}
	v := w.Volume
	if artifact.Clean == nil || artifact.OperationID != e.State.ID || artifact.Namespace != w.Namespace ||
		artifact.PVCName != v.PVC.Name || artifact.PVCUID != string(v.PVC.UID) || artifact.SourcePVUID != string(v.PV.UID) ||
		v.TargetPV == nil || artifact.TargetPVUID != string(v.TargetPV.UID) {
		e.fastMetaMu.Lock()
		delete(e.fastMetaClean, fastMetaKey(w))
		e.fastMetaMu.Unlock()
		if path != "" {
			_ = os.Remove(path)
		}
		return nil
	}
	e.cacheFastMeta(w, artifact)
	return artifact.Clean
}

func (e *Engine) cacheFastMeta(w *Workload, artifact *filesystem.CleanMetaArtifact) {
	e.fastMetaMu.Lock()
	defer e.fastMetaMu.Unlock()
	if e.fastMetaClean == nil {
		e.fastMetaClean = make(map[string]*filesystem.CleanMetaArtifact)
	}
	e.fastMetaClean[fastMetaKey(w)] = artifact
}

func (e *Engine) fastMetaFallback(w *Workload, stage, reason string) {
	e.logf("快速元数据守卫回退至整卷 checksum pvc=%s reason=%s", fastMetaKey(w), reason)
	e.observe(progress.Event{Level: progress.Warn, Kind: "message", Stage: stage, Resource: workloadKey(w),
		Message: "快速元数据守卫回退至整卷 checksum",
		Fields:  map[string]string{"pvc": fastMetaKey(w), "reason": reason}})
}

func (e *Engine) scanPrecopyMeta(ctx context.Context, w *Workload, when string) string {
	const stage = "online-precopy"
	v := w.Volume
	if v.SourceEntries != nil && *v.SourceEntries > filesystem.ManifestEntryLimit {
		e.fastMetaFallback(w, stage, fmt.Sprintf("源卷条目数 %d 超过清单预算", *v.SourceEntries))
		return ""
	}
	timeout := e.State.Options.CopyTimeout
	if timeout <= 0 {
		timeout = 12 * time.Hour
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var output string
	var err error
	if e.MetaManifestReader != nil {
		output, err = e.MetaManifestReader(ctx, w, "source", "meta-manifest")
	} else {
		var path string
		path, err = volumePath(&v.PV)
		if err == nil {
			output, err = e.readVolumeManifest(ctx, w, e.State.SourceConfig, path, stage, "source", "meta-manifest")
		}
	}
	if err != nil {
		e.fastMetaFallback(w, stage, fmt.Sprintf("%s采集源卷清单失败: %v", when, err))
		return ""
	}
	if output == "" {
		e.fastMetaFallback(w, stage, when+"mover 返回空清单")
	}
	return output
}

func (e *Engine) preparePrecopyMeta(ctx context.Context, w *Workload) (Copier, *filesystem.CleanMetaSet, string) {
	copier := e.Copier
	v, o := w.Volume, e.State.Options
	if _, native := copier.(*nativeCopier); !native || !verificationFast(e.State) || !o.Precopy || (e.MetaManifestReader == nil && e.Hosts == nil) {
		return copier, nil, ""
	}
	// A resumed attempt may already have copied data with different filters.
	if !v.Precopy.RoundStartedAt.IsZero() || v.CopyAttempt != nil || v.CopyCleanup != nil || v.CopySucceeded {
		return copier, nil, ""
	}
	if len(v.Precopy.Rounds) == 0 {
		return copier, nil, e.scanPrecopyMeta(ctx, w, "首轮预同步前")
	}
	clean := e.loadFastMeta(w)
	if clean == nil {
		return copier, nil, ""
	}
	before := e.scanPrecopyMeta(ctx, w, "预同步前")
	if before == "" {
		return copier, nil, ""
	}
	exclude, err := filesystem.PlanOnlineMetaExclusions(ctx, clean, strings.NewReader(before))
	if err != nil {
		e.ClearFastMeta(w)
		e.fastMetaFallback(w, "online-precopy", err.Error())
		return copier, nil, ""
	}
	return e.NewManifestNativeCopier(exclude), clean, before
}

func (e *Engine) recordFastMeta(ctx context.Context, w *Workload, existing *filesystem.CleanMetaSet, srcBefore string) {
	srcAfter := e.scanPrecopyMeta(ctx, w, "预同步后")
	if srcAfter == "" {
		return
	}
	const stage = "online-precopy"
	clean, err := filesystem.MergeCleanMetaSet(ctx, existing, strings.NewReader(srcBefore), strings.NewReader(srcAfter), 0)
	if err != nil {
		e.ClearFastMeta(w)
		e.fastMetaFallback(w, stage, err.Error())
		return
	}
	v := w.Volume
	if v.PVC.UID == "" || v.PV.UID == "" || v.TargetPV == nil || v.TargetPV.UID == "" {
		e.fastMetaFallback(w, stage, "预同步卷身份缺失")
		return
	}
	artifact := &filesystem.CleanMetaArtifact{
		Version: filesystem.MetaManifestVersion, OperationID: e.State.ID,
		Namespace: w.Namespace, PVCName: v.PVC.Name, PVCUID: string(v.PVC.UID),
		SourcePVUID: string(v.PV.UID), TargetPVUID: string(v.TargetPV.UID), Clean: clean,
	}
	e.cacheFastMeta(w, artifact)
	if path := e.fastMetaPath(w); path != "" {
		if err := filesystem.SaveCleanMetaArtifact(path, *artifact); err != nil {
			e.logf("保存预同步元数据旁路文件失败 pvc=%s: %v", fastMetaKey(w), err)
			e.observe(progress.Event{Level: progress.Warn, Kind: "message", Stage: stage, Resource: workloadKey(w),
				Message: "保存预同步元数据旁路文件失败",
				Fields:  map[string]string{"pvc": fastMetaKey(w), "reason": err.Error()}})
		}
	}
	e.logf("预同步元数据守卫已记录未变文件 pvc=%s cleanFiles=%d cleanBytes=%d", fastMetaKey(w), len(clean.Entries), clean.Bytes)
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: stage, Resource: workloadKey(w),
		Message: "预同步元数据守卫已记录未变文件",
		Fields: map[string]string{"pvc": fastMetaKey(w),
			"cleanFiles": strconv.Itoa(len(clean.Entries)), "cleanBytes": strconv.FormatUint(clean.Bytes, 10)}})
}

// PrepareFastMetaFinalSync plans exclusions for the stopped-volume copy.
// Callers using MetaManifestReader must verify that the workload is stopped
// and the PVCs are unmounted before and after this call.
func (e *Engine) PrepareFastMetaFinalSync(ctx context.Context, w *Workload) (*filesystem.FastFinalSyncPlan, error) {
	const stage = "manifest-diff"
	v := w.Volume
	_, native := e.Copier.(*nativeCopier)
	readyForFinalSync := v.Phase == phaseStopped || (e.MetaManifestReader != nil && v.Phase == phasePrecopyReady)
	var reason string
	switch {
	case !readyForFinalSync || v.CopyAttempt != nil || v.CopyCleanup != nil || v.CopySucceeded || v.FinalSyncRetry:
		reason = "卷已开始最终复制、清理或重试"
	case v.Precopy == nil || !v.Precopy.Ready || v.PrecopySkipped:
		reason = "卷未完成在线预同步"
	case !native:
		reason = "当前复制执行器不支持清单排除"
	}
	if reason != "" {
		e.fastMetaFallback(w, stage, reason)
		return nil, nil
	}
	clean := e.loadFastMeta(w)
	if clean == nil {
		e.fastMetaFallback(w, stage, "缺少有效的预同步元数据证据")
		return nil, nil
	}
	var source, target string
	if e.MetaManifestReader == nil {
		if err := e.RequireUnmounted(ctx, w); err != nil {
			return nil, err
		}
		var err error
		source, err = volumePath(&v.PV)
		if err != nil {
			return nil, err
		}
		target, err = volumePath(v.TargetPV)
		if err != nil {
			return nil, err
		}
	}
	var plan filesystem.FastFinalSyncPlan
	var metadataErr error
	if err := e.stage(ctx, stage, workloadKey(w)+"/"+v.PVC.Name, func(ctx context.Context) error {
		src, dst, err := e.readFinalManifests(ctx, w, source, target, stage, "final-meta-manifest")
		if err == nil {
			plan, err = filesystem.PlanFastFinalSync(ctx, clean, strings.NewReader(src), strings.NewReader(dst))
		}
		metadataErr = err
		return ctx.Err()
	}); err != nil {
		return nil, err
	}
	// Recheck the cutover preconditions after the scans, even on fallback.
	if e.MetaManifestReader == nil || e.State.Source.Name != "" || e.State.Target.Name != "" {
		if err := e.guard(ctx, true); err != nil {
			return nil, err
		}
	}
	if e.MetaManifestReader == nil {
		if err := e.instanceStopped(ctx, w); err != nil {
			return nil, err
		}
	}
	if err := e.ValidateBindings(ctx, w); err != nil {
		return nil, err
	}
	if e.MetaManifestReader == nil {
		if err := e.RequireUnmounted(ctx, w); err != nil {
			return nil, err
		}
	}
	if metadataErr != nil {
		e.fastMetaFallback(w, stage, metadataErr.Error())
		return nil, nil
	}
	message := "快速元数据守卫已生成最终同步清单"
	if plan.AlreadyAligned {
		message = "快速元数据守卫确认双端已对齐，跳过最终 rsync"
	}
	e.logf("%s pvc=%s excludedFiles=%d excludedBytes=%d dirtyFiles=%d dirtyBytes=%d alreadyAligned=%t",
		message, fastMetaKey(w), plan.ExcludedFiles, plan.ExcludedBytes, plan.DirtyFiles, plan.DirtyBytes, plan.AlreadyAligned)
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: stage, Resource: workloadKey(w), Message: message,
		Fields: map[string]string{
			"pvc": fastMetaKey(w), "excludedFiles": strconv.Itoa(plan.ExcludedFiles),
			"excludedBytes": strconv.FormatUint(plan.ExcludedBytes, 10), "dirtyFiles": strconv.Itoa(plan.DirtyFiles),
			"dirtyBytes": strconv.FormatUint(plan.DirtyBytes, 10), "alreadyAligned": strconv.FormatBool(plan.AlreadyAligned),
		}})
	if !plan.AlreadyAligned && len(plan.Exclude) == 0 {
		e.fastMetaFallback(w, stage, "没有可用的排除规则")
		return nil, nil
	}
	return &plan, nil
}
