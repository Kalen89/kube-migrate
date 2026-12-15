package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

// AutoVerificationMode uses the requested PVC capacity known at plan time.
func AutoVerificationMode(total resource.Quantity) string {
	if total.Sign() >= 0 && total.Cmp(resource.MustParse("10Gi")) <= 0 {
		return "strict"
	}
	return "fast"
}

func verificationFast(s *State) bool { return s.Options.VerificationMode == "fast" }

func verifiedRecord(s *State, v *Volume) bool {
	return v.Verified(s.Options.VerificationMode)
}

// Verified requires matching evidence for the exact verification mode in the plan.
func (v *Volume) Verified(mode string) bool {
	if !oneOf(mode, "strict", "fast") {
		return false
	}
	source, target := v.verificationDigests(mode)
	return validDigest(source) && validDigest(target) && *source == *target
}

// retryMismatch 报告已保存的校验记录是否证明目标落后于源，可重试最终同步。
func retryMismatch(s *State, v *Volume) bool {
	source, target := v.verificationDigests(s.Options.VerificationMode)
	return validDigest(source) && validDigest(target) && *source != *target
}

func (v *Volume) verificationDigests(mode string) (*Digest, *Digest) {
	if mode == "fast" {
		return v.SourceTree, v.TargetTree
	}
	return v.SourceDigest, v.TargetDigest
}

func resolveVerificationMode(s *State) string {
	var total resource.Quantity
	for _, w := range s.Workloads {
		for _, v := range workloadVolumes(w) {
			total.Add(*v.PVC.Spec.Resources.Requests.Storage())
		}
	}
	return AutoVerificationMode(total)
}

// VerifyPair joins both read-only scans before updating the volume. A failed
// scan cannot leave a partial pair for a later switch to consume.
func (v *Volume) VerifyPair(ctx context.Context, mode string, scan func(context.Context, string, string) (*filesystem.Summary, error)) error {
	scanMode := "digest"
	if mode == "fast" {
		scanMode = "tree"
	} else if mode != "strict" {
		return errors.New("未知的卷校验档位")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var pair [2]*Digest
	var errs [2]error
	var group sync.WaitGroup
	for i, side := range []string{"source", "target"} {
		group.Go(func() {
			summary, err := scan(ctx, side, scanMode)
			if err == nil && (summary == nil || summary.Version != filesystem.Version || !validDigest(&summary.Digest)) {
				err = errors.New("卷校验摘要缺失或格式无效")
			}
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", side, err)
				cancel()
				return
			}
			pair[i] = &summary.Digest
		})
	}
	group.Wait()
	if err := errors.Join(errs[:]...); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if mode == "fast" {
		v.SourceTree, v.TargetTree = pair[0], pair[1]
		if *pair[0] != *pair[1] {
			return errors.New("源/目标卷结构不一致，禁止切换")
		}
	} else {
		v.SourceDigest, v.TargetDigest = pair[0], pair[1]
		if *pair[0] != *pair[1] {
			return errors.New("源/目标文件摘要不一致，禁止切换")
		}
	}
	return nil
}

func (e *Engine) verifyVolume(ctx context.Context, w *Workload) error {
	v := w.Volume
	source, err := volumePath(&v.PV)
	if err != nil {
		return err
	}
	target, err := volumePath(v.TargetPV)
	if err != nil {
		return err
	}
	if err := e.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	stage, message := "parallel-digests", "源目标完整内容摘要一致"
	if verificationFast(e.State) {
		stage, message = "verify-tree", "源目标结构元数据一致"
	}
	if err := e.stage(ctx, stage, workloadKey(w)+"/"+v.PVC.Name, func(ctx context.Context) error {
		err := v.VerifyPair(ctx, e.State.Options.VerificationMode, func(ctx context.Context, side, mode string) (*filesystem.Summary, error) {
			host, path := e.State.SourceConfig, source
			if side == "target" {
				host, path = e.State.TargetConfig, target
			}
			if mode == "tree" {
				return e.filesystem(ctx, host, path, mode)
			}
			return e.scanVolumeDigest(ctx, w, host, path, stage, side)
		})
		if err != nil {
			v.FinalSyncRetry = retryMismatch(e.State, v)
			return err
		}
		d, _ := v.verificationDigests(e.State.Options.VerificationMode)
		e.logf("%s pvc=%s/%s bytes=%d entries=%d sha256=%s", message, w.Namespace, v.PVC.Name, d.Bytes, d.Entries, d.SHA256)
		e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: stage, Resource: workloadKey(w), Message: message, Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name, "bytes": strconv.FormatUint(d.Bytes, 10), "entries": strconv.FormatUint(d.Entries, 10)}})
		return nil
	}); err != nil {
		return err
	}
	v.Phase = phaseVerified
	return e.checkpoint()
}
