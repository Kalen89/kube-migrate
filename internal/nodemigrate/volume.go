package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Kalen89/kube-migrate/internal/progress"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (e *Engine) RetainPV(ctx context.Context, expected *corev1.PersistentVolume) error {
	var current corev1.PersistentVolume
	if err := e.Client.Get(ctx, types.NamespacedName{Name: expected.Name}, &current); err != nil {
		return err
	}
	if current.UID != expected.UID {
		return errors.New("PV UID 改变，拒绝变更回收策略")
	}
	if current.Spec.PersistentVolumeReclaimPolicy == corev1.PersistentVolumeReclaimRetain {
		return nil
	}
	current.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	return e.Client.Update(ctx, &current)
}

func claimSpec(source *corev1.PersistentVolumeClaim, pv string) corev1.PersistentVolumeClaimSpec {
	return corev1.PersistentVolumeClaimSpec{AccessModes: append([]corev1.PersistentVolumeAccessMode(nil), source.Spec.AccessModes...),
		Resources: *source.Spec.Resources.DeepCopy(), StorageClassName: source.Spec.StorageClassName, VolumeMode: pointer(corev1.PersistentVolumeFilesystem), VolumeName: pv}
}

func (e *Engine) prepareVolume(ctx context.Context, w *Workload) error {
	v := w.Volume
	if v.Phase != phasePlanned && v.Phase != phasePreparing {
		return nil
	}
	if err := e.guard(ctx, true); err != nil {
		return err
	}
	if _, _, err := e.getWorkload(ctx, w, true); err != nil {
		return err
	}
	var original corev1.PersistentVolumeClaim
	if err := e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: v.PVC.Name}, &original); err != nil {
		return err
	}
	if original.UID != v.PVC.UID || original.Spec.VolumeName != v.PV.Name {
		return errors.New("源 PVC 绑定已改变")
	}
	v.Phase = phasePreparing
	if err := e.checkpoint(); err != nil {
		return err
	}
	if err := e.RetainPV(ctx, &v.PV); err != nil {
		return err
	}
	dest, err := e.prepareClaim(ctx, w)
	if err != nil {
		return err
	}
	key := client.ObjectKeyFromObject(dest)
	helper, err := e.bindingHelper(ctx, w)
	if err != nil {
		return err
	}
	if err = e.Wait(ctx, "目标 PVC Bound", func(ctx context.Context) (bool, error) {
		if err := e.Client.Get(ctx, key, dest); err != nil {
			return false, err
		}
		if dest.UID != v.TemporaryUID {
			return false, errors.New("目标 PVC UID 改变")
		}
		return dest.Status.Phase == corev1.ClaimBound, nil
	}); err != nil {
		return err
	}
	var pv corev1.PersistentVolume
	if err = e.Client.Get(ctx, types.NamespacedName{Name: dest.Spec.VolumeName}, &pv); err != nil {
		return err
	}
	if pv.Name == v.PV.Name || !pvOnNode(&pv, e.State.Target.Hostname) || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != dest.UID {
		return errors.New("目标 PV 节点或 claimRef 不匹配")
	}
	if _, err = e.State.TargetConfig.checkedPath(&pv); err != nil {
		return err
	}
	if err = e.RetainPV(ctx, &pv); err != nil {
		return err
	}
	v.TargetPV = pv.DeepCopy()
	e.logf("目标卷已绑定 pvc=%s/%s targetPVC=%s targetPV=%s node=%s reclaim=Retain", w.Namespace, v.PVC.Name, v.TemporaryPVC, pv.Name, e.State.Target.Name)
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "prepare-volume", Resource: workloadKey(w), Message: "目标临时卷已绑定，原卷保留", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name, "node": e.State.Target.Name}})
	if err = e.checkpoint(); err != nil {
		return err
	}
	if err = e.Client.Delete(ctx, helper, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &helper.UID}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err = e.Wait(ctx, "绑定助手退出", func(ctx context.Context) (bool, error) {
		var p corev1.Pod
		err := e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: helper.Name}, &p)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		return err
	}
	v.Phase = phasePrepared
	return e.checkpoint()
}

func (e *Engine) copyVolume(ctx context.Context, w *Workload) error {
	v := w.Volume
	if v.Phase != phaseStopped && v.Phase != phaseCopying && v.Phase != phaseCopied {
		if oneOf(v.Phase, phaseVerified, phaseSwitching, phaseSwitched, phaseStarting, phaseStarted) {
			e.ClearFastMeta(w)
		}
		return nil
	}
	defer func() {
		if v.Phase == phaseVerified {
			e.ClearFastMeta(w)
		}
	}()
	if err := e.guard(ctx, true); err != nil {
		return err
	}
	if err := e.instanceStopped(ctx, w); err != nil {
		return err
	}
	if err := e.ValidateBindings(ctx, w); err != nil {
		return err
	}
	if v.Phase != phaseCopying || !v.CopySucceeded {
		if err := e.checkVolumeMounts(ctx, w); err != nil {
			return err
		}
	}
	if v.FinalSyncRetry || (v.Phase == phaseCopied && retryMismatch(e.State, v)) {
		if err := e.retryFinalSync(ctx, w); err != nil {
			return err
		}
	}
	fast := verificationFast(e.State)
	if v.Phase != phaseCopied {
		copier := e.Copier
		if fast {
			plan, err := e.PrepareFastMetaFinalSync(ctx, w)
			if err != nil {
				return err
			}
			if plan != nil {
				if plan.AlreadyAligned {
					v.CopySucceeded = true
					v.Phase = phaseCopied
					if err := e.checkpoint(); err != nil {
						return err
					}
					return e.verifyVolume(ctx, w)
				}
				copier = e.NewManifestNativeCopier(plan.Exclude)
			}
		}
		v.Phase = phaseCopying
		if err := e.checkpoint(); err != nil {
			return err
		}
		if copier == nil {
			return errors.New("复制执行器未初始化")
		}
		if err := e.stage(ctx, "final-sync", workloadKey(w)+"/"+v.PVC.Name, func(ctx context.Context) error {
			if err := copier.Copy(ctx, e.State, w); err != nil {
				return err
			}
			if verificationFast(e.State) {
				e.logf("卷复制完成 pvc=%s/%s；等待助手释放后比对源目标卷结构", w.Namespace, v.PVC.Name)
			} else {
				e.logf("卷复制完成 pvc=%s/%s；等待助手释放后校验目标文件内容", w.Namespace, v.PVC.Name)
			}
			e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "final-sync", Resource: workloadKey(w), Message: "最终复制已完成；等待助手释放，随后校验数据", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name}})
			if err := e.instanceStopped(ctx, w); err != nil {
				return err
			}
			if err := e.Wait(ctx, "复制助手释放 PVC", func(ctx context.Context) (bool, error) {
				users, err := e.ClaimUsers(ctx, w.Namespace, v.PVC.Name, v.TemporaryPVC)
				return len(users) == 0, err
			}); err != nil {
				return err
			}
			if err := e.checkVolumeMounts(ctx, w); err != nil {
				// The copy may have reached a nested filesystem. Resume
				// with a new checksum copy once the mount check passes.
				v.CopySucceeded = false
				v.CopyRuntimeMillis, v.SourceDigest = nil, nil
				return err
			}
			return nil
		}); err != nil {
			return err
		}
		v.Phase = phaseCopied
		if err := e.checkpoint(); err != nil {
			return err
		}
	}
	return e.verifyVolume(ctx, w)
}

func (e *Engine) ValidateBindings(ctx context.Context, w *Workload) error {
	v := w.Volume
	if v.TargetPV == nil {
		return errors.New("复制前缺少已绑定的目标 PV")
	}
	for _, expected := range []struct {
		name string
		uid  types.UID
		pv   string
	}{
		{v.PVC.Name, v.PVC.UID, v.PV.Name}, {v.TemporaryPVC, v.TemporaryUID, v.TargetPV.Name},
	} {
		var claim corev1.PersistentVolumeClaim
		if err := e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: expected.name}, &claim); err != nil {
			return err
		}
		if claim.UID != expected.uid || claim.Spec.VolumeName != expected.pv || claim.Status.Phase != corev1.ClaimBound {
			return errors.New("复制前 PVC 绑定身份改变")
		}
		if w.Instance != nil && claim.DeletionTimestamp != nil {
			return fmt.Errorf("PVC %s/%s 正在删除，禁止复制或改绑", w.Namespace, claim.Name)
		}
		if expected.name == v.TemporaryPVC && claim.Labels[labelKey] != e.State.ID {
			return errors.New("复制目标 PVC 不属于本次迁移")
		}
		var pv corev1.PersistentVolume
		if err := e.Client.Get(ctx, types.NamespacedName{Name: expected.pv}, &pv); err != nil {
			return err
		}
		original := &v.PV
		if expected.name == v.TemporaryPVC {
			original = v.TargetPV
		}
		if pv.UID != original.UID || pv.Spec.ClaimRef == nil || pv.Spec.ClaimRef.UID != expected.uid || pv.Spec.ClaimRef.Namespace != w.Namespace || pv.Spec.ClaimRef.Name != expected.name {
			return errors.New("复制前 PV 身份或 claimRef 改变")
		}
		if w.Instance != nil {
			if err := checkRetainedPV(&pv, original); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *Engine) switchVolume(ctx context.Context, w *Workload) error {
	v := w.Volume
	if w.Instance != nil {
		for _, other := range w.Volumes {
			if !oneOf(other.Phase, phaseVerified, phaseSwitching, phaseSwitched) || !verifiedRecord(e.State, other) {
				return errors.New("同一实例的全部 PVC 必须校验成功后才允许任何改绑")
			}
		}
	}
	if v.Phase != phaseVerified && v.Phase != phaseSwitching {
		return nil
	}
	if err := e.guard(ctx, true); err != nil {
		return err
	}
	if err := e.instanceStopped(ctx, w); err != nil {
		return err
	}
	if err := e.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	if !verifiedRecord(e.State, v) {
		return errors.New("未保存数据校验结果")
	}
	if w.Instance != nil && v.Phase == phaseVerified {
		if err := e.ValidateBindings(ctx, w); err != nil {
			return err
		}
	}
	if v.Phase == phaseVerified {
		if err := e.checkVolumeMounts(ctx, w); err != nil {
			return err
		}
	}
	if _, err := e.bindingPV(ctx, &v.PV); err != nil {
		return err
	}
	target, err := e.bindingPV(ctx, v.TargetPV)
	if err != nil {
		return err
	}
	allowed := map[types.UID]bool{v.TemporaryUID: true}
	var currentClaim corev1.PersistentVolumeClaim
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: v.PVC.Name}, &currentClaim)
	if err == nil && currentClaim.Labels[labelKey] == e.State.ID && currentClaim.Spec.VolumeName == target.Name {
		allowed[currentClaim.UID] = true
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if ref := target.Spec.ClaimRef; ref != nil && (ref.Namespace != w.Namespace || !allowed[ref.UID]) {
		return errors.New("目标 PV 被其他 claim 占用，保留原 PVC")
	}
	v.Phase = phaseSwitching
	e.logf("切换 PVC 绑定 pvc=%s/%s sourcePV=%s targetPV=%s；保留原 PVC 名称与旧 PV 数据", w.Namespace, v.PVC.Name, v.PV.Name, v.TargetPV.Name)
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "switch-pvc", Resource: workloadKey(w), Message: "开始切换 PVC 绑定，保留原 PVC 名称与旧 PV 数据", Fields: map[string]string{"pvc": w.Namespace + "/" + v.PVC.Name}})
	if err := e.checkpoint(); err != nil {
		return err
	}
	var temporary corev1.PersistentVolumeClaim
	err = e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: v.TemporaryPVC}, &temporary)
	if err == nil {
		if temporary.UID != v.TemporaryUID || temporary.Labels[labelKey] != e.State.ID || temporary.Spec.VolumeName != v.TargetPV.Name {
			return errors.New("临时 PVC 身份改变")
		}
		currentTarget, err := e.bindingPV(ctx, v.TargetPV)
		if err != nil {
			return err
		}
		if ref := currentTarget.Spec.ClaimRef; ref == nil || ref.UID != temporary.UID || ref.Namespace != temporary.Namespace || ref.Name != temporary.Name {
			return errors.New("目标 PV 不再绑定临时 PVC，保留原 PVC")
		}
		if err = e.DeletePVC(ctx, &temporary); err != nil {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if err = e.bindClaim(ctx, w, v.TargetPV); err != nil {
		return err
	}
	v.Phase = phaseSwitched
	return e.checkpoint()
}

func (e *Engine) DeletePVC(ctx context.Context, claim *corev1.PersistentVolumeClaim) error {
	if err := e.Client.Delete(ctx, claim, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &claim.UID}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return e.Wait(ctx, "PVC 正常删除", func(ctx context.Context) (bool, error) {
		var current corev1.PersistentVolumeClaim
		err := e.Client.Get(ctx, client.ObjectKeyFromObject(claim), &current)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if current.UID != claim.UID {
			return false, errors.New("PVC 名称已被其他对象使用")
		}
		return false, nil
	})
}

func (e *Engine) bindClaim(ctx context.Context, w *Workload, desired *corev1.PersistentVolume) error {
	return e.bindClaimOnPV(ctx, w, desired, false)
}

func (e *Engine) bindClaimOnPV(ctx context.Context, w *Workload, desired *corev1.PersistentVolume, requireReservation bool) error {
	v := w.Volume
	var current corev1.PersistentVolumeClaim
	key := types.NamespacedName{Namespace: w.Namespace, Name: v.PVC.Name}
	err := e.Client.Get(ctx, key, &current)
	if requireReservation {
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		var replacementUID types.UID
		if err == nil && current.UID != v.PVC.UID {
			replacementUID = current.UID
		}
		if _, err := e.reservedClaimPV(ctx, desired, key, replacementUID); err != nil {
			return err
		}
	}
	if err == nil && current.UID == v.PVC.UID && desired.Name == v.PV.Name {
		return nil
	}
	if err == nil && current.UID == v.PVC.UID {
		if w.Instance != nil {
			source, err := e.bindingPV(ctx, &v.PV)
			if err != nil {
				return err
			}
			if ref := source.Spec.ClaimRef; current.Spec.VolumeName != source.Name || ref == nil || ref.UID != current.UID || ref.Namespace != current.Namespace || ref.Name != current.Name {
				return errors.New("源 PVC 的绑定身份改变，禁止删除")
			}
			target, err := e.bindingPV(ctx, desired)
			if err != nil {
				return err
			}
			if ref := target.Spec.ClaimRef; ref != nil && (ref.UID != v.TemporaryUID || ref.Namespace != w.Namespace || ref.Name != v.TemporaryPVC) {
				return errors.New("目标 PV 被其他 claim 占用，保留原 PVC")
			}
		}
		if err = e.DeletePVC(ctx, &current); err != nil {
			return err
		}
		err = apierrors.NewNotFound(corev1.Resource("persistentvolumeclaims"), key.Name)
	}
	if apierrors.IsNotFound(err) {
		labels := make(map[string]string)
		for k, value := range v.PVC.Labels {
			labels[k] = value
		}
		labels[labelKey] = e.State.ID
		annotations := make(map[string]string)
		for k, value := range v.PVC.Annotations {
			if !strings.HasPrefix(k, "pv.kubernetes.io/") && !strings.HasPrefix(k, "volume.kubernetes.io/") && k != "kubectl.kubernetes.io/last-applied-configuration" {
				annotations[k] = value
			}
		}
		current = corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: labels, Annotations: annotations, OwnerReferences: append([]metav1.OwnerReference(nil), v.PVC.OwnerReferences...)}, Spec: claimSpec(&v.PVC, desired.Name)}
		if err = e.Client.Create(ctx, &current); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if current.Spec.VolumeName != desired.Name || current.Labels[labelKey] != e.State.ID {
		return errors.New("同名 PVC 不属于本次切换或绑定到其他 PV")
	}
	if v.NewPVCUID != "" && current.UID != v.NewPVCUID {
		return errors.New("重建 PVC UID 改变")
	}
	v.NewPVCUID = current.UID
	if err = e.checkpoint(); err != nil {
		return err
	}
	var pv *corev1.PersistentVolume
	if requireReservation {
		pv, err = e.reservedClaimPV(ctx, desired, key, current.UID)
	} else {
		pv, err = e.bindingPV(ctx, desired)
	}
	if err != nil {
		return err
	}
	if !requireReservation {
		if ref := pv.Spec.ClaimRef; ref != nil {
			allowed := ref.Namespace == w.Namespace && (ref.UID == v.PVC.UID || ref.UID == v.TemporaryUID || ref.UID == current.UID)
			if !allowed {
				return errors.New("PV 已被其他 PVC 占用，拒绝覆盖 claimRef")
			}
		}
	}
	if !requireReservation || pv.Spec.ClaimRef.UID != current.UID {
		pv.Spec.ClaimRef = &corev1.ObjectReference{APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: w.Namespace, Name: current.Name, UID: current.UID}
		if err := e.Client.Update(ctx, pv); err != nil {
			return err
		}
	}
	return e.Wait(ctx, "原名称 PVC 绑定新 PV", func(ctx context.Context) (bool, error) {
		var c corev1.PersistentVolumeClaim
		if err := e.Client.Get(ctx, key, &c); err != nil {
			return false, err
		}
		if c.UID != current.UID || c.Spec.VolumeName != desired.Name {
			return false, fmt.Errorf("PVC 绑定身份改变")
		}
		return c.Status.Phase == corev1.ClaimBound, nil
	})
}

func (e *Engine) bindingPV(ctx context.Context, desired *corev1.PersistentVolume) (*corev1.PersistentVolume, error) {
	var pv corev1.PersistentVolume
	if err := e.Client.Get(ctx, types.NamespacedName{Name: desired.Name}, &pv); err != nil {
		return nil, err
	}
	if err := checkRetainedPV(&pv, desired); err != nil {
		return nil, err
	}
	return &pv, nil
}

func checkRetainedPV(current, expected *corev1.PersistentVolume) error {
	if !equality.Semantic.DeepEqual(current.Spec.PersistentVolumeSource, expected.Spec.PersistentVolumeSource) || !equality.Semantic.DeepEqual(current.Spec.NodeAffinity, expected.Spec.NodeAffinity) {
		return fmt.Errorf("PV %s 存储路径或节点亲和性改变，拒绝访问", expected.Name)
	}
	if current.UID != expected.UID || current.DeletionTimestamp != nil ||
		current.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		return fmt.Errorf("PV %s 身份或 Retain 策略改变，或正在删除", expected.Name)
	}
	return nil
}

func (e *Engine) reservedClaimPV(ctx context.Context, desired *corev1.PersistentVolume, key types.NamespacedName, replacementUID types.UID) (*corev1.PersistentVolume, error) {
	pv, err := e.bindingPV(ctx, desired)
	if err != nil {
		return nil, err
	}
	ref := pv.Spec.ClaimRef
	if pv.DeletionTimestamp != nil || ref == nil || ref.Namespace != key.Namespace || ref.Name != key.Name ||
		(ref.UID != "" && ref.UID != replacementUID) {
		return nil, errors.New("目标 PV 未为原名 PVC 预留，或预留已改变")
	}
	capacity := pv.Spec.Capacity[corev1.ResourceStorage]
	if pv.Spec.StorageClassName != desired.Spec.StorageClassName || capacity.Cmp(desired.Spec.Capacity[corev1.ResourceStorage]) < 0 {
		return nil, errors.New("目标 PV 的 StorageClass 改变或容量缩小")
	}
	return pv, nil
}

func (e *Engine) bindingHelper(ctx context.Context, w *Workload) (*corev1.Pod, error) {
	v := w.Volume
	helperName := "bind-" + v.TemporaryPVC
	var helper corev1.Pod
	err := e.Client.Get(ctx, types.NamespacedName{Namespace: w.Namespace, Name: helperName}, &helper)
	if apierrors.IsNotFound(err) {
		secrets, secretErr := e.PullSecrets(ctx, w.Namespace, &w.Template.Spec, e.State.Options.HelperPullSecret)
		if secretErr != nil {
			return nil, secretErr
		}
		helper = corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: helperName, Namespace: w.Namespace, Labels: map[string]string{labelKey: e.State.ID}},
			Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, TerminationGracePeriodSeconds: pointer(int64(0)), AutomountServiceAccountToken: pointer(false),
				NodeSelector: map[string]string{hostnameLabel: e.State.Target.Hostname}, Tolerations: helperTolerations(e.State.TargetTaints), ImagePullSecrets: secrets,
				Containers: []corev1.Container{{Name: "bind", Image: e.State.Options.HelperImage, Resources: serviceResourceFor("helper", e.State.Options.HelperResources), Command: []string{"sleep", "86400"},
					VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}}},
				Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: v.TemporaryPVC}}}}}}
		if err = e.Client.Create(ctx, &helper); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if helper.Labels[labelKey] != e.State.ID || helper.Spec.NodeSelector[hostnameLabel] != e.State.Target.Hostname {
		return nil, errors.New("绑定助手不属于本次迁移")
	}
	if !safeHelperVolumes(&helper, v.TemporaryPVC) {
		return nil, errors.New("绑定助手 PVC 配置漂移")
	}
	return &helper, nil
}

func (e *Engine) prepareClaim(ctx context.Context, w *Workload) (*corev1.PersistentVolumeClaim, error) {
	v := w.Volume
	var dest corev1.PersistentVolumeClaim
	key := types.NamespacedName{Namespace: w.Namespace, Name: v.TemporaryPVC}
	err := e.Client.Get(ctx, key, &dest)
	if apierrors.IsNotFound(err) {
		dest = corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: map[string]string{labelKey: e.State.ID}}, Spec: claimSpec(&v.PVC, "")}
		if err = e.Client.Create(ctx, &dest); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if dest.Labels[labelKey] != e.State.ID {
		return nil, errors.New("临时 PVC 不属于本次迁移")
	}
	if v.TemporaryUID != "" && dest.UID != v.TemporaryUID {
		return nil, errors.New("临时 PVC UID 改变")
	}
	v.TemporaryUID = dest.UID
	if err = e.checkpoint(); err != nil {
		return nil, err
	}
	return &dest, nil
}
