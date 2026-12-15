package storagemigrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

const (
	provisionedBy = "pv.kubernetes.io/provisioned-by"
	hostnameLabel = "kubernetes.io/hostname"
)

func (r *storageRunner) prepareStorage(ctx context.Context) error {
	obj, err := r.liveStorageController(ctx)
	if err != nil {
		return err
	}
	if err := r.checkSourceInventory(ctx, obj, true); err != nil {
		return err
	}
	if err := r.state.assertExclusive(ctx, r.Engine, obj); err != nil {
		return err
	}
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		if err := r.checkStorageSource(ctx, v); err != nil {
			return err
		}
		if err := r.prepareStorageVolume(ctx, v); err != nil {
			return fmt.Errorf("准备 PVC %s: %w", v.PVC.Name, err)
		}
	}
	return nil
}

func (r *storageRunner) liveStorageController(ctx context.Context) (client.Object, error) {
	obj, err := r.getController(ctx)
	if err != nil {
		return nil, err
	}
	if obj.GetUID() != r.original.GetUID() || !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.original)) {
		return nil, errors.New("工作负载已改变，请重新生成计划")
	}
	if err := validateStorageController(obj); err != nil {
		return nil, err
	}
	if err := ensureNoStorageHPA(ctx, r.Client, r.state.Selection); err != nil {
		return nil, err
	}
	return obj, nil
}

func (r *storageRunner) checkSourceInventory(ctx context.Context, obj client.Object, live bool) error {
	claims, pods, err := r.state.sourceClaims(ctx, r.Engine, obj, live)
	if err != nil {
		return err
	}
	if live && len(r.state.Templates) != 0 {
		if err := validateStatefulRecreation(obj.(*appsv1.StatefulSet), pods); err != nil {
			return err
		}
		if err := r.protectStatefulClaims(ctx, obj.GetUID()); err != nil {
			return err
		}
	}
	planned := make(map[string]*StorageVolume, len(r.state.Volumes))
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		planned[v.PVC.Name] = v
	}
	for _, claim := range claims {
		v, ok := planned[claim.Name]
		if !ok || v.PVC.UID != claim.UID {
			if live {
				return fmt.Errorf("源 PVC %s 未列入计划或已被替换，请重新生成计划", claim.Name)
			}
			return fmt.Errorf("停写后发现源 PVC %s 未列入计划或已被替换，需核对当前绑定和源数据", claim.Name)
		}
		if live && !slices.Equal(v.Nodes, workloadClaimNodes(pods, claim.Name)) {
			return fmt.Errorf("源 PVC %s 的消费者节点已改变，请重新核对计划", claim.Name)
		}
		delete(planned, claim.Name)
	}
	if live && len(planned) != 0 {
		return errors.New("计划中的源 PVC 已消失或不再属于工作负载，请重新生成计划")
	}
	return nil
}

func (r *storageRunner) checkStorageSource(ctx context.Context, v *StorageVolume) error {
	var claim corev1.PersistentVolumeClaim
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim); err != nil {
		return err
	}
	if claim.UID != v.PVC.UID || claim.Spec.VolumeName != v.PV.Name || !equality.Semantic.DeepEqual(claim.Spec, v.PVC.Spec) {
		return fmt.Errorf("源 PVC %s 身份或规格改变", v.PVC.Name)
	}
	pv, err := storageVolumeSource(ctx, r.Client, &claim, r.state.Selection.From)
	if err != nil {
		return err
	}
	if pv.UID != v.PV.UID {
		return fmt.Errorf("源 PV %s 身份改变", v.PV.Name)
	}
	return nil
}

func (r *storageRunner) volumeWorkload(v *StorageVolume) *nodemigrate.Workload {
	workload := r.state.workload(r.original)
	workload.Volume = &v.Volume
	return workload
}

func (r *storageRunner) prepareClaim(ctx context.Context, v *StorageVolume) (*corev1.PersistentVolumeClaim, error) {
	var claim corev1.PersistentVolumeClaim
	key := client.ObjectKey{Namespace: v.PVC.Namespace, Name: v.TemporaryPVC}
	err := r.Client.Get(ctx, key, &claim)
	if apierrors.IsNotFound(err) && v.TemporaryUID == "" {
		claim = corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, Labels: map[string]string{labelKey: r.state.ID}},
			Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: &r.state.Selection.To,
				Resources: r.state.Selection.targetResources(v.PVC.Spec.Resources), AccessModes: slices.Clone(v.PVC.Spec.AccessModes),
				VolumeMode: pointer(corev1.PersistentVolumeFilesystem)}}
		if err := r.Client.Create(ctx, &claim); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if claim.UID == "" || (v.TemporaryUID != "" && claim.UID != v.TemporaryUID) ||
		claim.Labels[labelKey] != r.state.ID || !claimInClass(&claim, r.state.Selection.To) || claim.DeletionTimestamp != nil {
		return nil, errors.New("临时 PVC 不属于本次迁移或身份已改变")
	}
	if err := r.checkTargetRequest(&claim); err != nil {
		return nil, err
	}
	if v.TemporaryUID != claim.UID {
		v.TemporaryUID = claim.UID
		if err := r.state.save(); err != nil {
			return nil, err
		}
	}
	return &claim, nil
}

func (r *storageRunner) checkTargetRequest(claim *corev1.PersistentVolumeClaim) error {
	expected := r.state.Selection.TargetSize
	if expected == nil {
		return nil
	}
	request := claim.Spec.Resources.Requests.Storage()
	if request.Cmp(*expected) != 0 {
		return fmt.Errorf("目标 PVC %s 请求的容量 %s 与计划 %s 不符", claim.Name, request.String(), expected.String())
	}
	return nil
}

func (r *storageRunner) checkTargetCapacity(pv *corev1.PersistentVolume) error {
	expected := r.state.Selection.TargetSize
	if expected == nil {
		return nil
	}
	capacity := pv.Spec.Capacity.Storage()
	if capacity.Cmp(*expected) < 0 {
		return fmt.Errorf("目标 PV %s 容量 %s 小于请求的 %s", pv.Name, capacity.String(), expected.String())
	}
	return nil
}

func (r *storageRunner) checkPreparedSize(ctx context.Context, v *StorageVolume) error {
	if r.state.Selection.TargetSize == nil {
		return nil
	}
	if v.TargetPV == nil {
		return fmt.Errorf("PVC %s 尚未供给目标卷", v.PVC.Name)
	}
	var claim corev1.PersistentVolumeClaim
	key := client.ObjectKey{Namespace: v.PVC.Namespace, Name: v.TemporaryPVC}
	if err := r.Client.Get(ctx, key, &claim); err != nil {
		return err
	}
	if claim.UID != v.TemporaryUID || claim.DeletionTimestamp != nil || claim.Status.Phase != corev1.ClaimBound ||
		claim.Spec.VolumeName != v.TargetPV.Name || !claimInClass(&claim, r.state.Selection.To) {
		return fmt.Errorf("目标 PVC %s 的身份、存储类或绑定与计划不符", claim.Name)
	}
	if err := r.checkTargetRequest(&claim); err != nil {
		return err
	}
	var pv corev1.PersistentVolume
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(v.TargetPV), &pv); err != nil {
		return err
	}
	if pv.UID != v.TargetPV.UID || pv.DeletionTimestamp != nil || !storageClaimRef(&pv, &claim) {
		return fmt.Errorf("目标 PV %s 的身份或绑定与计划不符", pv.Name)
	}
	return r.checkTargetCapacity(&pv)
}

func (r *storageRunner) storageBindingPod(ctx context.Context, v *StorageVolume) (*corev1.Pod, error) {
	key := client.ObjectKey{Namespace: v.PVC.Namespace, Name: "bind-" + v.TemporaryPVC}
	template := storageTemplate(r.original).Spec
	selector := maps.Clone(template.NodeSelector)
	var affinity *corev1.Affinity
	if template.Affinity != nil && template.Affinity.NodeAffinity != nil {
		affinity = &corev1.Affinity{NodeAffinity: template.Affinity.NodeAffinity.DeepCopy()}
	}
	nodeName := template.NodeName
	if len(v.Nodes) == 1 {
		if nodeName != "" && nodeName != v.Nodes[0] {
			return nil, errors.New("计划中的 PVC 节点与工作负载 nodeName 不一致")
		}
		nodeName = v.Nodes[0]
	}
	if nodeName != "" {
		var node corev1.Node
		if err := r.Client.Get(ctx, client.ObjectKey{Name: nodeName}, &node); err != nil {
			return nil, err
		}
		label := node.Labels[hostnameLabel]
		if label == "" || (selector[hostnameLabel] != "" && selector[hostnameLabel] != label) {
			return nil, errors.New("原 PVC 使用节点不符合工作负载的 hostname 约束")
		}
		if selector == nil {
			selector = map[string]string{}
		}
		selector[hostnameLabel] = label
	}
	var pod corev1.Pod
	err := r.Client.Get(ctx, key, &pod)
	if apierrors.IsNotFound(err) {
		secrets, err := r.PullSecrets(ctx, key.Namespace, &template, r.State.Options.HelperPullSecret)
		if err != nil {
			return nil, err
		}
		pod = corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: map[string]string{labelKey: r.state.ID}},
			Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: pointer(false),
				TerminationGracePeriodSeconds: pointer(int64(0)), NodeSelector: selector, Affinity: affinity,
				Tolerations: template.Tolerations, ImagePullSecrets: secrets,
				Containers: []corev1.Container{{Name: "bind", Image: r.State.Options.HelperImage, Command: []string{"sleep", "86400"},
					Resources:    nodemigrate.DefaultServiceResources(),
					VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: "/data"}}}},
				Volumes: []corev1.Volume{{Name: "data", VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: v.TemporaryPVC}}}}}}
		if err := r.Client.Create(ctx, &pod); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if pod.Labels[labelKey] != r.state.ID || !nodemigrate.BindingPodMountsOnly(&pod, v.TemporaryPVC) ||
		!equality.Semantic.DeepEqual(pod.Spec.NodeSelector, selector) {
		return nil, errors.New("目标绑定 Pod 不属于本次迁移或配置已漂移")
	}
	return &pod, nil
}

func (r *storageRunner) prepareStorageVolume(ctx context.Context, v *StorageVolume) error {
	w := r.volumeWorkload(v)
	if v.Phase == phasePrepared {
		if err := r.removeStorageBinder(ctx, v); err != nil {
			return err
		}
		return r.ValidateBindings(ctx, w)
	}
	class := &r.state.Selection.To
	dest, err := r.prepareClaim(ctx, v)
	if err != nil {
		return err
	}
	helper, err := r.storageBindingPod(ctx, v)
	if err != nil {
		return err
	}
	if err := r.Wait(ctx, "目标存储绑定 "+v.PVC.Name, func(ctx context.Context) (bool, error) {
		var pod corev1.Pod
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(helper), &pod); err != nil {
			return false, err
		}
		if pod.UID != helper.UID || pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodFailed {
			return false, errors.New("绑定 Pod 已失败或身份改变")
		}
		if err := r.Client.Get(ctx, client.ObjectKeyFromObject(dest), dest); err != nil {
			return false, err
		}
		if dest.UID != v.TemporaryUID || dest.Labels[labelKey] != r.state.ID || !claimInClass(dest, *class) || dest.DeletionTimestamp != nil {
			return false, errors.New("目标临时 PVC 身份改变")
		}
		if dest.Status.Phase != corev1.ClaimBound || pod.Spec.NodeName == "" || pod.Status.Phase != corev1.PodRunning {
			return false, nil
		}
		v.BindingNode = pod.Spec.NodeName
		return true, nil
	}); err != nil {
		return err
	}
	var pv corev1.PersistentVolume
	if err := r.Client.Get(ctx, client.ObjectKey{Name: dest.Spec.VolumeName}, &pv); err != nil {
		return err
	}
	const creationClockSkew = 5 * time.Second
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Spec.StorageClassName != *class || !storageClaimRef(&pv, dest) ||
		pv.Annotations[provisionedBy] != r.state.Provisioner ||
		(!pv.CreationTimestamp.IsZero() && !dest.CreationTimestamp.IsZero() && dest.CreationTimestamp.Time.Sub(pv.CreationTimestamp.Time) > creationClockSkew) ||
		storageSameBackend(&v.PV, &pv) {
		return errors.New("目标 PV 不是本次 PVC 新供给的独立卷")
	}
	if err := r.checkTargetRequest(dest); err != nil {
		return err
	}
	if err := r.checkTargetCapacity(&pv); err != nil {
		return err
	}
	if err := r.validateStorageTopology(ctx, v, &pv); err != nil {
		return err
	}
	v.TargetPV, v.Phase = &pv, phasePrepared
	if err := r.state.save(); err != nil {
		return err
	}
	return r.removeStorageBinder(ctx, v)
}

func storageSameBackend(source, target *corev1.PersistentVolume) bool {
	if source.UID == target.UID || equality.Semantic.DeepEqual(source.Spec.PersistentVolumeSource, target.Spec.PersistentVolumeSource) {
		return true
	}
	if a, b := source.Spec.CSI, target.Spec.CSI; a != nil && b != nil {
		return a.Driver == b.Driver && a.VolumeHandle == b.VolumeHandle
	}
	if a, b := source.Spec.NFS, target.Spec.NFS; a != nil && b != nil {
		return a.Server == b.Server && a.Path == b.Path
	}
	a, aErr := nodemigrate.PersistentVolumePath(source)
	b, bErr := nodemigrate.PersistentVolumePath(target)
	return aErr == nil && bErr == nil && a == b
}

func (r *storageRunner) validateStorageTopology(ctx context.Context, v *StorageVolume, pv *corev1.PersistentVolume) error {
	for _, name := range v.Nodes {
		var node corev1.Node
		if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			return err
		}
		if !nodemigrate.PVMatchesNode(pv, &node) {
			return fmt.Errorf("目标 PV 无法在原消费者节点 %s 挂载，保持工作负载在线", node.Name)
		}
	}
	return nil
}

func (r *storageRunner) removeStorageBinder(ctx context.Context, v *StorageVolume) error {
	key := client.ObjectKey{Namespace: v.PVC.Namespace, Name: "bind-" + v.TemporaryPVC}
	var pod corev1.Pod
	if err := r.Client.Get(ctx, key, &pod); apierrors.IsNotFound(err) {
		return nil
	} else if err != nil {
		return err
	}
	if pod.Labels[labelKey] != r.state.ID || !nodemigrate.BindingPodMountsOnly(&pod, v.TemporaryPVC) {
		return errors.New("拒绝清理非本次迁移的绑定 Pod")
	}
	return r.removeStorageHelper(ctx, &pod)
}

func (r *storageRunner) removeStorageHelper(ctx context.Context, pod *corev1.Pod) error {
	if err := r.Client.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return r.Wait(ctx, "辅助 Pod 退出 "+pod.Name, func(ctx context.Context) (bool, error) {
		var remaining corev1.Pod
		err := r.Client.Get(ctx, client.ObjectKeyFromObject(pod), &remaining)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err == nil && remaining.UID != pod.UID {
			return false, errors.New("绑定 Pod 被同名对象替换")
		}
		return false, err
	})
}

func (r *storageRunner) copyStorageVolume(ctx context.Context, v *StorageVolume) error {
	w := r.volumeWorkload(v)
	if v.Phase == phaseVerified {
		r.ClearFastMeta(w)
		return nil
	}
	if !oneOf(v.Phase, phasePrepared, phasePrecopyReady, phaseCopying) || v.TargetPV == nil {
		return errors.New("PVC 尚未完成供给")
	}
	if err := r.assertStopped(ctx); err != nil {
		return err
	}
	if err := r.checkStorageSource(ctx, v); err != nil {
		return err
	}
	if err := r.ValidateBindings(ctx, w); err != nil {
		return err
	}
	if err := r.checkPreparedSize(ctx, v); err != nil {
		return err
	}
	if err := r.copyPlacement(ctx, v, w, false); err != nil {
		return err
	}
	copier := r.Copier
	useFastMeta := r.state.Selection.VerificationMode == "fast" && r.MetaManifestReader != nil
	if useFastMeta && v.Phase == phasePrecopyReady && !v.PrecopySkipped {
		if err := r.RequireUnmounted(ctx, w); err != nil {
			return err
		}
		plan, err := r.PrepareFastMetaFinalSync(ctx, w)
		if err != nil {
			return err
		}
		if err := r.validateStoppedCopy(ctx, w); err != nil {
			return err
		}
		if plan != nil {
			if plan.AlreadyAligned {
				v.CopySucceeded = true
				return r.verifyStorageCopy(ctx, w)
			}
			if len(plan.Exclude) > 0 {
				copier = r.NewManifestNativeCopier(plan.Exclude)
			}
		}
	}
	v.Phase = phaseCopying
	if err := r.state.save(); err != nil {
		return err
	}
	r.log("复制并校验 PVC %s/%s", v.PVC.Namespace, v.PVC.Name)
	if err := copier.Copy(ctx, r.State, w); err != nil {
		return fmt.Errorf("复制 PVC %s: %w", v.PVC.Name, err)
	}
	if !v.CopySucceeded {
		return errors.New("缺少成功完成最终复制的检查点")
	}
	if err := r.validateStoppedCopy(ctx, w); err != nil {
		return err
	}
	return r.verifyStorageCopy(ctx, w)
}

func (r *storageRunner) validateStoppedCopy(ctx context.Context, w *nodemigrate.Workload) error {
	if err := r.assertStopped(ctx); err != nil {
		return err
	}
	if err := r.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	return r.ValidateBindings(ctx, w)
}

func (r *storageRunner) verifyStorageCopy(ctx context.Context, w *nodemigrate.Workload) error {
	mode := r.state.Selection.VerificationMode
	r.log("并行校验源卷和目标卷 PVC %s/%s mode=%s", w.Namespace, w.Volume.PVC.Name, mode)
	err := w.Volume.VerifyPair(ctx, mode, func(ctx context.Context, side, mode string) (*filesystem.Summary, error) {
		data, err := r.runStorageScan(ctx, w, side, mode)
		if err != nil {
			return nil, err
		}
		var summary filesystem.Summary
		if err := json.Unmarshal([]byte(data), &summary); err != nil {
			return nil, fmt.Errorf("卷扫描摘要无效: %w", err)
		}
		return &summary, nil
	})
	if err != nil {
		w.Volume.Phase = phaseCopying
		w.Volume.CopySucceeded = false
		r.ClearFastMeta(w)
		return errors.Join(err, r.state.save())
	}
	if err := r.validateStoppedCopy(ctx, w); err != nil {
		return err
	}

	w.Volume.Phase = phaseVerified
	if err := r.state.save(); err != nil {
		return err
	}
	r.ClearFastMeta(w)
	return nil
}

func (r *storageRunner) switchStorageVolumeChecked(ctx context.Context, v *StorageVolume, check func(context.Context) error) error {
	if v.Phase == phaseSwitched {
		return r.verifyStorageClaim(ctx, v)
	}
	if !oneOf(v.Phase, phaseVerified, phaseSwitching) || !v.CopySucceeded || !v.Verified(r.state.Selection.VerificationMode) || v.TargetPV == nil {
		return errors.New("PVC 尚未完成停写校验")
	}
	if err := r.assertStopped(ctx); err != nil {
		return err
	}
	w := r.volumeWorkload(v)
	if err := r.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	if v.Phase == phaseVerified {
		if err := r.checkStorageSource(ctx, v); err != nil {
			return err
		}
		if err := r.ValidateBindings(ctx, w); err != nil {
			return err
		}
	}
	if err := r.RetainPV(ctx, &v.PV); err != nil {
		return err
	}
	if err := r.RetainPV(ctx, v.TargetPV); err != nil {
		return err
	}
	if _, err := r.storageSwitchTarget(ctx, v); err != nil {
		return err
	}
	v.Phase = phaseSwitching
	if err := r.state.save(); err != nil {
		return err
	}
	var temporary corev1.PersistentVolumeClaim
	err := r.Client.Get(ctx, client.ObjectKey{Namespace: v.PVC.Namespace, Name: v.TemporaryPVC}, &temporary)
	if err == nil {
		if temporary.UID != v.TemporaryUID || temporary.Labels[labelKey] != r.state.ID ||
			temporary.Spec.VolumeName != v.TargetPV.Name || !claimInClass(&temporary, r.state.Selection.To) {
			return errors.New("临时 PVC 身份或绑定改变")
		}
		if err := r.checkTargetRequest(&temporary); err != nil {
			return err
		}
		if err := r.DeletePVC(ctx, &temporary); err != nil {
			return err
		}
	} else if !apierrors.IsNotFound(err) {
		return err
	}
	if err := r.assertStopped(ctx); err != nil {
		return err
	}
	if err := r.RequireUnmounted(ctx, w); err != nil {
		return err
	}
	target, err := r.reserveStorageTarget(ctx, v)
	if err != nil {
		return err
	}
	if err := check(ctx); err != nil {
		return err
	}
	r.log("切换 PVC %s/%s 至 %s，源 PV %s 保留", v.PVC.Namespace, v.PVC.Name, r.state.Selection.To, v.PV.Name)
	resources := r.state.Selection.targetResources(v.PVC.Spec.Resources)
	if err := r.BindReplacement(ctx, w, target, r.state.Selection.To, resources); err != nil {
		return err
	}
	v.Phase = phaseSwitched
	return r.state.save()
}

func (r *storageRunner) storageSwitchTarget(ctx context.Context, v *StorageVolume) (*corev1.PersistentVolume, error) {
	var target corev1.PersistentVolume
	if err := r.Client.Get(ctx, client.ObjectKey{Name: v.TargetPV.Name}, &target); err != nil {
		return nil, err
	}
	var claim corev1.PersistentVolumeClaim
	err := r.Client.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim)
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, err
	}
	if err == nil {
		if claim.UID == v.PVC.UID {
			if claim.Spec.VolumeName != v.PV.Name || !claimInClass(&claim, r.state.Selection.From) {
				return nil, errors.New("原 PVC 绑定改变")
			}
		} else if claim.Labels[labelKey] != r.state.ID || claim.Spec.VolumeName != target.Name ||
			!claimInClass(&claim, r.state.Selection.To) || (v.NewPVCUID != "" && claim.UID != v.NewPVCUID) {
			return nil, errors.New("同名 PVC 被其他对象占用")
		}
	}
	if target.UID != v.TargetPV.UID || target.DeletionTimestamp != nil ||
		target.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain ||
		target.Spec.StorageClassName != r.state.Selection.To {
		return nil, errors.New("目标 PV 身份、回收策略或 StorageClass 改变")
	}
	if err := r.checkTargetCapacity(&target); err != nil {
		return nil, err
	}
	if err == nil && claim.UID != v.PVC.UID {
		if err := r.checkTargetRequest(&claim); err != nil {
			return nil, err
		}
	}
	if ref := target.Spec.ClaimRef; ref != nil {
		temporary := ref.Namespace == v.PVC.Namespace && ref.Name == v.TemporaryPVC && ref.UID == v.TemporaryUID
		sameClaim := err == nil && claim.UID != v.PVC.UID && storageClaimRef(&target, &claim)
		reserved := ref.Namespace == v.PVC.Namespace && ref.Name == v.PVC.Name && ref.UID == ""
		if !temporary && !sameClaim && !reserved {
			return nil, errors.New("目标 PV 已绑定到其他 PVC")
		}
	}
	return &target, nil
}

func (r *storageRunner) reserveStorageTarget(ctx context.Context, v *StorageVolume) (*corev1.PersistentVolume, error) {
	target, err := r.storageSwitchTarget(ctx, v)
	if err != nil {
		return nil, err
	}
	if ref := target.Spec.ClaimRef; ref != nil && ref.Name == v.PVC.Name {
		// A previous attempt already reserved or completed this binding.
		return target, nil
	}
	// A name-only claimRef reserves the PV while the original PVC still exists.
	// Update carries the resource version we just validated.
	target.Spec.ClaimRef = &corev1.ObjectReference{
		APIVersion: "v1", Kind: "PersistentVolumeClaim", Namespace: v.PVC.Namespace, Name: v.PVC.Name,
	}
	if err := r.Client.Update(ctx, target); err != nil {
		return nil, fmt.Errorf("预留目标 PV %s: %w", target.Name, err)
	}
	return target, nil
}

func (r *storageRunner) verifyStorageClaims(ctx context.Context) error {
	for i := range r.state.Volumes {
		if err := r.verifyStorageClaim(ctx, &r.state.Volumes[i]); err != nil {
			return err
		}
	}
	return nil
}

func (r *storageRunner) verifyStorageClaim(ctx context.Context, v *StorageVolume) error {
	if v.Phase != phaseSwitched || v.TargetPV == nil || v.NewPVCUID == "" {
		return fmt.Errorf("PVC %s 尚未完成切换", v.PVC.Name)
	}
	var claim corev1.PersistentVolumeClaim
	if err := r.Client.Get(ctx, client.ObjectKeyFromObject(&v.PVC), &claim); err != nil {
		return err
	}
	if claim.UID != v.NewPVCUID || claim.Status.Phase != corev1.ClaimBound || claim.Spec.VolumeName != v.TargetPV.Name ||
		!claimInClass(&claim, r.state.Selection.To) {
		return fmt.Errorf("迁移后 PVC %s 的身份或绑定改变", claim.Name)
	}
	var pv corev1.PersistentVolume
	if err := r.Client.Get(ctx, client.ObjectKey{Name: v.TargetPV.Name}, &pv); err != nil {
		return err
	}
	if pv.UID != v.TargetPV.UID || !storageClaimRef(&pv, &claim) {
		return fmt.Errorf("迁移后 PV %s 的身份或绑定改变", pv.Name)
	}
	if err := r.checkTargetRequest(&claim); err != nil {
		return err
	}
	return r.checkTargetCapacity(&pv)
}

func (r *storageRunner) copyPlacement(ctx context.Context, v *StorageVolume, w *nodemigrate.Workload, online bool) error {
	r.State.SourceTaints, r.State.TargetTaints = nil, nil
	nodes := v.Nodes
	if len(nodes) == 0 {
		if v.idleSourceNode == "" {
			if err := r.probeIdleSource(ctx, v); err != nil {
				return err
			}
		}
		nodes = []string{v.idleSourceNode}
	}
	for i, name := range nodes {
		var node corev1.Node
		if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			return err
		}
		if !online && len(v.Nodes) > 0 && !slices.ContainsFunc(node.Status.Conditions, func(condition corev1.NodeCondition) bool {
			return condition.Type == corev1.NodeReady && condition.Status == corev1.ConditionTrue
		}) {
			return fmt.Errorf("源卷消费者节点 %s 未 Ready，无法确认停写", name)
		}
		if i == 0 {
			label := node.Labels[hostnameLabel]
			if label == "" {
				return fmt.Errorf("源卷消费者节点 %s 缺少 hostname 标签", name)
			}
			w.SourceNodeSelector = map[string]string{hostnameLabel: label}
		}
		r.State.SourceTaints = append(r.State.SourceTaints, node.Spec.Taints...)
	}
	var target corev1.Node
	if err := r.Client.Get(ctx, client.ObjectKey{Name: v.BindingNode}, &target); err != nil {
		return err
	}
	hostname := target.Labels[hostnameLabel]
	if hostname == "" {
		return fmt.Errorf("目标卷绑定节点 %s 缺少 hostname 标签", v.BindingNode)
	}
	w.TargetNodeSelector = map[string]string{hostnameLabel: hostname}
	r.State.TargetTaints = target.Spec.Taints
	return nil
}
