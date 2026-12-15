package storagemigrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/progress"
)

type storageRunner struct {
	*nodemigrate.Engine
	state    *StorageMigration
	original client.Object
}

func newStorageRunner(c client.Client, s *StorageMigration, original client.Object) *storageRunner {
	return &storageRunner{state: s, original: original, Engine: &nodemigrate.Engine{
		Client: c,
		State:  &nodemigrate.State{ID: s.ID, Options: s.Selection.Options},
		Save:   func(*nodemigrate.State) error { return s.save() },
	}}
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (r *storageRunner) log(format string, args ...any) {
	if r.Output != nil {
		fmt.Fprintf(r.Output, format+"\n", args...)
	}
}

// ApplyStorage resumes a saved plan. Failed cutovers leave the workload held
// and the source PVs available for recovery.
func ApplyStorage(
	ctx context.Context, c client.Client, s *StorageMigration, output io.Writer,
	logs nodemigrate.PodLogStream, allowDowntime bool, loadAuth func() ([]byte, error),
) (resultErr error) {
	if err := s.checkExecution(); err != nil {
		return err
	}
	if !allowDowntime {
		return errors.New("请检查迁移计划并指定 --allow-downtime")
	}
	original, err := s.original()
	if err != nil {
		return err
	}
	if output != nil {
		output = &syncWriter{w: output}
	}
	var reporter *progress.Reporter
	if output != nil && logs != nil {
		reporter, err = progress.New(progress.Options{Console: output, Mode: "plain"})
		if err != nil {
			return err
		}
		defer func() { resultErr = errors.Join(resultErr, reporter.Close()) }()
	}
	r := newStorageRunner(c, s, original)
	r.Output, r.LogStream = output, logs
	if reporter != nil {
		r.Progress = reporter
	}
	if s.Selection.VerificationMode == "fast" && s.Selection.Precopy && logs != nil {
		r.MetaManifestReader = r.runStorageScan
	}
	r.AllowPrecopyUsers = r.allowPrecopyUsers
	r.UseNativeCopier()
	if err := r.checkIdentity(ctx); err != nil {
		return err
	}
	needsSecret := needsStorageRegistrySecret(s)
	if !needsSecret {
		r.WarnIfRegistrySecretRemains(ctx, s.Selection.Namespace)
	}
	if s.Phase == phaseValidated {
		return r.verifyRunning(ctx)
	}
	return r.WithLease(ctx, func(ctx context.Context) error {
		if needsSecret {
			return r.WithRegistrySecrets(ctx, []string{s.Selection.Namespace}, loadAuth, r.run)
		}
		return r.run(ctx)
	})
}

func needsStorageRegistrySecret(s *StorageMigration) bool {
	o := s.Selection
	switch s.Phase {
	case phasePlanned, phasePrecopying, phaseStopping:
		// The helper binds new claims and runs capacity probes for resized claims.
		return o.MoverPullSecret == "" || (o.HelperPullSecret == "" && (s.Phase == phasePlanned || o.TargetSize != nil))
	case phaseStopped, phaseSwitching:
		// A watch gap can invalidate a verified volume until rebinding starts.
		return o.MoverPullSecret == "" && slices.ContainsFunc(s.Volumes, func(v StorageVolume) bool {
			return !oneOf(v.Phase, phaseSwitching, phaseSwitched)
		})
	default:
		return false
	}
}

// VerifyStorage checks a completed migration's workload and PVC bindings without changing them.
func VerifyStorage(ctx context.Context, c client.Client, s *StorageMigration) error {
	if err := s.checkExecution(); err != nil {
		return err
	}
	if s.Phase != phaseValidated {
		return fmt.Errorf("StorageClass 迁移尚未完成（阶段 %s），请先执行 resume", s.Phase)
	}
	original, err := s.original()
	if err != nil {
		return err
	}
	r := newStorageRunner(c, s, original)
	if err := r.checkIdentity(ctx); err != nil {
		return err
	}
	return r.verifyRunning(ctx)
}

func (r *storageRunner) checkIdentity(ctx context.Context) error {
	s := r.state
	for name, uid := range map[string]string{
		systemNamespace:       string(s.ClusterUID),
		s.Selection.Namespace: string(s.NamespaceUID),
	} {
		var namespace corev1.Namespace
		if err := r.Client.Get(ctx, client.ObjectKey{Name: name}, &namespace); err != nil {
			return err
		}
		if uid == "" || string(namespace.UID) != uid || namespace.DeletionTimestamp != nil {
			return errors.New("集群或命名空间身份改变")
		}
	}
	from, err := storageClass(ctx, r.Client, s.Selection.From)
	if err != nil {
		return err
	}
	to, err := storageClass(ctx, r.Client, s.Selection.To)
	if err != nil {
		return err
	}
	if from.UID != s.SourceClassUID || to.UID != s.TargetClassUID || to.Provisioner != s.Provisioner {
		return errors.New("源或目标 StorageClass 身份改变")
	}
	return nil
}

func (r *storageRunner) setPhase(phase string) error {
	r.state.Phase = phase
	r.log("StorageClass 迁移阶段 %s", phase)
	return r.state.save()
}

func (r *storageRunner) run(ctx context.Context) error {
	s := r.state
	if err := r.removeStaleStorageMetaPods(ctx); err != nil {
		return err
	}
	if oneOf(s.Phase, phaseStopped, phaseSwitching, phaseRecreating) && s.StoppedGeneration == nil {
		return errors.New("检查点缺少停写时的 generation，无法确认旧复制结果，需人工核对当前绑定和源数据")
	}
	if s.Phase == phasePlanned {
		if err := r.prepareStorage(ctx); err != nil {
			return err
		}
		next := phaseStopping
		if s.Selection.Precopy {
			next = phasePrecopying
		}
		if err := r.setPhase(next); err != nil {
			return err
		}
	}
	if oneOf(s.Phase, phasePrecopying, phaseStopping) {
		if err := r.checkMoverProtocol(ctx); err != nil {
			return err
		}
	}
	if s.Phase == phasePrecopying {
		if err := r.precopyStorage(ctx); err != nil {
			return err
		}
		if err := r.setPhase(phaseStopping); err != nil {
			return err
		}
	}
	if oneOf(s.Phase, phaseStopping, phaseStopped, phaseSwitching) {
		if err := r.cutoverStorage(ctx); err != nil {
			return err
		}
	}
	if s.Phase == phaseRecreating {
		if err := r.recreateStatefulSet(ctx); err != nil {
			return err
		}
		if err := r.setPhase(phaseStarting); err != nil {
			return err
		}
	}
	if err := r.startStorageController(ctx); err != nil {
		return err
	}
	return r.setPhase(phaseValidated)
}

func (r *storageRunner) cutoverStorage(ctx context.Context) (err error) {
	if r.state.Phase != phaseStopping {
		if err := r.checkStoppedInventory(ctx); err != nil {
			return err
		}
	}
	o, err := r.newSourceObservation(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if cleanupErr := o.close(); cleanupErr != nil {
			if err != nil {
				err = errors.Join(err, cleanupErr)
			} else {
				r.log("%s", cleanupErr)
			}
		}
	}()

	if err := o.check(ctx); err != nil {
		return err
	}
	if r.state.Phase == phaseStopping {
		if err := r.pauseStorageController(ctx); err != nil {
			return err
		}
		if err := r.setPhase(phaseStopped); err != nil {
			return err
		}
		if err := r.checkStoppedInventory(ctx); err != nil {
			return err
		}
		// Drain the retiring workload's own Pod events before any copy starts.
		if err := o.check(ctx); err != nil {
			return err
		}
	}
	if err := r.copyObservedVolumes(ctx, o); err != nil {
		return err
	}
	if r.state.Phase != phaseSwitching {
		if err := r.setPhase(phaseSwitching); err != nil {
			return err
		}
	}
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		if err := r.switchStorageVolumeChecked(ctx, v, o.check); err != nil {
			return err
		}
		if i+1 < len(r.state.Volumes) {
			if err := o.check(ctx); err != nil {
				return err
			}
			if oneOf(r.state.Volumes[i+1].Phase, phasePrepared, phasePrecopyReady) {
				if err := r.copyObservedVolumes(ctx, o); err != nil {
					return err
				}
			}
		}
	}
	if err := o.check(ctx); err != nil {
		return err
	}
	next := phaseStarting
	if len(r.state.Templates) != 0 {
		next = phaseRecreating
	}
	return r.setPhase(next)
}

func (r *storageRunner) getController(ctx context.Context) (client.Object, error) {
	obj, err := storageController(r.state.Selection.Kind)
	if err != nil {
		return nil, err
	}
	return obj, r.Client.Get(ctx, client.ObjectKeyFromObject(r.original), obj)
}

func storageSpec(obj client.Object) any {
	switch w := obj.(type) {
	case *appsv1.Deployment:
		return w.Spec
	case *appsv1.DaemonSet:
		return w.Spec
	default:
		return obj.(*appsv1.StatefulSet).Spec
	}
}

func (r *storageRunner) controllerSpec(held, migrated bool) client.Object {
	obj := r.original.DeepCopyObject().(client.Object)
	switch w := obj.(type) {
	case *appsv1.Deployment:
		if held {
			w.Spec.Replicas = pointer(int32(0))
		}
	case *appsv1.DaemonSet:
		if held {
			if w.Spec.Template.Spec.NodeSelector == nil {
				w.Spec.Template.Spec.NodeSelector = map[string]string{}
			}
			w.Spec.Template.Spec.NodeSelector[storageHoldKey] = r.state.ID
		}
	case *appsv1.StatefulSet:
		if held {
			w.Spec.Replicas = pointer(int32(0))
		}
		if migrated {
			for i := range w.Spec.VolumeClaimTemplates {
				claim := &w.Spec.VolumeClaimTemplates[i]
				if slices.Contains(r.state.Templates, claim.Name) {
					claim.Spec.StorageClassName = &r.state.Selection.To
					claim.Spec.Resources = r.state.Selection.targetResources(claim.Spec.Resources)
				}
			}
		}
	}
	return obj
}

func (r *storageRunner) ensureNoHoldNode(ctx context.Context) error {
	if r.state.Selection.Kind != kindDaemonSet {
		return nil
	}
	var nodes corev1.NodeList
	if err := r.Client.List(ctx, &nodes, client.MatchingLabels{storageHoldKey: r.state.ID}); err != nil {
		return err
	}
	if len(nodes.Items) != 0 {
		return errors.New("有节点匹配 DaemonSet 的停写标签")
	}
	return nil
}

func (r *storageRunner) pauseStorageController(ctx context.Context) error {
	if err := ensureNoStorageHPA(ctx, r.Client, r.state.Selection); err != nil {
		return err
	}
	if err := r.ensureNoHoldNode(ctx); err != nil {
		return err
	}
	obj, err := r.getController(ctx)
	if err != nil {
		return err
	}
	if obj.GetUID() != r.original.GetUID() || obj.GetDeletionTimestamp() != nil {
		return errors.New("工作负载身份改变")
	}
	expected := r.controllerSpec(true, false)
	if obj.GetAnnotations()[storageHoldKey] != r.state.ID {
		if r.state.StoppedGeneration != nil || obj.GetAnnotations()[storageHoldKey] != "" ||
			!equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.original)) {
			return errors.New("工作负载已有其他迁移或配置改变")
		}
		if err := r.checkSourceInventory(ctx, obj, true); err != nil {
			return err
		}
		if r.state.Selection.TargetSize != nil {
			for i := range r.state.Volumes {
				if err := r.clearSpaceProbes(ctx, &r.state.Volumes[i]); err != nil {
					return err
				}
			}
		}
		if err := r.state.assertExclusive(ctx, r.Engine, obj); err != nil {
			return err
		}
		if r.state.Selection.Precopy {
			// A consumer may have mounted an earlier target while later volumes warmed up.
			targets := make([]string, 0, len(r.state.Volumes))
			for _, volume := range r.state.Volumes {
				targets = append(targets, volume.TemporaryPVC)
			}
			users, err := r.ClaimUsers(ctx, r.state.Selection.Namespace, targets...)
			if err != nil {
				return err
			}
			if len(users) != 0 {
				return fmt.Errorf("临时 PVC 仍被 Pod %s 挂载，保留源工作负载运行", users[0].Name)
			}
		}
		if r.state.Selection.TargetSize != nil {
			for i := range r.state.Volumes {
				volume := &r.state.Volumes[i]
				if err := r.checkPreparedSize(ctx, volume); err != nil {
					return err
				}
				if err := r.checkVolumeSpace(ctx, volume); err != nil {
					return fmt.Errorf("PVC %s 容量检查: %w", volume.PVC.Name, err)
				}
			}
			if err := r.checkSourceInventory(ctx, obj, true); err != nil {
				return err
			}
		}
		if err := r.updateController(ctx, obj, expected, true); err != nil {
			return err
		}
	}
	if r.state.StoppedGeneration == nil {
		if !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(expected)) {
			return errors.New("工作负载停写规格与计划不符")
		}
		r.state.StoppedGeneration = pointer(obj.GetGeneration())
		if err := r.state.save(); err != nil {
			return err
		}
	}
	return r.Wait(ctx, "工作负载停止", r.controllerStopped)
}

func (r *storageRunner) controllerStopped(ctx context.Context) (bool, error) {
	if err := r.ensureNoHoldNode(ctx); err != nil {
		return false, err
	}
	obj, err := r.getController(ctx)
	if err != nil {
		return false, err
	}
	if r.state.StoppedGeneration == nil || obj.GetGeneration() != *r.state.StoppedGeneration {
		return false, errors.New("停写期间的工作负载 generation 改变或未记录，需核对源数据和已切换的卷")
	}
	if obj.GetUID() != r.original.GetUID() || obj.GetDeletionTimestamp() != nil || obj.GetAnnotations()[storageHoldKey] != r.state.ID ||
		!equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.controllerSpec(true, false))) {
		return false, errors.New("停写期间的工作负载身份、配置或副本数改变")
	}
	switch w := obj.(type) {
	case *appsv1.Deployment:
		if w.Status.ObservedGeneration < w.Generation || w.Status.Replicas != 0 {
			return false, nil
		}
	case *appsv1.StatefulSet:
		if w.Status.ObservedGeneration < w.Generation || w.Status.Replicas != 0 {
			return false, nil
		}
	case *appsv1.DaemonSet:
		if w.Status.ObservedGeneration < w.Generation || w.Status.CurrentNumberScheduled != 0 || w.Status.DesiredNumberScheduled != 0 {
			return false, nil
		}
	}
	pods, err := r.WorkloadPods(ctx, r.state.workload(obj))
	return len(pods) == 0, err
}

func (r *storageRunner) assertStopped(ctx context.Context) error {
	stopped, err := r.controllerStopped(ctx)
	if err != nil {
		return err
	}
	if !stopped {
		return errors.New("工作负载尚未完全停止")
	}
	return nil
}

func (r *storageRunner) checkStoppedInventory(ctx context.Context) error {
	if err := r.assertStopped(ctx); err != nil {
		return err
	}
	return r.checkSourceInventory(ctx, r.original, false)
}

func (r *storageRunner) updateController(ctx context.Context, obj, expected client.Object, hold bool) error {
	switch w := obj.(type) {
	case *appsv1.Deployment:
		w.Spec = expected.(*appsv1.Deployment).Spec
	case *appsv1.DaemonSet:
		w.Spec = expected.(*appsv1.DaemonSet).Spec
	case *appsv1.StatefulSet:
		w.Spec = expected.(*appsv1.StatefulSet).Spec
	}
	annotations := obj.GetAnnotations()
	if hold {
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[storageHoldKey] = r.state.ID
	} else {
		delete(annotations, storageHoldKey)
	}
	obj.SetAnnotations(annotations)
	return r.Client.Update(ctx, obj)
}

func (r *storageRunner) recreateStatefulSet(ctx context.Context) error {
	s := r.state
	obj, err := r.getController(ctx)
	switch {
	case err == nil && obj.GetUID() == r.original.GetUID():
		uid, rv := obj.GetUID(), obj.GetResourceVersion()
		if obj.GetDeletionTimestamp() == nil {
			if err := r.assertStopped(ctx); err != nil {
				return err
			}
			if len(obj.GetFinalizers()) != 0 || metav1.GetControllerOf(obj) != nil {
				return errors.New("StatefulSet 已被其他控制器管理或新增 finalizer")
			}
			if err := r.protectStatefulClaims(ctx, uid); err != nil {
				return err
			}
			s.RecreateStarted = true
			if err := s.save(); err != nil {
				return err
			}
			if err := r.Client.Delete(ctx, obj, client.PropagationPolicy(metav1.DeletePropagationForeground),
				client.Preconditions{UID: &uid, ResourceVersion: &rv}); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		} else if !s.RecreateStarted || obj.GetAnnotations()[storageHoldKey] != s.ID || !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.controllerSpec(true, false))) {
			return errors.New("正在删除的 StatefulSet 与计划不符")
		}
		if err := r.Wait(ctx, "旧 StatefulSet 删除", func(ctx context.Context) (bool, error) {
			current, err := r.getController(ctx)
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			if err == nil && current.GetUID() != uid {
				return false, errors.New("同名 StatefulSet 被其他对象占用")
			}
			return false, err
		}); err != nil {
			return err
		}
		fallthrough
	case apierrors.IsNotFound(err):
		if !s.RecreateStarted || s.ReplacementUID != "" {
			return errors.New("StatefulSet 意外消失，拒绝自动重建")
		}
		next := r.controllerSpec(true, true).(*appsv1.StatefulSet)
		annotations := maps.Clone(next.Annotations)
		if annotations == nil {
			annotations = map[string]string{}
		}
		annotations[storageHoldKey] = s.ID
		next.ObjectMeta = metav1.ObjectMeta{Name: next.Name, Namespace: next.Namespace, Labels: next.Labels, Annotations: annotations,
			OwnerReferences: next.OwnerReferences}
		next.Status = appsv1.StatefulSetStatus{}
		if err := r.Client.Create(ctx, next); err != nil {
			return err
		}
		obj = next
	case err != nil:
		return err
	}
	if obj.GetAnnotations()[storageHoldKey] != s.ID || !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.controllerSpec(true, true))) ||
		(s.ReplacementUID != "" && obj.GetUID() != s.ReplacementUID) {
		return errors.New("同名 StatefulSet 与计划重建规格不匹配")
	}
	s.ReplacementUID = obj.GetUID()
	return s.save()
}

func (r *storageRunner) protectStatefulClaims(ctx context.Context, uid types.UID) error {
	var claims corev1.PersistentVolumeClaimList
	if err := r.Client.List(ctx, &claims, client.InNamespace(r.state.Selection.Namespace)); err != nil {
		return err
	}
	for _, claim := range claims.Items {
		for _, owner := range claim.OwnerReferences {
			if owner.UID == uid {
				return fmt.Errorf("PVC %s 仍归属于待删除的 StatefulSet", claim.Name)
			}
		}
	}
	return nil
}

func (r *storageRunner) startStorageController(ctx context.Context) error {
	if err := r.verifyStorageClaims(ctx); err != nil {
		return err
	}
	obj, err := r.getController(ctx)
	if err != nil {
		return err
	}
	changedTemplates := len(r.state.Templates) != 0
	expected := r.controllerSpec(false, changedTemplates)
	if err := r.checkFinalController(obj); err != nil {
		return err
	}
	hold := obj.GetAnnotations()[storageHoldKey]
	if hold == r.state.ID {
		if !changedTemplates && r.state.StoppedGeneration != nil && obj.GetGeneration() != *r.state.StoppedGeneration {
			return errors.New("恢复前工作负载 generation 改变，需核对已切换的卷")
		}
		if err := r.state.assertExclusive(ctx, r.Engine, obj); err != nil {
			return err
		}
	}
	if !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(expected)) {
		if hold != r.state.ID || !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(r.controllerSpec(true, changedTemplates))) {
			return errors.New("恢复前工作负载配置与计划不符")
		}
		if err := r.updateController(ctx, obj, expected, false); err != nil {
			return err
		}
	} else if hold == r.state.ID {
		if err := r.updateController(ctx, obj, expected, false); err != nil {
			return err
		}
	}
	return r.verifyRunning(ctx)
}

func (r *storageRunner) checkFinalController(obj client.Object) error {
	uid := r.original.GetUID()
	if len(r.state.Templates) != 0 {
		uid = r.state.ReplacementUID
	}
	hold := obj.GetAnnotations()[storageHoldKey]
	if uid == "" || obj.GetUID() != uid || obj.GetDeletionTimestamp() != nil || (hold != "" && hold != r.state.ID) {
		return errors.New("恢复时工作负载身份改变")
	}
	return nil
}

func (r *storageRunner) verifyRunning(ctx context.Context) error {
	expected := r.controllerSpec(false, len(r.state.Templates) != 0)
	if err := r.Wait(ctx, "迁移后的工作负载就绪", func(ctx context.Context) (bool, error) {
		obj, err := r.getController(ctx)
		if err != nil {
			return false, err
		}
		if err := r.checkFinalController(obj); err != nil {
			return false, err
		}
		if obj.GetAnnotations()[storageHoldKey] != "" || !equality.Semantic.DeepEqual(storageSpec(obj), storageSpec(expected)) {
			return false, errors.New("恢复后的工作负载规格改变")
		}
		switch w := obj.(type) {
		case *appsv1.Deployment:
			return w.Status.ObservedGeneration >= w.Generation && w.Status.ReadyReplicas == ptr.Deref(w.Spec.Replicas, 1), nil
		case *appsv1.StatefulSet:
			return w.Status.ObservedGeneration >= w.Generation && w.Status.ReadyReplicas == ptr.Deref(w.Spec.Replicas, 1), nil
		case *appsv1.DaemonSet:
			original := r.original.(*appsv1.DaemonSet)
			return w.Status.ObservedGeneration >= w.Generation &&
				(original.Status.DesiredNumberScheduled == 0 || w.Status.DesiredNumberScheduled > 0) &&
				w.Status.NumberReady == w.Status.DesiredNumberScheduled, nil
		default:
			return false, fmt.Errorf("不支持的工作负载类型 %T", obj)
		}
	}); err != nil {
		return err
	}
	return r.verifyStorageClaims(ctx)
}
