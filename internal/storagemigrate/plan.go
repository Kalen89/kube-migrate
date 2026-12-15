package storagemigrate

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	storagev1 "k8s.io/api/storage/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

const (
	storageStateVersion = 4

	storageHoldKey    = "kube-migrate.io/storage-hold"
	labelKey          = nodemigrate.OperationLabel
	systemNamespace   = "kube-system"
	kindDeployment    = "Deployment"
	kindDaemonSet     = "DaemonSet"
	kindStatefulSet   = "StatefulSet"
	phasePlanned      = "planned"
	phasePrepared     = "prepared"
	phasePrecopying   = "precopying"
	phasePrecopyReady = "precopy-ready"
	phaseStopping     = "stopping"
	phaseStopped      = "stopped"
	phaseCopying      = "copying"
	phaseVerified     = "verified"
	phaseSwitching    = "switching"
	phaseSwitched     = "switched"
	phaseRecreating   = "recreating"
	phaseStarting     = "starting"
	phaseValidated    = "validated"
)

func pointer[T any](v T) *T { return &v }

func oneOf(value string, values ...string) bool { return slices.Contains(values, value) }

func claimNames(spec corev1.PodSpec) map[string]bool {
	names := map[string]bool{}
	for _, volume := range spec.Volumes {
		if volume.PersistentVolumeClaim != nil {
			names[volume.PersistentVolumeClaim.ClaimName] = true
		}
	}
	return names
}

// StorageOptions selects one workload and two StorageClasses in the same cluster.
type StorageOptions struct {
	nodemigrate.Options
	Namespace  string
	Kind       string
	Name       string
	From       string
	To         string
	TargetSize *resource.Quantity `json:",omitempty"`
}

// ValidateStorageClasses checks the target and any explicitly selected source class.
func (o StorageOptions) ValidateStorageClasses() error {
	if len(validation.IsDNS1123Subdomain(o.To)) != 0 {
		return errors.New("必须通过 --to 指定有效的目标 StorageClass")
	}
	if o.From != "" && len(validation.IsDNS1123Subdomain(o.From)) != 0 {
		return errors.New("--from 必须是有效的源 StorageClass")
	}
	if o.From == o.To {
		return errors.New("--from 和 --to 必须指定不同的 StorageClass")
	}
	return nil
}

// ValidateVerificationMode checks the verification tier accepted when planning.
func (o StorageOptions) ValidateVerificationMode() error {
	if !oneOf(o.VerificationMode, "", "auto", "fast", "strict") {
		return errors.New("--verification-mode 必须为 auto、fast 或 strict")
	}
	return nil
}

// TargetRequest returns the requested capacity of one replacement PVC.
func (o StorageOptions) TargetRequest(source corev1.VolumeResourceRequirements) resource.Quantity {
	if o.TargetSize != nil {
		return o.TargetSize.DeepCopy()
	}
	return source.Requests.Storage().DeepCopy()
}

func (o StorageOptions) targetResources(source corev1.VolumeResourceRequirements) corev1.VolumeResourceRequirements {
	resources := source.DeepCopy()
	if o.TargetSize != nil {
		if resources.Requests == nil {
			resources.Requests = make(corev1.ResourceList, 1)
		}
		resources.Requests[corev1.ResourceStorage] = o.TargetRequest(source)
	}
	return *resources
}

// StorageMigration holds a private, independent checkpoint for storage cutover.
type StorageMigration struct {
	Version            int
	ID                 string
	Selection          StorageOptions
	ClusterUID         types.UID
	NamespaceUID       types.UID
	SourceClassUID     types.UID
	TargetClassUID     types.UID
	Provisioner        string
	Definition         json.RawMessage
	StoppedGeneration  *int64 `json:",omitempty"`
	PodResourceVersion string `json:",omitempty"`
	ReplacementUID     types.UID
	RecreateStarted    bool
	Templates          []string
	Volumes            []StorageVolume
	Phase              string
}

// StorageVolume keeps the original and temporary bindings and the known consumers.
type StorageVolume struct {
	nodemigrate.Volume
	Nodes       []string
	BindingNode string
	// Only valid for this run. Re-probe on resume before placing an idle source.
	idleSourceNode string
}

func storageController(kind string) (client.Object, error) {
	switch kind {
	case kindDeployment:
		return &appsv1.Deployment{}, nil
	case kindDaemonSet:
		return &appsv1.DaemonSet{}, nil
	case kindStatefulSet:
		return &appsv1.StatefulSet{}, nil
	default:
		return nil, fmt.Errorf("不支持的工作负载类型 %q", kind)
	}
}

func storageTemplate(obj client.Object) *corev1.PodTemplateSpec {
	switch w := obj.(type) {
	case *appsv1.Deployment:
		return &w.Spec.Template
	case *appsv1.DaemonSet:
		return &w.Spec.Template
	default:
		return &obj.(*appsv1.StatefulSet).Spec.Template
	}
}

func (s *StorageMigration) original() (client.Object, error) {
	obj, err := storageController(s.Selection.Kind)
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(s.Definition, obj); err != nil {
		return nil, err
	}
	if obj.GetUID() == "" || obj.GetNamespace() != s.Selection.Namespace || obj.GetName() != s.Selection.Name {
		return nil, errors.New("检查点的工作负载身份无效")
	}
	if len(s.Templates) != 0 && s.Selection.Kind != kindStatefulSet {
		return nil, errors.New("只有 StatefulSet 检查点可以指定待更新的卷模板")
	}
	return obj, nil
}

func (s *StorageMigration) save() error {
	return nodemigrate.WritePrivateCheckpoint(s.Selection.StatePath, s)
}

func (s *StorageMigration) checkExecution() error {
	if s == nil || s.Version != storageStateVersion {
		return fmt.Errorf("不支持的 StorageClass 检查点，仅支持版本 %d", storageStateVersion)
	}
	if !oneOf(s.Selection.VerificationMode, "fast", "strict") {
		return errors.New("检查点缺少有效的校验档位")
	}
	if err := nodemigrate.ValidateMoverImage(s.Selection.MoverImage); err != nil {
		return err
	}
	if err := nodemigrate.ValidatePullSecretNames(s.Selection.HelperPullSecret, s.Selection.MoverPullSecret); err != nil {
		return err
	}
	for _, v := range s.Volumes {
		if oneOf(v.Phase, phaseVerified, phaseSwitching, phaseSwitched) && (!v.CopySucceeded || !v.Verified(s.Selection.VerificationMode)) {
			return fmt.Errorf("PVC %s 缺少匹配的停写校验结果", v.PVC.Name)
		}
	}
	return nil
}

// LoadStorageMigration reads a private storage checkpoint.
func LoadStorageMigration(path string) (*StorageMigration, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("迁移状态必须是权限为 0600 的普通文件")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var s StorageMigration
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, err
	}
	s.Selection.StatePath = path
	if err := s.checkExecution(); err != nil {
		return nil, err
	}
	if s.Selection.TargetSize != nil && s.Selection.TargetSize.Sign() <= 0 {
		return nil, errors.New("检查点的目标 PVC 容量必须为正数")
	}
	id, idErr := hex.DecodeString(s.ID)
	if idErr != nil || len(id) != 8 || len(s.Volumes) == 0 ||
		!oneOf(s.Phase, phasePlanned, phasePrecopying, phaseStopping, phaseStopped, phaseSwitching, phaseRecreating, phaseStarting, phaseValidated) {
		return nil, errors.New("无效的 StorageClass 迁移检查点")
	}
	if !s.Selection.Precopy && s.Phase == phasePrecopying {
		return nil, errors.New("检查点版本、阶段与在线预同步配置不匹配")
	}
	if err := nodemigrate.ValidatePrecopyOptions(s.Selection.Options); err != nil {
		return nil, err
	}
	if _, err := s.original(); err != nil {
		return nil, err
	}
	for i, v := range s.Volumes {
		if v.PVC.Namespace != s.Selection.Namespace || v.PVC.UID == "" || v.PV.UID == "" || v.PVC.Spec.VolumeName != v.PV.Name ||
			v.TemporaryPVC != fmt.Sprintf("sc-%s-%d", s.ID, i+1) || v.CopyID != v.TemporaryPVC ||
			!oneOf(v.Phase, phasePlanned, phasePrepared, phasePrecopying, phasePrecopyReady, phaseCopying, phaseVerified, phaseSwitching, phaseSwitched) {
			return nil, errors.New("检查点的卷身份无效")
		}
		if err := nodemigrate.ValidatePrecopyState(s.Selection.Options, &v.Volume); err != nil {
			return nil, fmt.Errorf("PVC %s: %w", v.PVC.Name, err)
		}
		if v.Phase == phasePrecopyReady && (v.CopySucceeded || v.CopyAttempt != nil || v.CopyCleanup != nil || v.CopyRuntimeMillis != nil) {
			return nil, errors.New("已完成预同步的卷仍含复制执行记录")
		}
		if s.Selection.Precopy && !oneOf(s.Phase, phasePlanned, phasePrecopying) && oneOf(v.Phase, phasePlanned, phasePrepared, phasePrecopying) {
			return nil, errors.New("未完成在线预同步的卷不能进入停写阶段")
		}
		if v.Phase != phasePlanned && (v.TargetPV == nil || v.TargetPV.UID == "" || v.TemporaryUID == "" || v.BindingNode == "") {
			return nil, errors.New("检查点缺少已供给目标卷的身份")
		}
	}
	return &s, nil
}

func (s *StorageMigration) workload(obj client.Object) *nodemigrate.Workload {
	return &nodemigrate.Workload{
		Kind: s.Selection.Kind, Namespace: s.Selection.Namespace, Name: s.Selection.Name,
		UID: obj.GetUID(), Template: *storageTemplate(obj).DeepCopy(),
	}
}

func storageClass(ctx context.Context, c client.Client, name string) (*storagev1.StorageClass, error) {
	obj := &storagev1.StorageClass{}
	if err := c.Get(ctx, client.ObjectKey{Name: name}, obj); err != nil {
		return nil, fmt.Errorf("读取 StorageClass %s: %w", name, err)
	}
	return obj, nil
}

func validateStorageController(obj client.Object) error {
	if obj.GetUID() == "" || obj.GetDeletionTimestamp() != nil || obj.GetAnnotations()[storageHoldKey] != "" || obj.GetAnnotations()[labelKey] != "" {
		return errors.New("工作负载正在删除或有未完成的迁移")
	}
	if sts, ok := obj.(*appsv1.StatefulSet); ok {
		if policy := sts.Spec.PersistentVolumeClaimRetentionPolicy; policy != nil &&
			(policy.WhenDeleted == appsv1.DeletePersistentVolumeClaimRetentionPolicyType || policy.WhenScaled == appsv1.DeletePersistentVolumeClaimRetentionPolicyType) {
			return errors.New("StatefulSet 的 PVC 保留策略必须为 Retain，缩容和重建才能保留数据")
		}
	}
	if ds, ok := obj.(*appsv1.DaemonSet); ok {
		if _, exists := ds.Spec.Template.Spec.NodeSelector[storageHoldKey]; exists || ds.Status.ObservedGeneration < ds.Generation {
			return errors.New("DaemonSet 仍有停写选择器或控制器尚未处理当前规格")
		}
	}
	return nil
}

func validateStatefulRecreation(sts *appsv1.StatefulSet, pods []corev1.Pod) error {
	if metav1.GetControllerOf(sts) != nil || len(sts.Finalizers) > 0 {
		return errors.New("StatefulSet 受其他控制器管理或存在 finalizer，无法安全重建卷模板")
	}
	status := sts.Status
	if status.ObservedGeneration < sts.Generation || status.CurrentRevision != status.UpdateRevision ||
		status.UpdatedReplicas != status.Replicas {
		return errors.New("StatefulSet 仍在滚更或有副本使用旧版本，等所有副本采用同一版本后再迁移卷模板")
	}
	for _, pod := range pods {
		if status.UpdateRevision == "" || pod.Labels[appsv1.ControllerRevisionHashLabelKey] != status.UpdateRevision {
			return fmt.Errorf("StatefulSet Pod %s 的版本与当前卷模板所属的版本不一致", pod.Name)
		}
	}
	return nil
}

func ensureNoStorageHPA(ctx context.Context, c client.Client, o StorageOptions) error {
	var list autoscalingv2.HorizontalPodAutoscalerList
	if err := c.List(ctx, &list, client.InNamespace(o.Namespace)); err != nil {
		return err
	}
	for _, hpa := range list.Items {
		if target := hpa.Spec.ScaleTargetRef; target.Kind == o.Kind && target.Name == o.Name {
			return fmt.Errorf("HPA %s 会改变停写后的副本数", hpa.Name)
		}
	}
	return nil
}

func storageClaimTemplate(sts *appsv1.StatefulSet, name string) string {
	for _, claim := range sts.Spec.VolumeClaimTemplates {
		prefix := claim.Name + "-" + sts.Name + "-"
		if ordinal, ok := strings.CutPrefix(name, prefix); ok {
			if n, err := strconv.Atoi(ordinal); err == nil && n >= 0 && strconv.Itoa(n) == ordinal {
				return claim.Name
			}
		}
	}
	return ""
}

func claimInClass(pvc *corev1.PersistentVolumeClaim, name string) bool {
	return pvc.Spec.StorageClassName != nil && *pvc.Spec.StorageClassName == name
}

func storageVolumeSource(ctx context.Context, c client.Client, pvc *corev1.PersistentVolumeClaim, class string) (*corev1.PersistentVolume, error) {
	if pvc.UID == "" || pvc.DeletionTimestamp != nil || pvc.Spec.VolumeName == "" || pvc.Status.Phase != corev1.ClaimBound {
		return nil, fmt.Errorf("PVC %s 必须已绑定且未进入删除", pvc.Name)
	}
	if pvc.Spec.VolumeMode != nil && *pvc.Spec.VolumeMode != corev1.PersistentVolumeFilesystem {
		return nil, fmt.Errorf("PVC %s 的卷模式必须是 Filesystem", pvc.Name)
	}
	if !slices.ContainsFunc(pvc.Spec.AccessModes, func(mode corev1.PersistentVolumeAccessMode) bool {
		return mode == corev1.ReadWriteOnce || mode == corev1.ReadWriteMany || mode == corev1.ReadWriteOncePod
	}) {
		return nil, fmt.Errorf("PVC %s 的访问模式必须包含可写模式", pvc.Name)
	}
	if len(pvc.OwnerReferences) > 0 {
		return nil, fmt.Errorf("PVC %s 由其他对象管理，无法安全删除重建", pvc.Name)
	}
	var pv corev1.PersistentVolume
	if err := c.Get(ctx, client.ObjectKey{Name: pvc.Spec.VolumeName}, &pv); err != nil {
		return nil, err
	}
	if pv.UID == "" || pv.DeletionTimestamp != nil || pv.Spec.StorageClassName != class || !storageClaimRef(&pv, pvc) {
		return nil, fmt.Errorf("PVC %s 的 PV 身份、存储类或绑定关系不匹配", pvc.Name)
	}
	return &pv, nil
}

func storageClaimRef(pv *corev1.PersistentVolume, pvc *corev1.PersistentVolumeClaim) bool {
	ref := pv.Spec.ClaimRef
	return ref != nil && ref.UID == pvc.UID && ref.Name == pvc.Name && ref.Namespace == pvc.Namespace
}

// PlanStorage inventories the chosen controller and saves a read-only plan.
func PlanStorage(ctx context.Context, c client.Client, o StorageOptions) (*StorageMigration, error) {
	if o.Namespace == "" || o.Name == "" {
		return nil, errors.New("必须指定工作负载命名空间和名称")
	}
	if err := o.ValidateStorageClasses(); err != nil {
		return nil, err
	}
	if o.TargetSize != nil && o.TargetSize.Sign() <= 0 {
		return nil, errors.New("目标 PVC 容量必须为正数")
	}
	if err := o.ValidateVerificationMode(); err != nil {
		return nil, err
	}
	if err := nodemigrate.ValidatePrecopyOptions(o.Options); err != nil {
		return nil, err
	}
	if err := nodemigrate.ValidateMoverImage(o.MoverImage); err != nil {
		return nil, err
	}
	if err := nodemigrate.ValidatePullSecretNames(o.HelperPullSecret, o.MoverPullSecret); err != nil {
		return nil, err
	}
	if _, err := os.Lstat(o.StatePath); !os.IsNotExist(err) {
		return nil, fmt.Errorf("状态文件已存在或无法检查 (%s)：如需继续请执行 resume，如需新建任务请通过 --state 指定新路径", o.StatePath)
	}
	obj, err := storageController(o.Kind)
	if err != nil {
		return nil, err
	}
	if err := c.Get(ctx, client.ObjectKey{Namespace: o.Namespace, Name: o.Name}, obj); err != nil {
		return nil, err
	}
	if err := validateStorageController(obj); err != nil {
		return nil, err
	}
	if err := ensureNoStorageHPA(ctx, c, o); err != nil {
		return nil, err
	}
	to, err := storageClass(ctx, c, o.To)
	if err != nil {
		return nil, err
	}
	if to.Provisioner == "" || to.Provisioner == "kubernetes.io/no-provisioner" {
		return nil, errors.New("目标 StorageClass 必须支持动态供给")
	}
	var system, namespace corev1.Namespace
	if err := c.Get(ctx, client.ObjectKey{Name: systemNamespace}, &system); err != nil {
		return nil, err
	}
	if err := c.Get(ctx, client.ObjectKey{Name: o.Namespace}, &namespace); err != nil {
		return nil, err
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	s := &StorageMigration{Version: storageStateVersion, ID: hex.EncodeToString(id[:]), Selection: o,
		ClusterUID: system.UID, NamespaceUID: namespace.UID, TargetClassUID: to.UID,
		Provisioner: to.Provisioner, Definition: raw, Phase: phasePlanned}
	e := &nodemigrate.Engine{Client: c}
	claims, pods, err := s.workloadClaims(ctx, e, obj, true)
	if err != nil {
		return nil, err
	}
	if s.Selection.From == "" {
		s.Selection.From, err = inferSourceClass(claims, o.To)
		if err != nil {
			return nil, err
		}
	}
	from, err := storageClass(ctx, c, s.Selection.From)
	if err != nil {
		return nil, err
	}
	s.SourceClassUID = from.UID
	if err := s.inventory(ctx, e, obj, claimsInClass(claims, s.Selection.From), pods); err != nil {
		return nil, err
	}
	if oneOf(o.VerificationMode, "", "auto") {
		var total resource.Quantity
		for _, v := range s.Volumes {
			total.Add(*v.PVC.Spec.Resources.Requests.Storage())
		}
		s.Selection.Options.VerificationMode = nodemigrate.AutoVerificationMode(total)
	}
	return s, s.save()
}

func inferSourceClass(claims []corev1.PersistentVolumeClaim, target string) (string, error) {
	if len(claims) == 0 {
		return "", errors.New("工作负载没有 PVC")
	}
	classes := map[string]struct{}{}
	for i := range claims {
		pvc := &claims[i]
		class := pvc.Spec.StorageClassName
		if class == nil || *class == "" {
			return "", fmt.Errorf("工作负载的 PVC %s/%s 未设置 StorageClass，请检查该 PVC 或通过 --from 指定源 StorageClass", pvc.Namespace, pvc.Name)
		}
		if *class != target {
			classes[*class] = struct{}{}
		}
	}
	candidates := slices.Sorted(maps.Keys(classes))
	switch len(candidates) {
	case 0:
		return "", fmt.Errorf("工作负载的所有 PVC 已使用目标 StorageClass %q", target)
	case 1:
		return candidates[0], nil
	default:
		return "", fmt.Errorf("工作负载的 PVC 使用多个源 StorageClass（%s），请通过 --from 指定源 StorageClass", strings.Join(candidates, ", "))
	}
}

func (s *StorageMigration) inventory(ctx context.Context, e *nodemigrate.Engine, obj client.Object, claims []corev1.PersistentVolumeClaim, pods []corev1.Pod) error {
	sts, _ := obj.(*appsv1.StatefulSet)
	templates := map[string]bool{}
	slices.SortFunc(claims, func(a, b corev1.PersistentVolumeClaim) int { return strings.Compare(a.Name, b.Name) })
	for i := range claims {
		pvc := &claims[i]
		pv, err := storageVolumeSource(ctx, e.Client, pvc, s.Selection.From)
		if err != nil {
			return err
		}
		names := workloadClaimNodes(pods, pvc.Name)
		if len(names) > 1 && !slices.Contains(pvc.Spec.AccessModes, corev1.ReadWriteMany) {
			return fmt.Errorf("PVC %s 在多个节点使用，需要 ReadWriteMany", pvc.Name)
		}
		temporary := fmt.Sprintf("sc-%s-%d", s.ID, len(s.Volumes)+1)
		s.Volumes = append(s.Volumes, StorageVolume{
			Volume: nodemigrate.Volume{PVC: *pvc.DeepCopy(), PV: *pv, TemporaryPVC: temporary, CopyID: temporary, Phase: phasePlanned},
			Nodes:  names,
		})
		if sts != nil {
			templates[storageClaimTemplate(sts, pvc.Name)] = true
		}
	}
	if len(s.Volumes) == 0 {
		return fmt.Errorf("工作负载没有使用 %s 的 PVC", s.Selection.From)
	}
	if sts != nil {
		for _, template := range sts.Spec.VolumeClaimTemplates {
			if claimInClass(&template, s.Selection.From) || (templates[template.Name] && template.Spec.StorageClassName == nil) {
				s.Templates = append(s.Templates, template.Name)
			}
		}
		if len(s.Templates) > 0 {
			if err := validateStatefulRecreation(sts, pods); err != nil {
				return err
			}
		}
	}
	return s.assertExclusive(ctx, e, obj)
}

func (s *StorageMigration) sourceClaims(ctx context.Context, e *nodemigrate.Engine, obj client.Object, checkReferences bool) ([]corev1.PersistentVolumeClaim, []corev1.Pod, error) {
	claims, pods, err := s.workloadClaims(ctx, e, obj, checkReferences)
	return claimsInClass(claims, s.Selection.From), pods, err
}

func claimsInClass(claims []corev1.PersistentVolumeClaim, class string) []corev1.PersistentVolumeClaim {
	return slices.DeleteFunc(claims, func(pvc corev1.PersistentVolumeClaim) bool {
		return !claimInClass(&pvc, class)
	})
}

func (s *StorageMigration) workloadClaims(ctx context.Context, e *nodemigrate.Engine, obj client.Object, checkReferences bool) ([]corev1.PersistentVolumeClaim, []corev1.Pod, error) {
	pods, err := e.WorkloadPods(ctx, s.workload(obj))
	if err != nil {
		return nil, nil, err
	}
	refs := claimNames(storageTemplate(obj).Spec)
	for _, pod := range pods {
		for name := range claimNames(pod.Spec) {
			refs[name] = true
		}
	}
	var claims corev1.PersistentVolumeClaimList
	if err := e.Client.List(ctx, &claims, client.InNamespace(s.Selection.Namespace)); err != nil {
		return nil, nil, err
	}
	sts, _ := obj.(*appsv1.StatefulSet)
	selected := make([]corev1.PersistentVolumeClaim, 0)
	for i := range claims.Items {
		pvc := &claims.Items[i]
		if refs[pvc.Name] || (sts != nil && storageClaimTemplate(sts, pvc.Name) != "") {
			selected = append(selected, *pvc)
		}
		delete(refs, pvc.Name)
	}
	if checkReferences {
		for ref := range refs {
			return nil, nil, fmt.Errorf("工作负载引用的 PVC %s 不存在", ref)
		}
	}
	return selected, pods, nil
}

func workloadClaimNodes(pods []corev1.Pod, name string) []string {
	var names []string
	for _, pod := range pods {
		if pod.Spec.NodeName != "" && claimNames(pod.Spec)[name] && !slices.Contains(names, pod.Spec.NodeName) {
			names = append(names, pod.Spec.NodeName)
		}
	}
	slices.Sort(names)
	return names
}

func (s *StorageMigration) assertExclusive(ctx context.Context, e *nodemigrate.Engine, obj client.Object) error {
	if err := s.assertExclusiveTemplates(ctx, e.Client, obj); err != nil {
		return err
	}
	pods, err := e.WorkloadPods(ctx, s.workload(obj))
	if err != nil {
		return err
	}
	owned := map[types.UID]bool{}
	for _, pod := range pods {
		owned[pod.UID] = true
	}
	for _, v := range s.Volumes {
		users, err := e.ClaimUsers(ctx, s.Selection.Namespace, v.PVC.Name)
		if err != nil {
			return err
		}
		for _, pod := range users {
			if !owned[pod.UID] {
				return fmt.Errorf("PVC %s 同时被其他 Pod %s 使用", v.PVC.Name, pod.Name)
			}
		}
	}
	return nil
}

func (s *StorageMigration) assertExclusiveTemplates(ctx context.Context, c client.Client, obj client.Object) error {
	for _, controllers := range []client.ObjectList{&appsv1.DeploymentList{}, &appsv1.DaemonSetList{}, &appsv1.StatefulSetList{}} {
		if err := c.List(ctx, controllers, client.InNamespace(s.Selection.Namespace)); err != nil {
			return err
		}
		if err := apimeta.EachListItem(controllers, func(item runtime.Object) error {
			other := item.(client.Object)
			if other.GetUID() == obj.GetUID() {
				return nil
			}
			claims := claimNames(storageTemplate(other).Spec)
			for _, volume := range s.Volumes {
				if claims[volume.PVC.Name] {
					return fmt.Errorf("PVC %s 同时被工作负载 %s 的模板引用", volume.PVC.Name, other.GetName())
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
