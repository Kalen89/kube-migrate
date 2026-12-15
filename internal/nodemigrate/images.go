package nodemigrate

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"

	"github.com/google/go-containerregistry/pkg/name"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const warmCommand = "/__kube_migrate_image_cache_only__"

func normalizeImage(value string) (string, error) {
	ref, err := name.ParseReference(value, name.WeakValidation, name.WithDefaultRegistry("docker.io"))
	if err != nil {
		return "", err
	}
	return strings.Replace(ref.Name(), "index.docker.io/", "docker.io/", 1), nil
}

func normalizedImageCache(refs []string) map[string]bool {
	images := make(map[string]bool)
	for _, value := range refs {
		ref, err := normalizeImage(value)
		if err == nil {
			images[ref] = true
		}
	}
	return images
}

func (e *Engine) imageCacheFor(ctx context.Context, host Host) (map[string]bool, error) {
	var node corev1.Node
	if err := e.Client.Get(ctx, types.NamespacedName{Name: host.Name}, &node); err != nil {
		return nil, err
	}
	var refs []string
	for _, item := range node.Status.Images {
		refs = append(refs, item.Names...)
	}
	return normalizedImageCache(refs), nil
}

type imageGroup struct {
	host      Host
	namespace string
	secrets   []corev1.LocalObjectReference
	images    map[string]struct{}
}

func (e *Engine) imageGroups(ctx context.Context, resolveSecrets bool) ([]imageGroup, error) {
	groups := make(map[string]*imageGroup)
	groupFor := func(host Host, namespace string, secrets []corev1.LocalObjectReference) *imageGroup {
		keyBytes, _ := json.Marshal(secrets)
		key := host.Name + "/" + namespace + "/" + string(keyBytes)
		if groups[key] == nil {
			groups[key] = &imageGroup{host: host, namespace: namespace, secrets: secrets, images: make(map[string]struct{})}
		}
		return groups[key]
	}
	for _, w := range e.State.Workloads {
		if w.Phase == phaseStarted {
			continue
		}
		var secrets []corev1.LocalObjectReference
		if resolveSecrets {
			var err error
			secrets, err = e.workloadPullSecrets(ctx, w.Namespace, &w.Template.Spec)
			if err != nil {
				return nil, err
			}
		}
		sort.Slice(secrets, func(i, j int) bool { return secrets[i].Name < secrets[j].Name })
		group := groupFor(e.State.TargetConfig, w.Namespace, secrets)
		containers := append(append([]corev1.Container(nil), w.Template.Spec.InitContainers...), w.Template.Spec.Containers...)
		for _, container := range containers {
			group.images[container.Image] = struct{}{}
		}
		if pendingCopy(w) {
			options := e.State.Options
			if options.HelperImage == "" {
				return nil, errors.New("迁移助手镜像尚未配置")
			}
			if options.MoverImage == "" {
				return nil, errors.New("迁移复制助手镜像尚未配置")
			}
			toolSecrets := func(name string) []corev1.LocalObjectReference {
				if resolveSecrets {
					if refs := e.State.RegistrySecrets(name); len(refs) > 0 || options.RegistryRepository != "" {
						return refs
					}
				}
				return secrets
			}
			mover := toolSecrets(options.MoverPullSecret)
			groupFor(e.State.TargetConfig, w.Namespace, toolSecrets(options.HelperPullSecret)).images[options.HelperImage] = struct{}{}
			groupFor(e.State.TargetConfig, w.Namespace, mover).images[options.MoverImage] = struct{}{}
			groupFor(e.State.SourceConfig, w.Namespace, mover).images[options.MoverImage] = struct{}{}
		}
	}
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]imageGroup, 0, len(keys))
	for _, key := range keys {
		result = append(result, *groups[key])
	}
	return result, nil
}

func (e *Engine) warmImages(ctx context.Context) error {
	if err := e.cleanupWarmPods(ctx); err != nil {
		return err
	}
	groups, err := e.imageGroups(ctx, true)
	if err != nil {
		return err
	}
	for i, group := range groups {
		available, err := e.imageCacheFor(ctx, group.host)
		if err != nil {
			return err
		}
		type missingImage struct{ original, canonical string }
		var missing []missingImage
		for image := range group.images {
			ref, err := normalizeImage(image)
			if err != nil {
				return err
			}
			if !available[ref] {
				missing = append(missing, missingImage{image, ref})
			}
		}
		if len(missing) == 0 {
			e.logf("所需镜像已缓存 node=%s namespace=%s count=%d", group.host.Name, group.namespace, len(group.images))
			e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "image-prewarm", Message: "所需镜像已就绪", Fields: map[string]string{"node": group.host.Name, "namespace": group.namespace, "count": strconv.Itoa(len(group.images))}})
			continue
		}
		sort.Slice(missing, func(i, j int) bool { return missing[i].original < missing[j].original })
		for j, candidate := range missing {
			image, ref := candidate.original, candidate.canonical
			if available[ref] {
				continue
			}
			e.logf("预热所需镜像 %d/%d node=%s namespace=%s image=%s", j+1, len(missing), group.host.Name, group.namespace, image)
			e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "image-prewarm", Message: "预热迁移所需镜像", Fields: map[string]string{"node": group.host.Name, "image": image, "index": strconv.Itoa(j + 1), "total": strconv.Itoa(len(missing))}})
			if err := e.warmGroup(ctx, group, []string{image}, fmt.Sprintf("%d-%d", i, j)); err != nil {
				return err
			}
			available[ref] = true
		}
	}
	return nil
}

func (e *Engine) hostHostnameLabel(host Host) string {
	switch host.Name {
	case e.State.Source.Name:
		return e.State.Source.Hostname
	case e.State.Target.Name:
		return e.State.Target.Hostname
	default:
		return host.Name
	}
}

func (e *Engine) warmGroup(ctx context.Context, group imageGroup, images []string, index string) error {
	if group.host.Name == "" {
		group.host = e.State.TargetConfig
	}
	hostLabel := e.hostHostnameLabel(group.host)
	taints := e.State.TargetTaints
	if group.host.Name == e.State.Source.Name {
		taints = e.State.SourceTaints
	}
	name := fmt.Sprintf("km-migration-warm-%s-%s", e.State.ID, index)
	key := types.NamespacedName{Namespace: group.namespace, Name: name}
	var pod corev1.Pod
	err := e.Client.Get(ctx, key, &pod)
	if apierrors.IsNotFound(err) {
		containers := make([]corev1.Container, 0, len(images))
		for i, image := range images {
			containers = append(containers, corev1.Container{Name: fmt.Sprintf("cache-%d", i), Image: image, ImagePullPolicy: corev1.PullIfNotPresent,
				// Deliberately never execute the application's ENTRYPOINT, even in shell-less images.
				Command: []string{warmCommand}, Resources: serviceResourceFor("helper", e.State.Options.HelperResources)})
		}
		pod = corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: group.namespace, Labels: map[string]string{labelKey: e.State.ID}},
			Spec: corev1.PodSpec{RestartPolicy: corev1.RestartPolicyNever, AutomountServiceAccountToken: pointer(false),
				TerminationGracePeriodSeconds: pointer(int64(0)), NodeSelector: map[string]string{hostnameLabel: hostLabel},
				Tolerations: append(helperTolerations(taints), corev1.Toleration{Key: "node.kubernetes.io/unschedulable", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}), ImagePullSecrets: group.secrets, Containers: containers}}
		if err = e.Client.Create(ctx, &pod); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if pod.Labels[labelKey] != e.State.ID || pod.Spec.NodeSelector[hostnameLabel] != hostLabel {
		return errors.New("镜像预热 Pod 不属于本次迁移")
	}
	e.logf("在 %s 认证预热 %d 个镜像，不执行应用入口", group.namespace, len(images))
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "image-prewarm", Message: "使用本次镜像预热 Pod；只拉取和解包镜像，不执行应用入口", Fields: map[string]string{"node": group.host.Name, "pod": key.String(), "image": strings.Join(images, ",")}})
	lastObservation := ""
	if err = e.Wait(ctx, "所需镜像运行文件系统已解包", func(ctx context.Context) (bool, error) {
		var current corev1.Pod
		if err := e.Client.Get(ctx, key, &current); err != nil {
			return false, err
		}
		if current.UID == "" || current.UID != pod.UID || current.Labels[labelKey] != e.State.ID || current.DeletionTimestamp != nil || (current.Spec.NodeName != "" && current.Spec.NodeName != group.host.Name) {
			return false, errors.New("预热 Pod 或节点身份改变")
		}
		if len(current.Spec.Containers) != len(images) || !safeHelperVolumes(&current, "") {
			return false, errors.New("预热 Pod 容器或挂载改变")
		}
		for i, image := range images {
			c := current.Spec.Containers[i]
			if c.Image != image || len(c.Command) != 1 || c.Command[0] != warmCommand {
				return false, errors.New("预热镜像或入口被改变")
			}
			ready := false
			for _, status := range current.Status.ContainerStatuses {
				if status.Name != c.Name {
					continue
				}
				if status.State.Running != nil {
					return false, errors.New("预热容器意外运行")
				}
				ready = status.ImageID != "" && status.ContainerID != ""
				if term := status.State.Terminated; term != nil {
					if term.ExitCode == 0 {
						return false, errors.New("预热命令意外执行成功")
					}
					ready = ready || strings.Contains(term.Message, warmCommand)
				}
				if waiting := status.State.Waiting; waiting != nil {
					if oneOf(waiting.Reason, "InvalidImageName", "ImagePullBackOff", "ErrImagePull") {
						e.observeWarmPod(ctx, &pod, group.host.Name, images, &lastObservation)
						return false, fmt.Errorf("节点 %s 拉取镜像 %s 失败: %s", group.host.Name, image, waiting.Reason)
					}
					ready = ready || oneOf(waiting.Reason, "RunContainerError", "CreateContainerError", "StartError", "CreateContainerConfigError") && strings.Contains(waiting.Message, warmCommand)
				}
			}
			if !ready {
				e.observeWarmPod(ctx, &pod, group.host.Name, images, &lastObservation)
				return false, nil
			}
		}
		return current.Spec.NodeName == group.host.Name, nil
	}); err != nil {
		return err
	} // Keep the owned Pod for inspection/resume after a failed pull.
	e.observe(progress.Event{Level: progress.Info, Kind: "message", Stage: "image-prewarm", Message: "镜像已就绪，开始清理预热 Pod", Fields: map[string]string{"node": group.host.Name, "pod": key.String(), "image": strings.Join(images, ",")}})
	if err = e.Client.Delete(ctx, &pod, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return e.Wait(ctx, "预热 Pod 清理", func(ctx context.Context) (bool, error) {
		var current corev1.Pod
		err := e.Client.Get(ctx, key, &current)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	})
}

// Pod diagnostics are best-effort observations. They cannot fail a warm-up or
// treat the deliberately nonexistent cache-only entrypoint as an image failure.
func (e *Engine) observeWarmPod(ctx context.Context, expected *corev1.Pod, node string, images []string, last *string) {
	if e.Progress == nil {
		return
	}
	key := client.ObjectKeyFromObject(expected)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var pod corev1.Pod
	if err := e.Client.Get(ctx, key, &pod); err != nil {
		if *last != "api-read-failed" {
			e.observe(progress.Event{Level: progress.Debug, Kind: "message", Stage: "image-prewarm", Message: "暂未取得镜像预热 Pod 状态，继续等待", Fields: map[string]string{"node": node, "pod": key.String(), "image": strings.Join(images, ",")}, Err: err})
			*last = "api-read-failed"
		}
		return
	}
	if expected.UID == "" || expected.Labels[labelKey] == "" || pod.UID != expected.UID || pod.Labels[labelKey] != expected.Labels[labelKey] {
		if *last != "identity-changed" {
			e.observe(progress.Event{Level: progress.Debug, Kind: "message", Stage: "image-prewarm", Message: "镜像预热 Pod 身份无法确认，忽略其状态；缓存检查继续", Fields: map[string]string{"node": node, "pod": key.String(), "reason": "identity-changed"}})
			*last = "identity-changed"
		}
		return
	}
	level, reason, message := progress.Wait, string(pod.Status.Phase), "等待预热镜像缓存与解包完成"
	hint := ""
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse {
			level, reason, message = progress.Warn, condition.Reason, "镜像预热 Pod 尚未调度成功"
			hint = warmDiagnosticHint(condition.Message)
		}
	}
	for _, status := range append(append([]corev1.ContainerStatus(nil), pod.Status.InitContainerStatuses...), pod.Status.ContainerStatuses...) {
		if waiting := status.State.Waiting; waiting != nil {
			switch waiting.Reason {
			case "ErrImagePull", "ImagePullBackOff", "InvalidImageName":
				level, reason, message = progress.Warn, waiting.Reason, "镜像预热等待镜像拉取恢复"
				hint = warmDiagnosticHint(waiting.Message)
			case "RunContainerError":
				if level != progress.Warn {
					level, reason, message = progress.Debug, waiting.Reason, "预热探针不执行应用入口，容器入口拒绝执行属于预期；仍以缓存解包检查为准"
				}
			default:
				if level != progress.Warn {
					reason = waiting.Reason
				}
			}
		}
	}
	identity := string(level) + "/" + reason + "/" + hint
	if identity == *last {
		return
	}
	*last = identity
	e.observe(progress.Event{Level: level, Kind: "wait", Stage: "image-prewarm", Message: message, Fields: map[string]string{"node": node, "pod": key.String(), "image": strings.Join(images, ","), "reason": reason, "hint": hint}})
}

// Return only fixed hints for recognized diagnostics. Arbitrary runtime messages
// can contain credential-bearing URLs and must not be copied into progress.
func warmDiagnosticHint(message string) string {
	text := strings.ToLower(message)
	for _, category := range []struct {
		needles []string
		hint    string
	}{
		{[]string{"401", "403", "unauthorized", "denied"}, "镜像仓库认证或访问权限被拒绝"},
		{[]string{"manifest unknown", "not found"}, "镜像名称或标签不存在"},
		{[]string{"x509"}, "镜像仓库证书校验失败"},
		{[]string{"timeout", "timed out", "dial tcp", "connection refused", "no such host", "network is unreachable"}, "镜像仓库网络连接失败或超时"},
		{[]string{"insufficient cpu", "insufficient memory"}, "节点可分配的 CPU 或内存不足"},
		{[]string{"untolerated taint"}, "节点污点没有对应容忍配置"},
		{[]string{"selector", "affinity"}, "节点选择或亲和性约束未满足"},
	} {
		for _, needle := range category.needles {
			if strings.Contains(text, needle) {
				return category.hint
			}
		}
	}
	return ""
}

func (e *Engine) cleanupWarmPods(ctx context.Context) error {
	var pods corev1.PodList
	if err := e.Client.List(ctx, &pods, client.MatchingLabels{labelKey: e.State.ID}); err != nil {
		return err
	}
	for _, pod := range pods.Items {
		if !strings.HasPrefix(pod.Name, "km-migration-warm-"+e.State.ID+"-") {
			continue
		}
		if (pod.Spec.NodeSelector[hostnameLabel] != e.State.Target.Hostname && pod.Spec.NodeSelector[hostnameLabel] != e.State.Source.Hostname) || !safeHelperVolumes(&pod, "") {
			return errors.New("残留预热 Pod 发生配置漂移")
		}
		if err := e.Client.Delete(ctx, &pod, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}}); err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		key := client.ObjectKeyFromObject(&pod)
		if err := e.Wait(ctx, "上次预热 Pod 退出", func(ctx context.Context) (bool, error) {
			var current corev1.Pod
			err := e.Client.Get(ctx, key, &current)
			if apierrors.IsNotFound(err) {
				return true, nil
			}
			return false, err
		}); err != nil {
			return err
		}
	}
	return nil
}

// Admission webhooks can add read-only ConfigMaps (for example time zones).
// The binding helper may also mount its one expected temporary claim.
func safeHelperVolumes(pod *corev1.Pod, claim string) bool {
	claims := 0
	allowed := make(map[string]bool)
	for _, volume := range pod.Spec.Volumes {
		switch {
		case claim != "" && volume.Name == "data" && volume.PersistentVolumeClaim != nil && volume.PersistentVolumeClaim.ClaimName == claim:
			claims++
			allowed[volume.Name] = false
		case volume.ConfigMap != nil:
			allowed[volume.Name] = true
		default:
			return false
		}
	}
	if (claim != "" && claims != 1) || (claim == "" && claims != 0) {
		return false
	}
	for _, container := range append(append([]corev1.Container(nil), pod.Spec.InitContainers...), pod.Spec.Containers...) {
		if len(container.VolumeDevices) != 0 {
			return false
		}
		for _, mount := range container.VolumeMounts {
			readOnly, exists := allowed[mount.Name]
			if !exists || (readOnly && !mount.ReadOnly) {
				return false
			}
		}
	}
	return true
}
