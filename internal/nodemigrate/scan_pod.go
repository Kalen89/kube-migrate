package nodemigrate

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/Kalen89/kube-migrate/internal/filesystem"
	"github.com/Kalen89/kube-migrate/internal/moverproto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const MetaLogLimit = moverproto.MetaScanLineLimit + (4 << 10)

func DecodeMetaLog(logs io.Reader) (string, error) {
	data, err := io.ReadAll(io.LimitReader(logs, MetaLogLimit+1))
	if err != nil {
		return "", err
	}
	if len(data) > MetaLogLimit {
		return "", fmt.Errorf("元数据扫描日志超过 %d 字节", MetaLogLimit)
	}
	for line := range bytes.Lines(data) {
		line = bytes.TrimSpace(line)
		// podLogStream requests Kubernetes timestamps before each line.
		if stamp, rest, ok := bytes.Cut(line, []byte(" ")); ok {
			if _, err := time.Parse(time.RFC3339Nano, string(stamp)); err == nil {
				line = rest
			}
		}
		if encoded, ok := bytes.CutPrefix(line, []byte(moverproto.MetaScanPrefix)); ok && len(encoded) != 0 {
			if len(line)+1 > moverproto.MetaScanLineLimit {
				return "", filesystem.ErrManifestLimit
			}
			raw, err := base64.StdEncoding.AppendDecode(nil, encoded)
			if err != nil {
				return "", fmt.Errorf("元数据扫描清单 base64 无效: %w", err)
			}
			return string(raw), nil
		}
	}
	return "", errors.New("元数据扫描日志缺少清单输出行")
}

// ScanCommand defines the complete set of allowed short-lived mover inspections.
func ScanCommand(mode string) []string {
	switch mode {
	case "protocol":
		return []string{"kube-migrate-mover", "protocol"}
	case "inventory", "check-mounts":
		return []string{"kube-migrate-mover", mode, "--path=/volume"}
	case "digest", "tree":
		return []string{"kube-migrate-mover", "verify", "--path=/volume", "--mode=" + mode}
	case "meta-manifest", "final-meta-manifest":
		return []string{"kube-migrate-mover", "meta-scan", "--path=/volume", "--mode=" + mode, "--base64"}
	}
	return nil
}

func scanMode(command []string) string {
	for _, mode := range []string{"inventory", "check-mounts", "digest", "tree", "meta-manifest", "final-meta-manifest"} {
		if slices.Equal(command, ScanCommand(mode)) {
			return mode
		}
	}
	return ""
}

// Only allow webhook-injected, read-only time-zone ConfigMaps. Never permit
// extra mounts over the data, executable, or termination-message paths.
func sameScanMounts(p, want *corev1.Pod) bool {
	if len(p.Spec.Containers) != 1 || len(want.Spec.Containers) != 1 {
		return false
	}
	volumes := make(map[string]corev1.Volume)
	for _, v := range want.Spec.Volumes {
		volumes[v.Name] = v
	}
	extras := map[string]bool{}
	for _, v := range p.Spec.Volumes {
		if expected, ok := volumes[v.Name]; ok {
			if !reflect.DeepEqual(v, expected) {
				return false
			}
			delete(volumes, v.Name)
		} else if _, seen := extras[v.Name]; v.ConfigMap != nil && !seen {
			extras[v.Name] = false
		} else {
			return false
		}
	}
	if len(volumes) > 0 {
		return false
	}
	actual, expected := p.Spec.Containers[0], want.Spec.Containers[0]
	if len(actual.VolumeDevices) > 0 {
		return false
	}
	var required []corev1.VolumeMount
	for _, m := range actual.VolumeMounts {
		if _, exists := extras[m.Name]; !exists {
			required = append(required, m)
			continue
		}
		if !m.ReadOnly || !oneOf(m.MountPath, "/etc/localtime", "/etc/timezone") || m.MountPropagation != nil || m.SubPathExpr != "" {
			return false
		}
		extras[m.Name] = true
	}
	for _, used := range extras {
		if !used {
			return false
		}
	}
	return reflect.DeepEqual(required, expected.VolumeMounts)
}

// SameScanPod validates a stored Pod against the inspection requested by this migration.
func SameScanPod(p, want *corev1.Pod) bool {
	for k, v := range want.Labels {
		if p.Labels[k] != v {
			return false
		}
	}
	s := &p.Spec
	if p.UID == "" || p.Name != want.Name || p.Namespace != want.Namespace ||
		len(s.Containers) != 1 || len(s.InitContainers) > 0 || len(s.EphemeralContainers) > 0 ||
		s.HostNetwork || s.HostPID || s.HostIPC || s.AutomountServiceAccountToken == nil || *s.AutomountServiceAccountToken ||
		s.RestartPolicy != corev1.RestartPolicyNever || !maps.Equal(s.NodeSelector, want.Spec.NodeSelector) || !sameScanMounts(p, want) {
		return false
	}
	c, expected := s.Containers[0], want.Spec.Containers[0]
	sc := c.SecurityContext
	return c.Name == expected.Name && c.Image == expected.Image && slices.Equal(c.Command, expected.Command) &&
		len(c.Args) == 0 && c.Lifecycle == nil && sc != nil && sc.Privileged != nil && !*sc.Privileged &&
		sc.AllowPrivilegeEscalation != nil && !*sc.AllowPrivilegeEscalation &&
		sc.ReadOnlyRootFilesystem != nil && *sc.ReadOnlyRootFilesystem
}

// RunScanPod uses the same ownership checks for node and StorageClass scans.
// Register the re-read before Create: the API server can persist a timed-out request.
func (e *Engine) RunScanPod(ctx context.Context, want *corev1.Pod, mode, node string, report func(filesystem.ScanProgress)) (out string, resultErr error) {
	if len(want.Spec.Containers) != 1 || want.Labels[labelKey] != e.State.ID {
		return "", errors.New("无效的卷扫描任务")
	}
	c := want.Spec.Containers[0]
	if mode == "space" {
		// Storage validates its two fixed BusyBox programs before calling this runner.
		if c.Name != "space" || c.Image != e.State.Options.HelperImage {
			return "", errors.New("无效的容量检查镜像")
		}
	} else if ScanCommand(mode) == nil || !slices.Equal(c.Command, ScanCommand(mode)) {
		return "", errors.New("无效的卷扫描命令或任务标识")
	}
	pod := want.DeepCopy()
	key := client.ObjectKeyFromObject(want)
	owned := func(p *corev1.Pod) bool {
		return (pod.UID == "" || p.UID == pod.UID) && SameScanPod(p, want) && (node == "" || p.Spec.NodeName == "" || p.Spec.NodeName == node)
	}
	var createErr error
	defer func() {
		if apierrors.IsAlreadyExists(createErr) {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		var current corev1.Pod
		err := e.Client.Get(cleanup, key, &current)
		if apierrors.IsNotFound(err) {
			return
		}
		if err == nil {
			// A successful Create proves ownership even if admission changed the
			// requested mounts. After a timeout require the complete expected spec.
			created := createErr == nil && pod.UID != "" && current.UID == pod.UID && current.Labels[labelKey] == e.State.ID
			if !created && !owned(&current) {
				err = fmt.Errorf("拒绝清理身份不符的扫描 Pod %s", want.Name)
			} else {
				err = e.removeScanPod(cleanup, &current)
			}
		}
		resultErr = errors.Join(resultErr, err)
	}()
	if createErr = e.Client.Create(ctx, pod); createErr != nil {
		return "", fmt.Errorf("创建卷扫描 Pod %s: %w", want.Name, createErr)
	}
	if pod.UID == "" || !owned(pod) {
		return "", errors.New("扫描 Pod 身份、挂载或节点改变")
	}
	container := want.Spec.Containers[0].Name
	meta := mode == "meta-manifest" || mode == "final-meta-manifest"
	var msg string
	var streamed bool
	logsCtx, cancel := context.WithCancel(ctx)
	var progressDone chan struct{}
	defer func() {
		cancel()
		if progressDone != nil {
			<-progressDone
		}
	}()
	timeout := e.State.Options.CopyTimeout
	if mode == "protocol" || mode == "space" {
		timeout = e.State.Options.WaitTimeout
	}
	err := e.WaitWithTimeout(ctx, "卷扫描 Pod "+pod.Name, timeout, func(ctx context.Context) (bool, error) {
		var live corev1.Pod
		if err := e.Client.Get(ctx, key, &live); err != nil {
			return false, err
		}
		if live.DeletionTimestamp != nil || !owned(&live) {
			return false, errors.New("扫描 Pod 身份、挂载或节点改变")
		}
		if !streamed && (live.Status.Phase == corev1.PodRunning || live.Status.Phase == corev1.PodSucceeded) && mode == "inventory" {
			if e.LogStream == nil {
				return false, errors.New("缺少卷清单日志读取器")
			}
			logs, err := e.LogStream(ctx, pod.Namespace, pod.Name, container, nil)
			if err != nil {
				return false, err
			}
			defer logs.Close()
			out, err = moverproto.ReadInventory(logs)
			if err != nil {
				return false, fmt.Errorf("读取卷清单失败，请检查 mover 协议和日志完整性: %w", err)
			}
			streamed = true
		}
		if live.Status.Phase == corev1.PodRunning && mode == "digest" && report != nil && e.LogStream != nil && progressDone == nil {
			progressDone = make(chan struct{})
			go func() {
				defer close(progressDone)
				logs, err := e.LogStream(logsCtx, pod.Namespace, pod.Name, container, nil)
				if err != nil {
					return
				}
				defer logs.Close()
				readScanStderr(logs, &bytes.Buffer{}, report)
			}()
		}
		if !terminalPod(&live) {
			return false, nil
		}
		if mode == "protocol" {
			out = live.Spec.NodeName
			if out == "" {
				return false, errors.New("协议预检未返回节点")
			}
		}
		if node != "" && live.Spec.NodeName != node {
			return false, errors.New("扫描节点不匹配")
		}
		completed := false
		for _, s := range live.Status.ContainerStatuses {
			if done := s.State.Terminated; s.Name == container && done != nil && done.Signal == 0 && done.Reason != "ContainerStatusUnknown" && s.State.Waiting == nil && s.State.Running == nil {
				if meta && done.ExitCode == filesystem.ManifestLimitExitCode {
					return false, filesystem.ErrManifestLimit
				}
				if done.ExitCode == 0 {
					completed, msg = true, done.Message
				}
			}
		}
		if !completed || live.Status.Phase != corev1.PodSucceeded || oneOf(live.Status.Reason, "NodeLost", "Evicted") {
			return false, fmt.Errorf("扫描 Pod %s 失败，未确认容器 %s 正常退出（%s）", live.Name, container, live.Status.Reason)
		}
		if !meta && msg == "" {
			return false, errors.New("卷扫描 Pod 未返回校验摘要或预检结果")
		}
		return true, nil
	})
	if err != nil {
		return "", err
	}
	if mode == "inventory" || mode == "protocol" {
		if err := moverproto.ValidateRuntime(msg); err != nil {
			return "", fmt.Errorf("mover 协议预检失败: %w", err)
		}
		return out, nil
	}
	if !meta {
		return msg, nil
	}
	if e.LogStream == nil {
		return "", errors.New("缺少元数据清单日志读取器")
	}
	logs, err := e.LogStream(ctx, pod.Namespace, pod.Name, container, nil)
	if err != nil {
		return "", err
	}
	defer logs.Close()
	return DecodeMetaLog(logs)
}

func (e *Engine) removeScanPod(ctx context.Context, pod *corev1.Pod) error {
	if pod.UID == "" || pod.Labels[labelKey] != e.State.ID {
		return errors.New("扫描 Pod 身份不符，拒绝清理")
	}
	if err := e.Client.Delete(ctx, pod, &client.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &pod.UID}}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return e.Wait(ctx, "释放只读扫描卷", func(ctx context.Context) (bool, error) {
		var live corev1.Pod
		err := e.Client.Get(ctx, client.ObjectKeyFromObject(pod), &live)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		if err == nil && live.UID != pod.UID {
			return false, errors.New("扫描 Pod 身份改变")
		}
		return false, err
	})
}
