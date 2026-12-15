package nodemigrate

import (
	"context"
	"errors"
	"fmt"
	"slices"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (e *Engine) checkNodeAccess(ctx context.Context) error {
	if _, ok := e.Client.(client.WithWatch); !ok {
		return errors.New("迁移需要 Kubernetes Pod Watch")
	}
	if hasPendingScans(e.State) && e.Hosts == nil {
		return errors.New("卷扫描器未初始化")
	}
	scanNamespaces := map[string]bool{}
	for _, w := range e.State.Workloads {
		for _, v := range workloadVolumes(w) {
			if needsScan(v) {
				scanNamespaces[w.Namespace] = true
			}
		}
	}
	for _, ns := range e.State.Options.Namespaces {
		checks := []authorizationv1.ResourceAttributes{{Namespace: ns, Verb: "watch", Resource: "pods"},
			{Namespace: ns, Verb: "create", Resource: "pods", Subresource: "eviction"}}
		if scanNamespaces[ns] {
			checks = append(checks, authorizationv1.ResourceAttributes{Namespace: ns, Verb: "get", Resource: "pods", Subresource: "log"})
		}
		for _, a := range checks {
			review := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{ResourceAttributes: &a}}
			if err := e.Client.Create(ctx, review); err != nil {
				return fmt.Errorf("检查 %s 迁移权限: %w", ns, err)
			}
			if !review.Status.Allowed {
				resource := a.Resource
				if a.Subresource != "" {
					resource += "/" + a.Subresource
				}
				return fmt.Errorf("命名空间 %s 缺少 %s %s 权限", ns, a.Verb, resource)
			}
		}
	}
	return nil
}

// A long-running Pod's own resourceVersion can already be compacted.
// LIST by name returns a fresh snapshot even when the Pod hasn't changed.
func (e *Engine) evictionSnapshot(ctx context.Context, w *Workload) (*corev1.Pod, string, error) {
	var list corev1.PodList
	opts := &client.ListOptions{Raw: &metav1.ListOptions{FieldSelector: fields.OneTermEqualSelector("metadata.name", w.Instance.Pod.Name).String()}}
	if err := e.Client.List(ctx, &list, client.InNamespace(w.Namespace), opts); err != nil {
		return nil, "", err
	}
	for i := range list.Items {
		p := &list.Items[i]
		if p.Name != w.Instance.Pod.Name {
			continue
		}
		if p.UID != w.Instance.Pod.UID || p.Spec.NodeName != e.State.Source.Name {
			return nil, "", errors.New("源实例已替换")
		}
		return p, list.ResourceVersion, nil
	}
	return nil, list.ResourceVersion, nil
}

// Record the version before eviction. A restart can replay the terminal event,
// but cannot turn a missing Pod or an expired watch into evidence of a stop.
func (e *Engine) watchExit(ctx context.Context, w *Workload) (watch.Interface, error) {
	c, ok := e.Client.(client.WithWatch)
	rv := w.Instance.EvictionResourceVersion
	if !ok || rv == "" || rv == "0" {
		return nil, errors.New("缺少驱逐前 Pod Watch 起点，无法确认停写")
	}
	opts := &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: rv, FieldSelector: fields.OneTermEqualSelector("metadata.name", w.Instance.Pod.Name).String()}}
	stream, err := c.Watch(ctx, &corev1.PodList{}, client.InNamespace(w.Namespace), opts)
	if err != nil {
		return nil, fmt.Errorf("建立原 Pod 退出观测: %w", err)
	}
	return stream, nil
}

func (e *Engine) waitForExit(ctx context.Context, w *Workload, events watch.Interface) error {
	original := &w.Instance.Pod

	for {
		select {
		case <-ctx.Done():
			return fmt.Errorf("等待原 Pod 正常退出: %w", ctx.Err())
		case event, ok := <-events.ResultChan():
			if !ok {
				return errors.New("原 Pod 退出观测中断，禁止切换")
			}
			if event.Type == watch.Error {
				return fmt.Errorf("原 Pod 退出观测失败: %w", apierrors.FromObject(event.Object))
			}
			p, ok := event.Object.(*corev1.Pod)
			if !ok || p.Name != original.Name || p.Namespace != original.Namespace {
				continue
			}
			if p.UID != original.UID || p.Spec.NodeName != e.State.Source.Name {
				return errors.New("原 Pod 身份发生变化，禁止切换")
			}
			if p.Status.Reason == "NodeLost" || p.Status.Reason == "Evicted" || p.Status.Phase == corev1.PodUnknown {
				return errors.New("原 Pod 非正常退出或节点失联，禁止切换")
			}
			if event.Type != watch.Deleted {
				continue
			}
			if !terminalPod(p) {
				return errors.New("原 Pod 已消失但未观察到终止状态，禁止继续复制或改绑")
			}
			// A force-delete, loss of a node, or partial kubelet update must
			// never turn an absent Pod or a stale phase into a successful stop.
			for _, statuses := range [][]corev1.ContainerStatus{p.Status.ContainerStatuses, p.Status.InitContainerStatuses, p.Status.EphemeralContainerStatuses} {
				for _, s := range statuses {
					if s.State.Terminated == nil || s.State.Terminated.Reason == "ContainerStatusUnknown" || s.State.Running != nil || s.State.Waiting != nil {
						return fmt.Errorf("原 Pod 容器 %s 未明确终止", s.Name)
					}
				}
			}
			recorded := func(statuses []corev1.ContainerStatus, name string) bool {
				return slices.ContainsFunc(statuses, func(status corev1.ContainerStatus) bool { return status.Name == name })
			}
			for _, c := range original.Spec.Containers {
				if !recorded(p.Status.ContainerStatuses, c.Name) {
					return fmt.Errorf("原 Pod 缺少容器 %s 终止记录", c.Name)
				}
			}
			for _, c := range original.Spec.InitContainers {
				if c.RestartPolicy != nil && *c.RestartPolicy == corev1.ContainerRestartPolicyAlways && !recorded(p.Status.InitContainerStatuses, c.Name) {
					return fmt.Errorf("原 Pod 缺少 sidecar %s 终止记录", c.Name)
				}
			}
			for _, c := range original.Spec.EphemeralContainers {
				if !recorded(p.Status.EphemeralContainerStatuses, c.Name) {
					return fmt.Errorf("原 Pod 缺少临时容器 %s 终止记录", c.Name)
				}
			}
			return nil
		}
	}
}
