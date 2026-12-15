package storagemigrate

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	clientwatch "k8s.io/client-go/tools/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

const sourceWatchMark = "kube-migrate.io/storage-watch"

type podCheckpoint struct {
	version string
	changed map[string]bool
}

type sourceWatch struct {
	stream  *clientwatch.RetryWatcher
	cancel  context.CancelFunc
	done    chan struct{}
	err     error
	mu      sync.Mutex
	marker  types.UID
	token   string
	reached chan podCheckpoint
}

func watchHistoryLost(err error) bool {
	return apierrors.IsResourceExpired(err) || apierrors.IsGone(err)
}

func startSourceWatch(ctx context.Context, c client.WithWatch, namespace, version string, claims map[string]bool) (*sourceWatch, error) {
	ctx, cancel := context.WithCancel(ctx)
	open := func(options metav1.ListOptions) (watch.Interface, error) {
		return c.Watch(ctx, &corev1.PodList{}, client.InNamespace(namespace), &client.ListOptions{Raw: &options})
	}
	first, err := open(metav1.ListOptions{ResourceVersion: version, AllowWatchBookmarks: true})
	if err != nil {
		cancel()
		return nil, err
	}
	// Open the first request synchronously to surface authorization and history errors.
	stream, err := clientwatch.NewRetryWatcher(version, &cache.ListWatch{WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
		if first != nil {
			initial := first
			first = nil
			return initial, nil
		}
		reopened, err := open(options)
		if watchHistoryLost(err) {
			events := make(chan watch.Event, 1)
			events <- watch.Event{Type: watch.Error, Object: &apierrors.NewResourceExpired(err.Error()).ErrStatus}
			close(events)
			return watch.NewProxyWatcher(events), nil
		}
		return reopened, err
	}})
	if err != nil {
		first.Stop()
		cancel()
		return nil, err
	}
	w := &sourceWatch{stream: stream, cancel: cancel, done: make(chan struct{})}
	go w.consume(claims)
	return w, nil
}

func (w *sourceWatch) stop() {
	w.cancel()
	w.stream.Stop()
	<-w.done
}

func (w *sourceWatch) consume(claims map[string]bool) {
	defer close(w.done)
	changed := make(map[string]bool)
	for event := range w.stream.ResultChan() {
		if event.Type == watch.Error {
			w.err = apierrors.FromObject(event.Object)
			return
		}
		pod, ok := event.Object.(*corev1.Pod)
		if !ok {
			w.err = errors.New("Pod 监听返回了其他资源")
			return
		}
		for _, volume := range pod.Spec.Volumes {
			claim := volume.PersistentVolumeClaim
			if claim != nil && claims[claim.ClaimName] && !claim.ReadOnly && mayWriteVolume(&pod.Spec, volume.Name) {
				changed[claim.ClaimName] = true
			}
		}
		w.mu.Lock()
		if mark := pod.Annotations[sourceWatchMark]; mark != "" && mark == w.token && pod.UID == w.marker {
			w.reached <- podCheckpoint{version: pod.ResourceVersion, changed: changed}
			w.token = ""
			changed = make(map[string]bool)
		}
		w.mu.Unlock()
	}
	w.err = errors.New("Pod 监听意外关闭")
}

func mayWriteVolume(spec *corev1.PodSpec, name string) bool {
	uses := false
	check := func(mounts []corev1.VolumeMount, devices []corev1.VolumeDevice) bool {
		for _, device := range devices {
			if device.Name == name {
				return true
			}
		}
		for _, mount := range mounts {
			if mount.Name == name {
				uses = true
				if !mount.ReadOnly {
					return true
				}
			}
		}
		return false
	}
	for _, container := range spec.Containers {
		if check(container.VolumeMounts, container.VolumeDevices) {
			return true
		}
	}
	for _, container := range spec.InitContainers {
		if check(container.VolumeMounts, container.VolumeDevices) {
			return true
		}
	}
	for _, container := range spec.EphemeralContainers {
		if check(container.VolumeMounts, container.VolumeDevices) {
			return true
		}
	}
	return !uses
}

type sourceObservation struct {
	runner *storageRunner
	client client.WithWatch
	stream *sourceWatch
	marker corev1.Pod
	claims map[string]bool
}

func (r *storageRunner) newSourceObservation(ctx context.Context) (*sourceObservation, error) {
	c, ok := r.Client.(client.WithWatch)
	if !ok {
		return nil, errors.New("StorageClass 迁移需要支持 Pod 监听的 Kubernetes 客户端")
	}
	s := r.state
	o := &sourceObservation{runner: r, client: c, claims: make(map[string]bool, len(s.Volumes))}
	for _, v := range s.Volumes {
		o.claims[v.PVC.Name] = true
	}
	if err := o.open(ctx); err != nil {
		return nil, err
	}
	if err := o.ensureMarker(ctx); err != nil {
		o.stream.stop()
		return nil, err
	}
	return o, nil
}

func (o *sourceObservation) open(ctx context.Context) error {
	s := o.runner.state
	namespace := s.Selection.Namespace
	if s.PodResourceVersion != "" {
		w, err := startSourceWatch(ctx, o.client, namespace, s.PodResourceVersion, o.claims)
		if err == nil {
			o.stream = w
			return nil
		}
		if !watchHistoryLost(err) {
			return fmt.Errorf("恢复 Pod 监听: %w", err)
		}
	}
	// A fresh list gives a new start point, but cannot establish what happened
	// during the gap. Invalidate prior copies before saving that new point.
	var pods corev1.PodList
	if err := o.client.List(ctx, &pods, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("读取 Pod 监听起点: %w", err)
	}
	if pods.ResourceVersion == "" || pods.ResourceVersion == "0" {
		return errors.New("Pod 列表缺少有效 resourceVersion")
	}
	w, err := startSourceWatch(ctx, o.client, namespace, pods.ResourceVersion, o.claims)
	if err != nil {
		return fmt.Errorf("启动 Pod 监听: %w", err)
	}
	if err := o.runner.invalidateCopies(ctx, o.claims, true); err != nil {
		w.stop()
		return err
	}
	s.PodResourceVersion = pods.ResourceVersion
	if err := s.save(); err != nil {
		w.stop()
		return err
	}
	o.stream = w
	return nil
}

func (o *sourceObservation) ensureMarker(ctx context.Context) error {
	s := o.runner.state
	key := client.ObjectKey{Namespace: s.Selection.Namespace, Name: "storage-watch-" + s.ID}
	err := o.client.Get(ctx, key, &o.marker)
	if apierrors.IsNotFound(err) {
		o.marker = corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name, Labels: map[string]string{labelKey: s.ID}},
			Spec: corev1.PodSpec{
				AutomountServiceAccountToken: pointer(false),
				SchedulingGates:              []corev1.PodSchedulingGate{{Name: sourceWatchMark}},
				ImagePullSecrets:             o.runner.State.RegistrySecrets(s.Selection.HelperPullSecret),
				Containers:                   []corev1.Container{{Name: "watch", Image: s.Selection.HelperImage, Resources: nodemigrate.DefaultServiceResources()}},
			},
		}
		err = o.client.Create(ctx, &o.marker)
	}
	if err != nil {
		return fmt.Errorf("准备 Pod 监听检查点: %w", err)
	}
	if o.marker.UID == "" || o.marker.Labels[labelKey] != s.ID || o.marker.Spec.NodeName != "" ||
		o.marker.DeletionTimestamp != nil || len(o.marker.Spec.Volumes) != 0 || len(o.marker.OwnerReferences) != 0 ||
		len(o.marker.Spec.SchedulingGates) != 1 || o.marker.Spec.SchedulingGates[0].Name != sourceWatchMark ||
		len(o.marker.Spec.Containers) != 1 || o.marker.Spec.Containers[0].Name != "watch" ||
		len(o.marker.Spec.InitContainers) != 0 || len(o.marker.Spec.EphemeralContainers) != 0 {
		return errors.New("同名 Pod 监听检查点身份或安全规格不符")
	}
	return nil
}

func (o *sourceObservation) close() error {
	if o.stream != nil {
		o.stream.stop()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := o.client.Delete(ctx, &o.marker, client.Preconditions{UID: &o.marker.UID})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("清理 Pod 监听检查点: %w", err)
	}
	return nil
}

func (o *sourceObservation) checkpoint(ctx context.Context) (podCheckpoint, error) {
	// The watch must see this exact Pod event before its earlier events are
	// considered complete. Resource versions are opaque and cannot be sorted.
	timeout := o.runner.State.Options.WaitTimeout
	if timeout <= 0 {
		timeout = time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	w := o.stream
	token := rand.Text()
	reached := make(chan podCheckpoint, 1)
	w.mu.Lock()
	w.marker, w.token, w.reached = o.marker.UID, token, reached
	w.mu.Unlock()
	patch := []byte(fmt.Sprintf(`{"metadata":{"uid":%q,"annotations":{%q:%q}}}`, o.marker.UID, sourceWatchMark, token))
	if err := o.client.Patch(ctx, &o.marker, client.RawPatch(types.MergePatchType, patch)); err != nil {
		return podCheckpoint{}, fmt.Errorf("写入 Pod 监听检查点: %w", err)
	}
	select {
	case point := <-reached:
		return point, nil
	case <-w.done:
		return podCheckpoint{}, w.err
	case <-ctx.Done():
		return podCheckpoint{}, fmt.Errorf("等待 Pod 监听追上检查点: %w", ctx.Err())
	}
}

func (o *sourceObservation) check(ctx context.Context) error {
	point, err := o.checkpoint(ctx)
	if watchHistoryLost(err) {
		o.stream.stop()
		o.stream = nil
		if err := o.open(ctx); err != nil {
			return err
		}
		point, err = o.checkpoint(ctx)
	}
	if err != nil {
		return err
	}
	if err := o.runner.invalidateCopies(ctx, point.changed, false); err != nil {
		return err
	}
	o.runner.state.PodResourceVersion = point.version
	return o.runner.state.save()
}

func (r *storageRunner) invalidateCopies(ctx context.Context, claims map[string]bool, gap bool) error {
	for _, v := range r.state.Volumes {
		if claims[v.PVC.Name] && oneOf(v.Phase, phaseSwitching, phaseSwitched) {
			if gap {
				return fmt.Errorf("PVC %s 已开始改绑且 Pod 监听历史缺失，需人工核对当前绑定和源数据", v.PVC.Name)
			}
			return fmt.Errorf("PVC %s 改绑期间发现可能写入的 Pod，需人工核对当前绑定和源数据", v.PVC.Name)
		}
	}
	for i := range r.state.Volumes {
		v := &r.state.Volumes[i]
		if !claims[v.PVC.Name] || !oneOf(v.Phase, phaseCopying, phaseVerified) {
			continue
		}
		reason := "发现可能写入的 Pod"
		if gap {
			reason = "Pod 监听历史缺失"
		}
		r.log("PVC %s/%s %s，将重新同步并校验", v.PVC.Namespace, v.PVC.Name, reason)
		if err := r.ResetStorageCopy(ctx, r.volumeWorkload(v)); err != nil {
			return err
		}
		v.Phase = phasePrepared
		if r.state.Selection.Precopy {
			v.Phase = phasePrecopyReady
		}
		if err := r.state.save(); err != nil {
			return err
		}
	}
	return nil
}

func (r *storageRunner) copyObservedVolumes(ctx context.Context, o *sourceObservation) error {
	const attempts = 2
	for i := 0; i < attempts; i++ {
		for j := range r.state.Volumes {
			v := &r.state.Volumes[j]
			if !oneOf(v.Phase, phaseSwitching, phaseSwitched) {
				if err := r.copyStorageVolume(ctx, v); err != nil {
					return err
				}
			}
		}
		if err := o.check(ctx); err != nil {
			return err
		}
		ready := true
		for _, v := range r.state.Volumes {
			ready = ready && oneOf(v.Phase, phaseVerified, phaseSwitching, phaseSwitched)
		}
		if ready {
			return nil
		}
	}
	return errors.New("最终同步期间再次发现可能的 PVC 写入或监听历史缺失，请停止额外消费者后续跑")
}
